use super::*;

fn plan(name: &str) -> p::Membership {
    let p::InventoryObservation::Membership { membership } = membership(name, Some(true)) else {
        unreachable!("plan fixture must be a membership");
    };
    membership
}

fn review(access: &p::AccountAccess, membership: &p::Membership) -> BillingReview {
    let mut review = BillingReview {
        access: access.clone(),
        route: api::RouteChoice {
            selection: Some(api::route_choice::Selection::Direct(true)),
            ..Default::default()
        },
        confirm: None,
        receipt: CancellationReceipt {
            preview_id: Uuid::now_v7(),
            account_id: access.account.id,
            digest: String::new(),
            terms: p::CancellationTerms {
                membership: membership.clone(),
                effect: p::CancellationEffect::KeepAccessUntilExpiry,
                reasons: Vec::new(),
                provider_revision: p::digest(membership).unwrap(),
            },
            confirmed_at_ms: None,
            state: CancellationState::Reviewed,
            verified: None,
        },
    };
    review.receipt.digest = review.terms_digest().unwrap();
    review
}

async fn confirm(
    store: &ManagementStore,
    preview: &BillingReview,
    command: Uuid,
) -> Result<(BillingReview, bool)> {
    store
        .fence_billing(
            preview.receipt.preview_id,
            command,
            p::digest(&command).unwrap(),
            &preview.receipt.digest,
            None,
        )
        .await
}

async fn snapshot(
    store: &ManagementStore,
    access: &p::AccountAccess,
    collection: &str,
    complete: bool,
    plans: &[p::Membership],
) -> BatchReceipt {
    let batch = Uuid::now_v7();
    store
        .begin_inventory(batch, p::digest(&batch).unwrap(), access, collection)
        .await
        .unwrap();
    store
        .stage_inventory_page(
            batch,
            access,
            plans
                .iter()
                .cloned()
                .map(|membership| p::InventoryObservation::Membership { membership })
                .collect(),
        )
        .await
        .unwrap();
    store.seal_inventory(batch, complete, None).await.unwrap()
}

async fn apply(store: &ManagementStore, batch: &BatchReceipt) -> BatchReceipt {
    store
        .apply_inventory(batch.batch_id, batch.base_revision)
        .await
        .unwrap()
}

async fn renewal_contract(url: &str) {
    let core = Store::open(url).await.unwrap();
    let store = ManagementStore::open(&core).await.unwrap();
    let alice = account(&store, "renewal-a").await;
    let bob = account(&store, "renewal-b").await;
    let monthly = plan("monthly");
    let annual = plan("annual");

    let original = review(&alice, &monthly);
    let open = review(&alice, &monthly);
    let sibling = review(&alice, &annual);
    for preview in [&original, &open, &sibling] {
        store.save_billing_review(preview.clone()).await.unwrap();
    }
    let old_command = Uuid::now_v7();
    assert!(confirm(&store, &original, old_command).await.unwrap().1);

    let pending = store
        .update_billing(
            original.receipt.preview_id,
            &alice,
            BillingUpdate::Verified(p::CancellationVerification::Pending),
        )
        .await
        .unwrap();
    assert_eq!(pending.state, CancellationState::PendingVerification);
    assert!(matches!(
        store.save_billing_review(review(&alice, &monthly)).await,
        Err(Error::Conflict)
    ));
    let mentions_monthly = snapshot(
        &store,
        &alice,
        COLLECTION,
        true,
        std::slice::from_ref(&monthly),
    )
    .await;
    apply(&store, &mentions_monthly).await;
    assert!(matches!(
        store.save_billing_review(review(&alice, &monthly)).await,
        Err(Error::Conflict)
    ));
    let stale = snapshot(
        &store,
        &alice,
        COLLECTION,
        true,
        std::slice::from_ref(&monthly),
    )
    .await;
    let first_pull = snapshot(
        &store,
        &alice,
        "first_pull",
        true,
        std::slice::from_ref(&monthly),
    )
    .await;
    assert_eq!(first_pull.base_revision, 0);
    let mut renewals_off = monthly.clone();
    renewals_off.renews = Some(false);
    let receipt = store
        .update_billing(
            original.receipt.preview_id,
            &alice,
            BillingUpdate::Verified(p::CancellationVerification::RenewalOff {
                membership: renewals_off.clone(),
            }),
        )
        .await
        .unwrap();
    assert_eq!(receipt.state, CancellationState::RenewalOff);
    assert_eq!(receipt.verified, Some(renewals_off.clone()));
    let observations = store
        .list_inventory(alice.account.id, COLLECTION, None, 16)
        .await
        .unwrap();
    assert_eq!(observations.rows.len(), 1);
    assert_eq!(
        observations.rows[0].value,
        p::InventoryObservation::Membership {
            membership: renewals_off,
        }
    );
    for batch in [stale, first_pull] {
        assert!(matches!(
            store
                .apply_inventory(batch.batch_id, batch.base_revision)
                .await,
            Err(Error::Conflict)
        ));
    }

    // A different account, another plan from the same creator, an incomplete
    // observation, AND a stale same-cycle renewal snapshot each leave the
    // verified RenewalOff fence closed.
    for (access, complete, plans) in [
        (&bob, true, std::slice::from_ref(&monthly)),
        (&alice, true, std::slice::from_ref(&annual)),
        (&alice, false, std::slice::from_ref(&monthly)),
        (&alice, true, std::slice::from_ref(&monthly)),
    ] {
        let batch = snapshot(&store, access, COLLECTION, complete, plans).await;
        apply(&store, &batch).await;
        assert!(matches!(
            store.save_billing_review(review(&alice, &monthly)).await,
            Err(Error::Conflict)
        ));
    }
    let mut next_cycle_monthly = monthly.clone();
    next_cycle_monthly.renews_at_ms = next_cycle_monthly
        .renews_at_ms
        .map(|ts| ts + 30 * 24 * 60 * 60 * 1000);
    let renewed = snapshot(
        &store,
        &alice,
        COLLECTION,
        true,
        &[next_cycle_monthly.clone(), annual.clone()],
    )
    .await;
    assert_eq!(
        apply(&store, &renewed).await.applied_revision,
        Some(renewed.base_revision + 1)
    );
    drop(store);
    core.close().await.unwrap();

    let core = Store::open_existing(url).await.unwrap();
    let store = ManagementStore::open(&core).await.unwrap();
    let observations = store
        .list_inventory(alice.account.id, COLLECTION, None, 16)
        .await
        .unwrap();
    let active_monthly = p::InventoryObservation::Membership {
        membership: next_cycle_monthly.clone(),
    };
    assert!(
        observations
            .rows
            .iter()
            .any(|row| row.present && row.value == active_monthly)
    );

    let next = review(&alice, &next_cycle_monthly);
    let competing = review(&alice, &next_cycle_monthly);
    for preview in [&next, &competing] {
        assert_eq!(
            store.save_billing_review(preview.clone()).await.unwrap(),
            preview.receipt
        );
    }
    for command in [old_command, Uuid::now_v7()] {
        let (replayed, dispatch) = confirm(&store, &original, command).await.unwrap();
        assert!(!dispatch);
        assert_eq!(replayed.receipt, receipt);
    }
    let (retired, dispatch) = confirm(&store, &open, Uuid::now_v7()).await.unwrap();
    assert!(!dispatch);
    assert_eq!(retired.receipt.state, CancellationState::TermsChanged);
    assert!(matches!(
        confirm(&store, &next, old_command).await,
        Err(Error::Conflict)
    ));

    let other_core = Store::open_existing(url).await.unwrap();
    let other = ManagementStore::open(&other_core).await.unwrap();
    let (a, b) = tokio::join!(
        confirm(&store, &next, Uuid::now_v7()),
        confirm(&other, &competing, Uuid::now_v7()),
    );
    let second = match (a, b) {
        (Ok((review, true)), Err(Error::Conflict)) | (Err(Error::Conflict), Ok((review, true))) => {
            review
        }
        _ => panic!("exactly one independent confirmation must dispatch"),
    };
    drop(other);
    other_core.close().await.unwrap();
    // Replaying the already-applied batch must not reopen the new verification fence.
    apply(&store, &renewed).await;
    assert!(matches!(
        store.save_billing_review(review(&alice, &monthly)).await,
        Err(Error::Conflict)
    ));
    let mut ended = next_cycle_monthly.clone();
    ended.state = p::MembershipState::Ended;
    ended.renews = Some(false);
    let end = store
        .update_billing(
            second.receipt.preview_id,
            &alice,
            BillingUpdate::Verified(p::CancellationVerification::Ended { membership: ended }),
        )
        .await
        .unwrap();
    assert_eq!(end.state, CancellationState::Ended);
    let after_ended = snapshot(
        &store,
        &alice,
        COLLECTION,
        true,
        &[next_cycle_monthly.clone(), annual],
    )
    .await;
    apply(&store, &after_ended).await;
    assert!(matches!(
        store
            .save_billing_review(review(&alice, &next_cycle_monthly))
            .await,
        Err(Error::Conflict)
    ));
    assert!(confirm(&store, &sibling, Uuid::now_v7()).await.unwrap().1);
    drop(store);
    core.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_verified_renewal_opens_a_new_cancellation_cycle() {
    let directory = tempfile::tempdir().unwrap();
    let database = format!("sqlite:{}", directory.path().join("billing.db").display());
    Box::pin(renewal_contract(&database)).await;
}

#[tokio::test]
async fn billing_fence_survives_artifact_and_reference_format_changes() {
    let directory = tempfile::tempdir().unwrap();
    let database = format!("sqlite:{}", directory.path().join("versions.db").display());
    let core = Store::open(&database).await.unwrap();
    let store = ManagementStore::open(&core).await.unwrap();
    let old = account(&store, "alice").await;
    let monthly = plan("monthly");
    let mut new = old.clone();
    new.provider.artifact = "replacement".into();
    new.remote_account.format.version += 1;
    let mut upgraded = monthly.clone();
    upgraded.key.target.format.version += 1;
    upgraded.key.plan.format.version += 1;
    let a = review(&old, &monthly);
    let b = review(&new, &upgraded);
    for preview in [&a, &b] {
        store.save_billing_review(preview.clone()).await.unwrap();
    }
    let (left, right) = tokio::join!(
        confirm(&store, &a, Uuid::now_v7()),
        confirm(&store, &b, Uuid::now_v7()),
    );
    let (winner, loser) = match (left, right) {
        (Ok((_, true)), Err(Error::Conflict)) => (&a, &b),
        (Err(Error::Conflict), Ok((_, true))) => (&b, &a),
        _ => panic!("one membership must have exactly one dispatch owner"),
    };
    let id = winner.receipt.preview_id;
    assert!(matches!(
        store
            .update_billing(id, &loser.access, BillingUpdate::ChangedBeforeSend)
            .await,
        Err(Error::Conflict)
    ));
    let (replay, send) = confirm(&store, winner, Uuid::now_v7()).await.unwrap();
    assert!(!send);
    assert_eq!(replay.receipt.state, CancellationState::PendingVerification);
    let mut off = winner.receipt.terms.membership.clone();
    off.renews = Some(false);
    store
        .update_billing(
            id,
            &winner.access,
            BillingUpdate::Verified(p::CancellationVerification::RenewalOff { membership: off }),
        )
        .await
        .unwrap();
    let (retired, send) = confirm(&store, loser, Uuid::now_v7()).await.unwrap();
    assert!(!send);
    assert_eq!(retired.receipt.state, CancellationState::TermsChanged);
    let mut next = loser.receipt.terms.membership.clone();
    next.renews_at_ms = next.renews_at_ms.map(|time| time + 86_400_000);
    let snapshot = snapshot(
        &store,
        &loser.access,
        COLLECTION,
        true,
        std::slice::from_ref(&next),
    )
    .await;
    apply(&store, &snapshot).await;
    let renewed = review(&loser.access, &next);
    store.save_billing_review(renewed.clone()).await.unwrap();
    assert!(confirm(&store, &renewed, Uuid::now_v7()).await.unwrap().1);
    drop(store);
    core.close().await.unwrap();
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires a disposable PostgreSQL database"]
async fn postgres_verified_renewal_opens_a_new_cancellation_cycle() {
    let database = std::env::var("TROVE_TEST_DATABASE_URL").unwrap();
    Store::migrate(&database).await.unwrap();
    Box::pin(renewal_contract(&database)).await;
}
