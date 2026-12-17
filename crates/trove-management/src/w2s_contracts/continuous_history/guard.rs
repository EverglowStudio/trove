//! Drive the dispatcher with a real Catalog, runtime, provider and an injected clock.
use super::*;
use crate::store::{entities::subscription_runtime as states, subscriptions::state_in};
use sea_orm::sea_query::Expr;
use std::sync::atomic::{AtomicI64, Ordering};

struct Fixture {
    host: TestHost,
    clock: Arc<AtomicI64>,
    scans: tokio::sync::mpsc::UnboundedReceiver<(i64, bool)>,
    probe: Arc<HistoryProbe>,
    scratch: Arc<ScratchAdmission>,
    listings: std::sync::mpsc::Receiver<DiscoverRequest>,
    account: String,
    source: SubscriptionKey,
    peer: SubscriptionKey,
    late: SubscriptionKey,
    start: i64,
}

async fn schedule(store: &ManagementStore, key: &SubscriptionKey, at: i64) {
    let result = states::Entity::update_many()
        .col_expr(states::Column::NextCheckAtMs, Expr::val(at))
        .filter(states::Column::SubscriptionItemId.eq(&key.item_id))
        .exec(&store.connection)
        .await
        .unwrap();
    assert_eq!(result.rows_affected, 1);
}

impl Fixture {
    async fn open(uses_scratch: bool) -> Self {
        let start = utc_ms("2026-12-15T00:00:00Z");
        let clock = Arc::new(AtomicI64::new(start));
        let read = clock.clone();
        let probe = Arc::new(HistoryProbe::default());
        let scratch = ScratchAdmission::with_probe(probe.clone(), ScratchPolicy::default());
        let mut host = TestHost::open_with_clock(
            tempfile::tempdir_in("/tmp").unwrap(),
            Some(Arc::new(move || read.load(Ordering::SeqCst))),
            Some(scratch.clone()),
        )
        .await;
        let (tx, listings) = std::sync::mpsc::channel();
        let plugin = HistoryPlugin {
            provider: CAPABLE_PROVIDER,
            listings: tx,
            read_barrier: None,
        };
        if uses_scratch {
            host.attach_plugin(plugin).await;
        } else {
            let registration = host.serve_plugin(plugin);
            host.management.register(registration, None).await.unwrap();
        }
        let m = &host.management;
        let account = create_account(&m.store, CAPABLE_PROVIDER, "history")
            .await
            .account
            .id
            .to_string();
        let source = history_subscription(&host, SOURCE, Some(account.clone()), &[]).await;
        m.check_subscription_for_test(SPACE, &source.item_id)
            .await
            .unwrap();
        assert_eq!(listings.try_recv().unwrap().target, SOURCE);
        let peer = history_subscription(&host, PEER, Some(account.clone()), HEAD).await;
        let late = history_subscription(&host, LATE_PEER, Some(account.clone()), HEAD).await;
        for key in [&peer, &late] {
            schedule(&m.store, key, start + 7_200_000).await;
        }
        let scans = m.start_history_scheduler_for_test(SPACE);
        let fixture = Self {
            host,
            clock,
            scans,
            probe,
            scratch,
            listings,
            account,
            source,
            peer,
            late,
            start,
        };
        fixture.page(&fixture.source, 1).await;
        fixture
    }

    fn advance(&self, now: i64) {
        self.clock.store(now, Ordering::SeqCst);
        self.host.management.wake_subscription_scheduler();
    }

    async fn dispatched(&mut self, now: i64, from_probe: bool) {
        while self.scans.recv().await.unwrap() != (now, from_probe) {}
    }

    async fn scan(&mut self, now: i64) {
        self.advance(now);
        self.dispatched(now, false).await;
    }

    async fn page(&self, key: &SubscriptionKey, batches: u64) {
        loop {
            let row = state_in(&self.host.management.store.connection, key)
                .await
                .unwrap();
            if row.active_command_id.is_none()
                && let Some(window) = runtime_wire(&row).unwrap().backfills.first()
                && window.history.batches == batches
            {
                let request = self.listings.try_recv().unwrap();
                assert!(matches!(
                    request.incremental.start,
                    Some(Boundary::Backfill(_))
                ));
                break;
            }
            tokio::task::yield_now().await;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn next_history_yields_to_its_own_check_without_advancing_the_schedule() {
    tokio::time::timeout(Duration::from_secs(15), async {
        let mut f = Fixture::open(false).await;
        let store = f.host.management.store.clone();
        let before = state_in(&store.connection, &f.source).await.unwrap();
        let due = before.next_check_at_ms.unwrap();
        for now in [due - 15_115, due - 7_115] {
            f.scan(now).await;
            assert_eq!(
                state_in(&store.connection, &f.source).await.unwrap(),
                before
            );
            assert!(f.listings.try_recv().is_err());
        }
        f.advance(due);
        let head = wait_for_next_interval(&store, &f.source).await;
        assert_eq!(head.checkpoint_bytes, b"new-head");
        assert_eq!(head.next_check_at_ms, Some(due + 3_600_000));
        assert_eq!(head.backfill_windows, before.backfill_windows);
        let request = f.listings.try_recv().unwrap();
        assert!(matches!(&request.incremental.start, Some(Boundary::Checkpoint(v)) if v == HEAD));
        f.scan(due + 885).await;
        f.page(&f.source, 2).await;
        f.host.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn provider_reschedule_keeps_the_original_effective_deadline() {
    tokio::time::timeout(Duration::from_secs(15), async {
        let mut f = Fixture::open(false).await;
        let store = f.host.management.store.clone();
        let source = state_in(&store.connection, &f.source).await.unwrap();
        let peer = store
            .library(SPACE)
            .unwrap()
            .catalog()
            .subscription(f.peer.item_id.clone())
            .await
            .unwrap();
        let deadline = f.start + 900_000;
        let due = deadline - 8_000;
        {
            let _gate = store.subscription_gate.lock().await;
            schedule(&store, &f.peer, f.start).await;
            let run = store
                .admit_subscription(SPACE, &peer, "v1", None, None, f.start)
                .await
                .unwrap()
                .unwrap();
            let mut outcome =
                empty_outcome("failed", Some(connectrpc::ErrorCode::Unavailable), None);
            outcome.diagnostic_label = Some("fixture.http_429/retry_after_900".into());
            store
                .finish_subscription(Some(&peer), &run, outcome, f.start)
                .await
                .unwrap();
            schedule(&store, &f.peer, due).await;
        }
        f.scan(deadline - 16_000).await;
        assert_eq!(
            state_in(&store.connection, &f.peer)
                .await
                .unwrap()
                .next_check_at_ms,
            Some(due)
        );
        assert_eq!(
            state_in(&store.connection, &f.source).await.unwrap(),
            source
        );

        // Scheduled repairs the raw time after the due scan. It is still the same check.
        f.scan(due).await;
        let held = state_in(&store.connection, &f.peer).await.unwrap();
        assert_eq!(held.next_check_at_ms, Some(deadline));
        assert!(held.active_command_id.is_none());
        let row = state_in(&store.connection, &f.source).await.unwrap();
        assert!(
            row.active_command_id.is_none() && row.backfill_windows == source.backfill_windows,
            "history started before the bound provider deadline"
        );
        assert!(f.listings.try_recv().is_err());

        f.advance(deadline);
        let settled = wait_for_next_interval(&store, &f.peer).await;
        assert_eq!(settled.checkpoint_bytes, b"new-head");
        assert_eq!(f.listings.try_recv().unwrap().target, PEER);
        f.host.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pending_manual_on_a_disabled_route_cannot_take_the_ordinary_turn() {
    tokio::time::timeout(Duration::from_secs(15), async {
        let mut f = Fixture::open(false).await;
        let m = f.host.management.clone();
        let store = &m.store;
        // Import fixture bytes locally. With no route engine the node stays disabled.
        let bytes = b"proxies: [{name: test, type: trojan, server: node.invalid, \
                      port: 443, password: fixture}]";
        f.host
            ._routes
            .import_subscription(
                "fixture".into(),
                "https://fixture.invalid/routes".into(),
                bytes.to_vec(),
                19001,
            )
            .await
            .unwrap();
        let node = loop {
            if let Some(node) = m.routes().await.unwrap().nodes.into_iter().next() {
                break node;
            }
            tokio::task::yield_now().await;
        };
        assert!(!node.enabled);
        let item = store
            .library(SPACE)
            .unwrap()
            .catalog()
            .subscription(f.peer.item_id.clone())
            .await
            .unwrap();
        let mut config = item.subscription.config;
        config.route_policy = SubscriptionRoute::Node(node.id);
        let updated = m
            .update_subscription(UpdateSubscriptionRequest {
                key: Some(f.peer.clone()).into(),
                command_id: id(),
                expected_revision: item.revision,
                config_json: serde_json::to_vec(&config).unwrap(),
                ..Default::default()
            })
            .await
            .unwrap();
        let start = f.start + 8_000;
        schedule(store, &f.peer, start + 2_000).await;
        schedule(store, &f.source, start + 15_000).await;
        let manual = RunSubscriptionNowRequest {
            command_id: id(),
            key: Some(f.peer.clone()).into(),
            expected_revision: updated.revision,
            defer: true,
            ..Default::default()
        };
        let receipt = m.run_subscription_now(manual.clone()).await.unwrap();
        assert!(receipt.pending && receipt.reason == "route_unavailable");
        let peer = state_in(&store.connection, &f.peer).await.unwrap();
        let before = state_in(&store.connection, &f.source).await.unwrap();
        for now in [start, start + 8_000] {
            f.scan(now).await;
            assert_eq!(state_in(&store.connection, &f.peer).await.unwrap(), peer);
            let row = state_in(&store.connection, &f.source).await.unwrap();
            assert!(
                row == before,
                "history displaced its own check while the peer route was unavailable"
            );
            assert!(f.listings.try_recv().is_err());
        }
        f.advance(start + 15_000);
        let settled = wait_for_next_interval(store, &f.source).await;
        assert_eq!(settled.checkpoint_bytes, b"new-head");
        assert_eq!(settled.backfill_windows, before.backfill_windows);
        assert_eq!(f.listings.try_recv().unwrap().target, SOURCE);
        let pending = store.existing_manual(&manual).await.unwrap().unwrap();
        assert!(pending.pending && pending.reason == "route_unavailable");
        assert_eq!(state_in(&store.connection, &f.peer).await.unwrap(), peer);
        drop(m);
        f.host.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn staggered_peers_cannot_extend_a_turn_after_a_busy_due_scan() {
    tokio::time::timeout(Duration::from_secs(15), async {
        let mut f = Fixture::open(false).await;
        let m = f.host.management.clone();
        let store = &m.store;
        let at = f.start;
        schedule(store, &f.peer, at + 24_000).await;
        schedule(store, &f.late, at + 40_000).await;
        let head = state_in(&store.connection, &f.source).await.unwrap();
        let peer = state_in(&store.connection, &f.peer).await.unwrap();
        for now in [at + 8_000, at + 16_000] {
            f.scan(now).await;
            assert_eq!(state_in(&store.connection, &f.source).await.unwrap(), head);
            assert_eq!(state_in(&store.connection, &f.peer).await.unwrap(), peer);
            assert!(f.listings.try_recv().is_err());
        }

        let busy = m
            .acquire_account_slot_for_test(&f.account, &f.source.item_id)
            .unwrap();
        f.scan(at + 24_000).await;
        assert!(m.account_slot_has_waiters_for_test(&f.account));
        assert!(f.listings.try_recv().is_err());
        drop(busy);
        let settled = wait_for_next_interval(store, &f.peer).await;
        assert_eq!(settled.checkpoint_bytes, b"new-head");
        assert_eq!(f.listings.try_recv().unwrap().target, PEER);

        // The second peer is now close, but this account already yielded once.
        // A new history batch on a different target earns exactly one more turn.
        f.scan(at + 32_000).await;
        f.page(&f.peer, 1).await;
        schedule(store, &f.late, at + 41_716).await;
        let next = state_in(&store.connection, &f.peer).await.unwrap();
        f.scan(at + 40_000).await;
        assert_eq!(state_in(&store.connection, &f.peer).await.unwrap(), next);
        assert_eq!(state_in(&store.connection, &f.source).await.unwrap(), head);
        assert!(f.listings.try_recv().is_err());
        drop(m);
        f.host.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn returned_probe_rechecks_ordinary_demand_and_releases_an_invalidated_turn() {
    use futures::FutureExt;
    tokio::time::timeout(Duration::from_secs(15), async {
        let mut f = Fixture::open(true).await;
        let m = f.host.management.clone();
        let store = &m.store;
        let at = f.start;
        let before = state_in(&store.connection, &f.source).await.unwrap();
        let _ = f.probe.sampled.notified().now_or_never();
        let release = f.probe.stall_next();
        f.scan(at + 8_000).await;
        f.probe.sampled.notified().await;
        f.scan(at + 16_000).await;
        schedule(store, &f.peer, at + 31_115).await;
        schedule(store, &f.late, at + 32_000).await;
        let peer = state_in(&store.connection, &f.peer).await.unwrap();
        release.send(()).unwrap();
        f.dispatched(at + 16_000, true).await;
        assert_eq!(f.scratch.active_reservations(), 0);
        assert_eq!(
            state_in(&store.connection, &f.source).await.unwrap(),
            before
        );
        assert_eq!(state_in(&store.connection, &f.peer).await.unwrap(), peer);
        assert!(f.listings.try_recv().is_err());
        drop(
            m.acquire_account_slot_for_test(&f.account, &f.source.item_id)
                .unwrap(),
        );

        // Revoking the earlier check must not transfer its deadline to a later peer.
        m.set_subscription_enabled(SetSubscriptionEnabledRequest {
            command_id: id(),
            key: Some(f.peer.clone()).into(),
            enabled: false,
            ..Default::default()
        })
        .await
        .unwrap();
        let _ = f.probe.sampled.notified().now_or_never();
        let release = f.probe.stall_next();
        f.scan(at + 24_000).await;
        f.probe.sampled.notified().await;
        schedule(store, &f.late, at + 39_000).await;
        f.scan(at + 32_000).await;
        release.send(()).unwrap();
        f.dispatched(at + 32_000, true).await;
        f.page(&f.source, 2).await;
        assert_eq!(f.scratch.active_reservations(), 0);
        assert_eq!(
            state_in(&store.connection, &f.late)
                .await
                .unwrap()
                .next_check_at_ms,
            Some(at + 39_000)
        );
        drop(m);
        f.host.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_local_routable_peers_inside_the_horizon_count() {
    tokio::time::timeout(Duration::from_secs(15), async {
        let mut f = Fixture::open(false).await;
        let store = f.host.management.store.clone();
        let other = create_account(&store, CAPABLE_PROVIDER, "second")
            .await
            .account
            .id
            .to_string();
        let now = f.start + 8_000;
        schedule(&store, &f.peer, now + 16_001).await;
        let library = store.library(SPACE).unwrap();
        let gate = store.subscription_gate.lock().await;
        let same = Some(f.account.clone());
        for (target, account, node, route) in [
            (
                "creator/anonymous",
                None,
                store.node_id.as_str(),
                SubscriptionRoute::Direct,
            ),
            (
                OTHER_PEER,
                Some(other),
                &store.node_id,
                SubscriptionRoute::Direct,
            ),
            (
                "creator/remote",
                same.clone(),
                "other-node",
                SubscriptionRoute::Direct,
            ),
            (
                "creator/no-route",
                same,
                &store.node_id,
                SubscriptionRoute::Inherit,
            ),
        ] {
            let mut draft = base_draft(node, CAPABLE_PROVIDER, target, account);
            draft.config.route_policy = route;
            let item = library
                .catalog()
                .ensure_subscription(id(), draft)
                .await
                .unwrap();
            store
                .observe_subscription(SPACE, &item, now + 1_716)
                .await
                .unwrap();
        }
        drop(gate);
        f.scan(now).await;
        f.page(&f.source, 2).await;
        assert!(f.listings.try_recv().is_err());
        f.host.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_first_scratch_probe_belongs_to_the_ordinary_run_at_its_due_time() {
    use futures::FutureExt;
    tokio::time::timeout(Duration::from_secs(15), async {
        let mut f = Fixture::open(true).await;
        let store = f.host.management.store.clone();
        let due = f.start + 9_716;
        schedule(&store, &f.peer, due).await;
        let before = state_in(&store.connection, &f.source).await.unwrap();
        let _ = f.probe.sampled.notified().now_or_never();
        let release = f.probe.stall_next();
        f.scan(due - 1_716).await;
        assert_eq!(
            state_in(&store.connection, &f.source).await.unwrap(),
            before
        );
        assert!(f.listings.try_recv().is_err());
        f.advance(due);
        f.probe.sampled.notified().await;
        let peer = state_in(&store.connection, &f.peer).await.unwrap();
        assert!(peer.active_command_id.is_some());
        assert_eq!(peer.next_check_at_ms, Some(due));
        assert_eq!(
            state_in(&store.connection, &f.source).await.unwrap(),
            before
        );
        release.send(()).unwrap();
        let settled = wait_for_next_interval(&store, &f.peer).await;
        assert_eq!(settled.checkpoint_bytes, b"new-head");
        assert_eq!(f.listings.try_recv().unwrap().target, PEER);
        f.host.close().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn effective_check_time_respects_provider_holds_paid_expiry_and_explicit_windows() {
    let now = utc_ms("2026-12-15T00:00:00Z");
    let mut host = TestHost::open_with_time(tempfile::tempdir_in("/tmp").unwrap(), Some(now)).await;
    host.attach_stub(CAPABLE_PROVIDER, "v1", Some(&capable_metadata()))
        .await;
    let store = &host.management.store;
    let access = create_account(store, CAPABLE_PROVIDER, "eligible").await;
    let account = access.account.id.to_string();
    let peer = history_subscription(&host, PEER, Some(account.clone()), HEAD).await;
    let library = store.library(SPACE).unwrap();
    let catalog = library.catalog();
    let item = catalog.subscription(peer.item_id.clone()).await.unwrap();
    let run = store
        .admit_subscription(SPACE, &item, "v1", None, None, now)
        .await
        .unwrap()
        .unwrap();
    let mut failed = empty_outcome("failed", Some(connectrpc::ErrorCode::Unavailable), None);
    failed.diagnostic_label = Some("fixture.http_429/retry_after_900".into());
    store
        .finish_subscription(Some(&item), &run, failed, now)
        .await
        .unwrap();
    let deadline = now + 900_000;
    let due = deadline - 8_000;
    schedule(store, &peer, due).await;
    let before = state_in(&store.connection, &peer).await.unwrap();
    let checked = async |through| {
        store
            .upcoming_ordinary(SPACE, &item, Some(due), through)
            .await
            .unwrap()
            .map(|(at, _)| at)
    };
    assert_eq!(checked(deadline - 1).await, None);
    assert_eq!(checked(deadline).await, Some(deadline));

    let explicit = history_subscription(&host, LATE_PEER, Some(account), HEAD).await;
    let manual = catalog
        .subscription(explicit.item_id.clone())
        .await
        .unwrap();
    host.management
        .put_subscription_backfill(PutSubscriptionBackfillRequest {
            key: Some(explicit.clone()).into(),
            window_id: id(),
            after: b"lo".to_vec(),
            through: b"hi".to_vec(),
            ..Default::default()
        })
        .await
        .unwrap();
    schedule(store, &explicit, due).await;
    assert_eq!(
        store
            .upcoming_ordinary(SPACE, &manual, Some(due), deadline)
            .await
            .unwrap(),
        None
    );

    // The membership covers the raw schedule, but expires at the provider floor.
    let mut rule = scheduled_inventory_rule(store);
    rule.pull = None;
    rule.paid_only = true;
    store
        .set_inventory_rule(&access, "memberships", 0, rule)
        .await
        .unwrap();
    let batch = Uuid::now_v7();
    store
        .begin_inventory(batch, p::digest(&batch).unwrap(), &access, "memberships")
        .await
        .unwrap();
    let mut observation = make_membership_obs(PEER, None, None);
    let p::InventoryObservation::Membership { membership } = &mut observation else {
        unreachable!()
    };
    membership.expires_at_ms = Some(deadline);
    store
        .stage_inventory_page(batch, &access, vec![observation])
        .await
        .unwrap();
    store.seal_inventory(batch, true, None).await.unwrap();
    store.apply_inventory(batch, 0).await.unwrap();
    let tx = store.begin().await.unwrap();
    assert!(
        store
            .inventory_allows_subscription_in(&tx, SPACE, &item.subscription, due)
            .await
            .unwrap()
    );
    tx.commit().await.unwrap();
    assert_eq!(checked(deadline).await, None);
    assert_eq!(state_in(&store.connection, &peer).await.unwrap(), before);
    host.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn account_pair_active_digest_respects_live_and_frozen_generations() {
    use crate::store::ExecutionDefaults;

    let now = utc_ms("2026-12-15T00:00:00Z");
    let mut host = TestHost::open_with_time(tempfile::tempdir_in("/tmp").unwrap(), Some(now)).await;
    let (tx, _listings) = std::sync::mpsc::channel();
    let read = Arc::new(tokio::sync::Barrier::new(2));
    host.attach_plugin(HistoryPlugin {
        provider: CAPABLE_PROVIDER,
        listings: tx,
        read_barrier: Some(read.clone()),
    })
    .await;
    let m = &host.management;
    let account = create_account(&m.store, CAPABLE_PROVIDER, "history")
        .await
        .account
        .id
        .to_string();
    let key = history_subscription(&host, SOURCE, Some(account.clone()), &[]).await;
    m.check_subscription_for_test(SPACE, &key.item_id)
        .await
        .unwrap();
    let history = m.check_subscription_mode_for_test(SPACE, &key.item_id, true);
    tokio::pin!(history);
    tokio::select! {
        _ = read.wait() => {}
        result = &mut history => panic!("history ended before read: {result:?}"),
    }
    let peer = history_subscription(&host, PEER, Some(account.clone()), HEAD).await;
    let blocker = async || {
        let digest = m
            .status_digest(StatusDigestRequest {
                active: true,
                workspace_id: Some(SPACE.into()),
                limit: 16,
                ..Default::default()
            })
            .await
            .unwrap();
        let due = digest
            .subscriptions
            .into_iter()
            .find(|s| s.subscription_id == peer.item_id)
            .unwrap();
        assert!(due.due && due.active_command_id.is_none());
        due.blocked_by_subscription_id
    };
    let observe = async || {
        let same = blocker().await;
        *m.store.plugin_defaults.write().await = Some(ExecutionDefaults {
            plugins: BTreeMap::from([(CAPABLE_PROVIDER.into(), "v1".into())]),
            executor: Some("ab".repeat(32)),
        });
        let different = blocker().await;
        *m.store.plugin_defaults.write().await = None;
        (same, different)
    };
    let live = observe().await;
    // Model recovery before the scheduler reconstructs the in-memory guard.
    let slot = m
        .subscription_accounts
        .lock()
        .unwrap()
        .remove(&account)
        .unwrap();
    let persisted = observe().await;
    m.subscription_accounts
        .lock()
        .unwrap()
        .insert(account, slot);
    read.wait().await;
    history.await.unwrap();
    assert_eq!(live, (None, Some(key.item_id.clone())));
    assert_eq!(persisted, live);
}
