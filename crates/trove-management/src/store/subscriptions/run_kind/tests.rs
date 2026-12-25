use super::*;
use crate::w2s_contracts::base_draft;
use weft_storage::Store;

const NOW: i64 = 10_000;

#[test]
fn only_complementary_runs_can_share_an_account() {
    use RunKind::*;
    assert!(!Ordinary.conflicts(History));
    assert!(!History.conflicts(Ordinary));
    for kind in [Ordinary, History, Exclusive, ReserveAutoCancelPull] {
        assert!(kind.conflicts(kind));
        assert!(kind.conflicts(Exclusive));
        assert!(Exclusive.conflicts(kind));
        assert!(kind.conflicts(ReserveAutoCancelPull));
        assert!(ReserveAutoCancelPull.conflicts(kind));
    }
}

fn id() -> String {
    ::uuid::Uuid::now_v7().to_string()
}

fn key(item: &SubscriptionItem) -> SubscriptionKey {
    SubscriptionKey {
        workspace_id: "space".into(),
        item_id: item.item_id.clone(),
        ..Default::default()
    }
}

async fn subscription(store: &ManagementStore, account: &str) -> SubscriptionItem {
    let item = SubscriptionItem {
        item_id: id(),
        revision: 1,
        subscription: base_draft(&store.node_id, "fixture", &id(), Some(account.into())),
    };
    store
        .observe_subscription("space", &item, NOW)
        .await
        .unwrap();
    item
}

async fn admit(
    store: &ManagementStore,
    item: &SubscriptionItem,
    admission: Admission<'_>,
) -> Option<runs::Model> {
    admit_artifact(store, item, admission, "v1").await
}

async fn admit_artifact(
    store: &ManagementStore,
    item: &SubscriptionItem,
    admission: Admission<'_>,
    artifact: &str,
) -> Option<runs::Model> {
    let caps = serde_json::from_value(serde_json::json!({
        "kind": item.subscription.kind,
        "continuous_history": true
    }))
    .unwrap();
    store
        .admit_with_scan(
            "space",
            item,
            artifact,
            None,
            Some(&caps),
            NOW,
            admission,
            None,
        )
        .await
        .unwrap()
}

fn completed() -> RunOutcome {
    RunOutcome {
        state: "completed",
        discovered: 0,
        skipped: 0,
        skip_counts: Default::default(),
        published: 0,
        files: FileSettlement {
            checkpoint: Some(b"head".to_vec()),
            all_expected_published_and_projected: true,
            ..Default::default()
        },
        error: None,
        retry_after_ms: 0,
        diagnostic_label: None,
        paused_credential_revision: None,
    }
}

async fn checked_head(store: &ManagementStore, account: &str) -> SubscriptionItem {
    let item = subscription(store, account).await;
    let run = admit(store, &item, Admission::Scheduled).await.unwrap();
    store
        .finish_subscription(Some(&item), &run, completed(), NOW)
        .await
        .unwrap();
    item
}

async fn probe(store: &ManagementStore, item: &SubscriptionItem) -> bool {
    let mut allowed = false;
    assert!(
        admit(store, item, Admission::CheckHistory(&mut allowed))
            .await
            .is_none()
    );
    allowed
}

async fn account_pair(url: &str, history_first: bool) {
    let first = Store::open(url).await.unwrap();
    let store = ManagementStore::open(&first).await.unwrap();
    let account = id();
    let head = checked_head(&store, &account).await;
    let next_head = checked_head(&store, &account).await;
    let due = subscription(&store, &account).await;
    let next_due = subscription(&store, &account).await;
    let (active, other, kind) = if history_first {
        let page = admit(&store, &head, Admission::History).await.unwrap();
        assert!(!probe(&store, &next_head).await);
        assert!(admit(&store, &due, Admission::Manual).await.is_none());
        assert!(
            admit(&store, &due, Admission::AutoCancelPull)
                .await
                .is_none()
        );
        (page, &due, RunKind::Ordinary)
    } else {
        let run = admit(&store, &due, Admission::Scheduled).await.unwrap();
        assert!(probe(&store, &head).await);
        assert!(admit(&store, &due, Admission::History).await.is_none());
        (run, &head, RunKind::History)
    };
    drop(store);
    first.close().await.unwrap();

    // Two independent pools race for the complementary slot after a full reopen.
    let first = Store::open(url).await.unwrap();
    let second = Store::open(url).await.unwrap();
    let a = ManagementStore::open(&first).await.unwrap();
    let b = ManagementStore::open(&second).await.unwrap();
    assert!(
        a.has_active_account_run(&a.node_id, &account, &other.item_id)
            .await
            .unwrap()
    );
    let process = PairProcess::selected(&a, "fixture", "v1").await.unwrap();
    assert!(
        !a.has_conflicting_account_run(&a.node_id, &account, &other.item_id, kind, Some(&process))
            .await
            .unwrap()
    );
    // Another generation has an independent process-local request bucket.
    // Neither an artifact switch nor an executor switch may open a second lane.
    let selection = || {
        if history_first {
            Admission::Scheduled
        } else {
            Admission::History
        }
    };
    assert!(
        admit_artifact(&a, other, selection(), "v2").await.is_none(),
        "a different artifact entered the complementary slot"
    );
    *a.plugin_defaults.write().await = Some(ExecutionDefaults {
        plugins: BTreeMap::from([("fixture".into(), "v1".into())]),
        executor: Some("ab".repeat(32)),
    });
    if !history_first {
        assert!(!probe(&a, other).await);
    }
    assert!(
        admit(&a, other, selection()).await.is_none(),
        "a different executor entered the complementary slot"
    );
    *a.plugin_defaults.write().await = None;

    let (left, right) = if history_first {
        tokio::join!(
            admit(&a, &due, Admission::Scheduled),
            admit(&b, &next_due, Admission::Scheduled)
        )
    } else {
        tokio::join!(
            admit(&a, &head, Admission::History),
            admit(&b, &next_head, Admission::History)
        )
    };
    assert_ne!(left.is_some(), right.is_some());
    let winner = left.or(right).unwrap();
    assert_ne!(active.window_id.is_some(), winner.window_id.is_some());
    for run in [&active, &winner] {
        let state = states::Entity::find_by_id(&run.subscription_item_id)
            .one(&a.connection)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(state.active_command_id.as_ref(), Some(&run.command_id));
        assert_eq!(
            JobStore::query_connection(&b.connection, &job_key(&run.command_id).unwrap())
                .await
                .unwrap()
                .state(),
            JobState::Pending
        );
    }
    let peer = id();
    for kind in [RunKind::Ordinary, RunKind::History, RunKind::Exclusive] {
        assert!(
            a.has_conflicting_account_run(&a.node_id, &account, &peer, kind, Some(&process))
                .await
                .unwrap()
        );
    }
    assert!(
        !a.has_active_account_run(&a.node_id, &id(), &peer)
            .await
            .unwrap()
    );
    drop((a, b));
    first.close().await.unwrap();
    second.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_account_pair_rechecks_both_orders_across_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("runs.db").display());
    account_pair(&url, true).await;
    account_pair(&url, false).await;
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires explicitly provisioned isolated TROVE_TEST_DATABASE_URL"]
async fn postgres_account_pair_rechecks_both_orders_across_reopen() {
    let url = std::env::var("TROVE_TEST_DATABASE_URL").unwrap();
    assert!(url.starts_with("postgres:") || url.starts_with("postgresql:"));
    Store::migrate(&url).await.unwrap();
    account_pair(&url, true).await;
    account_pair(&url, false).await;
}

async fn queue_window(store: &ManagementStore, item: &SubscriptionItem, dry_run: bool) {
    let window = PutSubscriptionBackfillRequest {
        window_id: id(),
        after: b"start".to_vec(),
        through: b"end".to_vec(),
        dry_run,
        ..Default::default()
    };
    store.put_backfill(&key(item), window, NOW).await.unwrap();
}

#[tokio::test]
async fn frozen_history_uses_its_own_window_and_explicit_work_is_exclusive() {
    let platform = Store::open("sqlite::memory:").await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    let account = id();
    let item = checked_head(&store, &account).await;
    let page = admit(&store, &item, Admission::History).await.unwrap();
    queue_window(&store, &item, false).await;
    let replay = admit(&store, &item, Admission::Scheduled).await.unwrap();
    assert_eq!(replay.command_id, page.command_id);
    let mut state = state_in(&store.connection, &key(&item)).await.unwrap();
    assert_eq!(
        RunKind::scheduled(&state, true).unwrap(),
        RunKind::Exclusive
    );
    assert_eq!(RunKind::frozen(&state, &page).unwrap(), RunKind::History);
    let mut queue = windows(&state).unwrap();
    let mut history = queue.remove(0);
    let mut marker_only = history.clone();
    marker_only.history = Default::default();
    history.after = b"start".to_vec();
    for window in [marker_only, history] {
        state.backfill_windows = pack(&[window]).unwrap();
        assert_eq!(RunKind::frozen(&state, &page).unwrap(), RunKind::Exclusive);
    }
    state.backfill_windows = pack(&queue).unwrap();
    assert_eq!(RunKind::frozen(&state, &page).unwrap(), RunKind::Exclusive);
    for dry_run in [true, false] {
        let peer = subscription(&store, &account).await;
        queue_window(&store, &peer, dry_run).await;
        let before = state_in(&store.connection, &key(&peer)).await.unwrap();
        assert_eq!(
            RunKind::scheduled(&before, true).unwrap(),
            RunKind::Exclusive
        );
        assert!(admit(&store, &peer, Admission::Scheduled).await.is_none());
        assert_eq!(
            state_in(&store.connection, &key(&peer)).await.unwrap(),
            before
        );
    }
    let peer = subscription(&store, &account).await;
    assert!(admit(&store, &peer, Admission::Scheduled).await.is_some());
    drop(store);
    platform.close().await.unwrap();
}

#[tokio::test]
async fn credential_retry_rechecks_its_slot_and_ignores_projection() {
    let platform = Store::open("sqlite::memory:").await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    let account = id();
    let history = checked_head(&store, &account).await;
    let item = subscription(&store, &account).await;
    let run = admit(&store, &item, Admission::Scheduled).await.unwrap();
    let paused = RunOutcome {
        state: "failed",
        files: Default::default(),
        error: Some(connectrpc::ErrorCode::Unauthenticated),
        paused_credential_revision: Some(7),
        ..completed()
    };
    store
        .finish_subscription(Some(&item), &run, paused, NOW)
        .await
        .unwrap();
    let other = subscription(&store, &account).await;
    let peer = admit(&store, &other, Admission::Scheduled).await.unwrap();
    let page = admit(&store, &history, Admission::History).await.unwrap();
    assert!(
        !store
            .resume_credential_run(&item, &run, 7, NOW)
            .await
            .unwrap()
    );
    let mut projecting = peer.into_active_model();
    projecting.state = Set("projecting".into());
    projecting.update(&store.connection).await.unwrap();
    assert!(
        store
            .resume_credential_run(&item, &run, 7, NOW)
            .await
            .unwrap()
    );
    for active in [run, page] {
        let state = states::Entity::find_by_id(&active.subscription_item_id)
            .one(&store.connection)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(state.active_command_id, Some(active.command_id));
        assert!(state.paused_reason.is_none());
    }
    drop(store);
    platform.close().await.unwrap();
}

#[tokio::test]
async fn remote_and_settlement_pulls_remain_exclusive() {
    let platform = Store::open("sqlite::memory:").await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    let account = id();
    let history = checked_head(&store, &account).await;
    let mut remote = subscription(&store, &account).await;
    remote.subscription.config.execution_node_id = "other-node".into();
    admit(&store, &remote, Admission::Scheduled).await.unwrap();
    let mut peer = subscription(&store, &account).await;
    peer.subscription.config.execution_node_id = "other-node".into();
    assert!(admit(&store, &peer, Admission::Scheduled).await.is_none());
    assert!(
        store
            .has_conflicting_account_run(
                "other-node",
                &account,
                &history.item_id,
                RunKind::History,
                None
            )
            .await
            .unwrap()
    );
    assert!(probe(&store, &history).await);
    let item = subscription(&store, &account).await;
    let run = admit(&store, &item, Admission::AutoCancelPull)
        .await
        .unwrap();
    let reservation = records::InventoryAutoCancelReservation {
        workspace_id: "space".into(),
        account_id: account,
        provider_id: "fixture".into(),
        artifact: "v1".into(),
        remote_account_key: id(),
        target_key: item.subscription.external_id.value,
        plan_key: id(),
        billing_cycle_at_ms: NOW + 1,
        credential_revision: 1,
        subscription_item_id: Some(item.item_id),
        pull_command_ids: vec![run.command_id],
        state: records::AutoCancelState::Pulling,
        ..Default::default()
    };
    let tx = store.begin().await.unwrap();
    ManagementStore::lock(&tx).await.unwrap();
    records::upsert_inventory_auto_cancel_in(&tx, "space", &reservation)
        .await
        .unwrap();
    finish(tx, Ok(())).await.unwrap();
    assert!(!probe(&store, &history).await);
    assert!(admit(&store, &history, Admission::History).await.is_none());
    drop(store);
    platform.close().await.unwrap();
}

async fn reserve_pull(store: &ManagementStore, item: &SubscriptionItem) -> runs::Model {
    let tx = store.begin().await.unwrap();
    ManagementStore::lock(&tx).await.unwrap();
    let run = store
        .admit_subscription_in(
            &tx,
            &key(item),
            "space",
            item,
            "v1",
            None,
            None,
            NOW,
            Admission::AutoCancelPull,
            None,
        )
        .await
        .unwrap()
        .unwrap();
    let reservation = records::InventoryAutoCancelReservation {
        workspace_id: "space".into(),
        account_id: item.subscription.config.account_ref.clone().unwrap(),
        provider_id: "fixture".into(),
        artifact: "v1".into(),
        remote_account_key: id(),
        target_key: item.subscription.external_id.value.clone(),
        plan_key: id(),
        billing_cycle_at_ms: NOW + 1,
        credential_revision: 1,
        subscription_item_id: Some(item.item_id.clone()),
        expected_config_fingerprint: Some(item.subscription.security_config_fingerprint().unwrap()),
        frozen_execution_node_id: Some(store.node_id.clone()),
        pull_command_ids: vec![run.command_id.clone()],
        state: records::AutoCancelState::Pulling,
        ..Default::default()
    };
    records::upsert_inventory_auto_cancel_in(&tx, "space", &reservation)
        .await
        .unwrap();
    finish(tx, Ok(run)).await.unwrap()
}

#[tokio::test]
async fn settlement_pulls_queue_together_and_recover_exclusively() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("pulls.db").display());
    let platform = Store::open(&url).await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    let account = id();
    let history = checked_head(&store, &account).await;
    let due = subscription(&store, &account).await;
    let first = subscription(&store, &account).await;
    let second = subscription(&store, &account).await;
    let a = reserve_pull(&store, &first).await;
    let b = reserve_pull(&store, &second).await;
    assert_ne!(a.command_id, b.command_id);
    drop(store);
    platform.close().await.unwrap();

    let platform = Store::open(&url).await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    let third = subscription(&store, &account).await;
    let c = reserve_pull(&store, &third).await;
    for (item, command) in [
        (&first, a.command_id),
        (&second, b.command_id),
        (&third, c.command_id),
    ] {
        let run = admit(&store, item, Admission::Scheduled).await.unwrap();
        assert_eq!(run.command_id, command);
        let state = state_in(&store.connection, &key(item)).await.unwrap();
        assert_eq!(
            RunKind::stored(&store.connection, &state, &run, &account)
                .await
                .unwrap(),
            RunKind::Exclusive
        );
        assert_eq!(
            JobStore::query_connection(&store.connection, &job_key(&run.command_id).unwrap())
                .await
                .unwrap()
                .state(),
            JobState::Pending
        );
        assert!(
            admit(&store, item, Admission::AutoCancelPull)
                .await
                .is_none()
        );
    }
    assert!(admit(&store, &due, Admission::Scheduled).await.is_none());
    assert!(admit(&store, &due, Admission::Manual).await.is_none());
    assert!(admit(&store, &history, Admission::History).await.is_none());
    // A command ID on its own is insufficient, even alongside a valid sibling.
    let mut reservations =
        records::list_inventory_auto_cancels_in(&store.connection, Some(&account), None)
            .await
            .unwrap();
    let (_, mut wrong) = reservations.pop().unwrap();
    wrong.artifact = "other".into();
    let tx = store.begin().await.unwrap();
    ManagementStore::lock(&tx).await.unwrap();
    records::upsert_inventory_auto_cancel_in(&tx, "space", &wrong)
        .await
        .unwrap();
    finish(tx, Ok(())).await.unwrap();
    assert!(
        admit(&store, &due, Admission::AutoCancelPull)
            .await
            .is_none()
    );
    drop(store);
    platform.close().await.unwrap();
}

#[tokio::test]
async fn settlement_admission_waits_for_unowned_commands() {
    let platform = Store::open("sqlite::memory:").await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    for mode in [
        Admission::Scheduled,
        Admission::Manual,
        Admission::AutoCancelPull,
    ] {
        let account = id();
        let active = subscription(&store, &account).await;
        let peer = subscription(&store, &account).await;
        admit(&store, &active, mode).await.unwrap();
        assert!(
            admit(&store, &peer, Admission::AutoCancelPull)
                .await
                .is_none()
        );
    }
    drop(store);
    platform.close().await.unwrap();
}

#[tokio::test]
async fn settlement_extends_the_floor_of_an_already_running_peer() {
    use crate::store::provider_calls::ProviderCalls;
    use std::sync::{
        Arc,
        atomic::{AtomicI64, Ordering},
    };
    use weft_plugin_host::DataCallPolicy;
    let db = Store::open("sqlite::memory:").await.unwrap();
    let now = Arc::new(AtomicI64::new(NOW));
    let clock = now.clone();
    let store = ManagementStore::open(&db)
        .await
        .unwrap()
        .with_clock(Arc::new(move || clock.load(Ordering::Acquire)));
    let account = id();
    let source = checked_head(&store, &account).await;
    let history = admit(&store, &source, Admission::History).await.unwrap();
    let peer =
        ProviderCalls::for_subscription(&store, "space", "fixture", &account, Default::default())
            .await
            .unwrap();
    assert!(
        peer.enter_window("host", "v1", "original")
            .await
            .unwrap()
            .is_none()
    );
    let mut refusal = connectrpc::ConnectError::unavailable("fixture");
    refusal
        .trailers_mut()
        .append("retry-after", "60".parse().unwrap());
    peer.failed(&refusal);
    // An admitted sibling takes ten seconds to finish draining.
    now.store(NOW + 10_000, Ordering::Release);
    let outcome = RunOutcome {
        state: "failed",
        error: Some(connectrpc::ErrorCode::Unavailable),
        diagnostic_label: Some("plugin.rpc/unavailable".into()),
        retry_after_ms: 60_000,
        files: Default::default(),
        ..completed()
    };
    store
        .finish_subscription(Some(&source), &history, outcome, NOW + 10_000)
        .await
        .unwrap();
    let until = NOW + 70_000;
    assert_eq!(
        records::provider_hold_until(&store.connection, "space", "fixture", &account)
            .await
            .unwrap(),
        Some(until)
    );
    now.store(until - 1, Ordering::Release);
    assert!(peer.admit().is_err());
    now.store(until, Ordering::Release);
    peer.admit().unwrap();
    peer.drain().await.unwrap();
    drop(peer);
    drop(store);
    db.close().await.unwrap();
}

async fn shared_provider_floor(url: &str) {
    let db = Store::open(url).await.unwrap();
    let store = ManagementStore::open(&db).await.unwrap();
    let account = id();
    let source = checked_head(&store, &account).await;
    let checked = checked_head(&store, &account).await;
    let peer = subscription(&store, &account).await;
    let blocked = subscription(&store, &account).await;
    let other = subscription(&store, &id()).await;
    let history = admit(&store, &source, Admission::History).await.unwrap();
    let ordinary = admit(&store, &peer, Admission::Scheduled).await.unwrap();
    // Two requests already admitted before either response arrived. The later
    // settlement must keep the first, longer deadline for the whole account.
    let failure = |after| RunOutcome {
        state: "failed",
        error: Some(connectrpc::ErrorCode::ResourceExhausted),
        diagnostic_label: Some("plugin.rpc/resource_exhausted".into()),
        retry_after_ms: after,
        files: Default::default(),
        ..completed()
    };
    let deadline = NOW + 1 + 600_000;
    store
        .finish_subscription(Some(&source), &history, failure(600_000), NOW + 1)
        .await
        .unwrap();
    store
        .finish_subscription(Some(&peer), &ordinary, failure(2_000), NOW + 2)
        .await
        .unwrap();
    drop(store);
    db.close().await.unwrap();

    let db = Store::open(url).await.unwrap();
    let store = ManagementStore::open(&db).await.unwrap();
    let caps = serde_json::from_value(serde_json::json!({
        "kind":checked.subscription.kind,"continuous_history":true
    }))
    .unwrap();
    let at = |now, mode| {
        store.admit_with_scan("space", &blocked, "v2", None, Some(&caps), now, mode, None)
    };
    for mode in [
        Admission::Manual,
        Admission::AutoCancelPull,
        Admission::Scheduled,
    ] {
        assert!(at(deadline - 1, mode).await.unwrap().is_none());
    }
    let saved = state_in(&store.connection, &key(&blocked)).await.unwrap();
    assert_eq!(saved.next_check_at_ms, Some(deadline));
    assert!(saved.active_command_id.is_none());
    let history_before = state_in(&store.connection, &key(&checked)).await.unwrap();
    assert!(
        store
            .admit_with_scan(
                "space",
                &checked,
                "v2",
                None,
                Some(&caps),
                NOW + 3,
                Admission::History,
                None
            )
            .await
            .unwrap()
            .is_none()
    );
    let history_after = state_in(&store.connection, &key(&checked)).await.unwrap();
    assert_eq!(
        history_after.next_check_at_ms,
        history_before.next_check_at_ms
    );
    assert!(history_after.backfill_windows == history_before.backfill_windows);
    let independent = store
        .admit_with_scan(
            "space",
            &other,
            "v2",
            None,
            Some(&caps),
            NOW + 3,
            Admission::Scheduled,
            None,
        )
        .await
        .unwrap()
        .unwrap();
    store
        .finish_subscription(Some(&other), &independent, completed(), NOW + 4)
        .await
        .unwrap();
    let allowed = at(deadline, Admission::Scheduled).await.unwrap().unwrap();
    assert_eq!(allowed.subscription_item_id, blocked.item_id);
    drop(store);
    db.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_shared_provider_floor_survives_reopen_and_replacement() {
    let dir = tempfile::tempdir().unwrap();
    shared_provider_floor(&format!("sqlite:{}", dir.path().join("floor.db").display())).await;
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires explicitly provisioned isolated TROVE_TEST_DATABASE_URL"]
async fn postgres_shared_provider_floor_survives_reopen_and_replacement() {
    let url = std::env::var("TROVE_TEST_DATABASE_URL").unwrap();
    assert!(url.starts_with("postgres:") || url.starts_with("postgresql:"));
    Store::migrate(&url).await.unwrap();
    shared_provider_floor(&url).await;
}
