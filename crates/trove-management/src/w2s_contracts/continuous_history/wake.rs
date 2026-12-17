//! Reopen a committed history page with a short cooldown and drive only the store clock.
use super::*;
use crate::store::{
    entities::subscription_runtime as states,
    subscriptions::{pack, state_in},
};
use sea_orm::sea_query::Expr;
use std::sync::atomic::{AtomicI64, Ordering};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn head_only_peer_cannot_spend_the_waiting_history_turn() {
    resume_after_restart(false, 1_300).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn earlier_ordinary_settlement_preserves_the_history_wake() {
    resume_after_restart(true, 3_000).await;
}

async fn resume_after_restart(ordinary_due: bool, delay: i64) {
    let initial = utc_ms("2026-12-15T00:00:00Z");
    let (tx, listings) = std::sync::mpsc::channel();
    let plugin = HistoryPlugin {
        provider: CAPABLE_PROVIDER,
        listings: tx,
        read_barrier: None,
    };
    let mut host =
        TestHost::open_with_time(tempfile::tempdir_in("/tmp").unwrap(), Some(initial)).await;
    host.attach_plugin(plugin.clone()).await;
    let m = &host.management;
    let key = history_subscription(&host, SOURCE, None, &[]).await;
    for history in [false, true] {
        m.check_subscription_mode_for_test(SPACE, &key.item_id, history)
            .await
            .unwrap();
        assert_eq!(listings.try_recv().unwrap().target, SOURCE);
    }
    let row = state_in(&m.store.connection, &key).await.unwrap();
    let start = if ordinary_due {
        row.next_check_at_ms.unwrap()
    } else {
        let peer = head_only_subscription(m, CAPABLE_PROVIDER).await;
        m.check_subscription_for_test(SPACE, &peer.item_id)
            .await
            .unwrap();
        assert_eq!(listings.try_recv().unwrap().target, PEER);
        initial + 60_000
    };
    let wake = start + delay;
    let mut windows = runtime_wire(&row).unwrap().backfills;
    assert_eq!(windows[0].history.batches, 1);
    windows[0].history.as_option_mut().unwrap().next_at_ms = wake;
    states::Entity::update_many()
        .col_expr(
            states::Column::BackfillWindows,
            Expr::val(pack(&windows).unwrap()),
        )
        .filter(states::Column::SubscriptionItemId.eq(&key.item_id))
        .exec(&m.store.connection)
        .await
        .unwrap();

    let clock = Arc::new(AtomicI64::new(start));
    let read = clock.clone();
    let probe = Arc::new(HistoryProbe::default());
    let scratch = ScratchAdmission::with_probe(probe.clone(), ScratchPolicy::default());
    let mut host = TestHost::open_with_clock(
        host.close().await,
        Some(Arc::new(move || read.load(Ordering::SeqCst))),
        Some(scratch),
    )
    .await;
    host.attach_plugin(plugin).await;
    let m = &host.management;
    tokio::time::timeout(Duration::from_secs(15), async {
        let release = ordinary_due.then(|| probe.stall_next());
        let mut scans = m.start_history_scheduler_for_test(SPACE);
        assert_eq!(scans.recv().await.unwrap(), (start, false));
        let mut checkpoint = HEAD;
        if let Some(release) = release {
            // Hold the ordinary job until the first history scan has finished.
            probe.sampled.notified().await;
            clock.store(start + 500, Ordering::SeqCst);
            release.send(()).unwrap();
            let head = wait_for_next_interval(&m.store, &key).await;
            assert_eq!(head.next_check_at_ms, Some(start + 500 + 3_600_000));
            assert_eq!(head.checkpoint_bytes, b"new-head");
            assert_eq!(runtime_wire(&head).unwrap().backfills, windows);
            let request = listings.try_recv().unwrap();
            assert!(
                matches!(&request.incremental.start, Some(Boundary::Checkpoint(v)) if v == HEAD)
            );
            checkpoint = b"new-head";
        }
        assert!(listings.try_recv().is_err());

        clock.store(wake, Ordering::SeqCst);
        m.wake_subscription_scheduler();
        while scans.recv().await.unwrap().0 != wake {}
        loop {
            let row = state_in(&m.store.connection, &key).await.unwrap();
            let window = runtime_wire(&row).unwrap().backfills.remove(0);
            if row.active_command_id.is_none() && window.completed {
                assert_eq!(row.checkpoint_bytes, checkpoint);
                assert_eq!(window.window_id, windows[0].window_id);
                assert_eq!(window.history.batches, 2);
                assert_eq!(window.history.last_finished_at_ms, wake);
                break;
            }
            tokio::task::yield_now().await;
        }
        let request = listings.try_recv().unwrap();
        assert_eq!(request.target, SOURCE);
        assert!(
            matches!(&request.incremental.start, Some(Boundary::Backfill(range))
            if range.through == windows[0].through)
        );
        assert!(listings.try_recv().is_err());
    })
    .await
    .expect("history did not resume at the saved deadline");
    host.close().await;
}
