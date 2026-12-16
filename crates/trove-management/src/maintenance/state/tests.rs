use super::*;
use std::sync::Arc;
use tokio::sync::Notify;
use tokio::time::timeout;
use weft_storage::Store;

#[tokio::test]
async fn idle_polls_do_not_wait_for_the_sqlite_writer() {
    let root = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", root.path().join("management.db").display());
    let platform = Store::open(&url).await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    let pool = platform.connection().get_sqlite_connection_pool();
    assert_eq!(pool.options().get_max_connections(), 1);
    let writer = store.begin().await.unwrap();
    assert!(pool.try_acquire().is_none());
    let limit = Duration::from_secs(2);
    let (plans, runs, pulls) = tokio::join!(
        timeout(limit, store.admit_due_maintenance(0)),
        timeout(limit, store.maintenance_candidates("")),
        timeout(limit, store.claim_inventory_pull(0)),
    );
    writer.rollback().await.unwrap();
    assert!(
        plans.is_ok() && runs.is_ok() && pulls.is_ok(),
        "waiting for the writer: plans={}, runs={}, pulls={}",
        plans.is_err(),
        runs.is_err(),
        pulls.is_err()
    );
    plans.unwrap().unwrap();
    assert!(runs.unwrap().unwrap().is_empty());
    assert!(pulls.unwrap().unwrap().is_none());
    platform.close().await.unwrap();
}

#[tokio::test]
async fn maintenance_rechecks_a_rescheduled_plan_and_cancellation_after_selection() {
    let root = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", root.path().join("management.db").display());
    let platform = Store::open(&url).await.unwrap();
    let mut store = ManagementStore::open(&platform).await.unwrap();
    let id = Uuid::now_v7();
    let plan = Plan {
        id,
        workspace_id: "library".into(),
        node_id: store.node_id.clone(),
        enabled: true,
        window: DailyWindow {
            start_minute: 0,
            duration_minutes: 1440,
        },
        interval_secs: 1,
        idle_secs: 1,
        minimum_free_bytes: 0,
        steps: vec![Step {
            id: "inspect".into(),
            depends_on: vec![],
            action: Operation::InspectCas,
        }],
    };
    store.save_maintenance(plan, 0, 0).await.unwrap();

    let writer = store.begin().await.unwrap();
    ManagementStore::lock(&writer).await.unwrap();
    plan::ActiveModel {
        id: Set(id.to_string()),
        next_slot: Set(1_000),
        ..Default::default()
    }
    .update(&writer)
    .await
    .unwrap();
    // Commit only after the candidate SELECT has seen the old due time.
    let selected = Arc::new(Notify::new());
    let signal = selected.clone();
    store
        .poll_connection
        .set_metric_callback(move |_| signal.notify_one());
    let (admission, ()) = timeout(Duration::from_secs(2), async {
        tokio::join!(store.admit_due_maintenance(0), async {
            selected.notified().await;
            writer.commit().await.unwrap();
        })
    })
    .await
    .expect("candidate selection must precede the primary lock");
    admission.unwrap();
    assert!(store.maintenance_candidates("").await.unwrap().is_empty());

    store.admit_due_maintenance(1_000).await.unwrap();
    let mut candidates = store.maintenance_candidates("").await.unwrap();
    assert_eq!(candidates.len(), 1);
    let active = candidates.pop().unwrap();
    let run = active.progress.clone();
    assert_eq!((run.plan_id, run.slot), (id, 1_000));
    store.set_maintenance_cancel(run.id, None).await.unwrap();
    assert_eq!(
        store
            .advance_maintenance(active, run, vec![], 1_001)
            .await
            .unwrap(),
        RunState::Cancelled
    );
    assert!(store.maintenance_candidates("").await.unwrap().is_empty());
    platform.close().await.unwrap();
}
