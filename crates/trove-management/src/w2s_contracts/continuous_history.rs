use super::*;
use crate::store::subscriptions::{Admission, history_priority, runtime_wire};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn continuous_history_keeps_head_due_time_and_cursor_across_restart() {
    let mut host = TestHost::open_with_time(
        tempfile::tempdir_in("/tmp").unwrap(),
        Some(utc_ms("2026-12-01T00:00:00Z")),
    )
    .await;
    let mut meta = capable_metadata();
    meta.subscriptions.as_mut().unwrap().targets[0].continuous_history = true;
    host.attach_stub(CAPABLE_PROVIDER, "v1", Some(&meta)).await;
    let mut draft = base_draft(
        &host.management.store.node_id,
        CAPABLE_PROVIDER,
        "creator/history",
        None,
    );
    let cutoff = "2026-01-01T00:00:00Z";
    draft.config.initial_window = Some(SubscriptionInitialWindow::Since(
        "2026-01-01 08:00:00+08:00".into(),
    ));
    let caps = meta.subscription_capabilities(draft.kind, &draft.external_id.value);
    let entry = host
        .management
        .ensure_subscription(EnsureSubscriptionRequest {
            workspace_id: SPACE.into(),
            command_id: id(),
            draft_json: serde_json::to_vec(&draft).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap();
    let key = entry.key.into_option().unwrap();
    let item = Library::local(host.owner.clone(), SPACE)
        .catalog()
        .subscription(key.item_id.clone())
        .await
        .unwrap();
    let store = &host.management.store;
    let now = utc_ms("2027-01-01T00:00:00Z");
    assert!(
        store
            .admit_with_scan(
                SPACE,
                &item,
                "v1",
                None,
                caps,
                now,
                Admission::History,
                None
            )
            .await
            .unwrap()
            .is_none()
    );
    let initial = store
        .admit_subscription(SPACE, &item, "v1", None, caps, now)
        .await
        .unwrap()
        .unwrap();
    store
        .finish_subscription(
            Some(&item),
            &initial,
            empty_outcome("completed", None, Some(b"head".to_vec())),
            now + 1,
        )
        .await
        .unwrap();
    let due = now + 1 + 3_600_000;
    assert!(
        store
            .admit_with_scan(
                SPACE,
                &item,
                "v1",
                None,
                None,
                now + 2,
                Admission::History,
                None
            )
            .await
            .unwrap()
            .is_none()
    );
    let first = store
        .admit_with_scan(
            SPACE,
            &item,
            "v1",
            None,
            caps,
            now + 2,
            Admission::History,
            None,
        )
        .await
        .unwrap()
        .unwrap();
    assert!(first.window_id.is_some());
    let state = store
        .observe_subscription(SPACE, &item, now + 2)
        .await
        .unwrap();
    let progress = runtime_wire(&state).unwrap();
    assert_eq!(progress.backfills.len(), 1);
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&progress.backfills[0].through).unwrap(),
        serde_json::json!({"cursor":null,"since":cutoff})
    );
    let mut batch = empty_outcome(
        "completed",
        None,
        Some(br#"{"cursor":"previous","scanned":24}"#.to_vec()),
    );
    batch.files.all_expected_published_and_projected = true;
    batch.skipped = 24;
    batch.discovered = 24;
    store
        .finish_subscription(Some(&item), &first, batch, now + 3)
        .await
        .unwrap();
    let root = host.close().await;
    let host = TestHost::open_in(root).await;
    let store = &host.management.store;
    let state = store
        .observe_subscription(SPACE, &item, now + 4)
        .await
        .unwrap();
    assert_eq!(state.checkpoint_bytes, b"head");
    assert_eq!(state.next_check_at_ms, Some(due));
    assert_eq!(
        history_priority(&state.backfill_windows, now + 4).unwrap(),
        Some(now + 3)
    );
    let progress = runtime_wire(&state).unwrap();
    let window = &progress.backfills[0];
    assert_eq!(window.history.scanned, 24);
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&window.through).unwrap(),
        serde_json::json!({"cursor":"previous","since":cutoff})
    );
    assert!(
        store
            .admit_with_scan(
                SPACE,
                &item,
                "v1",
                None,
                caps,
                due,
                Admission::History,
                None
            )
            .await
            .unwrap()
            .is_none()
    );
    let fresh = store
        .admit_subscription(SPACE, &item, "v1", None, caps, due)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(fresh.window_id, None);
    store
        .finish_subscription(
            Some(&item),
            &fresh,
            empty_outcome("completed", None, Some(b"new".to_vec())),
            due + 1,
        )
        .await
        .unwrap();
    let second = store
        .admit_with_scan(
            SPACE,
            &item,
            "v1",
            None,
            caps,
            due + 2,
            Admission::History,
            None,
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(second.window_id, first.window_id);
    let mut end = empty_outcome(
        "completed",
        None,
        Some(br#"{"cursor":null,"scanned":0}"#.to_vec()),
    );
    end.files.all_expected_published_and_projected = true;
    store
        .finish_subscription(Some(&item), &second, end, due + 3)
        .await
        .unwrap();
    let state = store
        .observe_subscription(SPACE, &item, due + 4)
        .await
        .unwrap();
    assert_eq!(state.checkpoint_bytes, b"new");
    assert_eq!(state.next_check_at_ms, Some(due + 1 + 3_600_000));
    assert_eq!(
        history_priority(&state.backfill_windows, due + 4).unwrap(),
        None
    );
    let window = runtime_wire(&state).unwrap().backfills.pop().unwrap();
    assert!(window.completed);
    assert_eq!(window.history.batches, 2);
    host.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn recovered_pending_history_yields_to_due_account_and_preserves_cursor() {
    let now = utc_ms("2026-12-01T00:00:00Z");
    let mut host = TestHost::open_with_time(tempfile::tempdir_in("/tmp").unwrap(), Some(now)).await;
    let mut meta = capable_metadata();
    meta.subscriptions.as_mut().unwrap().targets[0].continuous_history = true;
    host.attach_stub(CAPABLE_PROVIDER, "v1", Some(&meta)).await;
    let store = &host.management.store;
    let account = create_account(store, CAPABLE_PROVIDER, "history")
        .await
        .account
        .id
        .to_string();
    let create = |target| {
        let draft = base_draft(
            &store.node_id,
            CAPABLE_PROVIDER,
            target,
            Some(account.clone()),
        );
        let management = &host.management;
        let library = Library::local(host.owner.clone(), SPACE);
        async move {
            let entry = management
                .ensure_subscription(EnsureSubscriptionRequest {
                    workspace_id: SPACE.into(),
                    command_id: id(),
                    draft_json: serde_json::to_vec(&draft).unwrap(),
                    ..Default::default()
                })
                .await
                .unwrap();
            library
                .catalog()
                .subscription(entry.key.into_option().unwrap().item_id)
                .await
                .unwrap()
        }
    };
    let item = create("creator/background").await;
    let caps = meta
        .subscription_capabilities(item.subscription.kind, &item.subscription.external_id.value);
    let head = store
        .admit_subscription(SPACE, &item, "v1", None, caps, now)
        .await
        .unwrap()
        .unwrap();
    store
        .finish_subscription(
            Some(&item),
            &head,
            empty_outcome("completed", None, Some(b"head".to_vec())),
            now,
        )
        .await
        .unwrap();
    let page = store
        .admit_with_scan(
            SPACE,
            &item,
            "v1",
            None,
            caps,
            now,
            Admission::History,
            None,
        )
        .await
        .unwrap()
        .unwrap();
    let before = store.observe_subscription(SPACE, &item, now).await.unwrap();
    assert_eq!(before.active_command_id.as_ref(), Some(&page.command_id));
    let due = create("creator/foreground").await;
    assert!(
        store
            .has_active_account_run(&store.node_id, &account, &due.item_id)
            .await
            .unwrap()
    );
    let root = host.close().await;
    let mut host = TestHost::open_with_time(root, Some(now + 1)).await;
    host.attach_stub(CAPABLE_PROVIDER, "v1", Some(&meta)).await;
    let store = &host.management.store;
    host.management
        .check_subscription_for_test(SPACE, &item.item_id)
        .await
        .unwrap();
    let after = store
        .observe_subscription(SPACE, &item, now + 1)
        .await
        .unwrap();
    assert_eq!(after.active_command_id, None);
    assert_eq!(after.checkpoint_bytes, b"head");
    assert_eq!(after.next_check_at_ms, before.next_check_at_ms);
    assert_eq!(
        runtime_wire(&before).unwrap().backfills[0].through,
        runtime_wire(&after).unwrap().backfills[0].through
    );
    let job = host
        ._ingest
        .jobs()
        .query(&crate::store::job_key(&page.command_id).unwrap())
        .await
        .unwrap();
    assert_eq!(job.state(), weft_ingest::jobs::JobState::Cancelled);
    assert!(
        !store
            .has_active_account_run(&store.node_id, &account, &due.item_id)
            .await
            .unwrap()
    );
    assert!(
        store
            .admit_subscription(SPACE, &due, "v1", None, caps, now + 1)
            .await
            .unwrap()
            .is_some()
    );
    host.close().await;
}
