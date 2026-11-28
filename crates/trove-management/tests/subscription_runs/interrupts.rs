use super::*;
use weft_ingest::jobs::JobState;

async fn seeded(h: &Harness, namespace: &str) -> (SubscriptionKey, SubscriptionConfig) {
    let mut draft = draft(&h.platform.identity().await.unwrap());
    draft.external_id.namespace = namespace.into();
    let entry = h
        .management
        .ensure_subscription(EnsureSubscriptionRequest {
            command_id: id(),
            workspace_id: SPACE.into(),
            draft_json: serde_json::to_vec(&draft).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap();
    let key = entry.key.into_option().unwrap();
    h.management
        .seed_subscription_runtime(SeedSubscriptionRuntimeRequest {
            key: Some(key.clone()).into(),
            checkpoint: b"head-1".to_vec(),
            skip_keys: vec!["skipped".into()],
            ..Default::default()
        })
        .await
        .unwrap();
    h.management.start_scheduler(SPACE);
    (key, draft.config)
}

async fn preview_reassignment(h: &Harness) {
    // Keep the scheduler authoritative while the queued preview awaits its provider.
    h.management
        .remove_plugin("management-fixture")
        .await
        .unwrap();
    let (key, mut config) = seeded(h, "preview").await;
    let client = rpc::connect(&h.socket).await.unwrap();
    let set_config = async |config: &SubscriptionConfig| {
        client
            .update_subscription(update(&key, config))
            .await
            .map(|entry| entry.into_owned())
    };
    for dry_run in [false, true] {
        client
            .put_subscription_backfill(PutSubscriptionBackfillRequest {
                key: Some(key.clone()).into(),
                window_id: id(),
                after: b"lo".to_vec(),
                through: b"hi".to_vec(),
                dry_run,
                ..Default::default()
            })
            .await
            .unwrap();
    }
    config.enabled = true;
    set_config(&config).await.unwrap();
    config.interval_secs += 1;
    set_config(&config).await.unwrap();
    config.enabled = false;
    let paused = set_config(&config).await.unwrap();
    assert!(paused.runtime.active_command_id.is_none());
    assert!(
        paused
            .runtime
            .backfills
            .iter()
            .all(|w| !w.previewed && !w.completed)
    );
    config.execution_node_id = "peer-mac".into();
    assert_eq!(
        set_config(&config).await.err().map(|error| error.code),
        Some(connectrpc::ErrorCode::Aborted)
    );
    assert_eq!(
        client
            .get_subscription(key.clone())
            .await
            .unwrap()
            .into_owned(),
        paused
    );

    client
        .register_plugin(PluginRegistration {
            plugin_id: "management-fixture".into(),
            artifact: "v1".into(),
            executable: registration_fixture_entry(h, "fixture_plugin")
                .to_str()
                .unwrap()
                .into(),
            ..Default::default()
        })
        .await
        .unwrap();
    until(async || {
        let entry = client
            .get_subscription(key.clone())
            .await
            .unwrap()
            .into_owned();
        entry.runtime.backfills[1].previewed.then_some(())
    })
    .await;
    let moved = set_config(&config).await.unwrap();
    assert_eq!(
        serde_json::from_slice::<SubscriptionDraft>(&moved.draft_json)
            .unwrap()
            .config,
        config
    );
    assert!(moved.runtime.active_command_id.is_none());
    assert_eq!(moved.runtime.checkpoint, b"head-1");
    assert!(moved.runtime.backfills.iter().all(|w| !w.completed));
}

async fn interrupt_after_publication(h: &Harness, state: &str) {
    let (key, mut config) = seeded(h, state).await;
    let client = rpc::connect(&h.socket).await.unwrap();
    config.filters.include_attachments = Some(true);
    config.enabled = true;
    client
        .update_subscription(update(&key, &config))
        .await
        .unwrap();

    // One real Read stays open while the attachment reaches its Item and CAS.
    let (mut read, _) = tokio::time::timeout(Duration::from_secs(10), h.events.accept())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(read.read_u8().await.unwrap(), b's');
    let command = client
        .get_subscription(key.clone())
        .await
        .unwrap()
        .into_owned()
        .runtime
        .into_option()
        .unwrap()
        .active_command_id
        .unwrap();
    let job = weft_ingest::JobKey {
        namespace: "trove".into(),
        command_id: command.clone(),
    };
    let running = until(async || {
        let JobRecord::Full(snapshot) = h.ingest.jobs().query(&job).await.unwrap() else {
            panic!("read in progress")
        };
        assert_eq!(snapshot.state, JobState::Running);
        (snapshot.published_files == 1).then_some(snapshot)
    })
    .await;
    assert_eq!((running.targets, running.confirmed_skips), (3, 1));
    assert_eq!(
        running.candidate_checkpoint.as_deref(),
        Some(b"head-2".as_slice())
    );
    let control = JobKey {
        command_id: command.clone(),
        ..Default::default()
    };
    let (receipt, error) = match state {
        "paused" => (client.pause_job(control).await.unwrap().into_owned(), None),
        "cancelled" => (
            client.cancel_job(control).await.unwrap().into_owned(),
            Some(TaskErrorCode::Canceled),
        ),
        _ => unreachable!(),
    };
    assert_eq!(receipt.state, state);
    drop(read);
    let run = until(async || {
        client
            .list_subscription_runs(SubscriptionHistoryRequest {
                key: Some(key.clone()).into(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_owned()
            .runs
            .into_iter()
            .find(|r| r.command_id == command && r.finished_at_ms.is_some())
    })
    .await;
    assert_eq!(run.state, state);
    assert_eq!(run.failed, u64::from(error.is_some()));
    assert_eq!(run.error.and_then(|code| code.as_known()), error);
    assert!(run.window_id.is_none());
    assert_eq!(run.previous_checkpoint, b"head-1");
    assert_eq!(run.committed_checkpoint, b"head-1");
    let runtime = client
        .get_subscription(key)
        .await
        .unwrap()
        .into_owned()
        .runtime
        .into_option()
        .unwrap();
    assert_eq!(runtime.checkpoint, b"head-1");
    assert!(runtime.active_command_id.is_none());
    let JobRecord::Full(snapshot) = h.ingest.jobs().query(&job).await.unwrap() else {
        panic!("interrupted job must retain its snapshot")
    };
    let object = h
        .ingest
        .jobs()
        .targets(&job, "", 3)
        .await
        .unwrap()
        .into_iter()
        .find(|t| t.source.id == "subscription-attachment")
        .unwrap()
        .publication
        .unwrap()
        .object;
    let file = h
        .route_owner
        .item_get_file_meta(weft_core::items::GetItem {
            space: snapshot.request.space.clone(),
            item_id: object.item_id,
        })
        .await
        .unwrap();
    assert_eq!(object.file.as_ref(), Some(&file));
    assert_eq!(
        tokio::fs::read(h.files.ready_path(&file.hash).await.unwrap())
            .await
            .unwrap(),
        CONTENT
    );
    assert_eq!(
        (
            snapshot.targets,
            snapshot.confirmed_skips,
            snapshot.published_files
        ),
        (3, 1, 1)
    );
    assert_eq!(
        (run.discovered, run.skipped, run.published),
        (
            snapshot.targets - 1 + snapshot.confirmed_skips,
            snapshot.confirmed_skips,
            snapshot.published_files
        )
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn queued_preview_prevents_reassignment_until_previewed() {
    let h = Harness::open().await;
    preview_reassignment(&h).await;
    assert!(h.finish().await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn pause_history_retains_partial_publication() {
    let h = Harness::open().await;
    interrupt_after_publication(&h, "paused").await;
    assert!(h.finish().await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn cancel_history_retains_partial_publication() {
    let h = Harness::open().await;
    interrupt_after_publication(&h, "cancelled").await;
    assert!(h.finish().await.is_none());
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
#[ignore = "requires a fresh isolated PostgreSQL database"]
async fn pg_preview_reassignment_and_interrupt_history() {
    let url = std::env::var("TROVE_TEST_DATABASE_URL").unwrap();
    weft_core::service::Owner::migrate(&url).await.unwrap();
    let h = Harness::database(Some(url)).await;
    interrupt_after_publication(&h, "paused").await;
    interrupt_after_publication(&h, "cancelled").await;
    preview_reassignment(&h).await;
    assert!(h.finish().await.is_none());
}
