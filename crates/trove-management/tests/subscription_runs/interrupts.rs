use super::*;
use weft_ingest::jobs::JobState;

async fn seeded(
    h: &Harness,
    namespace: &str,
    include_attachments: bool,
) -> (SubscriptionKey, u64, SubscriptionConfig) {
    let mut draft = draft(&h.platform.identity().await.unwrap());
    draft.external_id.namespace = namespace.into();
    if include_attachments {
        draft.config.filters.include_attachments = Some(true);
    }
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
    let rev = entry.revision;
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
    (key, rev, draft.config)
}

async fn preview_reassignment(h: &Harness) {
    // Keep the scheduler authoritative while the queued preview awaits its provider.
    h.management
        .remove_plugin("management-fixture")
        .await
        .unwrap();
    let (key, mut rev, mut config) = seeded(h, "preview", false).await;
    let client = rpc::connect(&h.socket).await.unwrap();
    let set_config = async |rev: &mut u64, config: &SubscriptionConfig| {
        let entry = client
            .update_subscription(update(&key, *rev, config))
            .await
            .map(|entry| entry.into_owned())?;
        *rev = entry.revision;
        Ok::<_, connectrpc::ConnectError>(entry)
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
    set_config(&mut rev, &config).await.unwrap();
    config.interval_secs += 1;
    set_config(&mut rev, &config).await.unwrap();
    config.enabled = false;
    let paused = set_config(&mut rev, &config).await.unwrap();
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
        set_config(&mut rev, &config)
            .await
            .err()
            .map(|error| error.code),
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
    let moved = set_config(&mut rev, &config).await.unwrap();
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

async fn partial_publication(
    h: &Harness,
    namespace: &str,
) -> (SubscriptionKey, tokio::net::UnixStream, weft_ingest::JobKey) {
    let (key, rev, mut config) = seeded(h, namespace, true).await;
    let client = rpc::connect(&h.socket).await.unwrap();
    config.enabled = true;
    client
        .update_subscription(update(&key, rev, &config))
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
    let summary = client
        .list_subscriptions(ListSubscriptionsRequest {
            workspace_id: SPACE.into(),
            include_summary: true,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned()
        .entries
        .into_iter()
        .find(|entry| entry.key.item_id == key.item_id)
        .unwrap()
        .last_run
        .into_option()
        .unwrap();
    assert_eq!(summary.command_id, command);
    assert_eq!(summary.preview_candidates, None);
    assert_eq!(summary.skipped, running.confirmed_skips);
    assert_eq!(summary.published, running.published_files);
    assert_eq!(
        summary.skip_counts,
        [DiscoverySkip {
            unit: Some(SkipUnit::Unknown.into()),
            reason: Some(SkipReason::Unknown.into()),
            count: 1,
            ..Default::default()
        }]
    );
    assert_eq!(
        running.candidate_checkpoint.as_deref(),
        Some(b"head-2".as_slice())
    );
    (key, read, job)
}

async fn interrupt_after_publication(h: &Harness, state: &str) {
    let (key, read, job) = partial_publication(h, state).await;
    until(async || {
        let targets = h.ingest.jobs().targets(&job, "", 3).await.unwrap();
        targets
            .iter()
            .any(|t| t.source.id == "subscription-attachment" && t.projected)
            .then_some(())
    })
    .await;
    let client = rpc::connect(&h.socket).await.unwrap();
    let command = &job.command_id;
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
            .find(|r| &r.command_id == command && r.finished_at_ms.is_some())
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
    let target = h
        .ingest
        .jobs()
        .targets(&job, "", 3)
        .await
        .unwrap()
        .into_iter()
        .find(|t| t.source.id == "subscription-attachment")
        .unwrap();
    assert!(target.projected);
    let object = target.publication.unwrap().object;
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
async fn cold_start_dispatches_a_disabled_preview_restored_after_deletion() {
    use trove_core::library::{ItemMutation, ItemRef, Library};

    let disk = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", disk.path().join("db").display());
    let h = Harness::database(Some(url.clone())).await;
    let client = rpc::connect(&h.socket).await.unwrap();
    let key = gated_subscription(&h, &client, "restored-preview", None, false).await;
    drop(client);
    let window_id = id();
    let queued = h
        .management
        .put_subscription_backfill(PutSubscriptionBackfillRequest {
            key: Some(key.clone()).into(),
            window_id: window_id.clone(),
            after: b"lo".to_vec(),
            through: b"hi".to_vec(),
            dry_run: true,
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(queued.runtime.next_check_at_ms.is_some());
    assert!(!queued.runtime.backfills[0].previewed);

    // Delete before the first scheduler can admit the preview. The SQL-only digest
    // observes cleanup without consulting or reconciling the Catalog.
    let item = ItemRef::Id(key.item_id.clone());
    Library::local(h.route_owner.clone(), SPACE)
        .apply(
            id(),
            None,
            vec![ItemMutation::Delete { item: item.clone() }],
        )
        .await
        .unwrap();
    h.management.start_scheduler(SPACE);
    let cleared = until(async || {
        h.management
            .store
            .subscription_digests("", 1)
            .await
            .unwrap()
            .0
            .into_iter()
            .find(|row| row.subscription_id == key.item_id && row.next_run_at_ms.is_none())
    })
    .await;
    assert_eq!(cleared.backfill_pending, 1);
    assert!(cleared.last_run_at_ms.is_none());
    assert!(h.finish().await.is_none());

    let h = Harness::database(Some(url)).await;
    Library::local(h.route_owner.clone(), SPACE)
        .apply(id(), None, vec![ItemMutation::Restore { item }])
        .await
        .unwrap();
    // No Management reads or wakeups between cold start and the actual provider request.
    h.management.start_scheduler(SPACE);
    let (tag, mut preview) = accept_tagged_gate(&h).await;
    assert_eq!(tag, "restored-preview");
    preview.write_u8(b'r').await.unwrap();
    let runs = until(async || {
        let history = h
            .management
            .list_subscription_runs(SubscriptionHistoryRequest {
                key: Some(key.clone()).into(),
                ..Default::default()
            })
            .await
            .unwrap();
        history.runs.first()?.finished_at_ms.map(|_| history.runs)
    })
    .await;
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0].window_id.as_ref(), Some(&window_id));
    assert_eq!(runs[0].state, "previewed");
    assert!(runs[0].committed_checkpoint.is_empty());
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

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn projection_retry_after_restart_preserves_the_failed_read() {
    use sea_orm::ConnectionTrait;

    let disk = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", disk.path().join("db").display());
    let h = Harness::database(Some(url.clone())).await;
    h.platform
        .connection()
        .execute_unprepared(
            "CREATE TRIGGER hold_projection_ack BEFORE UPDATE OF projected ON weft_ingest_target
         WHEN NEW.projected BEGIN SELECT RAISE(ABORT, 'fixture projection unavailable'); END",
        )
        .await
        .unwrap();
    let (key, mut read, job) = partial_publication(&h, "retry-projection").await;
    // Exhaust the single file retry while the publication ACK fails in storage.
    read.write_u8(b'!').await.unwrap();
    let (mut retry, _) = tokio::time::timeout(Duration::from_secs(10), h.events.accept())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(retry.read_u8().await.unwrap(), b's');
    retry.write_u8(b'!').await.unwrap();
    let history = || SubscriptionHistoryRequest {
        key: Some(key.clone()).into(),
        ..Default::default()
    };
    let pending = until(async || {
        h.management
            .list_subscription_runs(history())
            .await
            .unwrap()
            .runs
            .into_iter()
            .find(|r| r.command_id == job.command_id && r.state == "projecting")
    })
    .await;
    assert_eq!(
        pending.error.and_then(|v| v.as_known()),
        Some(TaskErrorCode::Unavailable)
    );
    assert!(pending.finished_at_ms.is_none());
    assert!(h.finish().await.is_some());

    let h = Harness::database(Some(url)).await;
    h.platform
        .connection()
        .execute_unprepared("DROP TRIGGER hold_projection_ack")
        .await
        .unwrap();
    h.management.start_scheduler(SPACE);
    let done = until(async || {
        h.management
            .list_subscription_runs(history())
            .await
            .unwrap()
            .runs
            .into_iter()
            .find(|r| r.command_id == job.command_id && r.finished_at_ms.is_some())
    })
    .await;
    assert_eq!(done.state, "failed");
    assert_eq!(
        done.error.and_then(|v| v.as_known()),
        Some(TaskErrorCode::Unavailable)
    );
    assert_eq!((done.published, done.failed), (1, 1));
    assert_eq!(done.committed_checkpoint, b"head-1");
    assert!(
        h.ingest
            .jobs()
            .pending_projections(&job, "", 3)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(h.finish().await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn pause_and_resume_subscription_run_by_original_command_id_preserves_progress_and_completes()
{
    let h = Harness::open().await;
    let (key, read, job) = partial_publication(&h, "resume-sub").await;
    until(async || {
        let targets = h.ingest.jobs().targets(&job, "", 3).await.unwrap();
        targets
            .iter()
            .any(|t| t.source.id == "subscription-attachment" && t.projected)
            .then_some(())
    })
    .await;
    let client = rpc::connect(&h.socket).await.unwrap();
    let command = job.command_id.clone();

    let paused = client
        .pause_job(JobKey {
            command_id: command.clone(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(paused.command_id, command);
    assert_eq!(paused.state, "paused");
    assert!(paused.paused_by_user);
    assert_eq!(paused.published_files, 1);
    let paused_bytes = paused.bytes_done_total;
    assert!(paused_bytes > 0);
    drop(read);

    // Wait for subscription run settlement to commit `paused`.
    let settled_paused = until(async || {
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
    assert_eq!(settled_paused.state, "paused");
    assert_eq!(settled_paused.published, 1);

    // Resume by the EXACT original `run_command_id`.
    let resumed = client
        .resume_job(JobKey {
            command_id: command.clone(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(resumed.command_id, command);
    assert!(
        matches!(resumed.state.as_str(), "pending" | "running"),
        "resumed durable receipt must transition out of paused, got {}",
        resumed.state
    );
    assert!(!resumed.paused_by_user);
    assert_eq!(resumed.published_files, 1);
    assert_eq!(resumed.bytes_done_total, paused_bytes);

    // Idempotent second ResumeJob call on the same active/queued run succeeds cleanly.
    let replay = client
        .resume_job(JobKey {
            command_id: command.clone(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(replay.command_id, command);
    assert!(!replay.paused_by_user);

    // Wrong workspace filter rejects cleanly with NotFound.
    let wrong_ws = client
        .resume_job(JobKey {
            command_id: command.clone(),
            workspace_id: Some("other-workspace".into()),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(wrong_ws.code, connectrpc::ErrorCode::NotFound);

    // Release the resumed second-target read so the original run completes cleanly.
    let (mut resumed_read, _) = tokio::time::timeout(Duration::from_secs(10), h.events.accept())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(resumed_read.read_u8().await.unwrap(), b's');
    resumed_read.write_u8(b'r').await.unwrap();
    drop(resumed_read);

    let completed = until(async || {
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
            .find(|r| r.command_id == command && r.state == "completed" && r.finished_at_ms.is_some())
    })
    .await;
    assert_eq!(completed.published, 2);
    assert_eq!(completed.failed, 0);
    assert_eq!(completed.committed_checkpoint, b"head-2");

    // Verify no second run was minted — the original run_command_id completed.
    let all_runs = client
        .list_subscription_runs(SubscriptionHistoryRequest {
            key: Some(key.clone()).into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned()
        .runs;
    assert_eq!(all_runs.len(), 1);
    assert_eq!(all_runs[0].command_id, command);

    // Terminal completed run rejects ResumeJob with FailedPrecondition.
    let terminal_err = client
        .resume_job(JobKey {
            command_id: command,
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(terminal_err.code, connectrpc::ErrorCode::FailedPrecondition);

    // Unknown run rejects ResumeJob with NotFound.
    let unknown_err = client
        .resume_job(JobKey {
            command_id: id(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(unknown_err.code, connectrpc::ErrorCode::NotFound);

    assert!(h.finish().await.is_none());
}

/// Regression test for paused backfill windows when the ordinary subscription head checkpoint
/// advances while the backfill is paused:
/// Pause backfill -> advance ordinary subscription head (`b"head-1"` -> `b"head-2"`) ->
/// resume the paused backfill by its original `command_id` -> backfill rebases its checkpoint
/// anchor, completes cleanly, sets `window.completed = true`, releases `active_command_id`,
/// and preserves the advanced ordinary head checkpoint (`b"head-2"`).
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn pause_backfill_advance_ordinary_head_then_resume_backfill_settles_cleanly() {
    let h = Harness::open().await;
    let (key, rev, mut config) = seeded(&h, "resume-backfill", true).await;
    let client = rpc::connect(&h.socket).await.unwrap();

    let window_id = id();
    client
        .put_subscription_backfill(PutSubscriptionBackfillRequest {
            key: Some(key.clone()).into(),
            window_id: window_id.clone(),
            after: b"lo".to_vec(),
            through: b"hi".to_vec(),
            dry_run: false,
            ..Default::default()
        })
        .await
        .unwrap();
    config.enabled = true;
    let enabled = client
        .update_subscription(update(&key, rev, &config))
        .await
        .unwrap()
        .into_owned();

    // Wait for the backfill window run to start its gated read.
    let (mut read, _) = tokio::time::timeout(Duration::from_secs(10), h.events.accept())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(read.read_u8().await.unwrap(), b's');
    let backfill_cmd = until(async || {
        let sub = client
            .get_subscription(key.clone())
            .await
            .unwrap()
            .into_owned();
        let active = sub.runtime.active_command_id.clone()?;
        let runs = client
            .list_subscription_runs(SubscriptionHistoryRequest {
                key: Some(key.clone()).into(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_owned()
            .runs;
        runs.into_iter()
            .find(|r| r.command_id == active && r.window_id.as_deref() == Some(window_id.as_str()))
            .map(|r| r.command_id)
    })
    .await;

    // Pause the backfill run and wait for settlement to release `active_command_id`.
    let paused = client
        .pause_job(JobKey {
            command_id: backfill_cmd.clone(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(paused.state, "paused");
    assert!(paused.paused_by_user);
    drop(read);

    let settled_paused = until(async || {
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
            .find(|r| r.command_id == backfill_cmd && r.finished_at_ms.is_some())
    })
    .await;
    assert_eq!(settled_paused.state, "paused");
    assert_eq!(settled_paused.committed_checkpoint, b"head-1");

    // Advance the ordinary subscription head via a real ordinary `RunSubscriptionNow` check
    // (`head-1` -> `head-2`). Disable periodic polling while the ordinary check is in-flight so
    // the scheduler does not auto-launch a brand-new run for `window_id` before we test resuming
    // the paused `backfill_cmd`!
    let ordinary_receipt = client
        .run_subscription_now(RunSubscriptionNowRequest {
            command_id: id(),
            key: Some(key.clone()).into(),
            expected_revision: enabled.revision,
            defer: true,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert!(
        ordinary_receipt.status == "accepted" && !ordinary_receipt.run_command_id.is_empty(),
        "expected accepted ordinary manual run, got {} ({})",
        ordinary_receipt.status,
        ordinary_receipt.reason
    );
    let (mut ord_read, _) = tokio::time::timeout(Duration::from_secs(10), h.events.accept())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(ord_read.read_u8().await.unwrap(), b's');
    config.enabled = false;
    let _disabled = client
        .update_subscription(update(&key, enabled.revision, &config))
        .await
        .unwrap();
    ord_read.write_u8(b'r').await.unwrap();
    drop(ord_read);

    until(async || {
        let sub = client
            .get_subscription(key.clone())
            .await
            .unwrap()
            .into_owned();
        (sub.runtime.checkpoint == b"head-2" && sub.runtime.active_command_id.is_none())
            .then_some(())
    })
    .await;

    // Confirm the backfill window is still incomplete while the ordinary head moved to `head-2`.
    let before_resume = client
        .get_subscription(key.clone())
        .await
        .unwrap()
        .into_owned();
    assert_eq!(before_resume.runtime.checkpoint, b"head-2");
    assert!(
        before_resume
            .runtime
            .backfills
            .iter()
            .any(|w| w.window_id == window_id && !w.completed),
        "backfill window must still be incomplete before resuming paused backfill_cmd"
    );

    // Now resume the paused backfill run by its ORIGINAL `backfill_cmd` AFTER ordinary head
    // advanced from `head-1` -> `head-2`!
    let resumed = client
        .resume_job(JobKey {
            command_id: backfill_cmd.clone(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(resumed.command_id, backfill_cmd);
    assert!(
        matches!(resumed.state.as_str(), "pending" | "running" | "completed"),
        "expected active/pending/completed receipt on resumed backfill, got {}",
        resumed.state
    );
    assert!(!resumed.paused_by_user);

    // Release the resumed backfill read if the remaining file is still un-published (or if already
    // deduped by the intervening ordinary run, it settles cleanly without gating).
    if let Ok(Ok((mut bf_read, _))) =
        tokio::time::timeout(Duration::from_millis(400), h.events.accept()).await
    {
        assert_eq!(bf_read.read_u8().await.unwrap(), b's');
        bf_read.write_u8(b'r').await.unwrap();
        drop(bf_read);
    }

    let completed_bf = until(async || {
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
            .find(|r| {
                r.command_id == backfill_cmd && r.state == "completed" && r.finished_at_ms.is_some()
            })
    })
    .await;
    assert_eq!(
        completed_bf.window_id.as_deref(),
        Some(window_id.as_str())
    );
    assert_eq!(completed_bf.committed_checkpoint, b"head-2");

    // Verify `active_command_id` is released (NOT wedged!), the backfill window is completed,
    // and the ordinary subscription head checkpoint remained `b"head-2"`.
    let final_sub = client
        .get_subscription(key)
        .await
        .unwrap()
        .into_owned();
    assert!(final_sub.runtime.active_command_id.is_none());
    assert_eq!(final_sub.runtime.checkpoint, b"head-2");
    assert!(
        final_sub
            .runtime
            .backfills
            .iter()
            .any(|w| w.window_id == window_id && w.completed),
        "resumed backfill window must mark completed on settlement"
    );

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
