use super::*;
use weft_plugin_sdk::{
    Progress, ProgressPhase, ProgressStageState, ProgressTotalKind, ProgressUnit,
};

fn input(sequence: u64, attempt: u64, target: &str) -> ProgressSnapshot {
    let mut snapshot = ProgressSnapshot::unobserved(
        weft_ingest::JobKey {
            namespace: "trove".into(),
            command_id: uuid::Uuid::nil().to_string(),
        },
        "node".into(),
    );
    snapshot.attempt = Some(attempt);
    snapshot.target_key = Some(target.into());
    snapshot.sequence = sequence;
    snapshot.stage = Some(Progress {
        phase: ProgressPhase::SourceDownload.into(),
        unit: ProgressUnit::Bytes.into(),
        total_kind: ProgressTotalKind::Unknown.into(),
        stage_state: ProgressStageState::Running.into(),
        completed: 11,
        stage_instance: 1,
        ..Default::default()
    });
    snapshot.received_bytes = 2;
    snapshot.received_total = Some(20);
    snapshot.durable_state = Some(JobState::Running);
    snapshot.outcome = ProgressOutcome::Running;
    snapshot
}

#[test]
fn binding_attempt_sequence_and_target_are_isolated_without_history() {
    let first = input(1, 2, "target-a");
    let state = ProgressState::new(&first.job, "node");
    state.ingest(first);
    for mut wrong in [
        input(2, 1, "old-attempt"),
        input(1, 2, "late-target"),
        input(0, 2, "older"),
    ] {
        state.ingest(wrong.clone());
        wrong.attempt = Some(2);
        wrong.sequence = 100;
        wrong.job.namespace = "other".into();
        state.ingest(wrong.clone());
        wrong.job.namespace = "trove".into();
        wrong.execution_node_id = "other-node".into();
        state.ingest(wrong.clone());
        wrong.execution_node_id = "node".into();
        wrong.job.command_id = uuid::Uuid::now_v7().to_string();
        state.ingest(wrong);
    }
    let value = state.0.borrow().value.clone();
    assert_eq!(value.attempt, Some(2));
    assert_eq!(value.target_key.as_deref(), Some("target-a"));
    assert_eq!(value.stage.completed, 11);
    assert_eq!(value.received_bytes, 2); // Never combined into 13 source bytes.
    assert_eq!(value.stage.total, None);
    let mut next = input(2, 2, "target-b");
    next.stage = None;
    next.received_bytes = 0;
    next.received_total = None;
    state.ingest(next);
    let value = state.0.borrow().value.clone();
    assert_eq!(value.target_key.as_deref(), Some("target-b"));
    assert!(value.stage.is_unset());
    assert!(value.provider.is_unset());
    assert_eq!(value.received_bytes, 0);
    assert_eq!(value.received_total, None);
}

#[tokio::test]
async fn ingest_success_waits_for_original_owned_completion_and_retains_outer_failure() {
    let root = tempfile::tempdir().unwrap();
    let logging = Logging::open(root.path(), "info").unwrap();
    let failures = Arc::new(Mutex::new(super::super::Failures::default()));
    let input = input(1, 1, "target");
    let progress = ProgressState::new(&input.job, "node");
    let (release, route_finished) = tokio::sync::oneshot::channel::<()>();
    let execution = Execution {
        recovered_placement: None,
        done: owned(
            async move {
                route_finished.await.unwrap();
                Err(Error::Route(weft_route::RouteError::Cancelled))
            },
            "progress_outer_completion_contract",
            &logging,
            failures.clone(),
        ),
        cancel: CancellationToken::new(),
        pause: CancellationToken::new(),
        progress: progress.clone(),
    };
    let mut stream = execution.progress();
    let mut succeeded = input;
    succeeded.durable_state = Some(JobState::Completed);
    succeeded.outcome = ProgressOutcome::Succeeded;
    progress.ingest(succeeded);
    let interim = stream.message().await.unwrap();
    assert_eq!(interim.p12_state, IngestState::Succeeded);
    assert_eq!(
        interim.durable_state,
        Some(DurableJobState::Completed.into())
    );
    assert_eq!(interim.state, TaskState::Draining);
    assert!(interim.result.is_none());
    assert!(execution.done.completed().is_none());
    drop(execution.progress());
    assert!(!execution.cancel.is_cancelled());
    release.send(()).unwrap();
    let failure = execution.wait().await.unwrap_err();
    let terminal = stream.message().await.unwrap();
    assert_eq!(terminal.state, TaskState::Failed);
    assert_eq!(terminal.p12_state, IngestState::Succeeded);
    assert_eq!(
        terminal.durable_state,
        Some(DurableJobState::Completed.into())
    );
    assert_eq!(terminal.error_id.as_deref(), Some(failure.id.as_str()));
    assert_eq!(
        terminal.result,
        Some(job_progress::Result::Failure(
            TaskErrorCode::Unavailable.into()
        ))
    );
    assert_eq!(
        failure.connect_error().code,
        connectrpc::ErrorCode::Unavailable
    );
    assert_eq!(execution.wait().await.unwrap_err().id, failure.id);
    assert_eq!(
        failures.lock().unwrap().first.as_ref().unwrap().id,
        failure.id
    );
    assert!(stream.message().await.is_none());
    logging.close().await.unwrap();
}

#[tokio::test]
async fn slow_reader_coalesces_and_a_new_execution_cannot_rewrite_an_old_stream() {
    let first = input(1, 1, "a");
    let progress = ProgressState::new(&first.job, "node");
    let (finish, done) = Owned::channel(weft_core::CancellationToken::new(), completion_lost);
    let execution = Execution {
        recovered_placement: None,
        done,
        cancel: CancellationToken::new(),
        pause: CancellationToken::new(),
        progress: progress.clone(),
    };
    let mut slow = execution.progress();
    assert_eq!(slow.message().await.unwrap().state, TaskState::Running);
    for sequence in 1..=1_000 {
        progress.ingest(input(sequence, 1, "a"));
    }
    let latest = slow.message().await.unwrap();
    assert_eq!(latest.sequence, 1_000);
    let replacement = ProgressState::new(&first.job, "node");
    replacement.ingest(input(1, 2, "b"));
    assert_eq!(slow.latest().attempt, Some(1));
    assert_eq!(slow.latest().target_key.as_deref(), Some("a"));
    let job = Job {
        state: "cancelled".into(),
        ..Default::default()
    };
    finish.finish(Ok(job.clone()));
    let terminal = slow.message().await.unwrap();
    assert_eq!(terminal.state, TaskState::Cancelled);
    assert_eq!(terminal.result, Some(job_progress::Result::Job(job.into())));
    assert!(slow.message().await.is_none());
    assert!(!execution.cancel.is_cancelled());
}

#[test]
fn provider_lease_and_reuse_are_distinct_from_writer_receipts() {
    let mut snapshot = input(1, 7, "target");
    let mut reported = snapshot.stage.clone().unwrap();
    reported.total = Some(0);
    reported.completed = 0;
    reported.total_kind = ProgressTotalKind::Exact.into();
    reported.stage_state = ProgressStageState::Reused.into();
    snapshot.provider = Some(weft_plugin_host::ProgressUpdate {
        invocation: Some(weft_plugin_sdk::Invocation {
            request_id: snapshot.job.request_id().unwrap(),
            attempt: 7,
            lease_id: 9,
            instance_id: "instance".into(),
            ..Default::default()
        }),
        sequence: 12,
        progress: Some(reported),
        availability: weft_plugin_host::ProgressAvailability::Available,
        finished: true,
    });
    let state = ProgressState::new(&snapshot.job, "node");
    state.ingest(snapshot);
    let value = state.0.borrow().value.clone();
    assert_eq!(value.provider.invocation.attempt, 7);
    assert_eq!(value.provider.invocation.lease_id, 9);
    assert_eq!(value.provider.stage.total, Some(0));
    assert_eq!(value.provider.stage.stage_state, TaskStageState::Reused);
    assert!(value.provider.finished);
    assert_eq!(value.state, TaskState::Running);
    assert_eq!(value.received_bytes, 2);
}

#[test]
fn percentages_require_a_known_nonzero_stage_denominator() {
    let mut stage = TaskStage {
        phase: TaskPhase::SourceDownload.into(),
        unit: TaskUnit::Bytes.into(),
        total_kind: TaskTotalKind::Exact.into(),
        stage_state: TaskStageState::Running.into(),
        completed: 5,
        total: Some(10),
        stage_instance: 1,
        ..Default::default()
    };
    assert_eq!(stage.clone().project_percent().percent, Some(50.0));
    stage.total_kind = TaskTotalKind::Estimated.into();
    assert_eq!(stage.clone().project_percent().percent, Some(50.0));
    stage.total_kind = TaskTotalKind::Unknown.into();
    assert_eq!(stage.clone().project_percent().percent, None);
    stage.total_kind = TaskTotalKind::Exact.into();
    for total in [None, Some(0), Some(4)] {
        stage.total = total;
        assert_eq!(stage.clone().project_percent().percent, None);
    }
    stage.total = Some(10);
    stage.stage_state = TaskStageState::Reused.into();
    assert_eq!(stage.clone().project_percent().percent, None);
    stage.stage_state = TaskStageState::Running.into();
    stage.unit = TaskUnit::None.into();
    assert_eq!(stage.clone().project_percent().percent, None);
}

#[test]
fn source_download_combines_only_live_byte_slots_and_resets_each_slot_rate() {
    let slot = |key: &str, completed, total, duration_ms| weft_ingest::ActiveTargetProgress {
        target_key: key.to_owned(),
        phase: ProgressPhase::SourceDownload,
        stage_state: ProgressStageState::Running,
        unit: ProgressUnit::Bytes,
        total_kind: ProgressTotalKind::Exact,
        completed,
        total: Some(total),
        received_bytes: 5000,
        received_total: Some(10000),
        duration_ms,
    };
    let mut frame = input(1, 1, "first");
    let state = ProgressState::new(&frame.job, "node");
    let mut reused = slot("reused", 1000, 1000, 10);
    reused.stage_state = ProgressStageState::Reused;
    let mut media = slot("media", 100, 200, 10);
    media.unit = ProgressUnit::MediaMicroseconds;
    let mut writer = slot("writer", 3000, 4000, 10);
    writer.phase = ProgressPhase::Transfer;
    frame.active_targets = vec![
        slot("first", 100, 400, 1000),
        slot("second", 200, 800, 4000),
        reused,
        media,
        writer,
    ];
    let snapshot = || {
        let p = state.0.borrow();
        p.snapshot(p.observed_at)
    };
    state.ingest(frame.clone());
    let first = snapshot();
    assert_eq!(first.source_download.targets, 2);
    assert_eq!(first.source_download.completed_bytes, 300);
    assert_eq!(first.source_download.total_bytes, Some(1200));
    assert_eq!(first.source_download.percent, Some(25.0));
    assert_eq!(first.source_download.bytes_per_second, Some(150.0));
    assert_eq!(first.active_targets[0].stage.percent, Some(25.0));
    assert_eq!(first.active_targets[2].stage.percent, None);
    assert_eq!(first.received_bytes, 2);
    assert_eq!(first.percent, None);
    frame.sequence += 1;
    frame.target_key = Some("second".into());
    frame.active_targets[0] = slot("first", 2, 400, 100);
    frame.active_targets[1].total = None;
    frame.active_targets[1].total_kind = ProgressTotalKind::Unknown;
    state.ingest(frame.clone());
    let retry = snapshot();
    assert_eq!(retry.source_download.completed_bytes, 202);
    assert_eq!(retry.source_download.total_bytes, None);
    assert_eq!(retry.source_download.percent, None);
    assert_eq!(retry.source_download.bytes_per_second, Some(70.0));
    assert_eq!(retry.stage.source_bytes_per_second, Some(50.0));
    frame.sequence += 1;
    frame.active_targets.drain(0..2);
    state.ingest(frame);
    assert!(snapshot().source_download.is_unset());
}

#[test]
fn resolve_before_a_slot_uses_its_own_elapsed_time_and_clears_on_requeue() {
    let mut frame = input(1, 1, "target");
    frame.target_key = None;
    let state = ProgressState::new(&frame.job, "node");
    state.ingest(frame);
    let observed = state.0.borrow().observed_at;
    let value = state.0.borrow().snapshot(observed + Duration::from_secs(2));
    assert_eq!(value.source_download.completed_bytes, 11);
    assert_eq!(value.source_download.bytes_per_second, Some(5.5));
    assert_eq!(value.source_download.total_bytes, None);
    state.requeue_before_claim();
    assert!(state.consumer().latest().source_download.is_unset());
}

struct WatchProgressSource(watch::Receiver<ProgressSnapshot>);

impl ProgressSource for WatchProgressSource {
    fn latest(&self) -> ProgressSnapshot {
        self.0.borrow().clone()
    }

    async fn next_message(&mut self) -> Option<ProgressSnapshot> {
        self.0.changed().await.ok()?;
        Some(self.0.borrow_and_update().clone())
    }
}

/// P1-10 live driver test:
/// - Known queued targets from durable ingest state appear in whole-job totals, exact_percent, and ETA.
/// - Periodic 1 Hz sampling inside `ProgressState::observe_source` publishes decaying rates and
///   transitions a silent running job to 0 throughput / `Stalled` independently of provider callbacks.
#[tokio::test(start_paused = true)]
async fn periodic_sampling_publishes_stalled_snapshot_and_seeds_queued_totals() {
    const MIB: u64 = 1024 * 1024;
    let job = weft_ingest::JobKey {
        namespace: "trove".into(),
        command_id: uuid::Uuid::now_v7().to_string(),
    };
    let make_snapshot = |sequence: u64, completed_mib: u64| {
        let mut snap = ProgressSnapshot::unobserved(job.clone(), "node".into());
        snap.attempt = Some(1);
        snap.sequence = sequence;
        snap.durable_state = Some(JobState::Running);
        snap.outcome = ProgressOutcome::Running;
        snap.target_key = Some("file-1".into());
        // 4 known targets of 100 MiB each = 400 MiB total (1 active + 3 queued!).
        snap.targets_known = 4;
        snap.targets_done = 0;
        snap.targets_final = true;
        snap.bytes_done_total = completed_mib * MIB;
        snap.bytes_total = Some(400 * MIB);
        snap.total_kind = ProgressTotalKind::Exact;
        snap.percent = Some(((completed_mib * 100) / 400) as u8);
        snap.active_targets = vec![weft_ingest::ActiveTargetProgress {
            target_key: "file-1".into(),
            phase: ProgressPhase::Transfer,
            stage_state: ProgressStageState::Running,
            unit: ProgressUnit::Bytes,
            total_kind: ProgressTotalKind::Exact,
            completed: completed_mib * MIB,
            total: Some(100 * MIB),
            received_bytes: completed_mib * MIB,
            received_total: Some(100 * MIB),
            duration_ms: sequence * 1000,
        }];
        snap
    };

    let (tx, rx) = watch::channel(make_snapshot(1, 10));
    let progress = ProgressState::new(&job, "node");
    let mut consumer = progress.consumer();
    let (finish_work, work_done) = tokio::sync::oneshot::channel::<()>();

    let observer_progress = progress.clone();
    let driver = tokio::spawn(async move {
        observer_progress
            .observe_source(WatchProgressSource(rx), async move {
                let _ = work_done.await;
            })
            .await
    });
    tokio::task::yield_now().await;

    // Initial live frame carries whole-job denominator = 400 MiB (1 active + 3 queued).
    let mut first = consumer.message().await.unwrap();
    while first.bytes_done_total < 10 * MIB {
        first = consumer.message().await.unwrap();
    }
    assert_eq!(first.observation_status, ProgressObservationStatus::Live);
    assert_eq!(first.targets_known, 4);
    assert_eq!(first.bytes_total, Some(400 * MIB));
    assert_eq!(first.waiting_reason, ProgressWaitingReason::Estimating);

    // t = 1s: advance file-1 by +10 MiB (10 -> 20 MiB) => 10 MiB/s across 400 MiB whole job:
    // exact_percent = 20 / 400 = 5.0%, ETA = (400 - 20) / 10 = 38s (NOT (100 - 20) / 10 = 8s!).
    tokio::time::advance(Duration::from_secs(1)).await;
    tx.send(make_snapshot(2, 20)).unwrap();
    tokio::task::yield_now().await;

    let mut active_snap = consumer.message().await.unwrap();
    while active_snap.bytes_done_total < 20 * MIB || active_snap.rate_per_sec.is_none() {
        active_snap = consumer.message().await.unwrap();
    }
    assert_eq!(active_snap.observation_status, ProgressObservationStatus::Live);
    assert_eq!(active_snap.bytes_total, Some(400 * MIB));
    let exact_pct = active_snap.exact_percent.expect("exact_percent");
    assert!(
        (exact_pct - 5.0).abs() <= 1e-6,
        "expected 5.0% across 400 MiB (queued+active), got {exact_pct}"
    );
    let rate = active_snap.rate_per_sec.expect("rate_per_sec");
    assert!(
        (rate - 10.0 * MIB as f64).abs() <= 1e-3,
        "expected 10 MiB/s, got {rate}"
    );
    assert_eq!(
        active_snap.eta_seconds,
        Some(38),
        "whole-job ETA must include queued targets ((400-20)/10 = 38s)"
    );

    // Now send ZERO further provider/ingest updates and advance virtual time 1s at a time.
    // The live progress driver's periodic 1 Hz sampler MUST emit updated snapshots transitioning
    // the silent running job to rate = 0.0, eta = None, waiting_reason = Stalled!
    let mut stalled_snap = None;
    for _ in 0..7 {
        tokio::time::advance(Duration::from_secs(1)).await;
        tokio::task::yield_now().await;
        let snap = consumer.latest();
        if snap.waiting_reason == ProgressWaitingReason::Stalled {
            stalled_snap = Some(snap);
            break;
        }
    }
    let stalled = stalled_snap.expect("periodic 1 Hz sampling must transition silent job to Stalled");
    assert_eq!(stalled.observation_status, ProgressObservationStatus::Live);
    assert_eq!(stalled.waiting_reason, ProgressWaitingReason::Stalled);
    assert_eq!(stalled.rate_per_sec, Some(0.0));
    assert_eq!(stalled.eta_seconds, None);
    // Verify watch subscriber was actively notified (not just lazy snapshot evaluation).
    let notified = consumer.message().await.unwrap();
    assert_eq!(notified.waiting_reason, ProgressWaitingReason::Stalled);
    assert_eq!(notified.rate_per_sec, Some(0.0));
    assert_eq!(notified.eta_seconds, None);

    let _ = finish_work.send(());
    driver.await.unwrap();
}

/// P1-13:
/// `JobProgress.observation_status` unambiguously distinguishes:
/// - `Live` (attached to active execution)
/// - `Completed` (owned terminal completion with result before clean EOF)
/// - `InactiveUnobserved` (no active execution: pending/paused/completed/cancelled/failed
///   with `observation_stale = false`, or orphaned durable Running with `observation_stale = true`)
/// so UI clients never mistake normal inactive completion for transport failure.
#[tokio::test]
async fn observation_status_distinguishes_live_completed_and_inactive_unobserved_states() {
    let base = input(1, 1, "a");

    // 1) Active live execution -> `Live`, then owned completion -> `Completed` + clean EOF.
    let progress = ProgressState::new(&base.job, "node");
    let (finish, done) = Owned::channel(weft_core::CancellationToken::new(), completion_lost);
    let execution = Execution {
        recovered_placement: None,
        done,
        cancel: CancellationToken::new(),
        pause: CancellationToken::new(),
        progress: progress.clone(),
    };
    let mut live_stream = execution.progress();
    let live_frame = live_stream.message().await.unwrap();
    assert_eq!(live_frame.state, TaskState::Running);
    assert_eq!(
        live_frame.observation_status,
        ProgressObservationStatus::Live
    );

    finish.finish(Ok(Job {
        state: "completed".into(),
        ..Default::default()
    }));
    let completed_frame = live_stream.message().await.unwrap();
    assert_eq!(completed_frame.state, TaskState::Succeeded);
    assert_eq!(
        completed_frame.observation_status,
        ProgressObservationStatus::Completed
    );
    assert!(!completed_frame.observation_stale);
    assert!(live_stream.message().await.is_none());

    // 2) Inactive unobserved streams (no active Execution on this node).
    let cases = [
        (
            None,
            TaskPhase::Queued,
            ProgressWaitingReason::Queued,
            false,
        ),
        (
            Some(DurableJobState::Pending),
            TaskPhase::Queued,
            ProgressWaitingReason::Queued,
            false,
        ),
        (
            Some(DurableJobState::Paused),
            TaskPhase::Paused,
            ProgressWaitingReason::Paused,
            false,
        ),
        (
            Some(DurableJobState::Completed),
            TaskPhase::Done,
            ProgressWaitingReason::None,
            false,
        ),
        (
            Some(DurableJobState::Cancelled),
            TaskPhase::Cancelled,
            ProgressWaitingReason::None,
            false,
        ),
        (
            Some(DurableJobState::Failed),
            TaskPhase::Failed,
            ProgressWaitingReason::None,
            false,
        ),
        (
            Some(DurableJobState::Running),
            TaskPhase::Queued,
            ProgressWaitingReason::Disconnected,
            true,
        ),
    ];

    for (durable_state, expected_phase, expected_waiting, expected_stale) in cases {
        let inactive = ProgressState::new(&base.job, "node");
        inactive.0.send_modify(|projection| {
            projection.value.state = TaskState::Unobserved.into();
            projection.value.durable_state = durable_state.map(Into::into);
            projection.value.observation_status =
                ProgressObservationStatus::InactiveUnobserved.into();
        });
        let mut stream = inactive.consumer();
        let snap = stream.message().await.unwrap();
        assert_eq!(snap.state, TaskState::Unobserved);
        assert_eq!(
            snap.observation_status,
            ProgressObservationStatus::InactiveUnobserved,
            "durable_state={durable_state:?}"
        );
        assert_eq!(snap.phase, expected_phase, "durable_state={durable_state:?}");
        assert_eq!(
            snap.waiting_reason, expected_waiting,
            "durable_state={durable_state:?}"
        );
        assert_eq!(
            snap.observation_stale, expected_stale,
            "durable_state={durable_state:?}"
        );
        assert_eq!(snap.rate_per_sec, None);
        if expected_phase == TaskPhase::Done {
            assert_eq!(snap.percent, Some(100));
            assert_eq!(snap.eta_seconds, Some(0));
        } else {
            assert_eq!(snap.eta_seconds, None);
        }
        // Single snapshot followed immediately by clean stream EOF.
        assert!(stream.message().await.is_none());
    }
}
