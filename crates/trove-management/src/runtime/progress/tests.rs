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
        handed_off: Arc::new(std::sync::atomic::AtomicBool::new(false)),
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
        handed_off: Arc::new(std::sync::atomic::AtomicBool::new(false)),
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
    assert_eq!(
        active_snap.observation_status,
        ProgressObservationStatus::Live
    );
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
    let stalled =
        stalled_snap.expect("periodic 1 Hz sampling must transition silent job to Stalled");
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
        handed_off: Arc::new(std::sync::atomic::AtomicBool::new(false)),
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
        assert_eq!(
            snap.phase, expected_phase,
            "durable_state={durable_state:?}"
        );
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

/// D02/D03 end-to-end projection test:
/// `feed_meter` and `apply_target_meter_to_active` preserve each target's `(phase, stage_instance, unit)`
/// when `ProgressSnapshot` alternates focus across concurrent targets with distinct `stage_instance` values
/// and concurrent writer `received_bytes`.
#[tokio::test(start_paused = true)]
async fn parallel_projection_preserves_each_targets_stage_instance_across_focus_alternation() {
    const MIB: u64 = 1024 * 1024;
    let job = weft_ingest::JobKey {
        namespace: "trove".into(),
        command_id: uuid::Uuid::now_v7().to_string(),
    };
    let state = ProgressState::new(&job, "node");

    let make_frame =
        |seq: u64, focused_target: &str, focused_instance: u64, a_done: u64, b_done: u64| {
            let mut snap = ProgressSnapshot::unobserved(job.clone(), "node".into());
            snap.attempt = Some(1);
            snap.sequence = seq;
            snap.durable_state = Some(JobState::Running);
            snap.outcome = ProgressOutcome::Running;
            snap.target_key = Some(focused_target.into());
            snap.targets_known = 2;
            snap.targets_done = 0;
            snap.targets_final = true;
            snap.bytes_done_total = a_done + b_done;
            snap.bytes_total = Some(300 * MIB);
            snap.total_kind = ProgressTotalKind::Exact;
            let focused_completed = if focused_target == "target-a" {
                a_done
            } else {
                b_done
            };
            let focused_total = if focused_target == "target-a" {
                100 * MIB
            } else {
                200 * MIB
            };
            snap.stage = Some(Progress {
                phase: ProgressPhase::SourceDownload.into(),
                unit: ProgressUnit::Bytes.into(),
                total_kind: ProgressTotalKind::Exact.into(),
                stage_state: ProgressStageState::Running.into(),
                completed: focused_completed,
                total: Some(focused_total),
                stage_instance: focused_instance,
                ..Default::default()
            });
            snap.active_targets = vec![
                weft_ingest::ActiveTargetProgress {
                    target_key: "target-a".into(),
                    phase: ProgressPhase::SourceDownload,
                    stage_state: ProgressStageState::Running,
                    unit: ProgressUnit::Bytes,
                    total_kind: ProgressTotalKind::Exact,
                    completed: a_done,
                    total: Some(100 * MIB),
                    received_bytes: a_done / 2,
                    received_total: Some(100 * MIB),
                    duration_ms: seq * 1000,
                },
                weft_ingest::ActiveTargetProgress {
                    target_key: "target-b".into(),
                    phase: ProgressPhase::SourceDownload,
                    stage_state: ProgressStageState::Running,
                    unit: ProgressUnit::Bytes,
                    total_kind: ProgressTotalKind::Exact,
                    completed: b_done,
                    total: Some(200 * MIB),
                    received_bytes: b_done / 2,
                    received_total: Some(200 * MIB),
                    duration_ms: seq * 1000,
                },
            ];
            snap
        };

    let mut a_done = 10 * MIB;
    let mut b_done = 20 * MIB;
    for sec in 0u64..=5 {
        if sec > 0 {
            tokio::time::advance(Duration::from_secs(1)).await;
            a_done += 4 * MIB;
            b_done += 8 * MIB;
        }
        let focus_a = sec % 2 == 0;
        let (focused_key, focused_inst) = if focus_a {
            ("target-a", 11)
        } else {
            ("target-b", 22)
        };
        state.ingest(make_frame(
            sec + 1,
            focused_key,
            focused_inst,
            a_done,
            b_done,
        ));

        if sec >= 2 {
            let value = state.consumer().latest();
            let active_a = value
                .active_targets
                .iter()
                .find(|t| t.target_key == "target-a")
                .expect("target-a");
            let active_b = value
                .active_targets
                .iter()
                .find(|t| t.target_key == "target-b")
                .expect("target-b");
            assert_eq!(
                active_a.stage_instance, 11,
                "sec={sec}: target-a wire stage_instance"
            );
            assert_eq!(
                active_a.stage.stage_instance, 11,
                "sec={sec}: target-a stage.stage_instance"
            );
            assert_eq!(
                active_b.stage_instance, 22,
                "sec={sec}: target-b wire stage_instance"
            );
            assert_eq!(
                active_b.stage.stage_instance, 22,
                "sec={sec}: target-b stage.stage_instance"
            );

            let a_download = active_a
                .stage_meters
                .iter()
                .find(|s| s.phase == TaskPhase::SourceDownload && s.unit == TaskUnit::Bytes)
                .expect("target-a source_download meter");
            let b_download = active_b
                .stage_meters
                .iter()
                .find(|s| s.phase == TaskPhase::SourceDownload && s.unit == TaskUnit::Bytes)
                .expect("target-b source_download meter");
            assert_eq!(a_download.stage_instance, 11);
            assert_eq!(b_download.stage_instance, 22);
            assert!(
                (a_download.rate_per_sec.expect("target-a rate") - 4.0 * MIB as f64).abs() <= 1e-3,
                "sec={sec}: target-a rate must stay steady across focus alternation"
            );
            assert!(
                (b_download.rate_per_sec.expect("target-b rate") - 8.0 * MIB as f64).abs() <= 1e-3,
                "sec={sec}: target-b rate must stay steady across focus alternation"
            );
            // Concurrent writer Transfer stage must stay isolated from SourceDownload's stage_instance.
            let a_transfer = active_a
                .stage_meters
                .iter()
                .find(|s| s.phase == TaskPhase::Transfer && s.unit == TaskUnit::Bytes)
                .expect("target-a transfer meter");
            assert_eq!(a_transfer.stage_instance, 0);
            assert!(
                (a_transfer.rate_per_sec.expect("target-a transfer rate") - 2.0 * MIB as f64).abs()
                    <= 1e-3
            );
            assert_eq!(active_a.bytes_retried, 0);
            assert_eq!(active_b.bytes_retried, 0);
        }
    }
}

/// D04 live zero-speed stall heartbeat contract:
/// An active run sitting unchanged at 0 B/s (`WaitingReason::Stalled`) must keep emitting
/// periodic liveness heartbeat frames at `<= LIVE_HEARTBEAT_INTERVAL` cadence (strictly increasing
/// `sequence`, advancing `sampled_at_ms`, `observation_status == Live`, `observation_stale == false`)
/// without fabricating completed bytes or resetting retry/progress counters.
#[tokio::test(start_paused = true)]
async fn stalled_zero_speed_live_run_emits_periodic_heartbeats_without_fabricating_bytes() {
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
        snap.targets_known = 1;
        snap.targets_done = 0;
        snap.targets_final = true;
        snap.bytes_done_total = completed_mib * MIB;
        snap.bytes_retried = 2 * MIB;
        snap.bytes_total = Some(100 * MIB);
        snap.total_kind = ProgressTotalKind::Exact;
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

    // Drain initial frame and advance +10 MiB at t=1s so rate window becomes active.
    let _ = consumer.message().await.unwrap();
    tokio::time::advance(Duration::from_secs(1)).await;
    tx.send(make_snapshot(2, 20)).unwrap();
    tokio::task::yield_now().await;
    let mut current = consumer.message().await.unwrap();
    while current.bytes_done_total < 20 * MIB {
        current = consumer.message().await.unwrap();
    }

    // Advance without sending any further ingest updates until the run is solidly in Stalled (0 B/s).
    for _ in 0..14 {
        tokio::time::advance(LIVE_HEARTBEAT_INTERVAL).await;
        tokio::task::yield_now().await;
        current = consumer.message().await.unwrap();
        if current.waiting_reason == ProgressWaitingReason::Stalled {
            break;
        }
    }
    assert_eq!(current.waiting_reason, ProgressWaitingReason::Stalled);
    assert_eq!(current.rate_per_sec, Some(0.0));
    assert_eq!(current.eta_seconds, None);
    assert_eq!(current.bytes_done_total, 20 * MIB);
    assert_eq!(current.bytes_retried, 2 * MIB);
    assert_eq!(current.observation_status, ProgressObservationStatus::Live);
    assert!(!current.observation_stale);

    // Now the meter snapshot is completely unchanged across subsequent ticks (steady 0 B/s stall).
    // The live server stream MUST keep emitting periodic liveness heartbeats well under 1s so
    // clients never confuse a healthy zero-speed stall with stream disconnect.
    let mut prev_seq = current.sequence;
    let mut prev_sampled_at_ms = current.sampled_at_ms.expect("sampled_at_ms");
    for tick in 0..4 {
        tokio::time::advance(LIVE_HEARTBEAT_INTERVAL).await;
        tokio::task::yield_now().await;
        let hb = tokio::time::timeout(Duration::from_millis(50), consumer.message())
            .await
            .expect("heartbeat must arrive within LIVE_HEARTBEAT_INTERVAL")
            .expect("live stream must stay open");
        assert!(
            hb.sequence > prev_seq,
            "tick={tick}: heartbeat must advance sequence ({prev_seq} -> {})",
            hb.sequence
        );
        let sampled_at = hb.sampled_at_ms.expect("heartbeat sampled_at_ms");
        assert!(
            sampled_at > prev_sampled_at_ms,
            "tick={tick}: heartbeat must advance sampled_at_ms ({prev_sampled_at_ms} -> {sampled_at})"
        );
        assert_eq!(hb.observation_status, ProgressObservationStatus::Live);
        assert!(!hb.observation_stale);
        assert_eq!(hb.waiting_reason, ProgressWaitingReason::Stalled);
        assert_eq!(hb.rate_per_sec, Some(0.0));
        assert_eq!(hb.eta_seconds, None);
        // Zero fabricated progress bytes and preserved retry counters.
        assert_eq!(hb.bytes_done_total, 20 * MIB);
        assert_eq!(hb.bytes_retried, 2 * MIB);
        assert_eq!(hb.active_targets.len(), 1);
        assert_eq!(hb.active_targets[0].stage.completed, 20 * MIB);
        prev_seq = hb.sequence;
        prev_sampled_at_ms = sampled_at;
    }

    let _ = finish_work.send(());
    driver.await.unwrap();
}

/// Regression test for cross-stage `stage_instance` leakage:
/// When a target runs `SourceDownload` (`stage_instance = 11`) alongside synthetic writer
/// `Transfer` (`stage_instance = 0`), the emitted `JobTarget` wire whose primary stage is
/// `Transfer` MUST keep `stage_instance == 0` (NEVER inheriting `SourceDownload`'s `11`), while
/// `stage_meters` and `ActiveTargetProgress` retain `11` strictly for `SourceDownload` and `0`
/// strictly for `Transfer`.
#[tokio::test(start_paused = true)]
async fn synthetic_transfer_stage_never_inherits_source_download_stage_instance_on_job_target_wire()
{
    const MIB: u64 = 1024 * 1024;
    let job = weft_ingest::JobKey {
        namespace: "trove".into(),
        command_id: uuid::Uuid::now_v7().to_string(),
    };
    let state = ProgressState::new(&job, "node");

    let mut snap = ProgressSnapshot::unobserved(job.clone(), "node".into());
    snap.attempt = Some(1);
    snap.sequence = 1;
    snap.durable_state = Some(JobState::Running);
    snap.outcome = ProgressOutcome::Running;
    snap.target_key = Some("target-a".into());
    snap.targets_known = 1;
    snap.targets_final = true;
    snap.bytes_done_total = 25 * MIB;
    snap.bytes_total = Some(100 * MIB);
    snap.total_kind = ProgressTotalKind::Exact;
    snap.stage = Some(Progress {
        phase: ProgressPhase::SourceDownload.into(),
        unit: ProgressUnit::Bytes.into(),
        total_kind: ProgressTotalKind::Exact.into(),
        stage_state: ProgressStageState::Running.into(),
        completed: 50 * MIB,
        total: Some(100 * MIB),
        stage_instance: 11,
        ..Default::default()
    });
    snap.active_targets = vec![weft_ingest::ActiveTargetProgress {
        target_key: "target-a".into(),
        phase: ProgressPhase::SourceDownload,
        stage_state: ProgressStageState::Running,
        unit: ProgressUnit::Bytes,
        total_kind: ProgressTotalKind::Exact,
        completed: 50 * MIB,
        total: Some(100 * MIB),
        received_bytes: 25 * MIB,
        received_total: Some(100 * MIB),
        duration_ms: 1000,
    }];
    state.ingest(snap);

    let meter_snap = state.meter_snapshot();
    let target_meter = meter_snap
        .targets
        .get("target-a")
        .expect("target-a metered");
    assert_eq!(target_meter.phase, TaskPhase::Transfer);
    assert_eq!(
        target_meter.stage_instance, 0,
        "Transfer primary stage must keep stage_instance=0, not inherit SourceDownload's 11"
    );

    let mut wire_target = JobTarget {
        target_key: "target-a".into(),
        ..Default::default()
    };
    apply_target_meter_to_job_target(&mut wire_target, target_meter);
    assert_eq!(wire_target.phase, TaskPhase::Transfer);
    assert_eq!(
        wire_target.stage_instance, 0,
        "JobTarget wire for synthetic Transfer must keep stage_instance=0"
    );
    let dl_stage = wire_target
        .stage_meters
        .iter()
        .find(|s| s.phase == TaskPhase::SourceDownload && s.unit == TaskUnit::Bytes)
        .expect("SourceDownload stage meter");
    let tx_stage = wire_target
        .stage_meters
        .iter()
        .find(|s| s.phase == TaskPhase::Transfer && s.unit == TaskUnit::Bytes)
        .expect("Transfer stage meter");
    assert_eq!(dl_stage.stage_instance, 11);
    assert_eq!(tx_stage.stage_instance, 0);

    // ActiveTargetProgress's active stage IS SourceDownload -> retains 11 strictly for SourceDownload.
    let progress_wire = state.consumer().latest();
    assert_eq!(progress_wire.active_targets.len(), 1);
    assert_eq!(
        progress_wire.active_targets[0].stage.phase,
        TaskPhase::SourceDownload
    );
    assert_eq!(progress_wire.active_targets[0].stage.stage_instance, 11);
    assert_eq!(progress_wire.active_targets[0].stage_instance, 11);
}

/// Regression test for lifecycle-wide heartbeats outside `observe_source`:
/// `ProgressState::drive_heartbeats` must continue emitting periodic live heartbeats (<1s cadence)
/// during BOTH pre-ingest admission/scratch waits (`TaskState::Running`, zero bytes) AND
/// post-ingest publication/placement stalls (`TaskState::Draining`, after `observe_source` ends),
/// then stop cleanly once work finishes.
#[tokio::test(start_paused = true)]
async fn live_heartbeats_continue_across_pre_ingest_admission_and_post_ingest_draining_stalls() {
    const MIB: u64 = 1024 * 1024;
    let job = weft_ingest::JobKey {
        namespace: "trove".into(),
        command_id: uuid::Uuid::now_v7().to_string(),
    };
    let progress = ProgressState::new(&job, "node");
    let mut consumer = progress.consumer();

    let (release_admission, admission_gate) = tokio::sync::oneshot::channel::<()>();
    let (release_ingest, ingest_gate) = tokio::sync::oneshot::channel::<()>();
    let (release_post_ingest, post_ingest_gate) = tokio::sync::oneshot::channel::<()>();

    let mut snap = ProgressSnapshot::unobserved(job.clone(), "node".into());
    snap.attempt = Some(1);
    snap.sequence = 1;
    snap.durable_state = Some(JobState::Running);
    snap.outcome = ProgressOutcome::Running;
    snap.target_key = Some("file-1".into());
    snap.targets_known = 1;
    snap.targets_final = true;
    snap.bytes_done_total = 40 * MIB;
    snap.bytes_total = Some(100 * MIB);
    snap.total_kind = ProgressTotalKind::Exact;
    let (_tx, rx) = watch::channel(snap);

    let owner_progress = progress.clone();
    let ingest_progress = progress.clone();
    let owner = tokio::spawn(async move {
        owner_progress
            .drive_heartbeats(async move {
                // Phase 1: Pre-ingest scratch/admission wait (outside observe_source).
                let _ = admission_gate.await;
                // Phase 2: Ingest observation (transitions to Draining on return).
                ingest_progress
                    .observe_source(WatchProgressSource(rx), async move {
                        let _ = ingest_gate.await;
                    })
                    .await;
                // Phase 3: Post-ingest publication/placement wait (outside observe_source, state=Draining).
                let _ = post_ingest_gate.await;
            })
            .await
    });
    tokio::task::yield_now().await;

    // Drain initial frame before advancing time.
    let initial = consumer.message().await.unwrap();
    assert_eq!(initial.state, TaskState::Running);
    assert_eq!(initial.observation_status, ProgressObservationStatus::Live);
    let mut prev_seq = initial.sequence;
    let mut prev_sampled_at = initial.sampled_at_ms.unwrap_or(0);

    // Phase 1 (>1.2s pre-ingest wait): must receive periodic heartbeats every LIVE_HEARTBEAT_INTERVAL.
    for tick in 0..3 {
        tokio::time::advance(LIVE_HEARTBEAT_INTERVAL).await;
        tokio::task::yield_now().await;
        let hb = tokio::time::timeout(Duration::from_millis(50), consumer.message())
            .await
            .expect("pre-ingest heartbeat must arrive within 500ms")
            .expect("stream stays open during admission wait");
        assert_eq!(hb.state, TaskState::Running);
        assert_eq!(hb.observation_status, ProgressObservationStatus::Live);
        assert!(!hb.observation_stale);
        assert_eq!(hb.bytes_done_total, 0);
        assert!(
            hb.sequence > prev_seq,
            "pre-ingest tick {tick} must advance sequence"
        );
        let ts = hb.sampled_at_ms.expect("sampled_at_ms");
        assert!(
            ts > prev_sampled_at,
            "pre-ingest tick {tick} must advance sampled_at_ms"
        );
        prev_seq = hb.sequence;
        prev_sampled_at = ts;
    }

    // Move through ingest and enter post-ingest draining phase (observe_source returns).
    let _ = release_admission.send(());
    tokio::task::yield_now().await;
    let _ = release_ingest.send(());
    tokio::task::yield_now().await;

    let mut draining = consumer.message().await.unwrap();
    while draining.state != TaskState::Draining {
        draining = consumer.message().await.unwrap();
    }
    assert_eq!(draining.observation_status, ProgressObservationStatus::Live);
    assert!(!draining.observation_stale);
    assert_eq!(draining.bytes_done_total, 40 * MIB);
    prev_seq = draining.sequence;
    prev_sampled_at = draining.sampled_at_ms.unwrap_or(prev_sampled_at);

    // Phase 3 (>1.2s post-ingest publication/placement wait while state == Draining):
    // heartbeats MUST keep arriving at <=500ms cadence without fabricating bytes!
    for tick in 0..3 {
        tokio::time::advance(LIVE_HEARTBEAT_INTERVAL).await;
        tokio::task::yield_now().await;
        let hb = tokio::time::timeout(Duration::from_millis(50), consumer.message())
            .await
            .expect("post-ingest draining heartbeat must arrive within 500ms")
            .expect("stream stays open during post-ingest publication/placement");
        assert_eq!(hb.state, TaskState::Draining);
        assert_eq!(hb.observation_status, ProgressObservationStatus::Live);
        assert!(!hb.observation_stale);
        assert_eq!(hb.bytes_done_total, 40 * MIB);
        assert!(
            hb.sequence > prev_seq,
            "draining tick {tick} must advance sequence"
        );
        let ts = hb.sampled_at_ms.expect("sampled_at_ms");
        assert!(
            ts > prev_sampled_at,
            "draining tick {tick} must advance sampled_at_ms"
        );
        prev_seq = hb.sequence;
        prev_sampled_at = ts;
    }

    let _ = release_post_ingest.send(());
    owner.await.unwrap();
}

/// Regression test for delegated monitor lifecycle:
/// Dropping a `DelegatedExecution` without calling `settle()` (e.g. on an early error during
/// cancel) MUST immediately cancel and abort its monitor task so it never leaks; and
/// `stop_for_shutdown()` MUST complete `finish` so active `JobProgressStream` watchers drain
/// immediately instead of hanging while `Management` remains alive.
#[tokio::test(start_paused = true)]
async fn delegated_monitor_guard_aborts_on_drop_and_stop_for_shutdown_drains_watchers() {
    let make_record = |command_id: &str| {
        let key = weft_ingest::JobKey {
            namespace: "trove".into(),
            command_id: command_id.to_owned(),
        };
        let req = weft_ingest::jobs::SubmitJob {
            key: key.clone(),
            space: weft_storage::items::ItemSpaceKey {
                app_id: "trove".into(),
                workspace_id: "ws".into(),
            },
            publication_scope: "scope".into(),
            plugin_id: "fixture".into(),
            artifact: "v1".into(),
            target_node: "nas-1".into(),
            source: "src".into(),
            expected_root: None,
            parent_item_id: None,
            name: "entry".into(),
            max_file_bytes: 1024,
            incremental: None,
        };
        let snap = weft_ingest::jobs::JobSnapshot {
            request: req,
            request_digest: "d".repeat(64),
            state: JobState::Running,
            revision: 1,
            attempt: 1,
            worker_id: Some("mac-1".into()),
            lease_until_ms: Some(60_000),
            root_target: None,
            candidate_checkpoint: None,
            confirmed_skips: 0,
            skip_counts: Default::default(),
            targets: 1,
            published_files: 0,
            published_bytes: 0,
            placements: 0,
            paused_by_user: false,
            failure: None,
        };
        (key, JobRecord::Full(Box::new(snap)), JobTransfer::default())
    };

    // 1) Dropping DelegatedExecution without settle() aborts its monitor task cleanly.
    let parent_stop = CancellationToken::new();
    let (key1, rec1, transfer1) = make_record(&uuid::Uuid::now_v7().to_string());
    let delegated1 = DelegatedExecution::start(
        &key1,
        "nas-1",
        "mac-1",
        "ws",
        1,
        "a".repeat(64),
        &rec1,
        &transfer1,
        &parent_stop,
    );
    let mut watch_rx = delegated1.progress.0.subscribe();
    let monitor_stop = delegated1.monitor.stop.clone();
    let weak_monitor = std::sync::Arc::downgrade(&delegated1.monitor);
    // Drop delegated1 without calling settle() (simulating an early error return).
    drop(delegated1);
    tokio::task::yield_now().await;
    assert!(
        monitor_stop.is_cancelled(),
        "Dropping DelegatedExecution must cancel monitor stop token"
    );
    assert!(
        weak_monitor.upgrade().is_none(),
        "DelegatedMonitorGuard must be dropped with no lingering Arc references"
    );
    // Monitor task must drop its cloned ProgressState sender so watch_rx closes immediately.
    let closed = tokio::time::timeout(Duration::from_millis(50), watch_rx.changed())
        .await
        .expect("aborted monitor task must close progress watch sender promptly");
    assert!(
        closed.is_err(),
        "watch sender must be closed once monitor task aborts"
    );

    // 2) stop_for_shutdown() completes `finish` and wakes active JobProgressStream without hanging.
    let (key2, rec2, transfer2) = make_record(&uuid::Uuid::now_v7().to_string());
    let delegated2 = DelegatedExecution::start(
        &key2,
        "nas-1",
        "mac-1",
        "ws",
        1,
        "b".repeat(64),
        &rec2,
        &transfer2,
        &parent_stop,
    );
    let mut stream = delegated2.progress();
    let initial = stream.message().await.expect("initial live frame");
    assert_eq!(initial.state, TaskState::Running);

    let handle = delegated2.stop_for_shutdown();
    if let Some(handle) = handle {
        handle.await.unwrap();
    }
    let terminal = tokio::time::timeout(Duration::from_millis(50), stream.message())
        .await
        .expect("stop_for_shutdown must wake active watcher without hanging")
        .expect("watcher must observe terminal failure/shutdown frame");
    assert_eq!(terminal.state, TaskState::Failed);
    assert!(
        tokio::time::timeout(Duration::from_millis(50), stream.message())
            .await
            .expect("watcher EOF must not hang")
            .is_none()
    );
    // Keeping `delegated2` alive still did NOT hang `stream`.
    drop(delegated2);
}
