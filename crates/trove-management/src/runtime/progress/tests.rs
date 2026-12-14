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
