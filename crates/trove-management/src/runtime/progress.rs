//! Latest-value projection attached to the original Management execution.
use super::*;
use buffa::Enumeration;
use std::time::Instant;
use tokio::sync::watch;
use weft_ingest::jobs::JobTransfer;
use weft_ingest::{ProgressOutcome, ProgressSnapshot};

struct Projection {
    value: JobProgress,
    ingest_sequence: Option<u64>,
    observed_at: Instant,
    focused_since: Instant,
    stages: super::operations::StageLog,
}

fn percent(completed: u64, total: Option<u64>) -> Option<f64> {
    total
        .filter(|&n| n > 0 && completed <= n)
        .map(|n| completed as f64 / n as f64 * 100.0)
}

impl TaskStage {
    fn project_percent(mut self) -> Self {
        if matches!(
            self.total_kind.as_known(),
            Some(TaskTotalKind::Exact | TaskTotalKind::Estimated)
        ) && matches!(
            self.unit.as_known(),
            Some(TaskUnit::Bytes | TaskUnit::Items | TaskUnit::MediaMicroseconds)
        ) && self.stage_state != TaskStageState::Reused
        {
            self.percent = percent(self.completed, self.total);
        }
        self
    }

    fn source(&mut self, elapsed: Duration) -> Option<SourceDownloadProgress> {
        if self.phase != TaskPhase::SourceDownload
            || self.unit != TaskUnit::Bytes
            || self.stage_state != TaskStageState::Running
        {
            return None;
        }
        self.source_bytes_per_second =
            (elapsed.as_millis() > 0).then(|| self.completed as f64 / elapsed.as_secs_f64());
        Some(SourceDownloadProgress {
            targets: 1,
            completed_bytes: self.completed,
            total_bytes: self.total.filter(|&n| {
                n >= self.completed
                    && matches!(
                        self.total_kind.as_known(),
                        Some(TaskTotalKind::Exact | TaskTotalKind::Estimated)
                    )
            }),
            total_kind: self.total_kind,
            percent: self.percent,
            bytes_per_second: self.source_bytes_per_second,
            ..Default::default()
        })
    }
}

impl SourceDownloadProgress {
    pub(super) fn aggregate(sources: impl Iterator<Item = Self>) -> Option<Self> {
        sources.reduce(|mut sum, next| {
            sum.targets += next.targets;
            sum.completed_bytes = sum.completed_bytes.saturating_add(next.completed_bytes);
            sum.total_bytes = sum
                .total_bytes
                .zip(next.total_bytes)
                .and_then(|(a, b)| a.checked_add(b));
            sum.total_kind = if sum.total_bytes.is_none() {
                TaskTotalKind::Unknown
            } else if sum.total_kind == TaskTotalKind::Estimated
                || next.total_kind == TaskTotalKind::Estimated
            {
                TaskTotalKind::Estimated
            } else {
                TaskTotalKind::Exact
            }
            .into();
            sum.percent = percent(sum.completed_bytes, sum.total_bytes);
            sum.bytes_per_second = match (sum.bytes_per_second, next.bytes_per_second) {
                (Some(a), Some(b)) => Some(a + b),
                (a, b) => a.or(b),
            };
            sum
        })
    }
}

impl Projection {
    fn snapshot(&self, now: Instant) -> JobProgress {
        let mut value = self.value.clone();
        if value.state != TaskState::Running {
            return value;
        }
        // Resolve can download before a file slot exists. Once there are slots,
        // the focused stage is only a view onto one of them, never another input.
        let source = if value.active_targets.is_empty() {
            if value.provider.finished
                || value.provider.availability == ProviderObservationState::Unavailable
            {
                return value;
            }
            value
                .stage
                .as_option_mut()
                .and_then(|s| s.source(now.saturating_duration_since(self.focused_since)))
        } else {
            let since_update = now.saturating_duration_since(self.observed_at);
            SourceDownloadProgress::aggregate(value.active_targets.iter_mut().filter_map(|slot| {
                let elapsed = Duration::from_millis(slot.duration_ms).saturating_add(since_update);
                let source = slot.stage.as_option_mut()?.source(elapsed)?;
                if value.target_key.as_deref() == Some(&slot.target_key)
                    && let Some(stage) = value.stage.as_option_mut()
                    && stage.phase == TaskPhase::SourceDownload
                {
                    stage.source_bytes_per_second = source.bytes_per_second;
                }
                Some(source)
            }))
        };
        value.source_download = source.into();
        value
    }
}

pub(crate) fn extract_active_targets(input: &ProgressSnapshot) -> Vec<ActiveTargetProgress> {
    input
        .active_targets
        .iter()
        .map(active_target_wire)
        .collect()
}

pub(crate) fn active_target_wire(
    value: &weft_ingest::ActiveTargetProgress,
) -> ActiveTargetProgress {
    let stage = TaskStage {
        completed: value.completed,
        total: value.total,
        phase: value.phase.to_i32().into(),
        unit: value.unit.to_i32().into(),
        total_kind: value.total_kind.to_i32().into(),
        stage_state: value.stage_state.to_i32().into(),
        stage_instance: 0,
        ..Default::default()
    }
    .project_percent();
    ActiveTargetProgress {
        target_key: value.target_key.clone(),
        stage: Some(stage).into(),
        provider: None.into(),
        received_bytes: value.received_bytes,
        received_total: value.received_total,
        duration_ms: value.duration_ms,
        ..Default::default()
    }
}

#[derive(Clone)]
pub(super) struct ProgressState(watch::Sender<Projection>);

impl ProgressState {
    pub(super) fn consumer(&self) -> JobProgressStream {
        JobProgressStream {
            latest: self.0.subscribe(),
            done: None,
            initial: true,
            terminal: false,
        }
    }

    pub(super) fn restore(&self, record: &JobRecord, transfer: &JobTransfer) {
        self.0.send_modify(|projection| {
            projection.value.durable_state = Some(durable(record.state()).into());
            projection.value.sequence += 1;
            let restored = ProgressSnapshot::restored(
                record,
                projection.value.execution_node_id.clone(),
                transfer,
            );
            transfer_fields(&mut projection.value, &restored);
            projection.ingest_sequence = Some(restored.sequence);
        });
    }

    pub(super) fn new(key: &weft_ingest::JobKey, node: &str) -> Self {
        Self(
            watch::channel(Projection {
                value: JobProgress {
                    namespace: key.namespace.clone(),
                    command_id: key.command_id.clone(),
                    execution_node_id: node.into(),
                    state: TaskState::Running.into(),
                    phase: TaskPhase::Queued.into(),
                    total_kind: TaskTotalKind::Unknown.into(),
                    p12_state: IngestState::Unobserved.into(),
                    ..Default::default()
                },
                ingest_sequence: None,

                observed_at: Instant::now(),
                focused_since: Instant::now(),

                stages: Default::default(),
            })
            .0,
        )
    }

    pub(super) fn durable(&self, record: &JobRecord) {
        self.0.send_modify(|projection| {
            projection.value.durable_state = Some(durable(record.state()).into());
            projection.value.sequence += 1;
        });
    }

    pub(super) fn requeue_before_claim(&self) {
        self.0.send_modify(|projection| {
            // The next RunHandle owns a fresh sequence. The underlying job still
            // has its previous durable state, attempt and transfer counters.
            projection.ingest_sequence = None;
            projection.value.ingest_sequence = None;
            projection.value.observation_id = None;
            projection.value.sequence_gap = None;
            projection.value.sampled_at_ms = None;
            projection.stages.interrupt();
            projection.value.state = TaskState::Running.into();
            projection.value.p12_state = IngestState::Unobserved.into();
            projection.value.stage = Default::default();
            projection.value.active_targets.clear();
            projection.value.sequence += 1;
        });
    }

    pub(super) fn draining(&self) {
        self.0.send_if_modified(|projection| {
            if projection.value.state == TaskState::Draining {
                return false;
            }
            projection.value.state = TaskState::Draining.into();
            projection.value.sequence += 1;
            true
        });
    }

    fn ingest(&self, input: ProgressSnapshot) {
        self.0.send_if_modified(|projection| {
            let current = &mut projection.value;
            if input.job.namespace != current.namespace
                || input.job.command_id != current.command_id
                || input.execution_node_id != current.execution_node_id
            {
                return false;
            }
            let previous = projection.ingest_sequence;
            if previous.is_some_and(|n| n >= input.sequence)
                || current
                    .attempt
                    .is_some_and(|n| input.attempt.is_none_or(|a| a < n))
            {
                projection.stages.sequence_event(
                    &input,
                    if previous == Some(input.sequence) {
                        "duplicate"
                    } else {
                        "out_of_order"
                    },
                    None,
                );
                return false;
            }
            current.observation_id = Some(projection.stages.observation_id.to_string());
            current.ingest_sequence = Some(input.sequence);
            current.sampled_at_ms = Some(scheduler::now_ms());
            current.sequence_gap =
                previous.map(|n| input.sequence.saturating_sub(n).saturating_sub(1));
            projection.observed_at = Instant::now();
            if current.attempt != input.attempt
                || current.target_key != input.target_key
                || current
                    .stage
                    .as_option()
                    .map(|s| (s.phase.to_i32(), s.stage_instance))
                    != input
                        .stage
                        .as_ref()
                        .map(|s| (s.phase.to_i32(), s.stage_instance))
                || current
                    .provider
                    .invocation
                    .as_option()
                    .map(|i| (&i.instance_id, i.lease_id))
                    != input
                        .provider
                        .as_ref()
                        .and_then(|p| p.invocation.as_ref())
                        .map(|i| (&i.instance_id, i.lease_id))
                || input
                    .stage
                    .as_ref()
                    .is_some_and(|s| s.completed < current.stage.completed)
            {
                projection.focused_since = projection.observed_at;
            }
            current.attempt = input.attempt;
            projection.stages.observe(&input);
            current.target_key.clone_from(&input.target_key);
            current.stage = input.stage.as_ref().map(stage).into();
            current.active_targets = extract_active_targets(&input);

            current.provider = input.provider.as_ref().map(provider).into();
            current.received_bytes = input.received_bytes;
            current.received_total = input.received_total;
            current.durable_state = input.durable_state.map(|value| durable(value).into());
            current.p12_state = match input.outcome {
                ProgressOutcome::Unobserved => IngestState::Unobserved,
                ProgressOutcome::Running => IngestState::Running,
                ProgressOutcome::Draining => IngestState::Draining,
                ProgressOutcome::Succeeded => IngestState::Succeeded,
                ProgressOutcome::Interrupted => IngestState::Interrupted,
                ProgressOutcome::Failed(_) => IngestState::Failed,
            }
            .into();
            if !matches!(
                input.outcome,
                ProgressOutcome::Unobserved | ProgressOutcome::Running
            ) {
                current.state = TaskState::Draining.into();
            }
            current.sequence += 1;
            transfer_fields(current, &input);
            projection.ingest_sequence = Some(input.sequence);
            true
        });
    }

    /// This is polled inside the admitted owner, never in a monitor task. The
    /// original wait/cancel/join future keeps its ownership and deadline.
    pub(super) async fn observe<T>(
        &self,
        mut stream: weft_ingest::ProgressStream,
        work: impl Future<Output = T>,
    ) -> T {
        self.ingest(stream.latest());
        tokio::pin!(work);
        let mut open = true;
        loop {
            tokio::select! { biased;
                result = &mut work => {
                    self.ingest(stream.latest());
                    self.draining();
                    return result;
                }
                update = stream.message(), if open => match update {
                    Some(update) => self.ingest(update),
                    None => open = false,
                },
            }
        }
    }
}

/// Latest state of one admitted execution. A slow reader observes the newest
/// value. Drop only drops observation. Re-admission needs a new
/// lookup; neither this stream nor Management stores per-frame history.
pub struct JobProgressStream {
    latest: watch::Receiver<Projection>,
    done: Option<Completion<Job>>,
    initial: bool,
    terminal: bool,
}

impl JobProgressStream {
    pub fn latest(&self) -> JobProgress {
        self.with_completion(self.latest.borrow().snapshot(Instant::now()))
    }

    fn with_completion(&self, mut value: JobProgress) -> JobProgress {
        if let Some(result) = self.done.as_ref().and_then(Owned::completed) {
            completion(&mut value, result);
        }
        value.phase = match (
            value.state.as_known(),
            value.durable_state.and_then(|s| s.as_known()),
        ) {
            (Some(TaskState::Failed), _) | (_, Some(DurableJobState::Failed)) => TaskPhase::Failed,
            (Some(TaskState::Cancelled), _) | (_, Some(DurableJobState::Cancelled)) => {
                TaskPhase::Cancelled
            }
            (Some(TaskState::Paused), _) | (_, Some(DurableJobState::Paused)) => TaskPhase::Paused,
            (Some(TaskState::Succeeded), _)
            | (Some(TaskState::Unobserved), Some(DurableJobState::Completed)) => TaskPhase::Done,
            _ => value
                .stage
                .as_option()
                .and_then(|s| s.phase.as_known())
                .unwrap_or(TaskPhase::Queued),
        }
        .into();
        value.percent = if value.phase == TaskPhase::Done {
            Some(100)
        } else {
            value.percent.map(|p| p.min(99))
        };
        value
    }

    pub async fn message(&mut self) -> Option<JobProgress> {
        if self.terminal {
            return None;
        }
        if !self.initial {
            if let Some(done) = &self.done {
                tokio::select! { biased;
                    _ = done.wait() => {},
                    changed = self.latest.changed() => { changed.ok()?; },
                }
            } else {
                self.latest.changed().await.ok()?;
            }
        }
        self.initial = false;
        let snapshot = self.latest.borrow_and_update().snapshot(Instant::now());
        let value = self.with_completion(snapshot);
        self.terminal = terminal(&value);
        Some(value)
    }
}

impl Execution {
    pub fn progress(&self) -> JobProgressStream {
        JobProgressStream {
            latest: self.progress.0.subscribe(),
            done: Some(self.done.clone()),
            initial: true,
            terminal: false,
        }
    }
}

impl Management {
    pub async fn progress(&self, command_id: &str) -> Result<JobProgress> {
        Ok(self.watch_progress(command_id).await?.latest())
    }

    pub async fn watch_progress(&self, command_id: &str) -> Result<JobProgressStream> {
        self.watch_bound_progress(command_id, None).await
    }

    /// Observe a job from a Library handle scoped to its original workspace.
    pub async fn watch_workspace_progress(
        &self,
        command_id: &str,
        space: &weft_storage::items::ItemSpaceKey,
    ) -> Result<JobProgressStream> {
        self.watch_bound_progress(command_id, Some(space)).await
    }

    async fn watch_bound_progress(
        &self,
        command_id: &str,
        space: Option<&weft_storage::items::ItemSpaceKey>,
    ) -> Result<JobProgressStream> {
        // The real binding rejects external identities and fixes namespace
        // and execution node. Do not infer a run from a persisted attempt.
        let binding = self.store.binding(command_id).await?;
        if space.is_some_and(|expected| expected != &binding.request.space) {
            return Err(Error::NotFound);
        }
        let execution = self
            .admission
            .lock()
            .expect("management admission")
            .executions
            .get(command_id)
            .cloned();
        if let Some(execution) = execution {
            return Ok(execution.progress());
        }
        let state = ProgressState::new(&binding.request.key, &binding.request.target_node);
        match self
            .ingest
            .jobs()
            .query_with_transfer(&binding.request.key)
            .await
        {
            Ok((record, transfer)) => {
                job_wire(&binding, &record, Some(&transfer))?;
                state.restore(&record, &transfer);
            }
            Err(weft_ingest::jobs::JobError::NotFound) => {}
            Err(error) => return Err(error.into()),
        }
        // A start may have been admitted while the durable query was pending.
        let execution = self
            .admission
            .lock()
            .expect("management admission")
            .executions
            .get(command_id)
            .cloned();
        if let Some(execution) = execution {
            return Ok(execution.progress());
        }
        state
            .0
            .send_modify(|projection| projection.value.state = TaskState::Unobserved.into());
        Ok(JobProgressStream {
            latest: state.0.subscribe(),
            done: None,
            initial: true,
            terminal: false,
        })
    }
}

fn transfer_fields(value: &mut JobProgress, input: &ProgressSnapshot) {
    value.bytes_done_total = input.bytes_done_total;
    value.bytes_retried = input.bytes_retried;
    value.bytes_total = input.bytes_total;
    value.total_kind = match input.total_kind {
        weft_ingest::ProgressTotalKind::Unknown | weft_ingest::ProgressTotalKind::Unspecified => {
            TaskTotalKind::Unknown
        }
        weft_ingest::ProgressTotalKind::Estimated => TaskTotalKind::Estimated,
        weft_ingest::ProgressTotalKind::Exact => TaskTotalKind::Exact,
    }
    .into();
    value.targets_done = input.targets_done;
    value.targets_known = input.targets_known;
    value.targets_final = input.targets_final;
    value.restored = input.restored;
    value.percent = input.percent.map(u32::from);
}

fn terminal(value: &JobProgress) -> bool {
    !matches!(
        value.state.as_known(),
        Some(TaskState::Running | TaskState::Draining)
    )
}

// The Shared completion includes the original task join and every RoutePermit
// release. Neither weft-ingest Succeeded nor its Completed row can enter this function.
fn completion(value: &mut JobProgress, result: std::result::Result<Job, Failure>) {
    value.sequence += 1;
    match result {
        Ok(job) => {
            let (state, durable) = match job.state.as_str() {
                "completed" => (TaskState::Succeeded, DurableJobState::Completed),
                "cancelled" => (TaskState::Cancelled, DurableJobState::Cancelled),
                "paused" => (TaskState::Paused, DurableJobState::Paused),
                "pending" => (TaskState::Paused, DurableJobState::Pending),
                "failed" => (TaskState::Failed, DurableJobState::Failed),
                _ => (TaskState::Unobserved, DurableJobState::Unspecified),
            };
            value.state = state.into();
            value.durable_state = Some(durable.into());
            value.result = Some(job_progress::Result::Job(job.into()));
        }
        Err(failure) => {
            value.state = TaskState::Failed.into();
            value.result = Some(job_progress::Result::Failure(
                (failure.connect_error().code.grpc_code() as i32).into(),
            ));
            value.error_id = Some(failure.id);
        }
    }
}

fn durable(value: JobState) -> DurableJobState {
    match value {
        JobState::Pending => DurableJobState::Pending,
        JobState::Running => DurableJobState::Running,
        JobState::Paused => DurableJobState::Paused,
        JobState::Completed => DurableJobState::Completed,
        JobState::Cancelled => DurableJobState::Cancelled,
        JobState::Failed => DurableJobState::Failed,
    }
}

fn stage(value: &weft_plugin_sdk::Progress) -> TaskStage {
    // These enums deliberately mirror the frozen protocol. Copy enum numbers
    // without inventing interpretations for unknown future values.
    TaskStage {
        stage_instance: value.stage_instance,
        phase: value.phase.to_i32().into(),
        unit: value.unit.to_i32().into(),
        total_kind: value.total_kind.to_i32().into(),
        stage_state: value.stage_state.to_i32().into(),
        completed: value.completed,
        total: value.total,
        ..Default::default()
    }
    .project_percent()
}

fn provider(value: &weft_plugin_host::ProgressUpdate) -> ProviderProgress {
    use weft_plugin_host::ProgressAvailability as A;
    ProviderProgress {
        invocation: value
            .invocation
            .as_ref()
            .map(|invocation| ProgressInvocation {
                request_id: invocation.request_id.clone(),
                attempt: invocation.attempt,
                lease_id: invocation.lease_id,
                instance_id: invocation.instance_id.clone(),
                ..Default::default()
            })
            .into(),
        sequence: value.sequence,
        stage: value.progress.as_ref().map(stage).into(),
        availability: match value.availability {
            A::Unobserved => ProviderObservationState::Unobserved,
            A::Available => ProviderObservationState::Available,
            A::Unavailable(_) => ProviderObservationState::Unavailable,
        }
        .into(),
        finished: value.finished,
        ..Default::default()
    }
}

#[cfg(test)]
mod tests;
