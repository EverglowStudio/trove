//! Latest-value projection attached to the original Management execution.
use super::*;
use buffa::Enumeration;
use std::collections::BTreeMap;
use tokio::sync::watch;
use weft_ingest::jobs::JobTransfer;
use weft_ingest::{ProgressOutcome, ProgressSnapshot};

#[derive(Clone)]
struct Projection {
    value: JobProgress,
    ingest_sequence: Option<u64>,
    stage_started_at: Option<std::time::Instant>,
    seen_active_stages: BTreeMap<String, (Option<TaskPhase>, Option<TaskStageState>)>,
    seen_summary_stages: BTreeMap<i32, (Option<String>, Option<TaskStageState>)>,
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
    };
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
                stage_started_at: None,
                seen_active_stages: BTreeMap::new(),
                seen_summary_stages: BTreeMap::new(),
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
            projection.stage_started_at = None;
            projection.seen_active_stages.clear();
            projection.seen_summary_stages.clear();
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
                || projection
                    .ingest_sequence
                    .is_some_and(|previous| previous >= input.sequence)
                || current
                    .attempt
                    .is_some_and(|previous| input.attempt.is_none_or(|attempt| attempt < previous))
            {
                return false;
            }
            current.attempt = input.attempt;
            let previous_target = current.target_key.clone();
            let previous_phase = current.stage.as_option().and_then(|s| s.phase.as_known());
            let previous_stage_state = current
                .stage
                .as_option()
                .and_then(|s| s.stage_state.as_known());
            current.target_key.clone_from(&input.target_key);
            current.stage = input.stage.as_ref().map(stage).into();
            current.active_targets = extract_active_targets(&input);

            // Emit correlated Management stage logs for per-target active slots and
            // summary stages (Discover/Publish/Cleanup) using weft-ingest's duration_ms.
            let mut logged_transition = false;
            let mut next_active = BTreeMap::new();
            for active in &input.active_targets {
                let phase = TaskPhase::from_i32(active.phase.to_i32());
                let stage_state = TaskStageState::from_i32(active.stage_state.to_i32());
                let key = (phase, stage_state);
                if projection.seen_active_stages.get(&active.target_key) != Some(&key)
                    && let Some(known_phase) = phase
                {
                    super::operations::JobLog::target_phase(
                        known_phase,
                        Some(active.target_key.as_str()),
                        stage_state.and_then(stage_state_name),
                        Some(active.received_bytes),
                        Some(active.duration_ms),
                    );
                    logged_transition = true;
                }
                next_active.insert(active.target_key.clone(), key);
            }
            projection.seen_active_stages = next_active;

            for summary in [
                input.discover_stage.as_ref(),
                input.publish_stage.as_ref(),
                input.cleanup_stage.as_ref(),
            ]
            .into_iter()
            .flatten()
            {
                let phase_i32 = summary.phase.to_i32();
                let stage_state = TaskStageState::from_i32(summary.stage_state.to_i32());
                let key = (summary.target_key.clone(), stage_state);
                if projection.seen_summary_stages.get(&phase_i32) != Some(&key) {
                    if let Some(known_phase) = TaskPhase::from_i32(phase_i32) {
                        super::operations::JobLog::target_phase(
                            known_phase,
                            summary.target_key.as_deref(),
                            stage_state.and_then(stage_state_name),
                            None,
                            Some(summary.duration_ms),
                        );
                        logged_transition = true;
                    }
                    projection.seen_summary_stages.insert(phase_i32, key);
                }
            }

            if !logged_transition
                && let Some(current_stage) = current.stage.as_option()
                && let Some(phase) = current_stage.phase.as_known()
            {
                let current_stage_state = current_stage.stage_state.as_known();
                if previous_phase != Some(phase)
                    || previous_target != current.target_key
                    || previous_stage_state != current_stage_state
                {
                    let now = std::time::Instant::now();
                    let duration_ms = projection
                        .stage_started_at
                        .map(|started| now.saturating_duration_since(started).as_millis() as u64);
                    projection.stage_started_at = Some(now);
                    let stage_state_label = current_stage_state.and_then(stage_state_name);
                    super::operations::JobLog::target_phase(
                        phase,
                        current.target_key.as_deref(),
                        stage_state_label,
                        Some(input.received_bytes),
                        duration_ms,
                    );
                }
            }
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
        self.with_completion(self.latest.borrow().value.clone())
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
        let projection = self.latest.borrow_and_update().clone();
        let value = self.with_completion(projection.value);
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

fn stage_state_name(state: TaskStageState) -> Option<&'static str> {
    match state {
        TaskStageState::Running => Some("active"),
        TaskStageState::Finished => Some("completed"),
        TaskStageState::Reused => Some("reused"),
        TaskStageState::Unspecified => None,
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
