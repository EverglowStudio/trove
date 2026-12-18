//! Latest-value projection attached to the original Management execution.
use super::*;
use crate::progress_meter::{
    DurableJobTotals, ExecutionPath, JobMeterSnapshot, ObservationMeta, ProgressMeter,
    StageSnapshot, TargetMeterSnapshot, TargetObservation,
};
use buffa::Enumeration;
use std::time::Instant;
use tokio::sync::watch;
use weft_ingest::jobs::JobTransfer;
use weft_ingest::{ProgressOutcome, ProgressSnapshot};

/// Periodic server-side sampling & liveness heartbeat cadence while an active run is alive.
/// Keeps healthy 0 B/s stalls clearly live under the 1s client disconnect budget while
/// genuine stream silence/disconnect is still detected within 1s.
pub(super) const LIVE_HEARTBEAT_INTERVAL: Duration = Duration::from_millis(500);
const LIVE_HEARTBEAT_MIN_GAP: Duration = Duration::from_millis(250);

struct Projection {
    value: JobProgress,
    ingest_sequence: Option<u64>,
    observed_at: Instant,
    focused_since: Instant,
    last_emitted_at: tokio::time::Instant,
    stages: super::operations::StageLog,
    meter: ProgressMeter,
    last_meter_snapshot: Option<JobMeterSnapshot>,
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
                None
            } else {
                value
                    .stage
                    .as_option_mut()
                    .and_then(|s| s.source(now.saturating_duration_since(self.focused_since)))
            }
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
        if !(value.active_targets.is_empty()
            && (value.provider.finished
                || value.provider.availability == ProviderObservationState::Unavailable))
        {
            value.source_download = source.into();
        }
        let meter_snap = self.meter.snapshot();
        apply_meter_to_progress(&mut value, &meter_snap);
        value
    }
}

fn task_phase_from_proto(raw: i32) -> TaskPhase {
    TaskPhase::from_i32(raw).unwrap_or(TaskPhase::Unspecified)
}

fn task_unit_from_proto(raw: i32) -> TaskUnit {
    TaskUnit::from_i32(raw).unwrap_or(TaskUnit::Unspecified)
}

fn task_total_kind_from_proto(raw: i32) -> TaskTotalKind {
    TaskTotalKind::from_i32(raw).unwrap_or(TaskTotalKind::Unknown)
}

fn task_stage_state_from_proto(raw: i32) -> TaskStageState {
    TaskStageState::from_i32(raw).unwrap_or(TaskStageState::Running)
}

fn apply_meter_to_progress(value: &mut JobProgress, snap: &JobMeterSnapshot) {
    value.generation = snap.generation;
    value.stage_instance = snap.stage_instance;
    value.bytes_retried = value.bytes_retried.max(snap.bytes_retried);
    value.rate_per_sec = snap.rate_per_sec;
    value.eta_seconds = snap.eta_seconds;
    value.eta_basis.clone_from(&snap.eta_basis);
    value.waiting_reason = snap.waiting_reason.into();
    value.observation_stale = snap.observation_stale;
    value.exact_percent = snap.exact_percent;
    value.stage_meters = snap.stage_meters.iter().map(StageSnapshot::to_wire).collect();
    for active in &mut value.active_targets {
        if let Some(target) = snap.targets.get(&active.target_key) {
            apply_target_meter_to_active(active, target);
        }
    }
}

fn durable_totals_from_snapshot(input: &ProgressSnapshot) -> DurableJobTotals {
    let total_kind = match input.total_kind {
        weft_ingest::ProgressTotalKind::Unknown | weft_ingest::ProgressTotalKind::Unspecified => {
            TaskTotalKind::Unknown
        }
        weft_ingest::ProgressTotalKind::Estimated => TaskTotalKind::Estimated,
        weft_ingest::ProgressTotalKind::Exact => TaskTotalKind::Exact,
    };
    DurableJobTotals {
        bytes_done_total: input.bytes_done_total,
        bytes_total: input.bytes_total,
        total_kind,
        targets_known: input.targets_known,
        targets_done: input.targets_done,
        targets_final: input.targets_final,
    }
}

fn apply_target_meter_to_active(active: &mut ActiveTargetProgress, target: &TargetMeterSnapshot) {
    active.attempt = target.attempt;
    active.stage_instance = target.stage_instance;
    active.observation_id.clone_from(&target.observation_id);
    active.sequence = target.sequence;
    active.generation = target.generation;
    active.bytes_retried = target.bytes_retried;
    active.total_kind = target.total_kind.into();
    active.rate_per_sec = target.rate_per_sec;
    active.eta_seconds = target.eta_seconds;
    active.eta_basis.clone_from(&target.eta_basis);
    active.waiting_reason = target.waiting_reason.into();
    active.observation_stale = target.observation_stale;
    if let Some(active_stage) = active.stage.as_option_mut() {
        let active_phase = active_stage
            .phase
            .as_known()
            .unwrap_or(TaskPhase::Unspecified);
        let active_unit = active_stage.unit.as_known().unwrap_or(TaskUnit::Unspecified);
        // Strictly project the `(active_phase, active_unit)` stage's own `stage_instance`
        // without falling back across phases.
        let stage_instance = target
            .stage_meters
            .iter()
            .find(|stage| stage.phase == active_phase && stage.unit == active_unit)
            .map_or(0, |stage| stage.stage_instance);
        active_stage.stage_instance = stage_instance;
        active.stage_instance = stage_instance;
    }
    active.stage_meters = target
        .stage_meters
        .iter()
        .map(StageSnapshot::to_wire)
        .collect();
}

pub(crate) fn apply_target_meter_to_job_target(
    wire: &mut JobTarget,
    target: &TargetMeterSnapshot,
) {
    wire.attempt = target.attempt;
    wire.stage_instance = target.stage_instance;
    wire.observation_id.clone_from(&target.observation_id);
    wire.sequence = target.sequence;
    wire.generation = target.generation;
    wire.bytes_retried = target.bytes_retried;
    wire.total_kind = target.total_kind.into();
    wire.rate_per_sec = target.rate_per_sec;
    wire.eta_seconds = target.eta_seconds;
    wire.eta_basis.clone_from(&target.eta_basis);
    wire.waiting_reason = target.waiting_reason.into();
    wire.phase = target.phase.into();
    wire.unit = target.unit.into();
    wire.completed = target.completed;
    wire.total = target.total;
    wire.percent = target.percent;
    wire.observation_stale = target.observation_stale;
    wire.stage_meters = target
        .stage_meters
        .iter()
        .map(StageSnapshot::to_wire)
        .collect();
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
    pub(super) fn meter_snapshot(&self) -> JobMeterSnapshot {
        self.0.borrow().meter.snapshot()
    }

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
            projection.last_emitted_at = tokio::time::Instant::now();
            let restored = ProgressSnapshot::restored(
                record,
                projection.value.execution_node_id.clone(),
                transfer,
            );
            transfer_fields(&mut projection.value, &restored);
            projection.ingest_sequence = Some(restored.sequence);
            projection
                .meter
                .sync_durable_totals(durable_totals_from_snapshot(&restored));
            let meter_snap = projection.meter.snapshot();
            apply_meter_to_progress(&mut projection.value, &meter_snap);
            projection.last_meter_snapshot = Some(meter_snap);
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
                    generation: 1,
                    waiting_reason: ProgressWaitingReason::Queued.into(),
                    observation_status: ProgressObservationStatus::Live.into(),
                    ..Default::default()
                },
                ingest_sequence: None,

                observed_at: Instant::now(),
                focused_since: Instant::now(),
                last_emitted_at: tokio::time::Instant::now(),

                stages: Default::default(),
                meter: ProgressMeter::tokio(ExecutionPath::LocalImport),
                last_meter_snapshot: None,
            })
            .0,
        )
    }

    pub(super) fn durable(&self, record: &JobRecord) {
        self.0.send_modify(|projection| {
            projection.value.durable_state = Some(durable(record.state()).into());
            projection.value.sequence += 1;
            projection.last_emitted_at = tokio::time::Instant::now();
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
            projection.last_emitted_at = tokio::time::Instant::now();
            projection.stages.interrupt();
            projection
                .meter
                .bump_generation(projection.stages.observation_id.to_string());
            projection.last_meter_snapshot = None;
            projection.value.state = TaskState::Running.into();
            projection.value.p12_state = IngestState::Unobserved.into();
            projection.value.observation_status = ProgressObservationStatus::Live.into();
            projection.value.stage = Default::default();
            projection.value.active_targets.clear();
            projection.value.sequence += 1;
        });
    }

    pub(super) fn sample_tick(&self) {
        self.0.send_if_modified(|projection| {
            let state = projection.value.state.as_known();
            if !matches!(state, Some(TaskState::Running | TaskState::Draining)) {
                return false;
            }
            if state == Some(TaskState::Running) {
                projection.meter.sample_tick();
            }
            let after = projection.meter.snapshot();
            let now = tokio::time::Instant::now();
            let elapsed = now.saturating_duration_since(projection.last_emitted_at);
            let meter_changed = projection.last_meter_snapshot.as_ref() != Some(&after);
            let heartbeat_due = elapsed >= LIVE_HEARTBEAT_MIN_GAP;
            if !meter_changed && !heartbeat_due {
                return false;
            }
            projection.value.sequence += 1;
            let wall_ms = scheduler::now_ms();
            let elapsed_ms = i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX);
            projection.value.sampled_at_ms = Some(match projection.value.sampled_at_ms {
                Some(prev) => wall_ms.max(prev.saturating_add(elapsed_ms.max(1))),
                None => wall_ms,
            });
            projection.last_emitted_at = now;
            apply_meter_to_progress(&mut projection.value, &after);
            projection.last_meter_snapshot = Some(after);
            true
        });
    }

    pub(super) fn draining(&self) {
        self.0.send_if_modified(|projection| {
            if projection.value.state == TaskState::Draining {
                return false;
            }
            projection.value.state = TaskState::Draining.into();
            projection.value.sequence += 1;
            projection.last_emitted_at = tokio::time::Instant::now();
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
            let now = tokio::time::Instant::now();
            let wall_ms = scheduler::now_ms();
            let elapsed_ms = i64::try_from(
                now.saturating_duration_since(projection.last_emitted_at)
                    .as_millis(),
            )
            .unwrap_or(i64::MAX);
            current.observation_id = Some(projection.stages.observation_id.to_string());
            current.ingest_sequence = Some(input.sequence);
            current.sampled_at_ms = Some(match current.sampled_at_ms {
                Some(prev) => wall_ms.max(prev.saturating_add(elapsed_ms)),
                None => wall_ms,
            });
            projection.last_emitted_at = now;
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
            feed_meter(
                &mut projection.meter,
                &input,
                &projection.stages.observation_id.to_string(),
            );
            let meter_snap = projection.meter.snapshot();
            apply_meter_to_progress(current, &meter_snap);
            projection.last_meter_snapshot = Some(meter_snap);
            true
        });
    }

    /// Run `work` while ticking periodic progress sampling and liveness heartbeats on
    /// `LIVE_HEARTBEAT_INTERVAL` across the entire live execution lifecycle (admission, scratch
    /// wait, capacity backoff, ingest, draining, post-ingest publication, and placement).
    pub(super) async fn drive_heartbeats<T>(&self, work: impl Future<Output = T>) -> T {
        tokio::pin!(work);
        let mut sampler = tokio::time::interval(LIVE_HEARTBEAT_INTERVAL);
        sampler.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        sampler.tick().await;
        loop {
            tokio::select! { biased;
                result = &mut work => return result,
                _ = sampler.tick() => {
                    self.sample_tick();
                }
            }
        }
    }

    /// This is polled inside the admitted owner, never in a monitor task. The
    /// original wait/cancel/join future keeps its ownership and deadline.
    pub(super) async fn observe<T>(
        &self,
        stream: weft_ingest::ProgressStream,
        work: impl Future<Output = T>,
    ) -> T {
        self.observe_source(stream, work).await
    }

    async fn observe_source<S, T>(&self, mut stream: S, work: impl Future<Output = T>) -> T
    where
        S: ProgressSource,
    {
        self.ingest(stream.latest());
        tokio::pin!(work);
        let mut open = true;
        let mut sampler = tokio::time::interval(LIVE_HEARTBEAT_INTERVAL);
        sampler.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        // Consume the immediate t=0 tick so periodic sampling and liveness heartbeats run on cadence.
        sampler.tick().await;
        loop {
            tokio::select! { biased;
                result = &mut work => {
                    self.ingest(stream.latest());
                    self.draining();
                    return result;
                }
                update = stream.next_message(), if open => match update {
                    Some(update) => self.ingest(update),
                    None => open = false,
                },
                _ = sampler.tick() => {
                    self.sample_tick();
                }
            }
        }
    }
}

trait ProgressSource {
    fn latest(&self) -> ProgressSnapshot;
    fn next_message(&mut self) -> impl Future<Output = Option<ProgressSnapshot>> + Send;
}

impl ProgressSource for weft_ingest::ProgressStream {
    fn latest(&self) -> ProgressSnapshot {
        weft_ingest::ProgressStream::latest(self)
    }

    fn next_message(&mut self) -> impl Future<Output = Option<ProgressSnapshot>> + Send {
        self.message()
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
            value.observation_status = ProgressObservationStatus::Completed.into();
            value.observation_stale = false;
        } else {
            value.observation_status = match value.state.as_known() {
                Some(TaskState::Running | TaskState::Draining) => ProgressObservationStatus::Live,
                Some(TaskState::Unobserved) => ProgressObservationStatus::InactiveUnobserved,
                Some(
                    TaskState::Succeeded
                    | TaskState::Cancelled
                    | TaskState::Paused
                    | TaskState::Failed,
                ) => ProgressObservationStatus::Completed,
                _ => ProgressObservationStatus::InactiveUnobserved,
            }
            .into();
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
        if value.phase == TaskPhase::Done {
            value.exact_percent = Some(100.0);
            value.eta_seconds = Some(0);
            value.rate_per_sec = None;
            value.waiting_reason = ProgressWaitingReason::None.into();
            value.observation_stale = false;
        } else if matches!(
            value.phase.as_known(),
            Some(TaskPhase::Paused | TaskPhase::Cancelled | TaskPhase::Failed)
        ) {
            value.exact_percent = value.exact_percent.map(|p| p.min(99.0));
            value.eta_seconds = None;
            value.rate_per_sec = None;
            value.waiting_reason = if value.phase == TaskPhase::Paused {
                ProgressWaitingReason::Paused
            } else {
                ProgressWaitingReason::None
            }
            .into();
            if value.state == TaskState::Unobserved {
                value.observation_stale = false;
            }
        } else if value.state == TaskState::Unobserved {
            value.exact_percent = value.exact_percent.map(|p| p.min(99.0));
            value.eta_seconds = None;
            value.rate_per_sec = None;
            if value.durable_state == Some(DurableJobState::Running.into()) {
                // Durably Running with no active local execution (e.g. after daemon restart
                // or running on another node): surface stale/disconnected status without
                // claiming live attachment.
                value.waiting_reason = ProgressWaitingReason::Disconnected.into();
                value.observation_stale = true;
            } else {
                // Normal pending/unstarted inactive job: not a transport disconnect.
                value.waiting_reason = ProgressWaitingReason::Queued.into();
                value.observation_stale = false;
            }
        } else {
            value.exact_percent = value.exact_percent.map(|p| p.min(99.0));
        }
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

    pub(crate) fn meter_snapshot(&self) -> JobMeterSnapshot {
        self.progress.meter_snapshot()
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
        state.0.send_modify(|projection| {
            projection.value.state = TaskState::Unobserved.into();
            projection.value.observation_status =
                ProgressObservationStatus::InactiveUnobserved.into();
        });
        Ok(JobProgressStream {
            latest: state.0.subscribe(),
            done: None,
            initial: true,
            terminal: false,
        })
    }
}

fn feed_meter(meter: &mut ProgressMeter, input: &ProgressSnapshot, observation_id: &str) {
    meter.sync_durable_totals(durable_totals_from_snapshot(input));
    let generation = meter.snapshot().generation;
    let attempt = u32::try_from(input.attempt.unwrap_or(1)).unwrap_or(u32::MAX);
    let focused_stage = input.stage.as_ref().map(|s| {
        (
            task_phase_from_proto(s.phase.to_i32()),
            task_unit_from_proto(s.unit.to_i32()),
            s.stage_instance,
        )
    });
    let focused_stage_instance = focused_stage.map_or(0, |(_, _, instance)| instance);
    let meta = ObservationMeta {
        attempt,
        stage_instance: focused_stage_instance,
        observation_id: observation_id.to_owned(),
        sequence: input.sequence,
        generation,
    };

    if !input.active_targets.is_empty() {
        let mut observations = Vec::with_capacity(input.active_targets.len() * 2);
        for slot in &input.active_targets {
            let phase = task_phase_from_proto(slot.phase.to_i32());
            let unit = task_unit_from_proto(slot.unit.to_i32());
            let total_kind = task_total_kind_from_proto(slot.total_kind.to_i32());
            let stage_state = task_stage_state_from_proto(slot.stage_state.to_i32());
            // Each `(target_key, phase, unit)` preserves its own stage_instance independently.
            // Never borrow another target's focused stage_instance when focus moves away.
            let stage_instance = if input.target_key.as_deref() == Some(slot.target_key.as_str())
                && focused_stage.is_some_and(|(fp, fu, _)| fp == phase && fu == unit)
            {
                focused_stage_instance
            } else {
                meter.target_stage_instance(&slot.target_key, phase, unit)
            };
            let target_meta = ObservationMeta {
                stage_instance,
                ..meta.clone()
            };
            observations.push(TargetObservation {
                target_key: slot.target_key.clone(),
                phase,
                unit,
                stage_state,
                completed: slot.completed,
                total: slot.total,
                total_kind,
                meta: target_meta,
                waiting: if stage_state == TaskStageState::Reused {
                    ProgressWaitingReason::Reused
                } else {
                    ProgressWaitingReason::None
                },
            });
            // Track concurrent writer receipts separately from provider download stages so
            // identical bytes are never summed across parallel stages and stage instances stay
            // isolated per `(phase, unit)`.
            if slot.received_bytes > 0 && phase != TaskPhase::Transfer {
                let recv_kind = if slot.received_total.is_some() {
                    TaskTotalKind::Exact
                } else {
                    TaskTotalKind::Unknown
                };
                let transfer_stage_instance =
                    if input.target_key.as_deref() == Some(slot.target_key.as_str())
                        && focused_stage.is_some_and(|(fp, fu, _)| {
                            fp == TaskPhase::Transfer && fu == TaskUnit::Bytes
                        })
                    {
                        focused_stage_instance
                    } else {
                        meter.target_stage_instance(
                            &slot.target_key,
                            TaskPhase::Transfer,
                            TaskUnit::Bytes,
                        )
                    };
                observations.push(TargetObservation {
                    target_key: slot.target_key.clone(),
                    phase: TaskPhase::Transfer,
                    unit: TaskUnit::Bytes,
                    stage_state: TaskStageState::Running,
                    completed: slot.received_bytes,
                    total: slot.received_total,
                    total_kind: recv_kind,
                    meta: ObservationMeta {
                        stage_instance: transfer_stage_instance,
                        ..meta.clone()
                    },
                    waiting: ProgressWaitingReason::None,
                });
            }
        }
        meter.observe_frame(meta, observations);
        return;
    }

    if let Some(s) = &input.stage {
        let phase = task_phase_from_proto(s.phase.to_i32());
        let unit = task_unit_from_proto(s.unit.to_i32());
        let total_kind = task_total_kind_from_proto(s.total_kind.to_i32());
        let stage_state = task_stage_state_from_proto(s.stage_state.to_i32());
        if let Some(target_key) = &input.target_key {
            let mut observations = vec![TargetObservation {
                target_key: target_key.clone(),
                phase,
                unit,
                stage_state,
                completed: s.completed,
                total: s.total,
                total_kind,
                meta: meta.clone(),
                waiting: if stage_state == TaskStageState::Reused {
                    ProgressWaitingReason::Reused
                } else {
                    ProgressWaitingReason::None
                },
            }];
            if input.received_bytes > 0 && phase != TaskPhase::Transfer {
                let recv_kind = if input.received_total.is_some() {
                    TaskTotalKind::Exact
                } else {
                    TaskTotalKind::Unknown
                };
                let transfer_stage_instance = meter.target_stage_instance(
                    target_key,
                    TaskPhase::Transfer,
                    TaskUnit::Bytes,
                );
                observations.push(TargetObservation {
                    target_key: target_key.clone(),
                    phase: TaskPhase::Transfer,
                    unit: TaskUnit::Bytes,
                    stage_state: TaskStageState::Running,
                    completed: input.received_bytes,
                    total: input.received_total,
                    total_kind: recv_kind,
                    meta: ObservationMeta {
                        stage_instance: transfer_stage_instance,
                        ..meta.clone()
                    },
                    waiting: ProgressWaitingReason::None,
                });
            }
            meter.observe_frame(meta, observations);
        } else {
            meter.observe_pre_target_stage(
                phase,
                unit,
                stage_state,
                s.completed,
                s.total,
                total_kind,
                meta,
            );
        }
    } else if let Some(target_key) = &input.target_key
        && input.received_bytes > 0
    {
        let recv_kind = if input.received_total.is_some() {
            TaskTotalKind::Exact
        } else {
            TaskTotalKind::Unknown
        };
        meter.observe_target(TargetObservation {
            target_key: target_key.clone(),
            phase: TaskPhase::Transfer,
            unit: TaskUnit::Bytes,
            stage_state: TaskStageState::Running,
            completed: input.received_bytes,
            total: input.received_total,
            total_kind: recv_kind,
            meta,
            waiting: ProgressWaitingReason::None,
        });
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
