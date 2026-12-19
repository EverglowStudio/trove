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
/// Cadence at which a delegated executor emits live progress or stall liveness heartbeats.
pub const DELEGATED_REPORT_INTERVAL: Duration = LIVE_HEARTBEAT_INTERVAL;
/// Silence threshold after which NAS marks a delegated run's live observation as disconnected
/// (distinct from normal completion and distinct from `InactiveUnobserved`).
pub const DELEGATED_DISCONNECT_TIMEOUT: Duration = Duration::from_secs(3);

pub(crate) fn is_delegated_target_terminal(obs: &DelegatedTargetStageObservation) -> bool {
    matches!(
        obs.target_status.as_known(),
        Some(TaskState::Succeeded | TaskState::Failed | TaskState::Cancelled)
    ) || matches!(
        obs.phase.as_known(),
        Some(TaskPhase::Done | TaskPhase::Failed | TaskPhase::Cancelled)
    ) || (obs.stage_state == TaskStageState::Finished
        && matches!(
            obs.phase.as_known(),
            Some(TaskPhase::Publish | TaskPhase::Cleanup | TaskPhase::Done)
        ))
}

const MAX_DELEGATED_TARGET_NAMES: usize = 512;

struct Projection {
    value: JobProgress,
    ingest_sequence: Option<u64>,
    observed_at: Instant,
    focused_since: Instant,
    last_emitted_at: tokio::time::Instant,
    stages: super::operations::StageLog,
    meter: ProgressMeter,
    last_meter_snapshot: Option<JobMeterSnapshot>,
    delegated_last_report_at: Option<tokio::time::Instant>,
    delegated_disconnected: bool,
    delegated_attempt: Option<u64>,
    delegated_worker_node_id: Option<String>,
    delegated_last_sequence: u64,
    delegated_observation_id: String,
    delegated_target_names: BTreeMap<String, String>,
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
        if meter_snap.observation_stale {
            if let Some(sd) = value.source_download.as_option_mut() {
                sd.bytes_per_second = None;
            }
            if let Some(st) = value.stage.as_option_mut() {
                st.source_bytes_per_second = None;
            }
            for active in &mut value.active_targets {
                if let Some(st) = active.stage.as_option_mut() {
                    st.source_bytes_per_second = None;
                }
            }
        }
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
        Self::new_with_path(key, node, ExecutionPath::LocalImport)
    }

    pub(super) fn new_with_path(
        key: &weft_ingest::JobKey,
        node: &str,
        path: ExecutionPath,
    ) -> Self {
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
                meter: ProgressMeter::tokio(path),
                last_meter_snapshot: None,
                delegated_last_report_at: None,
                delegated_disconnected: false,
                delegated_attempt: None,
                delegated_worker_node_id: None,
                delegated_last_sequence: 0,
                delegated_observation_id: String::new(),
                delegated_target_names: BTreeMap::new(),
            })
            .0,
        )
    }

    pub(super) fn new_delegated(
        key: &weft_ingest::JobKey,
        target_node: &str,
        worker_node_id: &str,
        attempt: u64,
        record: &JobRecord,
        transfer: &JobTransfer,
    ) -> Self {
        let state = Self::new_with_path(key, target_node, ExecutionPath::MacProxy);
        state.rebind_delegated_attempt(worker_node_id, attempt, record, transfer, false);
        state
    }

    pub(super) fn rebind_delegated_attempt(
        &self,
        worker_node_id: &str,
        attempt: u64,
        record: &JobRecord,
        transfer: &JobTransfer,
        bump_generation: bool,
    ) {
        self.0.send_modify(|projection| {
            let now = tokio::time::Instant::now();
            projection.delegated_last_report_at = Some(now);
            projection.delegated_disconnected = false;
            projection.delegated_attempt = Some(attempt);
            projection.delegated_worker_node_id = Some(worker_node_id.to_owned());
            projection.delegated_last_sequence = 0;
            projection.delegated_observation_id.clear();
            projection.observed_at = Instant::now();
            projection.focused_since = projection.observed_at;
            projection.last_emitted_at = now;
            if bump_generation {
                projection.stages.interrupt();
                let next_gen = projection.meter.snapshot().generation.saturating_add(1);
                projection.meter.mark_resumed(Some(next_gen));
                projection.value.active_targets.clear();
                projection.value.stage = Default::default();
            }
            let restored = ProgressSnapshot::restored(
                record,
                projection.value.execution_node_id.clone(),
                transfer,
            );
            transfer_fields(&mut projection.value, &restored);
            projection.value.restored = false;
            projection.value.attempt = Some(attempt);
            projection.value.durable_state = Some(DurableJobState::Running.into());
            projection.value.p12_state = IngestState::Running.into();
            projection.value.state = TaskState::Running.into();
            projection.value.observation_status = ProgressObservationStatus::Live.into();
            projection.value.sequence += 1;
            let wall_ms = scheduler::now_ms();
            projection.value.sampled_at_ms = Some(match projection.value.sampled_at_ms {
                Some(prev) => wall_ms.max(prev.saturating_add(1)),
                None => wall_ms,
            });
            projection
                .meter
                .sync_durable_totals(durable_totals_from_snapshot(&restored));
            let meter_snap = projection.meter.snapshot();
            apply_meter_to_progress(&mut projection.value, &meter_snap);
            if let Some(p) = meter_snap.percent {
                projection.value.percent = Some(p);
            }
            projection.last_meter_snapshot = Some(meter_snap);
        });
    }

    pub(super) fn sync_delegated_durable(
        &self,
        record: &JobRecord,
        transfer: &JobTransfer,
        touch_liveness: bool,
    ) {
        self.0.send_if_modified(|projection| {
            let state = projection.value.state.as_known();
            if !matches!(state, Some(TaskState::Running | TaskState::Draining)) {
                return false;
            }
            let now = tokio::time::Instant::now();
            if touch_liveness {
                projection.delegated_last_report_at = Some(now);
                if projection.delegated_disconnected {
                    projection.delegated_disconnected = false;
                    projection.meter.mark_resumed(None);
                }
            }
            let restored = ProgressSnapshot::restored(
                record,
                projection.value.execution_node_id.clone(),
                transfer,
            );
            let prev_done = projection.value.bytes_done_total;
            let prev_retried = projection.value.bytes_retried;
            let prev_known = projection.value.targets_known;
            let prev_targets_done = projection.value.targets_done;
            transfer_fields(&mut projection.value, &restored);
            projection.value.restored = false;
            projection.value.bytes_done_total = projection.value.bytes_done_total.max(prev_done);
            projection.value.bytes_retried = projection.value.bytes_retried.max(prev_retried);
            projection.value.targets_known = projection.value.targets_known.max(prev_known);
            projection.value.targets_done = projection.value.targets_done.max(prev_targets_done);
            projection.value.durable_state = Some(durable(record.state()).into());
            projection
                .meter
                .sync_durable_totals(durable_totals_from_snapshot(&restored));
            let meter_snap = projection.meter.snapshot();
            apply_meter_to_progress(&mut projection.value, &meter_snap);
            if let Some(p) = meter_snap.percent {
                projection.value.percent = Some(p);
            }
            projection.value.sequence += 1;
            let wall_ms = scheduler::now_ms();
            projection.value.sampled_at_ms = Some(match projection.value.sampled_at_ms {
                Some(prev) => wall_ms.max(prev.saturating_add(1)),
                None => wall_ms,
            });
            projection.last_emitted_at = now;
            projection.last_meter_snapshot = Some(meter_snap);
            true
        });
    }

    pub(super) fn ingest_delegated(
        &self,
        report: &DelegatedProgressReport,
        durable_state: Option<(&JobRecord, &JobTransfer)>,
    ) -> ReportDelegatedProgressResponse {
        let mut response = ReportDelegatedProgressResponse {
            accepted: false,
            sequence: 0,
            generation: 0,
            ..Default::default()
        };
        self.0.send_if_modified(|projection| {
            let state = projection.value.state.as_known();
            if !matches!(state, Some(TaskState::Running | TaskState::Draining)) {
                response.sequence = projection.value.sequence;
                response.generation = projection.meter.snapshot().generation;
                return false;
            }
            if projection.value.command_id != report.command_id
                || projection
                    .delegated_attempt
                    .is_some_and(|a| report.attempt < a)
                || projection
                    .delegated_worker_node_id
                    .as_deref()
                    .is_some_and(|w| {
                        !report.execution_node_id.is_empty() && w != report.execution_node_id
                    })
            {
                response.sequence = projection.value.sequence;
                response.generation = projection.meter.snapshot().generation;
                return false;
            }
            let incoming_obs = report.observation_id.as_str();
            if !incoming_obs.is_empty() && projection.meter.is_observation_retired(incoming_obs) {
                response.sequence = projection.value.sequence;
                response.generation = projection.meter.snapshot().generation;
                return false;
            }
            let new_attempt = projection
                .delegated_attempt
                .is_none_or(|a| report.attempt > a);
            let new_obs = !incoming_obs.is_empty()
                && !projection.delegated_observation_id.is_empty()
                && incoming_obs != projection.delegated_observation_id;
            if !new_attempt
                && !new_obs
                && report.sequence != 0
                && report.sequence <= projection.delegated_last_sequence
            {
                response.sequence = projection.value.sequence;
                response.generation = projection.meter.snapshot().generation;
                return false;
            }

            let now = tokio::time::Instant::now();
            let was_disconnected = projection.delegated_disconnected;
            projection.delegated_last_report_at = Some(now);
            projection.delegated_disconnected = false;
            projection.observed_at = Instant::now();
            if was_disconnected {
                projection.meter.mark_resumed(None);
            }

            let mut totals = if let Some((record, transfer)) = durable_state {
                let restored = ProgressSnapshot::restored(
                    record,
                    projection.value.execution_node_id.clone(),
                    transfer,
                );
                let dt = durable_totals_from_snapshot(&restored);
                projection.value.bytes_done_total =
                    projection.value.bytes_done_total.max(dt.bytes_done_total);
                projection.value.bytes_retried =
                    projection.value.bytes_retried.max(restored.bytes_retried);
                if dt.bytes_total.is_some() {
                    projection.value.bytes_total = dt.bytes_total;
                    projection.value.total_kind = dt.total_kind.into();
                }
                projection.value.targets_known =
                    projection.value.targets_known.max(dt.targets_known);
                projection.value.targets_done = projection.value.targets_done.max(dt.targets_done);
                projection.value.targets_final = projection.value.targets_final || dt.targets_final;
                Some(dt)
            } else {
                None
            };

            let report_total_kind = report
                .total_kind
                .as_known()
                .filter(|k| *k != TaskTotalKind::Unspecified);
            let report_has_totals = report.targets_known.is_some()
                || report.targets_done.is_some()
                || report.targets_final.is_some()
                || report.bytes_done_total.is_some()
                || report.bytes_total.is_some()
                || matches!(
                    report_total_kind,
                    Some(TaskTotalKind::Exact | TaskTotalKind::Estimated)
                );
            if report_has_totals {
                let mut merged = totals.unwrap_or(DurableJobTotals {
                    bytes_done_total: projection.value.bytes_done_total,
                    bytes_total: projection.value.bytes_total,
                    total_kind: projection
                        .value
                        .total_kind
                        .as_known()
                        .unwrap_or(TaskTotalKind::Unknown),
                    targets_known: projection.value.targets_known,
                    targets_done: projection.value.targets_done,
                    targets_final: projection.value.targets_final,
                });
                if let Some(done) = report.bytes_done_total {
                    merged.bytes_done_total = merged.bytes_done_total.max(done);
                }
                if let Some(total) = report.bytes_total {
                    merged.bytes_total = Some(
                        merged
                            .bytes_total
                            .map_or(total, |existing| existing.max(total)),
                    );
                }
                if let Some(kind) = report_total_kind {
                    // Never let an unset/Unknown delegated reporter downgrade a known
                    // durable Exact or Estimated job total.
                    let preserve_known = matches!(
                        merged.total_kind,
                        TaskTotalKind::Exact | TaskTotalKind::Estimated
                    ) && kind == TaskTotalKind::Unknown;
                    if !preserve_known {
                        merged.total_kind = kind;
                    }
                }
                if let Some(known) = report.targets_known {
                    merged.targets_known = merged.targets_known.max(known);
                }
                if let Some(done) = report.targets_done {
                    merged.targets_done = merged.targets_done.max(done);
                }
                if let Some(final_) = report.targets_final {
                    merged.targets_final = merged.targets_final || final_;
                }
                projection.value.bytes_done_total = merged.bytes_done_total;
                projection.value.bytes_total = merged.bytes_total;
                projection.value.total_kind = merged.total_kind.into();
                projection.value.targets_known = merged.targets_known;
                projection.value.targets_done = merged.targets_done;
                projection.value.targets_final = merged.targets_final;
                totals = Some(merged);
            }
            if let Some(dt) = totals {
                projection.meter.sync_durable_totals(dt);
            }

            let obs_id = if !incoming_obs.is_empty() {
                incoming_obs.to_owned()
            } else if !projection.delegated_observation_id.is_empty() {
                projection.delegated_observation_id.clone()
            } else {
                projection.stages.observation_id.to_string()
            };

            let generation = projection.meter.snapshot().generation;
            let attempt_u32 = u32::try_from(report.attempt).unwrap_or(u32::MAX);
            let meter_seq = if report.sequence != 0 {
                report.sequence
            } else {
                projection.meter.snapshot().sequence.saturating_add(1)
            };

            let heartbeat_only =
                report.heartbeat_only || (report.targets.is_empty() && report.run_stage.is_unset());
            if heartbeat_only {
                let hb_meta = ObservationMeta {
                    attempt: attempt_u32,
                    stage_instance: 0,
                    observation_id: obs_id.clone(),
                    sequence: meter_seq,
                    generation,
                };
                if !projection.meter.observe_heartbeat(&hb_meta) {
                    response.sequence = projection.value.sequence;
                    response.generation = projection.meter.snapshot().generation;
                    return false;
                }
                projection.delegated_attempt = Some(report.attempt);
                projection.delegated_observation_id.clone_from(&obs_id);
                if new_attempt || new_obs || report.sequence != 0 {
                    projection.delegated_last_sequence = report.sequence;
                }
                let meter_snap = projection.meter.snapshot();
                let current = &mut projection.value;
                current.attempt = Some(report.attempt);
                current.observation_id = Some(obs_id);
                current.durable_state = Some(DurableJobState::Running.into());
                current.p12_state = IngestState::Running.into();
                current.state = TaskState::Running.into();
                current.observation_status = ProgressObservationStatus::Live.into();
                current.restored = false;
                current.sequence += 1;
                let elapsed = now.saturating_duration_since(projection.last_emitted_at);
                let wall_ms = scheduler::now_ms();
                let elapsed_ms = i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX);
                current.sampled_at_ms = Some(match current.sampled_at_ms {
                    Some(prev) => wall_ms.max(prev.saturating_add(elapsed_ms.max(1))),
                    None => wall_ms,
                });
                projection.last_emitted_at = now;
                apply_meter_to_progress(current, &meter_snap);
                if let Some(p) = meter_snap.percent {
                    current.percent = Some(p);
                }
                response.accepted = true;
                response.sequence = current.sequence;
                response.generation = meter_snap.generation;
                projection.last_meter_snapshot = Some(meter_snap);
                return true;
            }

            let accepted = if !report.targets.is_empty() {
                let explicit_transfer_targets: std::collections::BTreeSet<&str> = report
                    .targets
                    .iter()
                    .filter(|obs| {
                        obs.phase.as_known() == Some(TaskPhase::Transfer)
                            && obs.unit.as_known() == Some(TaskUnit::Bytes)
                    })
                    .map(|obs| obs.target_key.as_str())
                    .collect();
                let focused_stage_instance = report
                    .run_stage
                    .as_option()
                    .map(|s| s.stage_instance)
                    .filter(|&inst| inst != 0)
                    .or_else(|| {
                        report.target_key.as_deref().and_then(|key| {
                            report
                                .targets
                                .iter()
                                .rev()
                                .find(|obs| obs.target_key == key)
                                .map(|obs| obs.stage_instance)
                        })
                    })
                    .or_else(|| report.targets.last().map(|obs| obs.stage_instance))
                    .unwrap_or(0);
                let frame_meta = ObservationMeta {
                    attempt: attempt_u32,
                    stage_instance: focused_stage_instance,
                    observation_id: obs_id.clone(),
                    sequence: meter_seq,
                    generation,
                };
                let mut observations = Vec::with_capacity(report.targets.len() * 2);
                for obs in &report.targets {
                    let mut phase = task_phase_from_proto(obs.phase.to_i32());
                    let unit = task_unit_from_proto(obs.unit.to_i32());
                    let total_kind = task_total_kind_from_proto(obs.total_kind.to_i32());
                    let mut stage_state = task_stage_state_from_proto(obs.stage_state.to_i32());
                    match obs.target_status.as_known() {
                        Some(TaskState::Failed) => {
                            phase = TaskPhase::Failed;
                            stage_state = TaskStageState::Finished;
                        }
                        Some(TaskState::Cancelled) => {
                            phase = TaskPhase::Cancelled;
                            stage_state = TaskStageState::Finished;
                        }
                        Some(TaskState::Succeeded) if phase == TaskPhase::Unspecified => {
                            phase = TaskPhase::Done;
                            stage_state = TaskStageState::Finished;
                        }
                        _ => {}
                    }
                    let waiting = match obs.waiting_reason.as_known() {
                        Some(ProgressWaitingReason::Unspecified) | None => {
                            if stage_state == TaskStageState::Reused {
                                ProgressWaitingReason::Reused
                            } else {
                                ProgressWaitingReason::None
                            }
                        }
                        Some(reason) => reason,
                    };
                    let stage_instance = if obs.stage_instance != 0 {
                        obs.stage_instance
                    } else {
                        projection
                            .meter
                            .target_stage_instance(&obs.target_key, phase, unit)
                    };
                    observations.push(TargetObservation {
                        target_key: obs.target_key.clone(),
                        phase,
                        unit,
                        stage_state,
                        completed: obs.completed,
                        total: obs.total,
                        total_kind,
                        meta: ObservationMeta {
                            stage_instance,
                            ..frame_meta.clone()
                        },
                        waiting,
                    });
                    if obs.received_bytes > 0
                        && phase != TaskPhase::Transfer
                        && !explicit_transfer_targets.contains(obs.target_key.as_str())
                    {
                        let recv_kind = if obs.received_total.is_some() {
                            TaskTotalKind::Exact
                        } else {
                            TaskTotalKind::Unknown
                        };
                        let transfer_stage_instance = projection.meter.target_stage_instance(
                            &obs.target_key,
                            TaskPhase::Transfer,
                            TaskUnit::Bytes,
                        );
                        observations.push(TargetObservation {
                            target_key: obs.target_key.clone(),
                            phase: TaskPhase::Transfer,
                            unit: TaskUnit::Bytes,
                            stage_state: TaskStageState::Running,
                            completed: obs.received_bytes,
                            total: obs.received_total,
                            total_kind: recv_kind,
                            meta: ObservationMeta {
                                stage_instance: transfer_stage_instance,
                                ..frame_meta.clone()
                            },
                            waiting: ProgressWaitingReason::None,
                        });
                    }
                }
                projection.meter.observe_frame(frame_meta, observations)
            } else if let Some(run_stage) = report.run_stage.as_option() {
                let phase = task_phase_from_proto(run_stage.phase.to_i32());
                let unit = task_unit_from_proto(run_stage.unit.to_i32());
                let total_kind = task_total_kind_from_proto(run_stage.total_kind.to_i32());
                let stage_state = task_stage_state_from_proto(run_stage.stage_state.to_i32());
                let meta = ObservationMeta {
                    attempt: attempt_u32,
                    stage_instance: run_stage.stage_instance,
                    observation_id: obs_id.clone(),
                    sequence: meter_seq,
                    generation,
                };
                projection.meter.observe_pre_target_stage(
                    phase,
                    unit,
                    stage_state,
                    run_stage.completed,
                    run_stage.total,
                    total_kind,
                    meta,
                )
            } else {
                false
            };

            if !accepted {
                response.sequence = projection.value.sequence;
                response.generation = projection.meter.snapshot().generation;
                return false;
            }

            projection.delegated_attempt = Some(report.attempt);
            projection.delegated_observation_id.clone_from(&obs_id);
            if new_attempt || new_obs || report.sequence != 0 {
                projection.delegated_last_sequence = report.sequence;
            }

            // Exclude terminal targets (succeeded/failed/cancelled) from `active_targets` so
            // consumers observe clean target departure and reconcile durable state.
            let terminal_keys: std::collections::BTreeSet<&str> = report
                .targets
                .iter()
                .filter(|obs| is_delegated_target_terminal(obs))
                .map(|obs| obs.target_key.as_str())
                .collect();
            for key in &terminal_keys {
                projection.delegated_target_names.remove(*key);
            }

            // Record non-logged target display names and project deduplicated active_targets.
            let mut active_order: Vec<String> = Vec::new();
            let mut active_by_key: BTreeMap<String, ActiveTargetProgress> = BTreeMap::new();
            for obs in &report.targets {
                if terminal_keys.contains(obs.target_key.as_str()) {
                    continue;
                }
                if let Some(name) = obs.target_name.as_deref()
                    && !name.is_empty()
                {
                    if projection.delegated_target_names.len() >= MAX_DELEGATED_TARGET_NAMES
                        && !projection
                            .delegated_target_names
                            .contains_key(&obs.target_key)
                    {
                        projection.delegated_target_names.pop_first();
                    }
                    projection
                        .delegated_target_names
                        .insert(obs.target_key.clone(), name.to_owned());
                }
                let stage = TaskStage {
                    completed: obs.completed,
                    total: obs.total,
                    phase: obs.phase,
                    unit: obs.unit,
                    total_kind: obs.total_kind,
                    stage_state: obs.stage_state,
                    stage_instance: obs.stage_instance,
                    ..Default::default()
                }
                .project_percent();
                let should_replace = match active_by_key.get(&obs.target_key) {
                    None => {
                        active_order.push(obs.target_key.clone());
                        true
                    }
                    Some(existing) => {
                        let existing_running = existing
                            .stage
                            .as_option()
                            .is_some_and(|s| s.stage_state == TaskStageState::Running);
                        let incoming_running = obs.stage_state == TaskStageState::Running
                            && obs.waiting_reason != ProgressWaitingReason::Queued;
                        incoming_running || !existing_running
                    }
                };
                if should_replace {
                    let prev_recv = active_by_key
                        .get(&obs.target_key)
                        .map_or(0, |a| a.received_bytes);
                    let prev_recv_total = active_by_key
                        .get(&obs.target_key)
                        .and_then(|a| a.received_total);
                    let prev_dur = active_by_key
                        .get(&obs.target_key)
                        .map_or(0, |a| a.duration_ms);
                    active_by_key.insert(
                        obs.target_key.clone(),
                        ActiveTargetProgress {
                            target_key: obs.target_key.clone(),
                            stage: Some(stage).into(),
                            provider: None.into(),
                            received_bytes: obs.received_bytes.max(prev_recv),
                            received_total: obs.received_total.or(prev_recv_total),
                            duration_ms: obs.duration_ms.max(prev_dur),
                            stage_instance: obs.stage_instance,
                            ..Default::default()
                        },
                    );
                } else if let Some(existing) = active_by_key.get_mut(&obs.target_key) {
                    existing.received_bytes = existing.received_bytes.max(obs.received_bytes);
                    if existing.received_total.is_none() {
                        existing.received_total = obs.received_total;
                    }
                    existing.duration_ms = existing.duration_ms.max(obs.duration_ms);
                }
            }

            let active_targets: Vec<ActiveTargetProgress> = active_order
                .into_iter()
                .filter_map(|key| active_by_key.remove(&key))
                .collect();

            let focused_target_key = report
                .target_key
                .clone()
                .filter(|key| !terminal_keys.contains(key.as_str()))
                .or_else(|| {
                    active_targets
                        .iter()
                        .find(|t| {
                            t.stage
                                .as_option()
                                .is_some_and(|s| s.stage_state == TaskStageState::Running)
                        })
                        .map(|t| t.target_key.clone())
                })
                .or_else(|| active_targets.first().map(|t| t.target_key.clone()));

            let focused_stage = if let Some(run_stage) = report.run_stage.as_option() {
                Some(run_stage.clone().project_percent())
            } else {
                focused_target_key
                    .as_deref()
                    .and_then(|key| active_targets.iter().find(|t| t.target_key == key))
                    .and_then(|t| t.stage.as_option().cloned())
            };
            let (focused_recv, focused_recv_total) = focused_target_key
                .as_deref()
                .and_then(|key| active_targets.iter().find(|t| t.target_key == key))
                .map_or((0, None), |t| (t.received_bytes, t.received_total));

            let current = &mut projection.value;
            if current.attempt != Some(report.attempt)
                || current.target_key != focused_target_key
                || current
                    .stage
                    .as_option()
                    .map(|s| (s.phase.to_i32(), s.stage_instance))
                    != focused_stage
                        .as_ref()
                        .map(|s| (s.phase.to_i32(), s.stage_instance))
            {
                projection.focused_since = projection.observed_at;
            }
            current.attempt = Some(report.attempt);
            current.observation_id = Some(obs_id);
            current.target_key = focused_target_key;
            current.stage = focused_stage.into();
            current.active_targets = active_targets;
            current.received_bytes = focused_recv;
            current.received_total = focused_recv_total;
            current.durable_state = Some(DurableJobState::Running.into());
            current.p12_state = IngestState::Running.into();
            current.state = TaskState::Running.into();
            current.observation_status = ProgressObservationStatus::Live.into();
            current.restored = false;
            current.sequence += 1;
            let elapsed = now.saturating_duration_since(projection.last_emitted_at);
            let wall_ms = scheduler::now_ms();
            let elapsed_ms = i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX);
            current.sampled_at_ms = Some(match current.sampled_at_ms {
                Some(prev) => wall_ms.max(prev.saturating_add(elapsed_ms.max(1))),
                None => wall_ms,
            });
            projection.last_emitted_at = now;

            let meter_snap = projection.meter.snapshot();
            apply_meter_to_progress(current, &meter_snap);
            if let Some(p) = meter_snap.percent {
                current.percent = Some(p);
            }
            current.targets_known = current.targets_known.max(meter_snap.targets_known);
            current.targets_done = current.targets_done.max(meter_snap.targets_done);
            response.accepted = true;
            response.sequence = current.sequence;
            response.generation = meter_snap.generation;
            projection.last_meter_snapshot = Some(meter_snap);
            true
        });
        response
    }

    pub(super) fn delegated_tick(&self, disconnect_timeout: Duration) {
        self.0.send_if_modified(|projection| {
            let state = projection.value.state.as_known();
            if !matches!(state, Some(TaskState::Running | TaskState::Draining)) {
                return false;
            }
            let now = tokio::time::Instant::now();
            let timed_out = projection
                .delegated_last_report_at
                .is_some_and(|last| now.saturating_duration_since(last) >= disconnect_timeout);
            let newly_disconnected = if timed_out && !projection.delegated_disconnected {
                projection.delegated_disconnected = true;
                projection.meter.mark_disconnected();
                true
            } else {
                false
            };
            if !projection.delegated_disconnected && state == Some(TaskState::Running) {
                projection.meter.sample_tick();
            }
            let after = projection.meter.snapshot();
            let elapsed = now.saturating_duration_since(projection.last_emitted_at);
            let meter_changed = projection.last_meter_snapshot.as_ref() != Some(&after);
            let heartbeat_due = elapsed >= LIVE_HEARTBEAT_MIN_GAP;
            if !newly_disconnected
                && (projection.delegated_disconnected || (!meter_changed && !heartbeat_due))
            {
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
            if let Some(p) = after.percent {
                projection.value.percent = Some(p);
            }
            projection.last_meter_snapshot = Some(after);
            true
        });
    }

    pub(super) fn mark_delegated_terminal(&self, state: TaskState) {
        self.0.send_modify(|projection| {
            projection.delegated_disconnected = false;
            projection.meter.mark_terminal(state);
            let meter_snap = projection.meter.snapshot();
            apply_meter_to_progress(&mut projection.value, &meter_snap);
            if let Some(p) = meter_snap.percent {
                projection.value.percent = Some(p);
            }
            projection.last_meter_snapshot = Some(meter_snap);
        });
    }

    pub(super) fn mark_delegated_backoff(&self) {
        self.0.send_modify(|projection| {
            projection.delegated_disconnected = false;
            projection.delegated_last_report_at = Some(tokio::time::Instant::now());
            projection.meter.mark_backoff();
            let meter_snap = projection.meter.snapshot();
            apply_meter_to_progress(&mut projection.value, &meter_snap);
            projection.value.sequence += 1;
            projection.last_emitted_at = tokio::time::Instant::now();
            projection.last_meter_snapshot = Some(meter_snap);
        });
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

type DelegatedFinish =
    Arc<Mutex<Option<weft_core::task::Completion<std::result::Result<Job, Failure>>>>>;

struct DelegatedMonitorGuard {
    stop: CancellationToken,
    handle: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

impl Drop for DelegatedMonitorGuard {
    fn drop(&mut self) {
        self.stop.cancel();
        if let Ok(mut guard) = self.handle.lock()
            && let Some(handle) = guard.take()
        {
            handle.abort();
        }
    }
}

/// Live NAS-side observation registry entry for an active delegated subscription pull run.
#[derive(Clone)]
pub(crate) struct DelegatedExecution {
    pub(crate) attempt: u64,
    pub(crate) claim_token: String,
    pub(crate) worker_node_id: String,
    pub(crate) workspace_id: String,
    pub(crate) done: Completion<Job>,
    finish: DelegatedFinish,
    pub(crate) progress: ProgressState,
    monitor: Arc<DelegatedMonitorGuard>,
}

impl DelegatedExecution {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn start(
        key: &weft_ingest::JobKey,
        target_node: &str,
        worker_node_id: &str,
        workspace_id: &str,
        attempt: u64,
        claim_token: String,
        record: &JobRecord,
        transfer: &JobTransfer,
        parent_stop: &CancellationToken,
    ) -> Self {
        let progress = ProgressState::new_delegated(
            key,
            target_node,
            worker_node_id,
            attempt,
            record,
            transfer,
        );
        let (finish, done) =
            Owned::channel(weft_core::CancellationToken::new(), super::completion_lost);
        let stop_monitor = parent_stop.child_token();
        let monitor_stop = stop_monitor.clone();
        let monitor_progress = progress.clone();
        let monitor = tokio::spawn(async move {
            let mut sampler = tokio::time::interval(LIVE_HEARTBEAT_INTERVAL);
            sampler.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            sampler.tick().await;
            loop {
                tokio::select! { biased;
                    _ = monitor_stop.cancelled() => break,
                    _ = sampler.tick() => {
                        monitor_progress.delegated_tick(DELEGATED_DISCONNECT_TIMEOUT);
                    }
                }
            }
        });
        Self {
            attempt,
            claim_token,
            worker_node_id: worker_node_id.to_owned(),
            workspace_id: workspace_id.to_owned(),
            done,
            finish: Arc::new(Mutex::new(Some(finish))),
            progress,
            monitor: Arc::new(DelegatedMonitorGuard {
                stop: stop_monitor,
                handle: Mutex::new(Some(monitor)),
            }),
        }
    }

    pub(crate) fn progress(&self) -> JobProgressStream {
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

    pub(crate) fn ingest_report(
        &self,
        report: &DelegatedProgressReport,
        durable_state: Option<(&JobRecord, &JobTransfer)>,
    ) -> ReportDelegatedProgressResponse {
        if self.done.completed().is_some() {
            let meter = self.progress.meter_snapshot();
            return ReportDelegatedProgressResponse {
                accepted: false,
                sequence: self.progress.0.borrow().value.sequence,
                generation: meter.generation,
                ..Default::default()
            };
        }
        self.progress.ingest_delegated(report, durable_state)
    }

    pub(crate) fn rebind_attempt(
        &mut self,
        worker_node_id: &str,
        attempt: u64,
        claim_token: String,
        record: &JobRecord,
        transfer: &JobTransfer,
    ) {
        self.attempt = attempt;
        self.claim_token = claim_token;
        self.worker_node_id = worker_node_id.to_owned();
        self.progress
            .rebind_delegated_attempt(worker_node_id, attempt, record, transfer, true);
    }

    pub(crate) fn settle(&self, result: std::result::Result<Job, Failure>) {
        self.monitor.stop.cancel();
        let task_state = match &result {
            Ok(job) => match job.state.as_str() {
                "completed" => TaskState::Succeeded,
                "cancelled" => TaskState::Cancelled,
                "paused" | "pending" => TaskState::Paused,
                "failed" => TaskState::Failed,
                _ => TaskState::Unobserved,
            },
            Err(_) => TaskState::Failed,
        };
        if task_state != TaskState::Unobserved {
            self.progress.mark_delegated_terminal(task_state);
        }
        if let Some(finish) = self.finish.lock().expect("delegated finish").take() {
            finish.finish(result);
        }
    }

    pub(crate) fn stop_for_shutdown(&self) -> Option<tokio::task::JoinHandle<()>> {
        self.monitor.stop.cancel();
        if self.done.completed().is_none() {
            self.progress.draining();
            if let Some(finish) = self.finish.lock().expect("delegated finish").take() {
                finish.finish(Err(Failure::record(Error::Closed, "shutdown")));
            }
        }
        self.monitor.handle.lock().expect("delegated monitor").take()
    }
}

impl Management {
    fn active_progress_stream(&self, command_id: &str) -> Option<JobProgressStream> {
        let admission = self.admission.lock().expect("management admission");
        if let Some(execution) = admission.executions.get(command_id) {
            return Some(execution.progress());
        }
        if let Some(delegated) = admission.delegated.get(command_id) {
            return Some(delegated.progress());
        }
        None
    }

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
        if let Some(stream) = self.active_progress_stream(command_id) {
            return Ok(stream);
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
        // A start or delegated claim may have been admitted while the durable query was pending.
        if let Some(stream) = self.active_progress_stream(command_id) {
            return Ok(stream);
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
