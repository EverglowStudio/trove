//! Two-level monotonic progress, rate, ETA, and observation-identity metering.
//!
//! Provides deterministic 1 Hz sliding-window rate and ETA estimation for both
//! job-level and per-target progress across all execution paths (local import,
//! NAS download, and Mac proxy). Parallel stages are tracked independently by
//! `(TaskPhase, TaskUnit)` so identical bytes are never summed across stages and
//! overlapping stages use critical-path ETA without double-counting overlap.

use crate::api::{
    ProgressWaitingReason, StageMetering, TaskPhase, TaskStageState, TaskState, TaskTotalKind,
    TaskUnit,
};
use std::{
    collections::{BTreeMap, VecDeque},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

/// Default sampling interval (1 Hz).
pub const SAMPLE_INTERVAL: Duration = Duration::from_secs(1);
/// Sliding window duration (5 seconds).
pub const SLIDING_WINDOW: Duration = Duration::from_secs(5);
/// Minimum number of valid samples required before emitting a rate/ETA.
pub const MIN_SAMPLES_FOR_RATE: usize = 2;

/// Injectable monotonic clock for deterministic testing and production `Instant` timing.
pub trait MonotonicClock: Send + Sync {
    /// Elapsed monotonic duration since an arbitrary fixed epoch.
    fn now(&self) -> Duration;
}

/// Production monotonic clock backed by `std::time::Instant`.
#[derive(Debug)]
pub struct SystemMonotonicClock {
    origin: Instant,
}

impl SystemMonotonicClock {
    pub fn new() -> Self {
        Self {
            origin: Instant::now(),
        }
    }
}

impl Default for SystemMonotonicClock {
    fn default() -> Self {
        Self::new()
    }
}

impl MonotonicClock for SystemMonotonicClock {
    fn now(&self) -> Duration {
        Instant::now().saturating_duration_since(self.origin)
    }
}

/// Deterministic monotonic clock for unit and integration tests.
#[derive(Clone, Debug)]
pub struct TestMonotonicClock {
    now_ns: Arc<AtomicU64>,
}

impl TestMonotonicClock {
    pub fn new() -> Self {
        Self {
            now_ns: Arc::new(AtomicU64::new(0)),
        }
    }

    pub fn advance(&self, delta: Duration) {
        let add = u64::try_from(delta.as_nanos()).unwrap_or(u64::MAX);
        self.now_ns.fetch_add(add, Ordering::SeqCst);
    }

    pub fn advance_secs(&self, secs: u64) {
        self.advance(Duration::from_secs(secs));
    }

    pub fn advance_ms(&self, millis: u64) {
        self.advance(Duration::from_millis(millis));
    }

    pub fn set(&self, at: Duration) {
        let value = u64::try_from(at.as_nanos()).unwrap_or(u64::MAX);
        self.now_ns.store(value, Ordering::SeqCst);
    }
}

impl Default for TestMonotonicClock {
    fn default() -> Self {
        Self::new()
    }
}

impl MonotonicClock for TestMonotonicClock {
    fn now(&self) -> Duration {
        Duration::from_nanos(self.now_ns.load(Ordering::SeqCst))
    }
}

/// Execution path identifier; all paths share identical metering semantics.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum ExecutionPath {
    #[default]
    LocalImport,
    NasDownload,
    MacProxy,
}

/// Observation identity metadata attached to every progress frame.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObservationMeta {
    pub attempt: u32,
    pub stage_instance: u64,
    pub observation_id: String,
    pub sequence: u64,
    pub generation: u64,
}

impl Default for ObservationMeta {
    fn default() -> Self {
        Self {
            attempt: 1,
            stage_instance: 0,
            observation_id: String::new(),
            sequence: 0,
            generation: 1,
        }
    }
}

/// Single observation update for one target in one `(phase, unit)` stage.
#[derive(Clone, Debug)]
pub struct TargetObservation {
    pub target_key: String,
    pub phase: TaskPhase,
    pub unit: TaskUnit,
    pub stage_state: TaskStageState,
    pub completed: u64,
    pub total: Option<u64>,
    pub total_kind: TaskTotalKind,
    pub meta: ObservationMeta,
    pub waiting: ProgressWaitingReason,
}

impl TargetObservation {
    pub fn running(
        target_key: impl Into<String>,
        phase: TaskPhase,
        unit: TaskUnit,
        completed: u64,
        total: Option<u64>,
        total_kind: TaskTotalKind,
        meta: ObservationMeta,
    ) -> Self {
        Self {
            target_key: target_key.into(),
            phase,
            unit,
            stage_state: TaskStageState::Running,
            completed,
            total,
            total_kind,
            meta,
            waiting: ProgressWaitingReason::None,
        }
    }

    pub fn queued(
        target_key: impl Into<String>,
        phase: TaskPhase,
        unit: TaskUnit,
        total: Option<u64>,
        total_kind: TaskTotalKind,
        meta: ObservationMeta,
    ) -> Self {
        Self {
            target_key: target_key.into(),
            phase,
            unit,
            stage_state: TaskStageState::Running,
            completed: 0,
            total,
            total_kind,
            meta,
            waiting: ProgressWaitingReason::Queued,
        }
    }
}

/// Immutable per-stage metered readout.
#[derive(Clone, Debug, PartialEq)]
pub struct StageSnapshot {
    pub phase: TaskPhase,
    pub unit: TaskUnit,
    pub stage_instance: u64,
    pub completed: u64,
    pub total: Option<u64>,
    pub total_kind: TaskTotalKind,
    pub percent: Option<f64>,
    pub rate_per_sec: Option<f64>,
    pub eta_seconds: Option<u64>,
    pub eta_basis: String,
    pub waiting_reason: ProgressWaitingReason,
    pub bytes_retried: u64,
}

impl StageSnapshot {
    pub fn to_wire(&self) -> StageMetering {
        StageMetering {
            phase: self.phase.into(),
            unit: self.unit.into(),
            stage_instance: self.stage_instance,
            completed: self.completed,
            total: self.total,
            total_kind: self.total_kind.into(),
            percent: self.percent,
            rate_per_sec: self.rate_per_sec,
            eta_seconds: self.eta_seconds,
            eta_basis: self.eta_basis.clone(),
            waiting_reason: self.waiting_reason.into(),
            bytes_retried: self.bytes_retried,
            ..Default::default()
        }
    }
}

/// Immutable per-target metered readout.
#[derive(Clone, Debug, PartialEq)]
pub struct TargetMeterSnapshot {
    pub target_key: String,
    pub attempt: u32,
    pub stage_instance: u64,
    pub observation_id: String,
    pub sequence: u64,
    pub generation: u64,
    pub phase: TaskPhase,
    pub unit: TaskUnit,
    pub completed: u64,
    pub total: Option<u64>,
    pub total_kind: TaskTotalKind,
    pub percent: Option<f64>,
    pub bytes_retried: u64,
    pub rate_per_sec: Option<f64>,
    pub eta_seconds: Option<u64>,
    pub eta_basis: String,
    pub waiting_reason: ProgressWaitingReason,
    pub observation_stale: bool,
    pub stage_meters: Vec<StageSnapshot>,
}

/// Immutable job-level metered readout combining all targets and parallel stages.
#[derive(Clone, Debug, PartialEq)]
pub struct JobMeterSnapshot {
    pub execution_path: ExecutionPath,
    pub attempt: u32,
    pub stage_instance: u64,
    pub observation_id: String,
    pub sequence: u64,
    pub generation: u64,
    pub state: TaskState,
    pub phase: TaskPhase,
    pub completed: u64,
    pub total: Option<u64>,
    pub total_kind: TaskTotalKind,
    pub exact_percent: Option<f64>,
    pub percent: Option<u32>,
    pub bytes_retried: u64,
    pub rate_per_sec: Option<f64>,
    pub eta_seconds: Option<u64>,
    pub eta_basis: String,
    pub waiting_reason: ProgressWaitingReason,
    pub observation_stale: bool,
    pub targets_known: u64,
    pub targets_done: u64,
    pub targets_final: bool,
    pub stage_meters: Vec<StageSnapshot>,
    pub targets: BTreeMap<String, TargetMeterSnapshot>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct StageKey {
    phase: i32,
    unit: i32,
}

impl StageKey {
    fn new(phase: TaskPhase, unit: TaskUnit) -> Self {
        Self {
            phase: phase as i32,
            unit: unit as i32,
        }
    }
}

#[derive(Clone, Debug, Default)]
struct RateWindow {
    samples: VecDeque<(Duration, u64)>,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum RateEvaluation {
    Estimating,
    Stalled,
    Active {
        rate_per_sec: f64,
        delta: u64,
        elapsed: Duration,
    },
}

impl RateWindow {
    fn reset_baseline(&mut self, now: Duration, value: u64) {
        self.samples.clear();
        self.samples.push_back((now, value));
    }

    fn record(&mut self, now: Duration, value: u64) {
        if let Some(&(last_t, last_v)) = self.samples.back() {
            if now < last_t {
                return;
            }
            if now == last_t {
                // Coalesce multiple updates within the same instant into this sample
                // without creating a synthetic second sample.
                if let Some(back) = self.samples.back_mut() {
                    back.1 = value.max(last_v);
                }
                return;
            }
            if now.saturating_sub(last_t) < SAMPLE_INTERVAL {
                return;
            }
        }
        self.samples.push_back((now, value));
        self.prune(now);
    }

    fn prune(&mut self, now: Duration) {
        while self
            .samples
            .front()
            .is_some_and(|(t, _)| now.saturating_sub(*t) > SLIDING_WINDOW)
        {
            self.samples.pop_front();
        }
    }

    fn evaluate(&self, now: Duration) -> RateEvaluation {
        let mut iter = self
            .samples
            .iter()
            .filter(|(t, _)| now.saturating_sub(*t) <= SLIDING_WINDOW);
        let Some(&(first_t, first_v)) = iter.next() else {
            return RateEvaluation::Estimating;
        };
        let Some(&(last_t, last_v)) = iter.next_back() else {
            return RateEvaluation::Estimating;
        };
        let elapsed = last_t.saturating_sub(first_t);
        if elapsed.is_zero() {
            return RateEvaluation::Estimating;
        }
        let delta = last_v.saturating_sub(first_v);
        if delta == 0 {
            return RateEvaluation::Stalled;
        }
        let rate_per_sec = delta as f64 / elapsed.as_secs_f64();
        if !rate_per_sec.is_finite() || rate_per_sec <= 0.0 {
            RateEvaluation::Stalled
        } else {
            RateEvaluation::Active {
                rate_per_sec,
                delta,
                elapsed,
            }
        }
    }
}

#[derive(Clone, Debug)]
struct TargetStageState {
    phase: TaskPhase,
    unit: TaskUnit,
    stage_instance: u64,
    stage_state: TaskStageState,
    high_water: u64,
    last_observed: u64,
    bytes_retried: u64,
    total: Option<u64>,
    total_kind: TaskTotalKind,
    waiting: ProgressWaitingReason,
    window: RateWindow,
    initialized: bool,
}

impl TargetStageState {
    fn new(
        phase: TaskPhase,
        unit: TaskUnit,
        stage_instance: u64,
        total: Option<u64>,
        total_kind: TaskTotalKind,
    ) -> Self {
        Self {
            phase,
            unit,
            stage_instance,
            stage_state: TaskStageState::Running,
            high_water: 0,
            last_observed: 0,
            bytes_retried: 0,
            total,
            total_kind,
            waiting: ProgressWaitingReason::Estimating,
            window: RateWindow::default(),
            initialized: false,
        }
    }

    /// Apply an observation and return `(fresh_transfer_delta, added_retried)` to
    /// accumulate into the job-level stage meter.
    fn apply(&mut self, now: Duration, obs: &TargetObservation, stage_instance: u64) -> (u64, u64) {
        let completed = obs.completed;
        let total = obs.total;
        let total_kind = obs.total_kind;
        let stage_state = obs.stage_state;
        let waiting = obs.waiting;
        self.total = total;
        self.total_kind = total_kind;
        self.stage_state = stage_state;
        self.waiting = waiting;

        // Reused cache stages never inject cached bytes into rate sampling.
        if stage_state == TaskStageState::Reused {
            let fresh_high = completed.saturating_sub(self.high_water);
            self.high_water = self.high_water.max(completed);
            self.last_observed = completed;
            self.stage_instance = stage_instance;
            self.waiting = ProgressWaitingReason::Reused;
            self.window.reset_baseline(now, self.high_water);
            self.initialized = true;
            // Reused bytes advance confirmed high-water but contribute 0 transfer delta.
            let _ = fresh_high;
            return (0, 0);
        }

        if waiting == ProgressWaitingReason::Queued {
            self.stage_instance = stage_instance;
            if !self.initialized {
                self.high_water = completed;
                self.last_observed = completed;
                self.initialized = true;
            }
            self.window.samples.clear();
            return (0, 0);
        }

        // First active observation establishes the baseline (no speed spike from resumed bytes).
        if !self.initialized {
            self.initialized = true;
            self.stage_instance = stage_instance;
            self.high_water = completed;
            self.last_observed = completed;
            self.window.reset_baseline(now, self.high_water);
            return (0, 0);
        }

        // If previously queued (empty window), establish fresh active baseline on first active frame.
        if self.window.samples.is_empty() {
            self.stage_instance = stage_instance;
            if completed < self.last_observed {
                self.last_observed = completed;
                self.window.reset_baseline(now, self.high_water);
                return (0, 0);
            }
            let delta_reported = completed.saturating_sub(self.last_observed);
            let fresh = completed.saturating_sub(self.high_water);
            let retried = delta_reported.saturating_sub(fresh);
            self.high_water = self.high_water.max(completed);
            self.bytes_retried = self.bytes_retried.saturating_add(retried);
            self.last_observed = completed;
            self.window.reset_baseline(now, self.high_water);
            return (fresh, retried);
        }

        // Stage instance reset/retry establishes a fresh rate baseline while preserving high-water.
        let instance_changed = stage_instance != 0
            && self.stage_instance != 0
            && stage_instance != self.stage_instance;
        self.stage_instance = stage_instance;

        if completed < self.last_observed {
            // Regression (e.g., 40 MiB -> 30 MiB on retry): high-water stays at 40 MiB,
            // last_observed drops to 30 MiB, and rate baseline resets cleanly.
            self.last_observed = completed;
            self.window.reset_baseline(now, self.high_water);
            return (0, 0);
        }

        let delta_reported = completed.saturating_sub(self.last_observed);
        let fresh = completed.saturating_sub(self.high_water);
        let retried = delta_reported.saturating_sub(fresh);

        self.high_water = self.high_water.max(completed);
        self.bytes_retried = self.bytes_retried.saturating_add(retried);
        self.last_observed = completed;

        if instance_changed
            || matches!(
                waiting,
                ProgressWaitingReason::Paused
                    | ProgressWaitingReason::Backoff
                    | ProgressWaitingReason::Disconnected
            )
        {
            self.window.reset_baseline(now, self.high_water);
        } else {
            self.window.record(now, self.high_water);
        }
        (fresh, retried)
    }

    fn snapshot(&self, now: Duration, job_halted: Option<ProgressWaitingReason>) -> StageSnapshot {
        let basis = eta_basis_label(self.phase, self.unit);
        let pct = stage_percent(
            self.high_water,
            self.total,
            self.total_kind,
            self.stage_state,
        );

        if let Some(reason) = job_halted {
            return StageSnapshot {
                phase: self.phase,
                unit: self.unit,
                stage_instance: self.stage_instance,
                completed: self.high_water,
                total: self.total,
                total_kind: self.total_kind,
                percent: pct,
                rate_per_sec: None,
                eta_seconds: None,
                eta_basis: basis,
                waiting_reason: reason,
                bytes_retried: self.bytes_retried,
            };
        }

        if self.stage_state == TaskStageState::Reused {
            return StageSnapshot {
                phase: self.phase,
                unit: self.unit,
                stage_instance: self.stage_instance,
                completed: self.high_water,
                total: self.total,
                total_kind: self.total_kind,
                percent: None,
                rate_per_sec: None,
                eta_seconds: None,
                eta_basis: basis,
                waiting_reason: ProgressWaitingReason::Reused,
                bytes_retried: self.bytes_retried,
            };
        }

        if self.stage_state == TaskStageState::Finished {
            return StageSnapshot {
                phase: self.phase,
                unit: self.unit,
                stage_instance: self.stage_instance,
                completed: self.high_water,
                total: self.total,
                total_kind: self.total_kind,
                percent: pct,
                rate_per_sec: None,
                eta_seconds: Some(0),
                eta_basis: basis,
                waiting_reason: ProgressWaitingReason::None,
                bytes_retried: self.bytes_retried,
            };
        }

        if matches!(
            self.waiting,
            ProgressWaitingReason::Queued
                | ProgressWaitingReason::Paused
                | ProgressWaitingReason::Backoff
                | ProgressWaitingReason::Disconnected
        ) {
            return StageSnapshot {
                phase: self.phase,
                unit: self.unit,
                stage_instance: self.stage_instance,
                completed: self.high_water,
                total: self.total,
                total_kind: self.total_kind,
                percent: pct,
                rate_per_sec: None,
                eta_seconds: None,
                eta_basis: basis,
                waiting_reason: self.waiting,
                bytes_retried: self.bytes_retried,
            };
        }

        if !is_rate_bearing_phase(self.phase) || self.unit == TaskUnit::None {
            return StageSnapshot {
                phase: self.phase,
                unit: self.unit,
                stage_instance: self.stage_instance,
                completed: self.high_water,
                total: self.total,
                total_kind: self.total_kind,
                percent: pct,
                rate_per_sec: None,
                eta_seconds: None,
                eta_basis: basis,
                waiting_reason: ProgressWaitingReason::None,
                bytes_retried: self.bytes_retried,
            };
        }

        let (rate_per_sec, eta_seconds, waiting_reason) = match self.window.evaluate(now) {
            RateEvaluation::Estimating => (None, None, ProgressWaitingReason::Estimating),
            RateEvaluation::Stalled => (Some(0.0), None, ProgressWaitingReason::Stalled),
            RateEvaluation::Active {
                rate_per_sec,
                delta,
                elapsed,
            } => {
                let eta = compute_exact_eta_seconds(
                    self.high_water,
                    self.total,
                    self.total_kind,
                    delta,
                    elapsed,
                );
                (Some(rate_per_sec), eta, ProgressWaitingReason::None)
            }
        };

        StageSnapshot {
            phase: self.phase,
            unit: self.unit,
            stage_instance: self.stage_instance,
            completed: self.high_water,
            total: self.total,
            total_kind: self.total_kind,
            percent: pct,
            rate_per_sec,
            eta_seconds,
            eta_basis: basis,
            waiting_reason,
            bytes_retried: self.bytes_retried,
        }
    }
}

#[derive(Clone, Debug)]
struct TargetState {
    target_key: String,
    attempt: u32,
    stage_instance: u64,
    observation_id: String,
    sequence: u64,
    generation: u64,
    active_phase: TaskPhase,
    active_unit: TaskUnit,
    completed_terminal: bool,
    stages: BTreeMap<StageKey, TargetStageState>,
}

impl TargetState {
    fn new(target_key: String, meta: &ObservationMeta, phase: TaskPhase, unit: TaskUnit) -> Self {
        Self {
            target_key,
            attempt: meta.attempt,
            stage_instance: meta.stage_instance,
            observation_id: meta.observation_id.clone(),
            sequence: meta.sequence,
            generation: meta.generation,
            active_phase: phase,
            active_unit: unit,
            completed_terminal: false,
            stages: BTreeMap::new(),
        }
    }

    fn total_bytes_retried(&self) -> u64 {
        self.stages.values().map(|s| s.bytes_retried).sum()
    }

    fn reset_windows(&mut self, now: Duration) {
        for stage in self.stages.values_mut() {
            stage.window.reset_baseline(now, stage.high_water);
        }
    }

    fn snapshot(
        &self,
        now: Duration,
        job_halted: Option<ProgressWaitingReason>,
        observation_stale: bool,
    ) -> TargetMeterSnapshot {
        let stage_meters: Vec<StageSnapshot> = self
            .stages
            .values()
            .map(|s| s.snapshot(now, job_halted))
            .collect();

        let primary = select_primary_stage(&stage_meters, self.active_phase, self.active_unit);
        let (eta_seconds, eta_basis) =
            critical_path_eta(&stage_meters, primary, job_halted.is_some());

        let (phase, unit, completed, total, total_kind, percent, rate_per_sec, waiting_reason) =
            if let Some(p) = primary {
                (
                    p.phase,
                    p.unit,
                    p.completed,
                    p.total,
                    p.total_kind,
                    p.percent,
                    p.rate_per_sec,
                    p.waiting_reason,
                )
            } else {
                (
                    self.active_phase,
                    self.active_unit,
                    0,
                    None,
                    TaskTotalKind::Unknown,
                    None,
                    None,
                    job_halted.unwrap_or(ProgressWaitingReason::None),
                )
            };

        TargetMeterSnapshot {
            target_key: self.target_key.clone(),
            attempt: self.attempt,
            stage_instance: self.stage_instance,
            observation_id: self.observation_id.clone(),
            sequence: self.sequence,
            generation: self.generation,
            phase,
            unit,
            completed,
            total,
            total_kind,
            percent,
            bytes_retried: self.total_bytes_retried(),
            rate_per_sec,
            eta_seconds,
            eta_basis,
            waiting_reason,
            observation_stale,
            stage_meters,
        }
    }
}

#[derive(Clone, Debug)]
struct JobStageAccumulator {
    phase: TaskPhase,
    unit: TaskUnit,
    stage_instance: u64,
    /// Monotonic cumulative count of newly transferred (post-baseline, non-reused)
    /// effective units across ALL targets (including off-screen, collapsed, and
    /// mid-window completed targets).
    cumulative_transferred: u64,
    cumulative_retried: u64,
    window: RateWindow,
    /// Pre-target stage accounting (e.g., Resolve downloads before targets exist).
    pre_target_high_water: u64,
    pre_target_last_observed: u64,
    pre_target_total: Option<u64>,
    pre_target_total_kind: TaskTotalKind,
    pre_target_initialized: bool,
}

impl JobStageAccumulator {
    fn new(phase: TaskPhase, unit: TaskUnit, now: Duration) -> Self {
        let mut window = RateWindow::default();
        window.reset_baseline(now, 0);
        Self {
            phase,
            unit,
            stage_instance: 0,
            cumulative_transferred: 0,
            cumulative_retried: 0,
            window,
            pre_target_high_water: 0,
            pre_target_last_observed: 0,
            pre_target_total: None,
            pre_target_total_kind: TaskTotalKind::Unknown,
            pre_target_initialized: false,
        }
    }

    fn record_delta(&mut self, now: Duration, fresh_delta: u64, retried: u64, stage_instance: u64) {
        self.cumulative_transferred = self.cumulative_transferred.saturating_add(fresh_delta);
        self.cumulative_retried = self.cumulative_retried.saturating_add(retried);
        if stage_instance > 0 {
            self.stage_instance = stage_instance;
        }
        self.window.record(now, self.cumulative_transferred);
    }

    fn reset_baseline(&mut self, now: Duration) {
        self.window.reset_baseline(now, self.cumulative_transferred);
    }
}

/// Authoritative two-level monotonic progress meter for one Management job.
pub struct ProgressMeter {
    clock: Arc<dyn MonotonicClock>,
    execution_path: ExecutionPath,
    attempt: u32,
    stage_instance: u64,
    observation_id: String,
    last_sequence: u64,
    generation: u64,
    state: TaskState,
    phase: TaskPhase,
    targets_final: bool,
    paused: bool,
    backoff: bool,
    disconnected: bool,
    terminal: Option<TaskState>,
    frozen_terminal: Option<JobMeterSnapshot>,
    targets: BTreeMap<String, TargetState>,
    job_stages: BTreeMap<StageKey, JobStageAccumulator>,
}

impl ProgressMeter {
    pub fn new(clock: Arc<dyn MonotonicClock>, execution_path: ExecutionPath) -> Self {
        Self {
            clock,
            execution_path,
            attempt: 1,
            stage_instance: 0,
            observation_id: String::new(),
            last_sequence: 0,
            generation: 1,
            state: TaskState::Running,
            phase: TaskPhase::Queued,
            targets_final: true,
            paused: false,
            backoff: false,
            disconnected: false,
            terminal: None,
            frozen_terminal: None,
            targets: BTreeMap::new(),
            job_stages: BTreeMap::new(),
        }
    }

    pub fn system(execution_path: ExecutionPath) -> Self {
        Self::new(Arc::new(SystemMonotonicClock::new()), execution_path)
    }

    pub fn execution_path(&self) -> ExecutionPath {
        self.execution_path
    }

    pub fn set_targets_final(&mut self, final_: bool) {
        self.targets_final = final_;
    }

    pub fn set_job_phase(&mut self, phase: TaskPhase) {
        if self.terminal.is_some() {
            return;
        }
        self.phase = phase;
    }

    /// Observe one target update, rejecting stale/out-of-order observations strictly.
    /// Returns `true` if accepted, `false` if rejected as stale/duplicate/out-of-order.
    pub fn observe_target(&mut self, obs: TargetObservation) -> bool {
        let meta = obs.meta.clone();
        self.observe_frame(meta, vec![obs])
    }

    /// Observe an atomic multi-target / multi-stage snapshot frame sharing one observation
    /// identity `(generation, attempt, observation_id, sequence)`.
    /// Returns `true` if accepted, `false` if rejected as stale/duplicate/out-of-order.
    pub fn observe_frame(
        &mut self,
        meta: ObservationMeta,
        observations: Vec<TargetObservation>,
    ) -> bool {
        if self.terminal.is_some() {
            return false;
        }
        let now = self.clock.now();
        let reset_baseline = match self.accept_meta(&meta) {
            MetaAcceptance::Reject => return false,
            MetaAcceptance::Accept => false,
            MetaAcceptance::ResetBaseline => true,
        };
        if reset_baseline {
            self.reset_all_windows(now);
        }

        for obs in observations {
            if obs.waiting != ProgressWaitingReason::Disconnected {
                self.disconnected = false;
            }

            let eff_meta = ObservationMeta {
                attempt: if obs.meta.attempt != 0 {
                    obs.meta.attempt
                } else {
                    self.attempt
                },
                stage_instance: if obs.meta.stage_instance != 0 {
                    obs.meta.stage_instance
                } else {
                    meta.stage_instance
                },
                observation_id: if !obs.meta.observation_id.is_empty() {
                    obs.meta.observation_id.clone()
                } else {
                    self.observation_id.clone()
                },
                sequence: if obs.meta.sequence != 0 {
                    obs.meta.sequence
                } else {
                    self.last_sequence
                },
                generation: if obs.meta.generation != 0 {
                    obs.meta.generation
                } else {
                    self.generation
                },
            };

            let key = StageKey::new(obs.phase, obs.unit);
            let target = self
                .targets
                .entry(obs.target_key.clone())
                .or_insert_with(|| {
                    TargetState::new(obs.target_key.clone(), &eff_meta, obs.phase, obs.unit)
                });

            let target_reset = eff_meta.generation > target.generation
                || eff_meta.attempt > target.attempt
                || (!target.observation_id.is_empty()
                    && !eff_meta.observation_id.is_empty()
                    && eff_meta.observation_id != target.observation_id);
            target.generation = eff_meta.generation;
            target.attempt = eff_meta.attempt;
            target.stage_instance = eff_meta.stage_instance;
            target.observation_id.clone_from(&eff_meta.observation_id);
            target.sequence = eff_meta.sequence;
            target.active_phase = obs.phase;
            target.active_unit = obs.unit;
            if target_reset {
                target.reset_windows(now);
            }

            let stage = target.stages.entry(key).or_insert_with(|| {
                TargetStageState::new(
                    obs.phase,
                    obs.unit,
                    eff_meta.stage_instance,
                    obs.total,
                    obs.total_kind,
                )
            });
            let (fresh, retried) = stage.apply(now, &obs, eff_meta.stage_instance);

            if obs.phase == TaskPhase::Done
                || (obs.stage_state == TaskStageState::Finished
                    && matches!(
                        obs.phase,
                        TaskPhase::Publish | TaskPhase::Cleanup | TaskPhase::Done
                    ))
            {
                target.completed_terminal = true;
            }

            // Accumulate into job-level stage meter only when this is an active stage update.
            let job_stage = self
                .job_stages
                .entry(key)
                .or_insert_with(|| JobStageAccumulator::new(obs.phase, obs.unit, now));
            if obs.waiting != ProgressWaitingReason::Queued
                && obs.stage_state != TaskStageState::Reused
            {
                job_stage.record_delta(now, fresh, retried, eff_meta.stage_instance);
            }

            if obs.waiting != ProgressWaitingReason::Queued {
                self.phase = obs.phase;
            }
        }
        true
    }

    /// Observe pre-target job-level stage progress (e.g., Resolve download before targets are known).
    #[allow(clippy::too_many_arguments)]
    pub fn observe_pre_target_stage(
        &mut self,
        phase: TaskPhase,
        unit: TaskUnit,
        stage_state: TaskStageState,
        completed: u64,
        total: Option<u64>,
        total_kind: TaskTotalKind,
        meta: ObservationMeta,
    ) -> bool {
        if self.terminal.is_some() {
            return false;
        }
        let now = self.clock.now();
        let reset_baseline = match self.accept_meta(&meta) {
            MetaAcceptance::Reject => return false,
            MetaAcceptance::Accept => false,
            MetaAcceptance::ResetBaseline => true,
        };
        if reset_baseline {
            self.reset_all_windows(now);
        }
        self.disconnected = false;
        self.phase = phase;

        let key = StageKey::new(phase, unit);
        let acc = self
            .job_stages
            .entry(key)
            .or_insert_with(|| JobStageAccumulator::new(phase, unit, now));
        acc.pre_target_total = total;
        acc.pre_target_total_kind = total_kind;
        acc.stage_instance = meta.stage_instance;

        if stage_state == TaskStageState::Reused {
            acc.pre_target_high_water = acc.pre_target_high_water.max(completed);
            acc.pre_target_last_observed = completed;
            acc.pre_target_initialized = true;
            acc.reset_baseline(now);
            return true;
        }

        if !acc.pre_target_initialized {
            acc.pre_target_initialized = true;
            acc.pre_target_high_water = completed;
            acc.pre_target_last_observed = completed;
            acc.reset_baseline(now);
            return true;
        }

        if completed < acc.pre_target_last_observed {
            acc.pre_target_last_observed = completed;
            acc.reset_baseline(now);
            return true;
        }

        let delta_reported = completed.saturating_sub(acc.pre_target_last_observed);
        let fresh = completed.saturating_sub(acc.pre_target_high_water);
        let retried = delta_reported.saturating_sub(fresh);
        acc.pre_target_high_water = acc.pre_target_high_water.max(completed);
        acc.pre_target_last_observed = completed;
        acc.record_delta(now, fresh, retried, meta.stage_instance);
        true
    }

    /// Record a 1 Hz sampling tick across all active stages (enables stall detection
    /// when no new bytes arrive within the sliding window).
    pub fn sample_tick(&mut self) {
        if self.terminal.is_some() || self.paused || self.backoff || self.disconnected {
            return;
        }
        let now = self.clock.now();
        for target in self.targets.values_mut() {
            if target.completed_terminal {
                continue;
            }
            for stage in target.stages.values_mut() {
                if stage.stage_state == TaskStageState::Running
                    && stage.waiting == ProgressWaitingReason::None
                    && !stage.window.samples.is_empty()
                {
                    stage.window.record(now, stage.high_water);
                }
            }
        }
        for acc in self.job_stages.values_mut() {
            acc.window.record(now, acc.cumulative_transferred);
        }
    }

    /// Mark a target finished in its current stage (keeps its contributed delta in the job window).
    pub fn complete_target(&mut self, target_key: &str, phase: TaskPhase, unit: TaskUnit) {
        if let Some(target) = self.targets.get_mut(target_key) {
            target.completed_terminal = true;
            if let Some(stage) = target.stages.get_mut(&StageKey::new(phase, unit)) {
                stage.stage_state = TaskStageState::Finished;
                if let Some(total) = stage.total {
                    let now = self.clock.now();
                    let fresh = total.saturating_sub(stage.high_water);
                    stage.high_water = stage.high_water.max(total);
                    stage.last_observed = stage.high_water;
                    if let Some(acc) = self.job_stages.get_mut(&StageKey::new(phase, unit)) {
                        acc.record_delta(now, fresh, 0, stage.stage_instance);
                    }
                }
            }
        }
    }

    /// Pause metering: stops ETA countdown immediately and clears active rate.
    pub fn mark_paused(&mut self) {
        if self.terminal.is_some() {
            return;
        }
        self.paused = true;
        self.backoff = false;
        self.state = TaskState::Paused;
        self.phase = TaskPhase::Paused;
        let now = self.clock.now();
        self.reset_all_windows(now);
    }

    /// Resume after pause/backoff/disconnect: establishes a fresh baseline so no bogus speed spike occurs.
    pub fn mark_resumed(&mut self, new_generation: Option<u64>) {
        if self.terminal.is_some() {
            return;
        }
        if let Some(next_gen) = new_generation
            && next_gen > self.generation
        {
            self.generation = next_gen;
            self.last_sequence = 0;
        }
        self.paused = false;
        self.backoff = false;
        self.disconnected = false;
        self.state = TaskState::Running;
        let now = self.clock.now();
        self.reset_all_windows(now);
    }

    /// Enter retry backoff: stops ETA countdown immediately and flags `Backoff`.
    pub fn mark_backoff(&mut self) {
        if self.terminal.is_some() {
            return;
        }
        self.backoff = true;
        let now = self.clock.now();
        self.reset_all_windows(now);
    }

    /// Mark observation stream disconnected (EOF or lease loss without terminal receipt).
    /// Never promotes job percentage to 100%; stops ETA countdown and marks observation stale.
    pub fn mark_disconnected(&mut self) {
        if self.terminal.is_some() {
            return;
        }
        self.disconnected = true;
        let now = self.clock.now();
        self.reset_all_windows(now);
    }

    /// Advance generation (e.g., requeue before claim or process restart) and reset sampling baselines.
    pub fn bump_generation(&mut self, observation_id: impl Into<String>) {
        if self.terminal.is_some() {
            return;
        }
        self.generation = self.generation.saturating_add(1);
        self.last_sequence = 0;
        self.observation_id = observation_id.into();
        self.paused = false;
        self.backoff = false;
        self.disconnected = false;
        let now = self.clock.now();
        self.reset_all_windows(now);
    }

    /// Apply terminal receipt. Only `TaskState::Succeeded` permits job percent = 100%.
    pub fn mark_terminal(&mut self, state: TaskState) {
        self.terminal = Some(state);
        self.state = state;
        self.paused = state == TaskState::Paused;
        self.backoff = false;
        self.disconnected = false;
        self.phase = match state {
            TaskState::Succeeded => TaskPhase::Done,
            TaskState::Cancelled => TaskPhase::Cancelled,
            TaskState::Paused => TaskPhase::Paused,
            TaskState::Failed => TaskPhase::Failed,
            _ => self.phase,
        };
        let frozen = self.compute_snapshot();
        self.frozen_terminal = Some(frozen);
    }

    /// Read the current two-level metered snapshot.
    pub fn snapshot(&self) -> JobMeterSnapshot {
        if let Some(frozen) = &self.frozen_terminal {
            return frozen.clone();
        }
        self.compute_snapshot()
    }

    /// Read a single target's current metered snapshot by `target_key`.
    pub fn target_snapshot(&self, target_key: &str) -> Option<TargetMeterSnapshot> {
        if let Some(frozen) = &self.frozen_terminal {
            return frozen.targets.get(target_key).cloned();
        }
        let now = self.clock.now();
        let halted = self.halted_reason();
        self.targets
            .get(target_key)
            .map(|t| t.snapshot(now, halted, self.disconnected))
    }

    fn halted_reason(&self) -> Option<ProgressWaitingReason> {
        if self.disconnected {
            Some(ProgressWaitingReason::Disconnected)
        } else if self.paused || self.terminal == Some(TaskState::Paused) {
            Some(ProgressWaitingReason::Paused)
        } else if self.backoff {
            Some(ProgressWaitingReason::Backoff)
        } else if self.terminal.is_some() {
            Some(ProgressWaitingReason::None)
        } else {
            None
        }
    }

    fn accept_meta(&mut self, meta: &ObservationMeta) -> MetaAcceptance {
        let incoming_gen = meta.generation;
        if incoming_gen < self.generation {
            return MetaAcceptance::Reject;
        }
        if incoming_gen > self.generation {
            self.generation = incoming_gen;
            self.attempt = meta.attempt.max(1);
            self.observation_id.clone_from(&meta.observation_id);
            self.last_sequence = meta.sequence;
            self.stage_instance = meta.stage_instance;
            return MetaAcceptance::ResetBaseline;
        }
        if meta.attempt != 0 && meta.attempt < self.attempt {
            return MetaAcceptance::Reject;
        }
        if meta.attempt > self.attempt {
            self.attempt = meta.attempt;
            self.observation_id.clone_from(&meta.observation_id);
            self.last_sequence = meta.sequence;
            self.stage_instance = meta.stage_instance;
            return MetaAcceptance::ResetBaseline;
        }
        if !meta.observation_id.is_empty()
            && !self.observation_id.is_empty()
            && meta.observation_id != self.observation_id
        {
            // New observation session (e.g., sequence reset / process restart).
            self.observation_id.clone_from(&meta.observation_id);
            self.last_sequence = meta.sequence;
            self.stage_instance = meta.stage_instance;
            return MetaAcceptance::ResetBaseline;
        }
        if self.observation_id.is_empty() && !meta.observation_id.is_empty() {
            self.observation_id.clone_from(&meta.observation_id);
        }
        if meta.sequence != 0 && meta.sequence <= self.last_sequence {
            return MetaAcceptance::Reject;
        }
        if meta.sequence != 0 {
            self.last_sequence = meta.sequence;
        }
        if meta.stage_instance != 0 {
            self.stage_instance = meta.stage_instance;
        }
        MetaAcceptance::Accept
    }

    fn reset_all_windows(&mut self, now: Duration) {
        for target in self.targets.values_mut() {
            target.reset_windows(now);
        }
        for acc in self.job_stages.values_mut() {
            acc.reset_baseline(now);
        }
    }

    fn compute_snapshot(&self) -> JobMeterSnapshot {
        let now = self.clock.now();
        let halted = self.halted_reason();
        let targets: BTreeMap<String, TargetMeterSnapshot> = self
            .targets
            .iter()
            .map(|(k, t)| (k.clone(), t.snapshot(now, halted, self.disconnected)))
            .collect();

        let mut stage_meters = Vec::with_capacity(self.job_stages.len());
        for (stage_key, acc) in &self.job_stages {
            stage_meters.push(self.compute_job_stage(*stage_key, acc, now, halted));
        }

        let primary = select_primary_stage(&stage_meters, self.phase, TaskUnit::Bytes);
        let (mut eta_seconds, eta_basis) =
            critical_path_eta(&stage_meters, primary, halted.is_some());

        let total_bytes_retried: u64 = self
            .targets
            .values()
            .map(TargetState::total_bytes_retried)
            .sum::<u64>()
            .max(
                self.job_stages
                    .values()
                    .map(|a| a.cumulative_retried)
                    .sum(),
            );

        let (completed, total, total_kind, raw_percent, mut rate_per_sec, mut waiting_reason) =
            if let Some(p) = primary {
                (
                    p.completed,
                    p.total,
                    p.total_kind,
                    p.percent,
                    p.rate_per_sec,
                    p.waiting_reason,
                )
            } else {
                (
                    0,
                    None,
                    TaskTotalKind::Unknown,
                    None,
                    None,
                    halted.unwrap_or(if self.phase == TaskPhase::Queued {
                        ProgressWaitingReason::Queued
                    } else {
                        ProgressWaitingReason::None
                    }),
                )
            };

        let (exact_percent, percent) = if self.terminal == Some(TaskState::Succeeded) {
            eta_seconds = Some(0);
            rate_per_sec = None;
            waiting_reason = ProgressWaitingReason::None;
            (Some(100.0), Some(100))
        } else if matches!(
            self.phase,
            TaskPhase::Verify | TaskPhase::Seal | TaskPhase::Publish | TaskPhase::Cleanup
        ) {
            // Post-transfer verify/seal/publish stages never display 100% until terminal Succeeded.
            let capped = raw_percent.map(|p| p.min(99.0));
            let display = capped.map(|p| (p.floor() as u32).min(99));
            (capped, display)
        } else {
            let capped = raw_percent.map(|p| p.min(99.0));
            let display = capped.map(|p| (p.floor() as u32).min(99));
            (capped, display)
        };

        if halted.is_some() && self.terminal != Some(TaskState::Succeeded) {
            eta_seconds = None;
            rate_per_sec = None;
            if let Some(reason) = halted {
                waiting_reason = reason;
            }
        }

        let targets_known = self.targets.len() as u64;
        let targets_done = self
            .targets
            .values()
            .filter(|t| t.completed_terminal)
            .count() as u64;

        JobMeterSnapshot {
            execution_path: self.execution_path,
            attempt: self.attempt,
            stage_instance: self.stage_instance,
            observation_id: self.observation_id.clone(),
            sequence: self.last_sequence,
            generation: self.generation,
            state: self.state,
            phase: self.phase,
            completed,
            total,
            total_kind,
            exact_percent,
            percent,
            bytes_retried: total_bytes_retried,
            rate_per_sec,
            eta_seconds,
            eta_basis,
            waiting_reason,
            observation_stale: self.disconnected,
            targets_known,
            targets_done,
            targets_final: self.targets_final,
            stage_meters,
            targets,
        }
    }

    fn compute_job_stage(
        &self,
        stage_key: StageKey,
        acc: &JobStageAccumulator,
        now: Duration,
        halted: Option<ProgressWaitingReason>,
    ) -> StageSnapshot {
        let basis = eta_basis_label(acc.phase, acc.unit);
        let mut target_count = 0usize;
        let mut completed_sum = 0u64;
        let mut total_sum = 0u64;
        let mut any_unknown = false;
        let mut any_estimated = !self.targets_final;
        let mut all_queued = true;
        let mut all_reused = true;
        let mut all_finished = true;
        let mut retried_sum = 0u64;

        for target in self.targets.values() {
            if let Some(stage) = target.stages.get(&stage_key) {
                target_count += 1;
                completed_sum = completed_sum.saturating_add(stage.high_water);
                retried_sum = retried_sum.saturating_add(stage.bytes_retried);
                match (stage.total, stage.total_kind) {
                    (Some(t), TaskTotalKind::Exact) => {
                        total_sum = total_sum.saturating_add(t);
                    }
                    (Some(t), TaskTotalKind::Estimated) => {
                        total_sum = total_sum.saturating_add(t);
                        any_estimated = true;
                    }
                    _ => {
                        any_unknown = true;
                    }
                }
                if stage.waiting != ProgressWaitingReason::Queued {
                    all_queued = false;
                }
                if stage.stage_state != TaskStageState::Reused {
                    all_reused = false;
                }
                if stage.stage_state != TaskStageState::Finished {
                    all_finished = false;
                }
            }
        }

        let (completed, total, total_kind) = if target_count > 0 {
            if any_unknown {
                (completed_sum, None, TaskTotalKind::Unknown)
            } else {
                let kind = if any_estimated {
                    TaskTotalKind::Estimated
                } else {
                    TaskTotalKind::Exact
                };
                (completed_sum, Some(total_sum), kind)
            }
        } else {
            let kind = match acc.pre_target_total_kind {
                TaskTotalKind::Exact if !self.targets_final => TaskTotalKind::Estimated,
                other => other,
            };
            (acc.pre_target_high_water, acc.pre_target_total, kind)
        };

        let retried = retried_sum.max(acc.cumulative_retried);
        let pct = if target_count > 0 && all_reused {
            None
        } else {
            stage_percent(completed, total, total_kind, TaskStageState::Running)
        };

        if let Some(reason) = halted {
            return StageSnapshot {
                phase: acc.phase,
                unit: acc.unit,
                stage_instance: acc.stage_instance,
                completed,
                total,
                total_kind,
                percent: pct,
                rate_per_sec: None,
                eta_seconds: None,
                eta_basis: basis,
                waiting_reason: reason,
                bytes_retried: retried,
            };
        }

        if target_count > 0 && all_reused {
            return StageSnapshot {
                phase: acc.phase,
                unit: acc.unit,
                stage_instance: acc.stage_instance,
                completed,
                total,
                total_kind,
                percent: None,
                rate_per_sec: None,
                eta_seconds: None,
                eta_basis: basis,
                waiting_reason: ProgressWaitingReason::Reused,
                bytes_retried: retried,
            };
        }

        if target_count > 0 && all_queued {
            return StageSnapshot {
                phase: acc.phase,
                unit: acc.unit,
                stage_instance: acc.stage_instance,
                completed,
                total,
                total_kind,
                percent: pct,
                rate_per_sec: None,
                eta_seconds: None,
                eta_basis: basis,
                waiting_reason: ProgressWaitingReason::Queued,
                bytes_retried: retried,
            };
        }

        if target_count > 0 && all_finished {
            return StageSnapshot {
                phase: acc.phase,
                unit: acc.unit,
                stage_instance: acc.stage_instance,
                completed,
                total,
                total_kind,
                percent: pct,
                rate_per_sec: None,
                eta_seconds: Some(0),
                eta_basis: basis,
                waiting_reason: ProgressWaitingReason::None,
                bytes_retried: retried,
            };
        }

        if !is_rate_bearing_phase(acc.phase) || acc.unit == TaskUnit::None {
            return StageSnapshot {
                phase: acc.phase,
                unit: acc.unit,
                stage_instance: acc.stage_instance,
                completed,
                total,
                total_kind,
                percent: pct,
                rate_per_sec: None,
                eta_seconds: None,
                eta_basis: basis,
                waiting_reason: ProgressWaitingReason::None,
                bytes_retried: retried,
            };
        }

        let (rate_per_sec, eta_seconds, waiting_reason) = match acc.window.evaluate(now) {
            RateEvaluation::Estimating => (None, None, ProgressWaitingReason::Estimating),
            RateEvaluation::Stalled => (Some(0.0), None, ProgressWaitingReason::Stalled),
            RateEvaluation::Active {
                rate_per_sec,
                delta,
                elapsed,
            } => {
                let eta =
                    compute_exact_eta_seconds(completed, total, total_kind, delta, elapsed);
                (Some(rate_per_sec), eta, ProgressWaitingReason::None)
            }
        };

        StageSnapshot {
            phase: acc.phase,
            unit: acc.unit,
            stage_instance: acc.stage_instance,
            completed,
            total,
            total_kind,
            percent: pct,
            rate_per_sec,
            eta_seconds,
            eta_basis: basis,
            waiting_reason,
            bytes_retried: retried,
        }
    }
}

enum MetaAcceptance {
    Reject,
    Accept,
    ResetBaseline,
}

fn is_rate_bearing_phase(phase: TaskPhase) -> bool {
    matches!(
        phase,
        TaskPhase::Discover
            | TaskPhase::Resolve
            | TaskPhase::SourceDownload
            | TaskPhase::Remux
            | TaskPhase::Transcode
            | TaskPhase::Transfer
    )
}

pub fn eta_basis_label(phase: TaskPhase, unit: TaskUnit) -> String {
    let phase_name = match phase {
        TaskPhase::Queued => "queued",
        TaskPhase::Discover => "discover",
        TaskPhase::Resolve => "resolve",
        TaskPhase::Probe => "probe",
        TaskPhase::SourceDownload => "source_download",
        TaskPhase::Remux => "remux",
        TaskPhase::Transcode => "transcode",
        TaskPhase::Transfer => "transfer",
        TaskPhase::Verify => "verify",
        TaskPhase::Seal => "seal",
        TaskPhase::Publish => "publish",
        TaskPhase::Cleanup => "cleanup",
        TaskPhase::Done => "done",
        TaskPhase::Paused => "paused",
        TaskPhase::Cancelled => "cancelled",
        TaskPhase::Failed => "failed",
        TaskPhase::Unspecified => "unspecified",
    };
    let unit_name = match unit {
        TaskUnit::Bytes => "bytes",
        TaskUnit::Items => "items",
        TaskUnit::MediaMicroseconds => "media_us",
        TaskUnit::None | TaskUnit::Unspecified => return phase_name.to_owned(),
    };
    format!("{phase_name}:{unit_name}")
}

fn stage_percent(
    completed: u64,
    total: Option<u64>,
    total_kind: TaskTotalKind,
    stage_state: TaskStageState,
) -> Option<f64> {
    if stage_state == TaskStageState::Reused {
        return None;
    }
    if !matches!(total_kind, TaskTotalKind::Exact | TaskTotalKind::Estimated) {
        return None;
    }
    let total = total.filter(|&t| t > 0)?;
    Some((completed.min(total) as f64 / total as f64) * 100.0)
}

/// Exact rational `ceil(max(0, total - completed) / (delta / elapsed))` avoiding
/// floating-point ceiling overshoot on exact ratios.
fn compute_exact_eta_seconds(
    completed: u64,
    total: Option<u64>,
    total_kind: TaskTotalKind,
    delta: u64,
    elapsed: Duration,
) -> Option<u64> {
    if !matches!(total_kind, TaskTotalKind::Exact | TaskTotalKind::Estimated) {
        return None;
    }
    let total = total?;
    if delta == 0 || elapsed.is_zero() {
        return None;
    }
    let remaining = total.saturating_sub(completed);
    if remaining == 0 {
        return Some(0);
    }
    let elapsed_ns = elapsed.as_nanos();
    let num = u128::from(remaining).checked_mul(elapsed_ns);
    let den = u128::from(delta).checked_mul(1_000_000_000);
    match (num, den) {
        (Some(n), Some(d)) if d > 0 => u64::try_from(n.div_ceil(d)).ok(),
        _ => {
            let rate = delta as f64 / elapsed.as_secs_f64();
            if !rate.is_finite() || rate <= 0.0 {
                return None;
            }
            let secs = (remaining as f64 / rate).ceil();
            if secs.is_finite() && secs >= 0.0 && secs <= u64::MAX as f64 {
                Some(secs as u64)
            } else {
                None
            }
        }
    }
}

fn select_primary_stage(
    stages: &[StageSnapshot],
    preferred_phase: TaskPhase,
    preferred_unit: TaskUnit,
) -> Option<&StageSnapshot> {
    if stages.is_empty() {
        return None;
    }
    if let Some(exact) = stages
        .iter()
        .find(|s| s.phase == preferred_phase && s.unit == preferred_unit)
    {
        return Some(exact);
    }
    if let Some(active) = stages.iter().find(|s| {
        s.phase == preferred_phase && (s.rate_per_sec.is_some() || s.eta_seconds.is_some())
    }) {
        return Some(active);
    }
    if let Some(with_rate) = stages.iter().find(|s| s.rate_per_sec.is_some()) {
        return Some(with_rate);
    }
    if let Some(transfer) = stages
        .iter()
        .find(|s| matches!(s.phase, TaskPhase::SourceDownload | TaskPhase::Transfer))
    {
        return Some(transfer);
    }
    stages.first()
}

/// Critical-path ETA across concurrent active stages: overlapping stages count once (`max`).
fn critical_path_eta(
    stages: &[StageSnapshot],
    primary: Option<&StageSnapshot>,
    halted: bool,
) -> (Option<u64>, String) {
    if halted {
        return (
            None,
            primary.map_or_else(String::new, |p| p.eta_basis.clone()),
        );
    }
    let mut best: Option<(u64, &str)> = None;
    for stage in stages {
        if let Some(eta) = stage.eta_seconds
            && best.is_none_or(|(current, _)| eta > current)
        {
            best = Some((eta, stage.eta_basis.as_str()));
        }
    }
    match best {
        Some((eta, basis)) => (Some(eta), basis.to_owned()),
        None => (
            None,
            primary.map_or_else(String::new, |p| p.eta_basis.clone()),
        ),
    }
}
