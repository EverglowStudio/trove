//! `ActivitySession` state machine:
//! workspace-authorized job pages, shared ref-counted `WatchJobProgress` observations
//! per `(node_id, workspace_id, namespace, run_command_id)` where releasing the last observer
//! stops observation WITHOUT cancelling the job, expandable `JobTarget` rows keyed by `target_key`,
//! two-level progress/rate/ETA snapshots with disconnect staleness marking (`<= 1000ms` stopping
//! ETA countdown), and strict `ViewThisBatchState` mapping job results to exact deduplicated
//! `file_ids` & `work_ids` without guessing by import date.

use crate::{error::UiError, view_session::BatchViewOpenContext, workspace::JobsBadge};
use rust_state::{Context, Feature, Input, TaskId};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

/// Maximum delay (ms) after stream disconnect before marking an observation stale and stopping ETA (E07).
pub const OBSERVATION_STALE_AFTER_MS: u64 = 1_000;

/// Maximum bounded reconnect attempts after a genuine transport disconnect on a `Live` watch stream (P1-13).
pub const MAX_WATCH_RECONNECT_ATTEMPTS: u32 = 5;

const MAX_RETIRED_OBSERVATION_IDS: usize = 64;

/// Observation stream lifecycle status projected from `JobProgress.observation_status` (P1-13).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ObservationLifecycleStatus {
    #[default]
    Live,
    Completed,
    InactiveUnobserved,
}

/// Shared observation key deduplicating `WatchJobProgress` across Subscription rows and Jobs view (§09).
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JobObservationKey {
    pub node_id: String,
    pub workspace_id: String,
    pub namespace: String,
    pub run_command_id: String,
}

/// Waiting/stall/disconnect reason for progress and ETA rendering (§09).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WaitingReason {
    #[default]
    None,
    Queued,
    Paused,
    Backoff,
    Stalled,
    Reused,
    Disconnected,
    Estimating,
}

/// Denominator certainty kind (§09).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TotalKind {
    #[default]
    Unknown,
    Exact,
    Estimated,
}

/// Lifecycle state of a job observation (§09).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ObservedJobState {
    #[default]
    Unobserved,
    Pending,
    Running,
    Draining,
    Paused,
    Succeeded,
    Cancelled,
    Failed,
}

impl ObservedJobState {
    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::Succeeded | Self::Cancelled | Self::Failed)
    }

    pub const fn is_active(self) -> bool {
        matches!(self, Self::Pending | Self::Running | Self::Draining)
    }
}

/// One stage readout (parallel download / write / transcode stages remain separate!).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StageMeterView {
    pub phase: String,
    pub unit: String,
    pub stage_instance: u64,
    pub completed: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub total: Option<u64>,
    pub total_kind: TotalKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub percent: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rate_per_sec: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub eta_seconds: Option<u64>,
    pub eta_basis: String,
    pub waiting_reason: WaitingReason,
    pub bytes_retried: u64,
}

/// Monotonic identity tuple used to reject stale or out-of-order frames (D05).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObservationWatermark {
    pub attempt: u32,
    pub generation: u64,
    pub sequence: u64,
    pub stage_instance: u64,
    pub observation_id: String,
}

impl ObservationWatermark {
    /// True if `incoming` is strictly older than `self` and MUST be discarded.
    ///
    /// Matches `trove-management`'s `ProgressMeter` ordering: monotonic `generation` is primary,
    /// followed by `attempt` within a generation, then `observation_id` and `sequence`.
    pub fn is_stale_incoming(&self, incoming: &Self) -> bool {
        if incoming.generation < self.generation {
            return true;
        }
        if incoming.generation > self.generation {
            return false;
        }
        if incoming.attempt != 0 && incoming.attempt < self.attempt {
            return true;
        }
        if incoming.attempt > self.attempt {
            return false;
        }
        if incoming.observation_id == self.observation_id && incoming.sequence < self.sequence {
            return true;
        }
        if incoming.observation_id.is_empty() && !self.observation_id.is_empty() {
            return true;
        }
        false
    }
}

/// Per-job / per-target observation guard binding observation identities strictly to
/// monotonic execution generations `(generation, attempt)` and retiring superseded
/// observation IDs (P1-11).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ObservationGuard {
    active: Option<ObservationWatermark>,
    retired_ids: BTreeSet<String>,
    retired_order: VecDeque<String>,
    /// Binds each seen non-empty `observation_id` to its exact `(generation, attempt)`.
    id_bindings: BTreeMap<String, (u64, u32)>,
}

impl ObservationGuard {
    fn retire_id(&mut self, obs_id: &str) {
        if obs_id.is_empty() || !self.retired_ids.insert(obs_id.to_owned()) {
            return;
        }
        self.retired_order.push_back(obs_id.to_owned());
        while self.retired_order.len() > MAX_RETIRED_OBSERVATION_IDS {
            if let Some(evicted) = self.retired_order.pop_front() {
                self.retired_ids.remove(&evicted);
                self.id_bindings.remove(&evicted);
            }
        }
    }

    fn bind_id(&mut self, obs_id: &str, generation: u64, attempt: u32) {
        if obs_id.is_empty() {
            return;
        }
        self.id_bindings
            .entry(obs_id.to_owned())
            .or_insert((generation, attempt));
    }

    /// A progress-only stream publishes each sample once. Activity can also
    /// receive new lifecycle metadata for the same sample and uses `accept`.
    pub fn accept_distinct(&mut self, incoming: &ObservationWatermark) -> bool {
        if self.active.as_ref().is_some_and(|current| {
            current.generation == incoming.generation
                && current.attempt == incoming.attempt
                && current.observation_id == incoming.observation_id
                && current.sequence == incoming.sequence
        }) {
            return false;
        }
        self.accept(incoming)
    }

    pub fn accept(&mut self, incoming: &ObservationWatermark) -> bool {
        // 1. Strictly reject any frame from a retired observation identity!
        if !incoming.observation_id.is_empty()
            && self.retired_ids.contains(&incoming.observation_id)
        {
            return false;
        }
        // 2. Every observation identity is bound to a single `(generation, attempt)` and can never migrate!
        if !incoming.observation_id.is_empty()
            && let Some(&(bound_gen, bound_attempt)) =
                self.id_bindings.get(&incoming.observation_id)
            && (bound_gen != incoming.generation || bound_attempt != incoming.attempt)
        {
            return false;
        }

        if let Some(current) = self.active.clone() {
            if incoming.generation < current.generation {
                return false;
            }
            if incoming.generation > current.generation {
                if !current.observation_id.is_empty()
                    && current.observation_id != incoming.observation_id
                {
                    self.retire_id(&current.observation_id);
                }
                self.bind_id(
                    &incoming.observation_id,
                    incoming.generation,
                    incoming.attempt,
                );
                self.active = Some(incoming.clone());
                return true;
            }
            if incoming.attempt != 0 && incoming.attempt < current.attempt {
                return false;
            }
            if incoming.attempt > current.attempt {
                if !current.observation_id.is_empty()
                    && current.observation_id != incoming.observation_id
                {
                    self.retire_id(&current.observation_id);
                }
                self.bind_id(
                    &incoming.observation_id,
                    incoming.generation,
                    incoming.attempt,
                );
                self.active = Some(incoming.clone());
                return true;
            }
            if incoming.observation_id == current.observation_id {
                if incoming.sequence < current.sequence {
                    return false;
                }
                self.active = Some(incoming.clone());
                return true;
            }
            if incoming.observation_id.is_empty() && !current.observation_id.is_empty() {
                return false;
            }
            // Brand-new non-empty observation identity within the same `(generation, attempt)`:
            // permanently retire the superseded identity so delayed frames from it are rejected!
            if !current.observation_id.is_empty() {
                self.retire_id(&current.observation_id);
            }
            self.bind_id(
                &incoming.observation_id,
                incoming.generation,
                incoming.attempt,
            );
            self.active = Some(incoming.clone());
            return true;
        }

        self.bind_id(
            &incoming.observation_id,
            incoming.generation,
            incoming.attempt,
        );
        self.active = Some(incoming.clone());
        true
    }

    fn retire_for_newer_attempt(&mut self, new_attempt: u32) {
        if let Some(current) = &self.active
            && new_attempt > current.attempt
        {
            let old_id = current.observation_id.clone();
            self.retire_id(&old_id);
            self.active = None;
        }
    }

    fn current_sequence(&self) -> u64 {
        self.active.as_ref().map_or(0, |w| w.sequence)
    }

    fn current_watermark(&self) -> Option<&ObservationWatermark> {
        self.active.as_ref()
    }

    fn has_live_observation(&self) -> bool {
        self.active.is_some()
    }
}

fn is_target_terminal(target: &JobTargetRowState) -> bool {
    target.sealed
        || target.projected
        || target.excluded
        || target.failure_label.is_some()
        || matches!(
            target.phase.trim().to_ascii_lowercase().as_str(),
            "done"
                | "completed"
                | "succeeded"
                | "failed"
                | "skipped"
                | "canceled"
                | "cancelled"
                | "quarantined"
                | "unchanged"
        )
}

fn clear_target_live_rates(target: &mut JobTargetRowState) {
    target.rate_per_sec = None;
    target.eta_seconds = None;
    target.observation_stale = false;
    target.waiting_reason = WaitingReason::None;
    for stage in &mut target.stage_meters {
        stage.rate_per_sec = None;
        stage.eta_seconds = None;
        if stage.waiting_reason == WaitingReason::Disconnected {
            stage.waiting_reason = WaitingReason::None;
        }
    }
}

fn apply_job_control_capabilities(job: &mut JobRowState, can_control_jobs: bool) {
    if !can_control_jobs {
        job.supports_pause = false;
        job.supports_resume = false;
        job.supports_cancel = false;
        job.supports_retry = false;
        return;
    }
    let state = job.progress.state;
    job.supports_cancel = !state.is_terminal() && state != ObservedJobState::Unobserved;
    // Strictly honor server-authoritative `can_pause` / `can_resume` from `trove_management::api::Job` (D04).
    // Never guess pause/resume support from source prefixes or live-only frames before durable confirmation!
    job.supports_pause = match job.server_can_pause {
        Some(can_pause) => {
            can_pause && matches!(state, ObservedJobState::Pending | ObservedJobState::Running)
        }
        None => false,
    };
    job.supports_resume = match job.server_can_resume {
        Some(can_resume) => can_resume && state == ObservedJobState::Paused,
        None => false,
    };
    job.supports_retry = job.supports_retry && state == ObservedJobState::Failed;
}

/// Target-level row inside an expanded Job, keyed strictly by `target_key` (D02).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JobTargetRowState {
    pub target_key: String,
    pub name: String,
    pub media_kind: String,
    pub directory: bool,
    pub watermark: ObservationWatermark,
    pub phase: String,
    pub unit: String,
    pub completed: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub total: Option<u64>,
    pub total_kind: TotalKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub percent: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rate_per_sec: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub eta_seconds: Option<u64>,
    pub eta_basis: String,
    pub waiting_reason: WaitingReason,
    pub bytes_retried: u64,
    pub sealed: bool,
    pub projected: bool,
    pub excluded: bool,
    pub observation_stale: bool,
    /// True after a target leaves the live `active_targets` slice while awaiting durable
    /// `ListJobTargets` confirmation (never fabricated as succeeded/100% before durable proof).
    #[serde(default)]
    pub awaiting_durable_reconcile: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure_label: Option<String>,
    pub stage_meters: Vec<StageMeterView>,
}

/// Whole-job two-level progress snapshot (§09, D01–D05).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JobProgressView {
    pub watermark: ObservationWatermark,
    #[serde(default)]
    pub observation_status: ObservationLifecycleStatus,
    pub state: ObservedJobState,
    pub phase: String,
    pub completed: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub total: Option<u64>,
    pub total_kind: TotalKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exact_percent: Option<f64>,
    /// Display percent clamped to `<= 99` before terminal `Succeeded` (§09, D03).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_percent: Option<u32>,
    pub bytes_retried: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rate_per_sec: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub eta_seconds: Option<u64>,
    pub eta_basis: String,
    pub waiting_reason: WaitingReason,
    pub observation_stale: bool,
    pub targets_known: u64,
    pub targets_done: u64,
    pub targets_final: bool,
    pub last_sample_at_ms: u64,
    pub stage_meters: Vec<StageMeterView>,
}

impl JobProgressView {
    /// Enforce §09 invariant: display percent NEVER reaches 100 before terminal `Succeeded`.
    pub fn clamp_display_percent(&mut self) {
        if self.state == ObservedJobState::Succeeded {
            self.display_percent = Some(100);
            self.eta_seconds = Some(0);
        } else if let Some(pct) = self.display_percent
            && pct >= 100
        {
            self.display_percent = Some(99);
        } else if let Some(exact) = self.exact_percent {
            let floored = exact.clamp(0.0, 99.0).floor() as u32;
            self.display_percent = Some(floored.min(99));
        }
    }

    pub fn mark_stale_disconnected(&mut self) {
        self.observation_stale = true;
        self.eta_seconds = None;
        self.rate_per_sec = None;
        self.waiting_reason = WaitingReason::Disconnected;
        for stage in &mut self.stage_meters {
            stage.eta_seconds = None;
            stage.rate_per_sec = None;
            stage.waiting_reason = WaitingReason::Disconnected;
        }
    }
}

/// One job row in `ActivitySession`, owning its expandable target window.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JobRowState {
    pub run_command_id: String,
    pub namespace: String,
    pub workspace_id: String,
    pub node_id: String,
    pub name: String,
    pub provider_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin: Option<String>,
    /// Durable store revision tracked strictly SEPARATELY from live observation generation (P1-12).
    #[serde(
        default,
        with = "crate::opt_u64_decimal_serde",
        skip_serializing_if = "Option::is_none"
    )]
    pub durable_revision: Option<u64>,
    pub progress: JobProgressView,
    pub expanded: bool,
    pub targets: BTreeMap<String, JobTargetRowState>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_target_cursor: Option<String>,
    pub has_more_targets: bool,
    pub supports_pause: bool,
    pub supports_resume: bool,
    pub supports_cancel: bool,
    pub supports_retry: bool,
    /// Server-authoritative pause capability reported by `trove_management::api::Job.can_pause` (D04).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub server_can_pause: Option<bool>,
    /// Server-authoritative resume capability reported by `trove_management::api::Job.can_resume` (D04).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub server_can_resume: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_id: Option<String>,
}

/// Classification of one result row returned by `ListJobResults` (D06).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BatchResultOutcome {
    Added,
    Updated,
    Unchanged,
    Skipped,
    Failed,
    Directory,
    Quarantined,
}

/// One result entry from `ListJobResults` fed into `ViewThisBatchState`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BatchResultEntry {
    pub target_key: String,
    pub outcome: BatchResultOutcome,
    pub projected: bool,
    pub quarantined: bool,
    pub directory: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub file_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub work_id: Option<String>,
    /// All authorized visible Work IDs associated with this File in deterministic order (P1-23).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub work_ids: Vec<String>,
}

/// Authoritative whole-command batch summary projected from `JobResultsSummary` (P1-23).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BatchResultsSummary {
    pub processed_count: u64,
    pub added_projected_files: u64,
    pub updated_projected_files: u64,
    pub imported_file_count: u64,
    pub imported_work_count: u64,
    pub unchanged_count: u64,
    pub confirmed_skip_count: u64,
    pub skipped_count: u64,
    pub failed_count: u64,
    pub quarantined_count: u64,
    pub directory_count: u64,
    pub missing_mapping_count: u64,
    pub total_targets: u64,
    pub results_expired: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub imported_file_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub imported_work_ids: Vec<String>,
}

/// Coverage string from `JobResults.coverage`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResultsCoverage {
    Live,
    Complete,
    Partial,
    Expired,
    Evicted,
    Unavailable,
}

/// Diagnostic status for "View This Batch" (§09, D06).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BatchViewStatus {
    Loading,
    Ready,
    Empty,
    ResultsExpired,
    MissingMapping,
    Unowned,
    SyncLag,
}

/// Exact "View This Batch" projection for one `run_command_id` (D06).
/// NEVER guesses by import date; strictly maps projected, non-quarantined Added/Updated file receipts.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ViewThisBatchState {
    pub run_command_id: String,
    pub coverage: ResultsCoverage,
    pub status: BatchViewStatus,
    pub processed_count: u64,
    pub added_projected_files: u64,
    pub updated_projected_files: u64,
    pub unchanged_count: u64,
    pub confirmed_skip_count: u64,
    pub skipped_count: u64,
    pub failed_count: u64,
    pub quarantined_count: u64,
    pub directory_count: u64,
    pub total_targets: u64,
    /// Authoritative whole-command distinct imported File count (from `JobResultsSummary` when present).
    pub imported_file_total: u64,
    /// Authoritative whole-command distinct imported Work count (from `JobResultsSummary` when present).
    pub imported_work_total: u64,
    /// Rust-computed distinct imported File count for direct UI display without client-side recounting (Wave 3B P0 #5).
    #[serde(default)]
    pub distinct_file_count: u64,
    /// Rust-computed distinct imported Work count for direct UI display without client-side recounting (Wave 3B P0 #5).
    #[serde(default)]
    pub distinct_work_count: u64,
    /// True once whole-command authoritative counts from `JobResultsSummary` have been applied.
    pub has_authoritative_summary: bool,
    /// Exact deduplicated file IDs imported by this batch.
    pub imported_file_ids: Vec<String>,
    /// Exact deduplicated Work IDs owning those imported files.
    pub imported_work_ids: Vec<String>,
    /// Targets that succeeded/projected without a durable file mapping.
    pub missing_mapping_targets: Vec<String>,
    /// Projected files visible locally that are not yet attached to any Work.
    pub unowned_file_ids: Vec<String>,
    /// Receipt file IDs not yet present in the local SQLite replica (sync lag).
    pub sync_lag_file_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
    pub has_more: bool,
}

impl ViewThisBatchState {
    pub fn loading(run_command_id: impl Into<String>) -> Self {
        Self {
            run_command_id: run_command_id.into(),
            coverage: ResultsCoverage::Live,
            status: BatchViewStatus::Loading,
            processed_count: 0,
            added_projected_files: 0,
            updated_projected_files: 0,
            unchanged_count: 0,
            confirmed_skip_count: 0,
            skipped_count: 0,
            failed_count: 0,
            quarantined_count: 0,
            directory_count: 0,
            total_targets: 0,
            imported_file_total: 0,
            imported_work_total: 0,
            distinct_file_count: 0,
            distinct_work_count: 0,
            has_authoritative_summary: false,
            imported_file_ids: Vec::new(),
            imported_work_ids: Vec::new(),
            missing_mapping_targets: Vec::new(),
            unowned_file_ids: Vec::new(),
            sync_lag_file_ids: Vec::new(),
            next_cursor: None,
            has_more: false,
        }
    }

    pub fn imported_file_count(&self) -> usize {
        if self.has_authoritative_summary {
            usize::try_from(
                self.imported_file_total
                    .max(self.imported_file_ids.len() as u64),
            )
            .unwrap_or(usize::MAX)
        } else {
            self.imported_file_ids.len()
        }
    }

    pub fn imported_work_count(&self) -> usize {
        if self.has_authoritative_summary {
            usize::try_from(
                self.imported_work_total
                    .max(self.imported_work_ids.len() as u64),
            )
            .unwrap_or(usize::MAX)
        } else {
            self.imported_work_ids.len()
        }
    }

    /// Build the D06 `BatchViewOpenContext` carrying deduplicated `work_ids`, exact
    /// added/updated `batch_member_ids` (file IDs), and `pending_sync_file_ids`.
    pub fn open_context(&self) -> BatchViewOpenContext {
        BatchViewOpenContext {
            run_command_id: self.run_command_id.clone(),
            work_ids: self.imported_work_ids.clone(),
            batch_member_ids: self.imported_file_ids.clone(),
            pending_sync_file_ids: self.sync_lag_file_ids.clone(),
            has_pending_sync: !self.sync_lag_file_ids.is_empty(),
        }
    }

    /// Fold one `ListJobResults` page into exact deduplicated batch counts and IDs (D06, P1-23).
    ///
    /// When `summary` (`JobResultsSummary`) is present, whole-command authoritative counts are
    /// applied ONCE/idempotently rather than reconstructed by summing pages, while every page's
    /// entries contribute all authorized `work_ids` and local visibility diagnostics.
    pub fn apply_page(
        &mut self,
        coverage: ResultsCoverage,
        entries: &[BatchResultEntry],
        next_cursor: Option<String>,
        local_visible_files: Option<&BTreeSet<String>>,
    ) {
        self.apply_page_with_summary(coverage, entries, None, next_cursor, local_visible_files);
    }

    pub fn apply_page_with_summary(
        &mut self,
        coverage: ResultsCoverage,
        entries: &[BatchResultEntry],
        summary: Option<&BatchResultsSummary>,
        next_cursor: Option<String>,
        local_visible_files: Option<&BTreeSet<String>>,
    ) {
        self.coverage = coverage;
        self.next_cursor = next_cursor.clone();
        self.has_more = next_cursor.as_ref().is_some_and(|c| !c.is_empty());

        let mut file_set: BTreeSet<String> = self.imported_file_ids.iter().cloned().collect();
        let mut work_set: BTreeSet<String> = self.imported_work_ids.iter().cloned().collect();
        let mut missing_set: BTreeSet<String> =
            self.missing_mapping_targets.iter().cloned().collect();
        let mut unowned_set: BTreeSet<String> = self.unowned_file_ids.iter().cloned().collect();
        let mut lag_set: BTreeSet<String> = self.sync_lag_file_ids.iter().cloned().collect();

        if let Some(sum) = summary {
            // Apply authoritative whole-command counts idempotently (NEVER sum across pages!).
            self.processed_count = sum.processed_count;
            self.added_projected_files = sum.added_projected_files;
            self.updated_projected_files = sum.updated_projected_files;
            self.unchanged_count = sum.unchanged_count;
            self.confirmed_skip_count = sum.confirmed_skip_count;
            self.skipped_count = sum.skipped_count;
            self.failed_count = sum.failed_count;
            self.quarantined_count = sum.quarantined_count;
            self.directory_count = sum.directory_count;
            self.total_targets = sum.total_targets;
            self.imported_file_total = sum.imported_file_count;
            self.imported_work_total = sum.imported_work_count;
            self.has_authoritative_summary = true;

            if sum.results_expired {
                self.coverage = ResultsCoverage::Expired;
            }
            for fid in &sum.imported_file_ids {
                file_set.insert(fid.clone());
                let locally_visible = local_visible_files.is_none_or(|vis| vis.contains(fid));
                if !locally_visible {
                    lag_set.insert(fid.clone());
                } else {
                    lag_set.remove(fid);
                }
            }
            for wid in &sum.imported_work_ids {
                work_set.insert(wid.clone());
            }
        }

        let accumulate_counts = summary.is_none() && !self.has_authoritative_summary;

        for entry in entries {
            if accumulate_counts {
                self.processed_count = self.processed_count.saturating_add(1);
            }
            if entry.quarantined || entry.outcome == BatchResultOutcome::Quarantined {
                if accumulate_counts {
                    self.quarantined_count = self.quarantined_count.saturating_add(1);
                }
                continue;
            }
            if entry.directory || entry.outcome == BatchResultOutcome::Directory {
                if accumulate_counts {
                    self.directory_count = self.directory_count.saturating_add(1);
                }
                continue;
            }
            match entry.outcome {
                BatchResultOutcome::Added | BatchResultOutcome::Updated => {
                    if !entry.projected {
                        missing_set.insert(entry.target_key.clone());
                        continue;
                    }
                    if accumulate_counts {
                        if entry.outcome == BatchResultOutcome::Added {
                            self.added_projected_files =
                                self.added_projected_files.saturating_add(1);
                        } else {
                            self.updated_projected_files =
                                self.updated_projected_files.saturating_add(1);
                        }
                    }
                    match &entry.file_id {
                        Some(fid) => {
                            file_set.insert(fid.clone());
                            let locally_visible =
                                local_visible_files.is_none_or(|vis| vis.contains(fid));
                            let entry_works: Vec<&String> = if !entry.work_ids.is_empty() {
                                entry.work_ids.iter().collect()
                            } else {
                                entry.work_id.iter().collect()
                            };
                            if !locally_visible {
                                lag_set.insert(fid.clone());
                            } else if !entry_works.is_empty() {
                                for wid in entry_works {
                                    work_set.insert(wid.clone());
                                }
                                lag_set.remove(fid);
                                unowned_set.remove(fid);
                            } else {
                                unowned_set.insert(fid.clone());
                            }
                        }
                        None => {
                            missing_set.insert(entry.target_key.clone());
                        }
                    }
                }
                BatchResultOutcome::Unchanged => {
                    if accumulate_counts {
                        self.unchanged_count = self.unchanged_count.saturating_add(1);
                    }
                }
                BatchResultOutcome::Skipped => {
                    if accumulate_counts {
                        self.skipped_count = self.skipped_count.saturating_add(1);
                    }
                }
                BatchResultOutcome::Failed => {
                    if accumulate_counts {
                        self.failed_count = self.failed_count.saturating_add(1);
                    }
                }
                BatchResultOutcome::Directory | BatchResultOutcome::Quarantined => {}
            }
        }

        self.imported_file_ids = file_set.into_iter().collect();
        self.imported_work_ids = work_set.into_iter().collect();
        if !self.has_authoritative_summary {
            self.imported_file_total = self.imported_file_ids.len() as u64;
            self.imported_work_total = self.imported_work_ids.len() as u64;
            self.total_targets = self.processed_count;
        }
        self.missing_mapping_targets = missing_set.into_iter().collect();
        self.unowned_file_ids = unowned_set.into_iter().collect();
        self.sync_lag_file_ids = lag_set.into_iter().collect();
        self.recompute_status();
    }

    /// Re-verify local replica visibility for previously lagging/unowned file IDs after sync catches up.
    pub fn apply_local_recheck(&mut self, visible_file_to_works: &BTreeMap<String, Vec<String>>) {
        let mut work_set: BTreeSet<String> = self.imported_work_ids.iter().cloned().collect();
        let mut still_lagging = Vec::new();
        let mut unowned = Vec::new();
        for fid in &self.imported_file_ids {
            match visible_file_to_works.get(fid) {
                None => still_lagging.push(fid.clone()),
                Some(works) if works.is_empty() => unowned.push(fid.clone()),
                Some(works) => {
                    for w in works {
                        work_set.insert(w.clone());
                    }
                }
            }
        }
        self.imported_work_ids = work_set.into_iter().collect();
        self.sync_lag_file_ids = still_lagging;
        self.unowned_file_ids = unowned;
        self.recompute_status();
    }

    fn recompute_status(&mut self) {
        self.distinct_file_count = self.imported_file_count() as u64;
        self.distinct_work_count = self.imported_work_count() as u64;
        self.status = if matches!(
            self.coverage,
            ResultsCoverage::Expired | ResultsCoverage::Evicted | ResultsCoverage::Unavailable
        ) {
            BatchViewStatus::ResultsExpired
        } else if !self.sync_lag_file_ids.is_empty() {
            BatchViewStatus::SyncLag
        } else if !self.missing_mapping_targets.is_empty() && self.imported_file_ids.is_empty() {
            BatchViewStatus::MissingMapping
        } else if !self.unowned_file_ids.is_empty() && self.imported_work_count() == 0 {
            BatchViewStatus::Unowned
        } else if self.imported_file_count() == 0 {
            BatchViewStatus::Empty
        } else {
            BatchViewStatus::Ready
        };
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct SharedObservationEntry {
    observers: BTreeSet<String>,
    watch_task: Option<TaskId>,
    watch_generation: u64,
    recovery_task: Option<TaskId>,
    disconnected_at_ms: Option<u64>,
    last_frame_received_at_ms: Option<u64>,
    last_server_sampled_at_ms: Option<u64>,
    reconnect_attempts: u32,
    last_completed_status: Option<ObservationLifecycleStatus>,
}

/// Snapshot emitted by `ActivitySession`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ActivitySnapshot {
    pub node_id: String,
    pub can_control_jobs: bool,
    pub workspace_id: String,
    pub jobs: Vec<JobRowState>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
    pub has_more: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status_filter: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_filter: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin_filter: Option<String>,
    pub badge: JobsBadge,
    pub active_observation_counts: BTreeMap<String, usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub focused_run_command_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub view_this_batch: Option<ViewThisBatchState>,
    pub loading: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<UiError>,
    pub closed: bool,
}

/// Intents driving `ActivitySession`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ActivityIntent {
    /// Update authoritative executor `node_id` resolved from connected management backend (Wave 3B P1 #7).
    SetNodeId {
        node_id: String,
    },
    /// Enable or disable management job control actions (`pause`, `resume`, `cancel`, `retry`)
    /// based on current route management capability.
    SetManagementCapabilities {
        can_control_jobs: bool,
    },
    LoadJobs {
        status_filter: Option<String>,
        provider_filter: Option<String>,
        #[serde(default)]
        origin_filter: Option<String>,
        reset: bool,
    },
    /// Acquire a shared `WatchJobProgress` observation for `(key, observer_id)`.
    /// Starts ONE watch on `0 -> 1`; additional observers reuse the existing watch!
    AcquireObservation {
        key: JobObservationKey,
        observer_id: String,
    },
    /// Release one observer. Dropping the last observer stops observation ONLY — NEVER cancels the job!
    ReleaseObservation {
        key: JobObservationKey,
        observer_id: String,
    },
    /// Deliver one live `JobProgress` sample from the shared watch stream.
    ReceiveProgressFrame {
        watch_generation: u64,
        key: JobObservationKey,
        progress: Box<JobProgressView>,
        active_targets: Vec<JobTargetRowState>,
    },
    /// Mark a watch stream disconnected; starts disconnect staleness check (`<= 1000ms`) and durable recovery.
    StreamDisconnected {
        watch_generation: u64,
        key: JobObservationKey,
    },
    /// Normal stream EOF after `Completed` or `InactiveUnobserved` observation status (P1-13).
    /// NEVER treated as a transport disconnect and NEVER triggers a `Watch -> GetJob -> Watch` loop.
    StreamCompleted {
        watch_generation: u64,
        key: JobObservationKey,
        status: ObservationLifecycleStatus,
    },
    /// Periodic logical-clock check enforcing `OBSERVATION_STALE_AFTER_MS = 1000` staleness & stopping ETA!
    TickStaleness,
    /// Expand/collapse a job row and load its paginated `JobTarget` rows when expanded.
    SetJobExpanded {
        run_command_id: String,
        expanded: bool,
    },
    /// Focus and expand a job by `run_command_id`, fetching it via durable `GetJob` if it is
    /// absent from the currently loaded page (Wave 3B P1 #15).
    FocusOrLoadJob {
        run_command_id: String,
    },
    LoadMoreTargets {
        run_command_id: String,
    },
    /// Explicit job control actions (verified against job capability flags).
    PauseJob {
        run_command_id: String,
    },
    ResumeJob {
        run_command_id: String,
    },
    CancelJob {
        run_command_id: String,
    },
    /// Open "View This Batch" for one `run_command_id` (D06).
    OpenViewThisBatch {
        run_command_id: String,
    },
    LoadNextBatchResultsPage,
    RecheckBatchLocalVisibility,
    CloseViewThisBatch,
    /// Close the UI handle: stops observations ONLY — NEVER cancels running jobs!
    Close,
}

/// Asynchronous work emitted by `ActivitySession`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ActivityWork {
    ListJobs {
        node_id: String,
        workspace_id: String,
        status_filter: Option<String>,
        provider_filter: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        origin_filter: Option<String>,
        after: String,
        limit: u32,
    },
    StartWatchJobProgress {
        watch_generation: u64,
        key: JobObservationKey,
    },
    StopWatchJobProgress {
        watch_generation: u64,
        key: JobObservationKey,
    },
    ReadDurableJobState {
        key: JobObservationKey,
    },
    ListJobTargets {
        workspace_id: String,
        run_command_id: String,
        after_target_key: String,
        limit: u32,
    },
    PauseJob {
        node_id: String,
        workspace_id: String,
        run_command_id: String,
    },
    ResumeJob {
        node_id: String,
        workspace_id: String,
        run_command_id: String,
    },
    CancelJob {
        node_id: String,
        workspace_id: String,
        run_command_id: String,
    },
    ListJobResults {
        workspace_id: String,
        run_command_id: String,
        after: String,
        limit: u32,
    },
    CheckLocalFileVisibility {
        workspace_id: String,
        run_command_id: String,
        file_ids: Vec<String>,
    },
}

/// Replies returned to `ActivitySession`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ActivityReply {
    JobsLoaded {
        jobs: Vec<JobRowState>,
        next_cursor: Option<String>,
        append: bool,
    },
    DurableJobLoaded {
        key: JobObservationKey,
        job: Box<JobRowState>,
    },
    TargetsLoaded {
        run_command_id: String,
        targets: Vec<JobTargetRowState>,
        next_target_key: Option<String>,
        append: bool,
    },
    JobControlApplied {
        job: Box<JobRowState>,
    },
    JobResultsLoaded {
        run_command_id: String,
        coverage: ResultsCoverage,
        entries: Vec<BatchResultEntry>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        summary: Option<BatchResultsSummary>,
        next_cursor: Option<String>,
        local_visible_files: Option<BTreeSet<String>>,
    },
    LocalFileVisibilityChecked {
        run_command_id: String,
        visible_file_to_works: BTreeMap<String, Vec<String>>,
    },
    WatchAcknowledged {
        key: JobObservationKey,
    },
    Failed {
        error: UiError,
    },
}

/// Business facts emitted by `ActivitySession`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ActivityFact {
    StaleFrameRejected {
        run_command_id: String,
        observed_sequence: u64,
        current_sequence: u64,
    },
    ObservationMarkedStale {
        key: JobObservationKey,
    },
    ObservationStoppedWithoutCancellingJob {
        key: JobObservationKey,
    },
    BatchReadyToOpen {
        run_command_id: String,
        imported_file_count: usize,
        imported_work_count: usize,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        work_ids: Vec<String>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        batch_member_ids: Vec<String>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        pending_sync_file_ids: Vec<String>,
    },
    Closed,
}

/// Allowlisted metric categories for `ActivitySession`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ActivityMetric {
    JobsLoaded,
    ObservationStarted,
    ObservationStopped,
    ObservationStale,
    BatchLoaded,
}

/// Portable `rust-state` feature owning workspace-scoped jobs, shared progress observation,
/// expandable targets, and "View This Batch" result mapping.
#[derive(Clone, Debug, PartialEq)]
pub struct ActivitySession {
    node_id: String,
    workspace_id: String,
    can_control_jobs: bool,
    jobs: BTreeMap<String, JobRowState>,
    ordered_job_ids: Vec<String>,
    next_cursor: Option<String>,
    has_more: bool,
    status_filter: Option<String>,
    provider_filter: Option<String>,
    origin_filter: Option<String>,
    observations: BTreeMap<JobObservationKey, SharedObservationEntry>,
    watches: rust_state::Subscriptions<JobObservationKey>,
    job_observation_guards: BTreeMap<String, ObservationGuard>,
    target_observation_guards: BTreeMap<(String, String), ObservationGuard>,
    /// Tracks target keys currently present in the latest live `active_targets` slice per job
    /// so targets leaving the active set are reconciled against durable `ListJobTargets` (D02).
    active_target_keys: BTreeMap<String, BTreeSet<String>>,
    /// Departed target keys per job still awaiting durable confirmation (may live on later pages).
    pending_departed_targets: BTreeMap<String, BTreeSet<String>>,
    /// Jobs whose target rows had live departures and should reconcile durable target counts.
    dirty_targets_jobs: BTreeSet<String>,
    /// Jobs for which durable `ListJobTargets` page 1 has been loaded at least once (tracked
    /// independently of live active target arrivals so pre-expand live samples NEVER suppress
    /// fetching durable queued targets and real display names, D02).
    durable_targets_loaded: BTreeSet<String>,
    /// Per-job replaceable slot for target reconciliation queries.
    target_reconcile_slots: BTreeMap<String, TaskId>,
    focused_run_command_id: Option<String>,
    pending_focus_job_id: Option<String>,
    view_this_batch: Option<ViewThisBatchState>,
    jobs_slot: Option<TaskId>,
    focus_slot: Option<TaskId>,
    batch_page: Option<TaskId>,
    batch_visibility: Option<TaskId>,
    // Controls and watch releases settle independently. Keep their originating lifetime
    // through settlement even across A -> B -> A with the same command ID.
    node_generation: u64,
    settlements: BTreeMap<TaskId, u64>,
    loading: bool,
    last_error: Option<UiError>,
    closed: bool,
}

fn is_fallback_job_name(row: &JobRowState) -> bool {
    let trimmed = row.name.trim();
    trimmed.is_empty()
        || trimmed == row.run_command_id
        || (!row.provider_id.is_empty()
            && trimmed == format!("{} ({})", row.provider_id, row.run_command_id))
}

impl ActivitySession {
    pub fn reply_slots(&self, reply: &ActivityReply) -> usize {
        // A full registry with no unacknowledged receipt must still accept
        // control results that cannot create work (including after close).
        if self.closed {
            return 0;
        }
        match reply {
            ActivityReply::JobControlApplied { job } if job.progress.state.is_active() => self
                .observations
                .iter()
                .filter(|(key, obs)| {
                    key.run_command_id == job.run_command_id
                        && !obs.observers.is_empty()
                        && obs.watch_task.is_none()
                })
                .count(),
            ActivityReply::DurableJobLoaded { key, job } => {
                let focus = self.pending_focus_job_id.as_ref() == Some(&job.run_command_id);
                let reconnect = matches!(
                    job.progress.state,
                    ObservedJobState::Running | ObservedJobState::Draining
                ) && self.observations.get(key).is_some_and(|obs| {
                    !obs.observers.is_empty()
                        && obs.watch_task.is_none()
                        && obs.last_completed_status.is_none()
                        && obs.reconnect_attempts <= MAX_WATCH_RECONNECT_ATTEMPTS
                });
                usize::from(focus) + usize::from(reconnect)
            }
            ActivityReply::TargetsLoaded {
                next_target_key: Some(_),
                ..
            } => 1,
            _ => 0,
        }
    }

    /// Include the cost of stopping a live observation even after its start
    /// receipt has been acknowledged. Progress may also refresh target rows.
    pub fn host_slots(&self, intent: &ActivityIntent) -> usize {
        match intent {
            ActivityIntent::AcquireObservation { key, .. }
                if !self.observations.contains_key(key) =>
            {
                // One start plus room to stop every observer, including the new one.
                self.observations.len().saturating_add(2)
            }
            ActivityIntent::SetNodeId { .. } | ActivityIntent::Close => self.observations.len(),
            ActivityIntent::ReceiveProgressFrame { .. }
            | ActivityIntent::StreamDisconnected { .. }
            | ActivityIntent::StreamCompleted { .. } => 2 + self.observations.len(),
            ActivityIntent::SetManagementCapabilities { .. }
            | ActivityIntent::TickStaleness
            | ActivityIntent::RecheckBatchLocalVisibility
            | ActivityIntent::CloseViewThisBatch => 0,
            ActivityIntent::FocusOrLoadJob { .. } => 2 + self.observations.len(),
            // Keep the first continuation possible when all prior tasks
            // are pending and the host has no receipt it could acknowledge.
            _ => {
                1 + self.observations.len()
                    + usize::from(
                        self.pending_focus_job_id.is_some()
                            || !self.target_reconcile_slots.is_empty(),
                    )
            }
        }
    }

    pub fn new(node_id: impl Into<String>, workspace_id: impl Into<String>) -> Self {
        Self {
            node_id: node_id.into(),
            workspace_id: workspace_id.into(),
            can_control_jobs: true,
            jobs: BTreeMap::new(),
            ordered_job_ids: Vec::new(),
            next_cursor: None,
            has_more: false,
            status_filter: None,
            provider_filter: None,
            origin_filter: None,
            observations: BTreeMap::new(),
            watches: rust_state::Subscriptions::default(),
            job_observation_guards: BTreeMap::new(),
            target_observation_guards: BTreeMap::new(),
            active_target_keys: BTreeMap::new(),
            pending_departed_targets: BTreeMap::new(),
            dirty_targets_jobs: BTreeSet::new(),
            durable_targets_loaded: BTreeSet::new(),
            target_reconcile_slots: BTreeMap::new(),
            focused_run_command_id: None,
            pending_focus_job_id: None,
            view_this_batch: None,
            jobs_slot: None,
            focus_slot: None,
            batch_page: None,
            batch_visibility: None,
            node_generation: 0,
            settlements: BTreeMap::new(),
            loading: false,
            last_error: None,
            closed: false,
        }
    }

    fn reconcile_watches(&mut self, cx: &mut Context<ActivityWork, ActivityFact>) {
        let desired = self.observations.iter().filter_map(|(key, entry)| {
            (!entry.observers.is_empty()
                && entry.disconnected_at_ms.is_none()
                && entry.last_completed_status.is_none())
            .then_some(key.clone())
        });
        let changes = self.watches.reconcile(desired);
        // An EOF already removed the source. Explicit releases also ask the
        // driver to stop its transport, without signalling the underlying job.
        for source in changes.start {
            if let Some(entry) = self.observations.get_mut(&source.key) {
                entry.watch_generation = source.generation;
                entry.watch_task = Some(cx.run(ActivityWork::StartWatchJobProgress {
                    key: source.key,
                    watch_generation: source.generation,
                }));
            }
        }
    }

    fn stop_watch(
        &mut self,
        key: &JobObservationKey,
        cx: &mut Context<ActivityWork, ActivityFact>,
    ) {
        if let Some(mut entry) = self.observations.remove(key) {
            cx.cancel_slot(&mut entry.watch_task);
            cx.cancel_slot(&mut entry.recovery_task);
            let release = cx.run(ActivityWork::StopWatchJobProgress {
                key: key.clone(),
                watch_generation: entry.watch_generation,
            });
            self.settlements.insert(release, self.node_generation);
            self.job_observation_guards.remove(&key.run_command_id);
            self.target_observation_guards
                .retain(|(job, _), _| *job != key.run_command_id);
            self.active_target_keys.remove(&key.run_command_id);
        }
    }

    fn stop_batch(&mut self, cx: &mut Context<ActivityWork, ActivityFact>) {
        cx.cancel_slot(&mut self.batch_page);
        cx.cancel_slot(&mut self.batch_visibility);
        self.view_this_batch = None;
    }

    fn stop_observations(&mut self, cx: &mut Context<ActivityWork, ActivityFact>) {
        cx.cancel_slot(&mut self.jobs_slot);
        cx.cancel_slot(&mut self.focus_slot);
        self.stop_batch(cx);
        for (_, tid) in std::mem::take(&mut self.target_reconcile_slots) {
            cx.cancel(tid);
        }
        for key in self.observations.keys().cloned().collect::<Vec<_>>() {
            self.stop_watch(&key, cx);
        }
        self.reconcile_watches(cx);
    }

    fn request_recovery(
        &mut self,
        key: &JobObservationKey,
        cx: &mut Context<ActivityWork, ActivityFact>,
    ) {
        if let Some(entry) = self.observations.get_mut(key) {
            cx.run_latest(
                &mut entry.recovery_task,
                ActivityWork::ReadDurableJobState { key: key.clone() },
            );
        }
    }

    pub fn with_management_control(mut self, can_control_jobs: bool) -> Self {
        self.can_control_jobs = can_control_jobs;
        self
    }

    pub fn job(&self, run_command_id: &str) -> Option<&JobRowState> {
        self.jobs.get(run_command_id)
    }

    pub fn observer_count(&self, key: &JobObservationKey) -> usize {
        self.observations
            .get(key)
            .map_or(0, |entry| entry.observers.len())
    }

    pub fn badge(&self) -> JobsBadge {
        let mut active_count = 0u64;
        let mut has_error = false;
        for job in self.jobs.values() {
            if job.progress.state.is_active() {
                active_count += 1;
            }
            if job.progress.state == ObservedJobState::Failed || job.error_id.is_some() {
                has_error = true;
            }
        }
        JobsBadge {
            active_count,
            has_error,
        }
    }

    /// Merge a durable job snapshot (`ListJobs` / `GetJob` / `JobControlApplied`) without
    /// clobbering active live observation metering or contaminating live observation watermarks
    /// with durable `job.revision` (P1-12).
    fn merge_job(&mut self, incoming: JobRowState) {
        let id = incoming.run_command_id.clone();
        if !self.ordered_job_ids.contains(&id) {
            self.ordered_job_ids.push(id.clone());
        }
        let has_live_obs = self
            .job_observation_guards
            .get(&id)
            .is_some_and(ObservationGuard::has_live_observation);
        if let Some(existing) = self.jobs.get_mut(&id) {
            let expanded = existing.expanded;
            let targets = existing.targets.clone();
            let next_target_cursor = existing.next_target_cursor.clone();
            let has_more_targets = existing.has_more_targets;
            let prev_progress = existing.progress.clone();
            let prev_durable_rev = existing.durable_revision;

            let incoming_attempt = incoming.progress.watermark.attempt;
            let prev_attempt = prev_progress.watermark.attempt;
            let newer_attempt = incoming_attempt > prev_attempt && incoming_attempt > 0;
            let incoming_terminal = incoming.progress.state.is_terminal();
            let durable_supersedes_progress = !has_live_obs
                || incoming_terminal
                || newer_attempt
                || (prev_progress.state == ObservedJobState::Paused
                    && incoming.progress.state.is_active())
                || (incoming.progress.state == ObservedJobState::Paused
                    && (prev_progress.observation_stale
                        || prev_progress.state == ObservedJobState::Paused));

            if newer_attempt {
                self.durable_targets_loaded.remove(&id);
                if let Some(guard) = self.job_observation_guards.get_mut(&id) {
                    guard.retire_for_newer_attempt(incoming_attempt);
                }
            }

            let prev_server_can_pause = existing.server_can_pause;
            let prev_server_can_resume = existing.server_can_resume;
            let prev_name = existing.name.clone();
            let prev_name_is_fallback = is_fallback_job_name(existing);
            let prev_origin = existing.origin.clone();
            *existing = incoming;
            existing.expanded = expanded;
            if !prev_name_is_fallback && is_fallback_job_name(existing) {
                existing.name = prev_name;
            }
            if existing.origin.is_none() {
                existing.origin = prev_origin;
            }
            if existing.targets.is_empty() {
                existing.targets = targets;
                existing.next_target_cursor = next_target_cursor;
                existing.has_more_targets = has_more_targets;
            }
            if existing.durable_revision.is_none() {
                existing.durable_revision = prev_durable_rev;
            }
            if existing.server_can_pause.is_none() {
                existing.server_can_pause = prev_server_can_pause;
            }
            if existing.server_can_resume.is_none() {
                existing.server_can_resume = prev_server_can_resume;
            }
            if !durable_supersedes_progress {
                existing.progress = prev_progress;
            } else if !newer_attempt && !incoming_terminal && has_live_obs {
                // Keep live watermark metadata even when updating paused state from durable store.
                existing.progress.watermark = prev_progress.watermark;
            }
            if !self.can_control_jobs
                || existing.server_can_pause.is_some()
                || existing.server_can_resume.is_some()
            {
                apply_job_control_capabilities(existing, self.can_control_jobs);
            }
            existing.progress.clamp_display_percent();
        } else {
            let mut job = incoming;
            if !self.can_control_jobs
                || job.server_can_pause.is_some()
                || job.server_can_resume.is_some()
            {
                apply_job_control_capabilities(&mut job, self.can_control_jobs);
            }
            job.progress.clamp_display_percent();
            self.jobs.insert(id, job);
        }
    }

    fn merge_target(&mut self, run_command_id: &str, mut target: JobTargetRowState) {
        let guard = self
            .target_observation_guards
            .entry((run_command_id.to_owned(), target.target_key.clone()))
            .or_default();
        if !guard.accept(&target.watermark) {
            return;
        }
        target.awaiting_durable_reconcile = false;
        if let Some(pending) = self.pending_departed_targets.get_mut(run_command_id) {
            pending.remove(&target.target_key);
            if pending.is_empty() {
                self.pending_departed_targets.remove(run_command_id);
            }
        }
        if let Some(job) = self.jobs.get_mut(run_command_id) {
            if let Some(existing) = job.targets.get(&target.target_key) {
                // Never overwrite a real durable display name / media kind / directory flag
                // with a live progress placeholder whose name is empty or raw `target_key` (D02).
                if (target.name.is_empty() || target.name == target.target_key)
                    && !existing.name.is_empty()
                    && existing.name != existing.target_key
                {
                    target.name = existing.name.clone();
                }
                if (target.media_kind.is_empty() || target.media_kind == "file")
                    && !existing.media_kind.is_empty()
                    && existing.media_kind != "file"
                {
                    target.media_kind = existing.media_kind.clone();
                }
                if existing.directory {
                    target.directory = true;
                }
            }
            job.targets.insert(target.target_key.clone(), target);
        }
    }

    /// Merge a durable `ListJobTargets` row without allowing a live `ObservationGuard`
    /// to reject terminal durable counts, while preserving live metering on targets that
    /// are STILL actively streaming (D02).
    fn merge_durable_target(&mut self, run_command_id: &str, mut target: JobTargetRowState) {
        target.awaiting_durable_reconcile = false;
        if let Some(pending) = self.pending_departed_targets.get_mut(run_command_id) {
            pending.remove(&target.target_key);
            if pending.is_empty() {
                self.pending_departed_targets.remove(run_command_id);
            }
        }
        let terminal = is_target_terminal(&target);
        let currently_active = self
            .active_target_keys
            .get(run_command_id)
            .is_some_and(|keys| keys.contains(&target.target_key));
        if terminal {
            clear_target_live_rates(&mut target);
            if let Some(keys) = self.active_target_keys.get_mut(run_command_id) {
                keys.remove(&target.target_key);
            }
            if let Some(job) = self.jobs.get_mut(run_command_id) {
                job.targets.insert(target.target_key.clone(), target);
            }
            return;
        }
        if let Some(job) = self.jobs.get_mut(run_command_id) {
            if currently_active
                && let Some(existing) = job.targets.get_mut(&target.target_key)
                && !is_target_terminal(existing)
            {
                // Preserve live metering on active targets while ALWAYS upgrading placeholder
                // live metadata (`name == ""` or `name == target_key`, default `media_kind`)
                // with authoritative durable display metadata (D02)!
                if !target.name.is_empty()
                    && (existing.name.is_empty() || existing.name == existing.target_key)
                {
                    existing.name = target.name;
                }
                if !target.media_kind.is_empty()
                    && (existing.media_kind.is_empty() || existing.media_kind == "file")
                {
                    existing.media_kind = target.media_kind;
                }
                existing.directory = target.directory;
                return;
            }
            job.targets.insert(target.target_key.clone(), target);
        }
    }

    fn dispatch_target_reconcile(
        &mut self,
        run_command_id: &str,
        after_target_key: String,
        cx: &mut Context<ActivityWork, ActivityFact>,
    ) {
        let work = ActivityWork::ListJobTargets {
            workspace_id: self.workspace_id.clone(),
            run_command_id: run_command_id.to_owned(),
            after_target_key,
            limit: 64,
        };
        if let Some(old_slot) = self.target_reconcile_slots.remove(run_command_id) {
            cx.cancel(old_slot);
        }
        let id = cx.run(work);
        self.target_reconcile_slots
            .insert(run_command_id.to_owned(), id);
    }

    fn mark_job_stale(
        &mut self,
        key: &JobObservationKey,
        cx: &mut Context<ActivityWork, ActivityFact>,
    ) {
        if let Some(job) = self.jobs.get_mut(&key.run_command_id)
            && !job.progress.state.is_terminal()
            && !job.progress.observation_stale
        {
            job.progress.mark_stale_disconnected();
            for target in job.targets.values_mut() {
                if !is_target_terminal(target) {
                    target.observation_stale = true;
                    target.eta_seconds = None;
                    target.rate_per_sec = None;
                    target.waiting_reason = WaitingReason::Disconnected;
                }
            }
            cx.fact(ActivityFact::ObservationMarkedStale { key: key.clone() });
        }
    }
    fn matches_active_filters(&self, job: &JobRowState) -> bool {
        if let Some(status) = self
            .status_filter
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let matches_status = match status.to_ascii_lowercase().as_str() {
                "pending" | "queued" => job.progress.state == ObservedJobState::Pending,
                "running" => matches!(
                    job.progress.state,
                    ObservedJobState::Running | ObservedJobState::Draining
                ),
                "paused" => job.progress.state == ObservedJobState::Paused,
                "completed" | "succeeded" => job.progress.state == ObservedJobState::Succeeded,
                "cancelled" => job.progress.state == ObservedJobState::Cancelled,
                "failed" => job.progress.state == ObservedJobState::Failed,
                _ => true,
            };
            if !matches_status {
                return false;
            }
        }
        if let Some(provider) = self
            .provider_filter
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            && job.provider_id != provider
        {
            return false;
        }
        if let Some(origin) = self
            .origin_filter
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let matches_origin = match origin {
                "non_subscription" => job.origin.as_deref() != Some("subscription"),
                other => job.origin.as_deref() == Some(other),
            };
            if !matches_origin {
                return false;
            }
        }
        true
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ActivityExpected {
    Jobs {
        node: String,
        workspace: String,
        append: bool,
    },
    Watch(JobObservationKey),
    Durable(JobObservationKey),
    Targets(String, bool),
    Control {
        node: String,
        workspace: String,
        command: String,
    },
    Results(String),
    Visibility(String),
}
impl Feature for ActivitySession {
    type ExpectedReply = ActivityExpected;

    fn expected(work: &Self::Work) -> Self::ExpectedReply {
        use ActivityExpected as E;
        use ActivityWork as W;
        match work {
            W::ListJobs {
                node_id,
                workspace_id,
                after,
                ..
            } => E::Jobs {
                node: node_id.clone(),
                workspace: workspace_id.clone(),
                append: !after.is_empty(),
            },
            W::StartWatchJobProgress { key, .. } | W::StopWatchJobProgress { key, .. } => {
                E::Watch(key.clone())
            }
            W::ReadDurableJobState { key } => E::Durable(key.clone()),
            W::ListJobTargets {
                run_command_id,
                after_target_key,
                ..
            } => E::Targets(run_command_id.clone(), !after_target_key.is_empty()),
            W::PauseJob {
                node_id,
                run_command_id,
                workspace_id,
            }
            | W::ResumeJob {
                node_id,
                run_command_id,
                workspace_id,
            }
            | W::CancelJob {
                node_id,
                run_command_id,
                workspace_id,
            } => E::Control {
                node: node_id.clone(),
                workspace: workspace_id.clone(),
                command: run_command_id.clone(),
            },
            W::ListJobResults { run_command_id, .. } => E::Results(run_command_id.clone()),
            W::CheckLocalFileVisibility { run_command_id, .. } => {
                E::Visibility(run_command_id.clone())
            }
        }
    }
    fn accepts(
        &self,
        _id: rust_state::TaskId,
        expected: &Self::ExpectedReply,
        reply: &Self::Reply,
    ) -> bool {
        use ActivityExpected as E;
        use ActivityReply as R;
        match (expected, reply) {
            (
                E::Jobs {
                    node,
                    workspace,
                    append: more,
                },
                R::JobsLoaded { append, jobs, .. },
            ) => {
                more == append
                    && jobs
                        .iter()
                        .all(|j| j.workspace_id == *workspace && j.node_id == *node)
            }
            (E::Watch(k), R::WatchAcknowledged { key }) => key == k,
            (E::Durable(k), R::DurableJobLoaded { key, job }) => {
                k == key
                    && job.run_command_id == k.run_command_id
                    && job.workspace_id == k.workspace_id
                    && job.namespace == k.namespace
                    && job.node_id == k.node_id
            }
            (
                E::Control {
                    node,
                    command,
                    workspace,
                },
                R::JobControlApplied { job },
            ) => {
                job.run_command_id == *command
                    && job.workspace_id == *workspace
                    && job.node_id == *node
            }
            (
                E::Targets(cmd, more),
                R::TargetsLoaded {
                    run_command_id,
                    append,
                    ..
                },
            ) => cmd == run_command_id && more == append,
            (E::Visibility(cmd), R::LocalFileVisibilityChecked { run_command_id, .. })
            | (E::Results(cmd), R::JobResultsLoaded { run_command_id, .. }) => {
                cmd == run_command_id
            }
            (_, R::Failed { .. }) => true,
            _ => false,
        }
    }

    const SCHEMA: &'static str = "trove.ui.activity/v4";

    type Intent = ActivityIntent;
    type Reply = ActivityReply;
    type Work = ActivityWork;
    type Fact = ActivityFact;
    type View = ActivitySnapshot;
    type Metric = ActivityMetric;

    fn view(&self) -> Self::View {
        let jobs = self
            .ordered_job_ids
            .iter()
            .filter_map(|id| self.jobs.get(id))
            .filter(|job| self.matches_active_filters(job))
            .cloned()
            .collect();
        let active_observation_counts = self
            .observations
            .iter()
            .map(|(k, v)| (k.run_command_id.clone(), v.observers.len()))
            .collect();
        let view_this_batch = self.view_this_batch.clone().map(|mut b| {
            b.distinct_file_count = b.imported_file_count() as u64;
            b.distinct_work_count = b.imported_work_count() as u64;
            b
        });
        ActivitySnapshot {
            node_id: self.node_id.clone(),
            can_control_jobs: self.can_control_jobs,
            workspace_id: self.workspace_id.clone(),
            jobs,
            next_cursor: self.next_cursor.clone(),
            has_more: self.has_more,
            status_filter: self.status_filter.clone(),
            provider_filter: self.provider_filter.clone(),
            origin_filter: self.origin_filter.clone(),
            badge: self.badge(),
            active_observation_counts,
            focused_run_command_id: self.focused_run_command_id.clone(),
            view_this_batch,
            loading: self.loading,
            last_error: self.last_error.clone(),
            closed: self.closed,
        }
    }

    fn metrics(
        &self,
        input: &Input<Self::Intent, Self::Reply>,
        step: &rust_state::Step<Self::Work, Self::Fact>,
    ) -> Vec<Self::Metric> {
        let mut out = Vec::new();
        match input {
            Input::Receive {
                reply: ActivityReply::JobsLoaded { .. },
                ..
            } => out.push(ActivityMetric::JobsLoaded),
            Input::Receive {
                reply: ActivityReply::JobResultsLoaded { .. },
                ..
            } => out.push(ActivityMetric::BatchLoaded),
            _ => {}
        }
        for eff in &step.effects {
            if let rust_state::Effect::Run { work, .. } = eff {
                match work {
                    ActivityWork::StartWatchJobProgress { .. } => {
                        out.push(ActivityMetric::ObservationStarted);
                    }
                    ActivityWork::StopWatchJobProgress { .. } => {
                        out.push(ActivityMetric::ObservationStopped);
                    }
                    _ => {}
                }
            }
        }
        if step
            .facts
            .iter()
            .any(|f| matches!(f, ActivityFact::ObservationMarkedStale { .. }))
        {
            out.push(ActivityMetric::ObservationStale);
        }
        out
    }

    fn reduce(
        &mut self,
        input: &Input<Self::Intent, Self::Reply>,
        cx: &mut Context<Self::Work, Self::Fact>,
    ) {
        if let Input::Receive { id, reply } = input {
            if self.focus_slot == Some(*id) && matches!(reply, ActivityReply::Failed { .. }) {
                self.pending_focus_job_id = None;
            }
            if let Some(generation) = self.settlements.remove(id)
                && generation != self.node_generation
            {
                return;
            }
            for slot in [
                &mut self.focus_slot,
                &mut self.batch_page,
                &mut self.batch_visibility,
            ] {
                if *slot == Some(*id) {
                    *slot = None;
                }
            }
        }
        if self.closed {
            return;
        }
        if let Input::Send(
            ActivityIntent::ReceiveProgressFrame {
                key,
                watch_generation,
                ..
            }
            | ActivityIntent::StreamCompleted {
                key,
                watch_generation,
                ..
            }
            | ActivityIntent::StreamDisconnected {
                key,
                watch_generation,
            },
        ) = input
            && self
                .watches
                .current(key)
                .is_none_or(|source| source.generation != *watch_generation)
        {
            return;
        }
        match input {
            Input::Send(intent) => match intent {
                ActivityIntent::SetNodeId { node_id } => {
                    let trimmed = node_id.trim();
                    if !trimmed.is_empty() && trimmed != self.node_id {
                        self.stop_observations(cx);
                        let watches = std::mem::take(&mut self.watches);
                        let generation = self
                            .node_generation
                            .checked_add(1)
                            .expect("node generation exhausted");
                        let settlements = std::mem::take(&mut self.settlements);
                        *self = Self::new(trimmed, self.workspace_id.clone())
                            .with_management_control(self.can_control_jobs);
                        self.watches = watches;
                        self.node_generation = generation;
                        self.settlements = settlements;
                    }
                }
                ActivityIntent::SetManagementCapabilities { can_control_jobs } => {
                    self.can_control_jobs = *can_control_jobs;
                    for job in self.jobs.values_mut() {
                        apply_job_control_capabilities(job, self.can_control_jobs);
                    }
                }
                ActivityIntent::LoadJobs {
                    status_filter,
                    provider_filter,
                    origin_filter,
                    reset,
                } => {
                    self.status_filter = status_filter.clone();
                    self.provider_filter = provider_filter.clone();
                    self.origin_filter = origin_filter.clone();
                    let after = if *reset {
                        self.next_cursor = None;
                        String::new()
                    } else {
                        self.next_cursor.clone().unwrap_or_default()
                    };
                    self.loading = true;
                    cx.run_latest(
                        &mut self.jobs_slot,
                        ActivityWork::ListJobs {
                            node_id: self.node_id.clone(),
                            workspace_id: self.workspace_id.clone(),
                            status_filter: status_filter.clone(),
                            provider_filter: provider_filter.clone(),
                            origin_filter: origin_filter.clone(),
                            after,
                            limit: 64,
                        },
                    );
                }
                ActivityIntent::AcquireObservation { key, observer_id } => {
                    if key.workspace_id != self.workspace_id || key.node_id != self.node_id {
                        return;
                    }
                    let entry = self.observations.entry(key.clone()).or_default();
                    if entry.observers.insert(observer_id.clone()) {
                        self.reconcile_watches(cx);
                    }
                }
                ActivityIntent::ReleaseObservation { key, observer_id } => {
                    if let Some(entry) = self.observations.get_mut(key)
                        && entry.observers.remove(observer_id)
                        && entry.observers.is_empty()
                    {
                        self.stop_watch(key, cx);
                        self.reconcile_watches(cx);
                        cx.fact(ActivityFact::ObservationStoppedWithoutCancellingJob {
                            key: key.clone(),
                        });
                    }
                }
                ActivityIntent::ReceiveProgressFrame {
                    key,
                    watch_generation: _,
                    progress,
                    active_targets,
                } => {
                    let guard = self
                        .job_observation_guards
                        .entry(key.run_command_id.clone())
                        .or_default();
                    let prev_watermark = guard.current_watermark().cloned();
                    let current_seq = guard.current_sequence();
                    if !guard.accept(&progress.watermark) {
                        cx.fact(ActivityFact::StaleFrameRejected {
                            run_command_id: key.run_command_id.clone(),
                            observed_sequence: progress.watermark.sequence,
                            current_sequence: current_seq,
                        });
                        return;
                    }

                    let server_sampled_at = progress.last_sample_at_ms;
                    let watermark_advanced = prev_watermark.as_ref().is_none_or(|prev| {
                        progress.watermark.generation > prev.generation
                            || progress.watermark.attempt > prev.attempt
                            || progress.watermark.sequence > prev.sequence
                            || progress.watermark.observation_id != prev.observation_id
                    });
                    let now = cx.now_ms();
                    if let Some(obs) = self.observations.get_mut(key) {
                        let server_clock_advanced = server_sampled_at > 0
                            && obs
                                .last_server_sampled_at_ms
                                .is_none_or(|prev| server_sampled_at > prev);
                        // Accept genuine heartbeats / keepalives (advancing sequence or server
                        // sampled_at_ms even at 0 B/s) as proof of stream liveness!
                        if watermark_advanced
                            || server_clock_advanced
                            || obs.last_frame_received_at_ms.is_none()
                        {
                            obs.disconnected_at_ms = None;
                            obs.last_frame_received_at_ms = Some(now);
                            if server_sampled_at > 0 {
                                obs.last_server_sampled_at_ms = Some(server_sampled_at);
                            }
                            if progress.observation_status == ObservationLifecycleStatus::Live {
                                obs.reconnect_attempts = 0;
                                obs.last_completed_status = None;
                            }
                        }
                    }

                    let prev_completed = self
                        .jobs
                        .get(&key.run_command_id)
                        .map(|j| j.progress.completed);
                    let mut next_progress = (**progress).clone();
                    next_progress.last_sample_at_ms = now;
                    // Live server heartbeats at 0 B/s without forward progress are `Live` +
                    // `Stalled`, NEVER `Disconnected`!
                    if next_progress.observation_status == ObservationLifecycleStatus::Live
                        && next_progress.state.is_active()
                    {
                        next_progress.observation_stale = false;
                        let zero_rate = next_progress
                            .rate_per_sec
                            .is_none_or(|r| !r.is_finite() || r <= 0.0);
                        let no_delta =
                            prev_completed.is_some_and(|prev| prev == next_progress.completed);
                        if zero_rate && no_delta {
                            next_progress.eta_seconds = None;
                            if matches!(
                                next_progress.waiting_reason,
                                WaitingReason::None | WaitingReason::Disconnected
                            ) {
                                next_progress.waiting_reason = WaitingReason::Stalled;
                            }
                        } else if next_progress.waiting_reason == WaitingReason::Disconnected {
                            next_progress.waiting_reason = WaitingReason::None;
                        }
                    } else if next_progress.observation_status
                        == ObservationLifecycleStatus::InactiveUnobserved
                        && next_progress.state.is_active()
                    {
                        // Active/delegated run temporarily lacking a live progress producer must
                        // remain visibly active + stale/disconnected, NEVER marked completed (D03).
                        next_progress.observation_stale = true;
                        next_progress.rate_per_sec = None;
                        next_progress.eta_seconds = None;
                    }
                    next_progress.clamp_display_percent();

                    let mut job_expanded = false;
                    let is_terminal = next_progress.state.is_terminal();
                    if !self.jobs.contains_key(&key.run_command_id) {
                        self.ordered_job_ids.push(key.run_command_id.clone());
                        let mut row = JobRowState {
                            run_command_id: key.run_command_id.clone(),
                            namespace: key.namespace.clone(),
                            workspace_id: key.workspace_id.clone(),
                            node_id: key.node_id.clone(),
                            name: key.run_command_id.clone(),
                            provider_id: String::new(),
                            origin: None,
                            durable_revision: None,
                            progress: next_progress,
                            expanded: false,
                            targets: BTreeMap::new(),
                            next_target_cursor: None,
                            has_more_targets: false,
                            supports_pause: false,
                            supports_resume: false,
                            supports_cancel: false,
                            supports_retry: false,
                            server_can_pause: None,
                            server_can_resume: None,
                            error_id: None,
                        };
                        apply_job_control_capabilities(&mut row, self.can_control_jobs);
                        self.jobs.insert(key.run_command_id.clone(), row);
                    } else if let Some(job) = self.jobs.get_mut(&key.run_command_id) {
                        job.progress = next_progress;
                        apply_job_control_capabilities(job, self.can_control_jobs);
                        job_expanded = job.expanded;
                    }

                    let incoming_keys: BTreeSet<String> = active_targets
                        .iter()
                        .map(|t| t.target_key.clone())
                        .collect();
                    let departed_keys: Vec<String> = self
                        .active_target_keys
                        .get(&key.run_command_id)
                        .map(|prev| prev.difference(&incoming_keys).cloned().collect())
                        .unwrap_or_default();

                    for target in active_targets {
                        self.merge_target(&key.run_command_id, target.clone());
                    }

                    if !departed_keys.is_empty() {
                        let mut unresolved_departed = Vec::new();
                        if let Some(job) = self.jobs.get_mut(&key.run_command_id) {
                            for dep_key in &departed_keys {
                                if let Some(target) = job.targets.get_mut(dep_key) {
                                    // Clear stale live speed/ETA immediately, NEVER fabricating
                                    // `sealed = true` or `100%` / `"done"` before durable proof!
                                    clear_target_live_rates(target);
                                    if !is_target_terminal(target) {
                                        target.awaiting_durable_reconcile = true;
                                        unresolved_departed.push(dep_key.clone());
                                    }
                                }
                            }
                        }
                        if !unresolved_departed.is_empty() {
                            self.pending_departed_targets
                                .entry(key.run_command_id.clone())
                                .or_default()
                                .extend(unresolved_departed);
                        }
                        self.dirty_targets_jobs.insert(key.run_command_id.clone());
                        if job_expanded {
                            self.dispatch_target_reconcile(&key.run_command_id, String::new(), cx);
                        }
                    }

                    if is_terminal {
                        self.active_target_keys.remove(&key.run_command_id);
                    } else {
                        self.active_target_keys
                            .insert(key.run_command_id.clone(), incoming_keys);
                    }
                }
                ActivityIntent::StreamCompleted { key, status, .. } => {
                    // NEVER treat `InactiveUnobserved` on an actively Running/Draining/Pending run
                    // as normal terminal completion (D03)! Preserve active/stale visibility and
                    // trigger bounded durable reconciliation until a real terminal state arrives.
                    let active_run_unobserved = *status
                        == ObservationLifecycleStatus::InactiveUnobserved
                        && self
                            .jobs
                            .get(&key.run_command_id)
                            .is_some_and(|j| j.progress.state.is_active());
                    if active_run_unobserved {
                        let mut should_reconcile = true;
                        if let Some(obs) = self.observations.get_mut(key) {
                            obs.watch_task = None;
                            obs.disconnected_at_ms = Some(cx.now_ms());
                            if obs.reconnect_attempts >= MAX_WATCH_RECONNECT_ATTEMPTS {
                                should_reconcile = false;
                            } else {
                                obs.reconnect_attempts = obs.reconnect_attempts.saturating_add(1);
                            }
                        }
                        self.reconcile_watches(cx);
                        self.mark_job_stale(key, cx);
                        if should_reconcile {
                            self.request_recovery(key, cx);
                        }
                        return;
                    }
                    if let Some(obs) = self.observations.get_mut(key) {
                        obs.watch_task = None;
                        obs.disconnected_at_ms = None;
                        obs.reconnect_attempts = 0;
                        obs.last_completed_status = Some(*status);
                    }
                    self.reconcile_watches(cx);
                    if let Some(job) = self.jobs.get_mut(&key.run_command_id) {
                        job.progress.observation_status = *status;
                    }
                }
                ActivityIntent::StreamDisconnected { key, .. } => {
                    let job_is_active = self
                        .jobs
                        .get(&key.run_command_id)
                        .is_some_and(|j| j.progress.state.is_active());
                    let already_finished =
                        self.observations.get(key).is_some_and(|obs| {
                            matches!(
                                obs.last_completed_status,
                                Some(ObservationLifecycleStatus::Completed)
                            ) || (!job_is_active
                                && matches!(
                                    obs.last_completed_status,
                                    Some(ObservationLifecycleStatus::InactiveUnobserved)
                                ))
                        }) || self.jobs.get(&key.run_command_id).is_some_and(|j| {
                            j.progress.state.is_terminal()
                                || j.progress.observation_status
                                    == ObservationLifecycleStatus::Completed
                                || (!j.progress.state.is_active()
                                    && j.progress.state != ObservedJobState::Unobserved
                                    && j.progress.observation_status
                                        == ObservationLifecycleStatus::InactiveUnobserved)
                        });
                    if already_finished {
                        if let Some(obs) = self.observations.get_mut(key) {
                            obs.watch_task = None;
                            obs.disconnected_at_ms = None;
                            obs.last_completed_status = Some(ObservationLifecycleStatus::Completed);
                        }
                        self.reconcile_watches(cx);
                        return;
                    }
                    let mut should_reconcile = true;
                    if let Some(obs) = self.observations.get_mut(key) {
                        obs.disconnected_at_ms = Some(cx.now_ms());
                        if let Some(tid) = obs.watch_task.take() {
                            cx.cancel(tid);
                        }
                        if obs.reconnect_attempts >= MAX_WATCH_RECONNECT_ATTEMPTS {
                            should_reconcile = false;
                        } else {
                            obs.reconnect_attempts = obs.reconnect_attempts.saturating_add(1);
                        }
                    }
                    self.reconcile_watches(cx);
                    // Immediately mark stale & stop ETA countdown (`<= 1000ms` budget guaranteed)
                    // and read durable state before deciding whether to re-establish a live stream.
                    self.mark_job_stale(key, cx);
                    if should_reconcile {
                        self.request_recovery(key, cx);
                    }
                }
                ActivityIntent::TickStaleness => {
                    let now = cx.now_ms();
                    let stale_keys: Vec<JobObservationKey> = self
                        .observations
                        .iter()
                        .filter_map(|(key, entry)| {
                            if entry.last_completed_status.is_some() {
                                return None;
                            }
                            let by_disconnect = entry.disconnected_at_ms.is_some_and(|t| {
                                now.saturating_sub(t) >= OBSERVATION_STALE_AFTER_MS
                            });
                            let by_silence = self.jobs.get(&key.run_command_id).is_some_and(|j| {
                                let last_sample = entry.last_frame_received_at_ms.or_else(|| {
                                    (j.progress.last_sample_at_ms > 0)
                                        .then_some(j.progress.last_sample_at_ms)
                                });
                                j.progress.state.is_active()
                                    && j.progress.observation_status
                                        == ObservationLifecycleStatus::Live
                                    && last_sample.is_some_and(|t| {
                                        now.saturating_sub(t) >= OBSERVATION_STALE_AFTER_MS
                                    })
                            });
                            (by_disconnect || by_silence).then(|| key.clone())
                        })
                        .collect();
                    for key in stale_keys {
                        self.mark_job_stale(&key, cx);
                    }
                }
                ActivityIntent::SetJobExpanded {
                    run_command_id,
                    expanded,
                } => {
                    let was_dirty = *expanded
                        && (self.dirty_targets_jobs.contains(run_command_id)
                            || self
                                .pending_departed_targets
                                .get(run_command_id)
                                .is_some_and(|s| !s.is_empty()));
                    // Track durable target fetch independently from live active sample arrivals so
                    // pre-expand live samples NEVER suppress fetching queued durable targets (D02)!
                    let durable_not_loaded =
                        *expanded && !self.durable_targets_loaded.contains(run_command_id);
                    let should_load = if let Some(job) = self.jobs.get_mut(run_command_id) {
                        job.expanded = *expanded;
                        *expanded && (durable_not_loaded || job.targets.is_empty() || was_dirty)
                    } else {
                        false
                    };
                    if should_load {
                        self.dispatch_target_reconcile(run_command_id, String::new(), cx);
                    }
                }
                ActivityIntent::FocusOrLoadJob { run_command_id } => {
                    cx.cancel_slot(&mut self.focus_slot);
                    self.focused_run_command_id = Some(run_command_id.clone());
                    let durable_not_loaded = !self.durable_targets_loaded.contains(run_command_id);
                    let should_load = if let Some(job) = self.jobs.get_mut(run_command_id) {
                        self.pending_focus_job_id = None;
                        job.expanded = true;
                        Some(durable_not_loaded || job.targets.is_empty())
                    } else {
                        None
                    };
                    match should_load {
                        Some(true) => {
                            self.dispatch_target_reconcile(run_command_id, String::new(), cx);
                        }
                        Some(false) => {}
                        None => {
                            self.pending_focus_job_id = Some(run_command_id.clone());
                            cx.run_latest(
                                &mut self.focus_slot,
                                ActivityWork::ReadDurableJobState {
                                    key: JobObservationKey {
                                        node_id: self.node_id.clone(),
                                        workspace_id: self.workspace_id.clone(),
                                        namespace:
                                            super::subscriptions::CANONICAL_OBSERVATION_NAMESPACE
                                                .to_owned(),
                                        run_command_id: run_command_id.clone(),
                                    },
                                },
                            );
                        }
                    }
                }
                ActivityIntent::LoadMoreTargets { run_command_id } => {
                    let Some(job) = self.jobs.get(run_command_id) else {
                        return;
                    };
                    if !job.has_more_targets {
                        return;
                    }
                    self.dispatch_target_reconcile(
                        run_command_id,
                        job.next_target_cursor.clone().unwrap_or_default(),
                        cx,
                    );
                }
                ActivityIntent::PauseJob { run_command_id } => {
                    if self.can_control_jobs
                        && self
                            .jobs
                            .get(run_command_id)
                            .is_some_and(|j| j.supports_pause && !j.progress.state.is_terminal())
                    {
                        let task = cx.run(ActivityWork::PauseJob {
                            node_id: self.node_id.clone(),
                            workspace_id: self.workspace_id.clone(),
                            run_command_id: run_command_id.clone(),
                        });
                        self.settlements.insert(task, self.node_generation);
                    }
                }
                ActivityIntent::ResumeJob { run_command_id } => {
                    if self.can_control_jobs
                        && self.jobs.get(run_command_id).is_some_and(|j| {
                            j.supports_resume && j.progress.state == ObservedJobState::Paused
                        })
                    {
                        let task = cx.run(ActivityWork::ResumeJob {
                            node_id: self.node_id.clone(),
                            workspace_id: self.workspace_id.clone(),
                            run_command_id: run_command_id.clone(),
                        });
                        self.settlements.insert(task, self.node_generation);
                    }
                }
                ActivityIntent::CancelJob { run_command_id } => {
                    if self.can_control_jobs
                        && self
                            .jobs
                            .get(run_command_id)
                            .is_some_and(|j| j.supports_cancel && !j.progress.state.is_terminal())
                    {
                        let task = cx.run(ActivityWork::CancelJob {
                            node_id: self.node_id.clone(),
                            workspace_id: self.workspace_id.clone(),
                            run_command_id: run_command_id.clone(),
                        });
                        self.settlements.insert(task, self.node_generation);
                    }
                }
                ActivityIntent::OpenViewThisBatch { run_command_id } => {
                    self.stop_batch(cx);
                    self.view_this_batch =
                        Some(ViewThisBatchState::loading(run_command_id.clone()));
                    cx.run_latest(
                        &mut self.batch_page,
                        ActivityWork::ListJobResults {
                            workspace_id: self.workspace_id.clone(),
                            run_command_id: run_command_id.clone(),
                            after: String::new(),
                            limit: 64,
                        },
                    );
                }
                ActivityIntent::LoadNextBatchResultsPage => {
                    let Some(batch) = &self.view_this_batch else {
                        return;
                    };
                    if !batch.has_more {
                        return;
                    }
                    cx.run_latest(
                        &mut self.batch_page,
                        ActivityWork::ListJobResults {
                            workspace_id: self.workspace_id.clone(),
                            run_command_id: batch.run_command_id.clone(),
                            after: batch.next_cursor.clone().unwrap_or_default(),
                            limit: 64,
                        },
                    );
                }
                ActivityIntent::RecheckBatchLocalVisibility => {
                    let Some(batch) = &self.view_this_batch else {
                        return;
                    };
                    if batch.imported_file_ids.is_empty() {
                        return;
                    }
                    cx.run_latest(
                        &mut self.batch_visibility,
                        ActivityWork::CheckLocalFileVisibility {
                            workspace_id: self.workspace_id.clone(),
                            run_command_id: batch.run_command_id.clone(),
                            file_ids: batch.imported_file_ids.clone(),
                        },
                    );
                }
                ActivityIntent::CloseViewThisBatch => {
                    self.stop_batch(cx);
                }
                ActivityIntent::Close => {
                    self.closed = true;
                    self.stop_observations(cx);
                    cx.fact(ActivityFact::Closed);
                }
            },
            Input::Receive { id, reply } => match reply {
                ActivityReply::JobsLoaded {
                    jobs,
                    next_cursor,
                    append,
                } => {
                    if self.jobs_slot == Some(*id) {
                        self.jobs_slot = None;
                    }
                    self.loading = false;
                    self.last_error = None;
                    if !*append {
                        self.ordered_job_ids.clear();
                    }
                    for job in jobs {
                        if job.workspace_id != self.workspace_id {
                            continue;
                        }
                        self.merge_job(job.clone());
                    }
                    self.next_cursor = next_cursor.clone();
                    self.has_more = next_cursor.as_ref().is_some_and(|c| !c.is_empty());
                }
                ActivityReply::DurableJobLoaded { key, job } => {
                    if let Some(entry) = self.observations.get_mut(key)
                        && entry.recovery_task == Some(*id)
                    {
                        entry.recovery_task = None;
                    }
                    let loaded_id = job.run_command_id.clone();
                    self.merge_job((**job).clone());
                    if self.pending_focus_job_id.as_deref() == Some(loaded_id.as_str()) {
                        self.pending_focus_job_id = None;
                        let durable_not_loaded = !self.durable_targets_loaded.contains(&loaded_id);
                        let should_load_targets =
                            if let Some(stored) = self.jobs.get_mut(&loaded_id) {
                                stored.expanded = true;
                                durable_not_loaded || stored.targets.is_empty()
                            } else {
                                false
                            };
                        if should_load_targets {
                            self.dispatch_target_reconcile(&loaded_id, String::new(), cx);
                        }
                    }
                    // ONLY re-establish watch when the durable job is actively Running/Draining
                    // (NEVER auto-rewatch Pending, Paused, Unobserved, or terminal jobs — P1-13)!
                    let actively_executing = matches!(
                        job.progress.state,
                        ObservedJobState::Running | ObservedJobState::Draining
                    );
                    if actively_executing
                        && let Some(obs) = self.observations.get_mut(key)
                        && !obs.observers.is_empty()
                        && obs.watch_task.is_none()
                        && obs.last_completed_status.is_none()
                        && obs.reconnect_attempts <= MAX_WATCH_RECONNECT_ATTEMPTS
                    {
                        obs.disconnected_at_ms = None;
                        self.reconcile_watches(cx);
                    }
                }
                ActivityReply::TargetsLoaded {
                    run_command_id,
                    targets,
                    next_target_key,
                    append,
                } => {
                    self.target_reconcile_slots.remove(run_command_id);
                    self.durable_targets_loaded.insert(run_command_id.clone());
                    if let Some(job) = self.jobs.get_mut(run_command_id)
                        && !*append
                    {
                        let active_keys = self.active_target_keys.get(run_command_id);
                        let incoming_keys: BTreeSet<&str> =
                            targets.iter().map(|t| t.target_key.as_str()).collect();
                        // Preserve currently streaming live targets, already-reconciled terminal
                        // targets from earlier windows, and departed targets still awaiting
                        // durable confirmation on subsequent pages.
                        job.targets.retain(|key, existing| {
                            active_keys.is_some_and(|set| set.contains(key))
                                || ((is_target_terminal(existing)
                                    || existing.awaiting_durable_reconcile)
                                    && !incoming_keys.contains(key.as_str()))
                        });
                    }
                    for target in targets {
                        self.merge_durable_target(run_command_id, target.clone());
                    }
                    let next_cursor = next_target_key.as_ref().filter(|c| !c.is_empty()).cloned();
                    let expanded = if let Some(job) = self.jobs.get_mut(run_command_id) {
                        job.next_target_cursor = next_cursor.clone();
                        job.has_more_targets = next_cursor.is_some();
                        job.expanded
                    } else {
                        false
                    };

                    let has_unresolved_departed = self
                        .pending_departed_targets
                        .get(run_command_id)
                        .is_some_and(|pending| !pending.is_empty());
                    if has_unresolved_departed {
                        if let Some(cursor) = next_cursor
                            && expanded
                        {
                            self.dispatch_target_reconcile(run_command_id, cursor, cx);
                        } else if next_target_key.as_ref().is_none_or(|c| c.is_empty()) {
                            // Exhausted all durable pages; clear pending flags on any unfound entries.
                            if let Some(remaining) =
                                self.pending_departed_targets.remove(run_command_id)
                                && let Some(job) = self.jobs.get_mut(run_command_id)
                            {
                                for k in remaining {
                                    if let Some(target) = job.targets.get_mut(&k) {
                                        target.awaiting_durable_reconcile = false;
                                    }
                                }
                            }
                            self.dirty_targets_jobs.remove(run_command_id);
                        }
                    } else {
                        self.dirty_targets_jobs.remove(run_command_id);
                    }
                }
                ActivityReply::JobControlApplied { job } => {
                    let run_id = job.run_command_id.clone();
                    // Re-attach live observation for ANY active resumed state (`Pending` / `Queued`
                    // / `Running` / `Draining`), since newly admitted resumes return `Pending`!
                    let resumed_active = job.progress.state.is_active();
                    self.merge_job((**job).clone());
                    if resumed_active {
                        let keys_to_rewatch: Vec<JobObservationKey> = self
                            .observations
                            .iter()
                            .filter(|&(k, obs)| {
                                k.run_command_id == run_id
                                    && !obs.observers.is_empty()
                                    && obs.watch_task.is_none()
                            })
                            .map(|(k, _)| k.clone())
                            .collect();
                        for key in keys_to_rewatch {
                            if let Some(obs) = self.observations.get_mut(&key) {
                                obs.disconnected_at_ms = None;
                                obs.last_completed_status = None;
                                obs.reconnect_attempts = 0;
                                self.reconcile_watches(cx);
                            }
                        }
                    }
                }
                ActivityReply::JobResultsLoaded {
                    run_command_id,
                    coverage,
                    entries,
                    summary,
                    next_cursor,
                    local_visible_files,
                } => {
                    if let Some(batch) = &mut self.view_this_batch
                        && batch.run_command_id == *run_command_id
                    {
                        // A pending check only covers the previous page set.
                        cx.cancel_slot(&mut self.batch_visibility);
                        batch.apply_page_with_summary(
                            *coverage,
                            entries,
                            summary.as_ref(),
                            next_cursor.clone(),
                            local_visible_files.as_ref(),
                        );
                        if batch.status == BatchViewStatus::Ready {
                            cx.fact(ActivityFact::BatchReadyToOpen {
                                run_command_id: run_command_id.clone(),
                                imported_file_count: batch.imported_file_count(),
                                imported_work_count: batch.imported_work_count(),
                                work_ids: batch.imported_work_ids.clone(),
                                batch_member_ids: batch.imported_file_ids.clone(),
                                pending_sync_file_ids: batch.sync_lag_file_ids.clone(),
                            });
                        }
                    }
                }
                ActivityReply::LocalFileVisibilityChecked {
                    run_command_id,
                    visible_file_to_works,
                } => {
                    if let Some(batch) = &mut self.view_this_batch
                        && batch.run_command_id == *run_command_id
                    {
                        batch.apply_local_recheck(visible_file_to_works);
                        if batch.status == BatchViewStatus::Ready {
                            cx.fact(ActivityFact::BatchReadyToOpen {
                                run_command_id: run_command_id.clone(),
                                imported_file_count: batch.imported_file_count(),
                                imported_work_count: batch.imported_work_count(),
                                work_ids: batch.imported_work_ids.clone(),
                                batch_member_ids: batch.imported_file_ids.clone(),
                                pending_sync_file_ids: batch.sync_lag_file_ids.clone(),
                            });
                        }
                    }
                }
                ActivityReply::WatchAcknowledged { .. } => {}
                ActivityReply::Failed { error } => {
                    self.target_reconcile_slots.retain(|_, task| *task != *id);
                    if self.jobs_slot == Some(*id) {
                        self.jobs_slot = None;
                        self.loading = false;
                    }
                    self.last_error = Some(error.clone());
                }
            },
        }
    }
}
