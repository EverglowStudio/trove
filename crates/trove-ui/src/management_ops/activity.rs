//! `ActivitySession` state machine:
//! workspace-authorized job pages, shared ref-counted `WatchJobProgress` observations
//! per `(node_id, workspace_id, namespace, run_command_id)` where releasing the last observer
//! stops observation WITHOUT cancelling the job, expandable `JobTarget` rows keyed by `target_key`,
//! two-level progress/rate/ETA snapshots with disconnect staleness marking (`<= 1000ms` stopping
//! ETA countdown), and strict `ViewThisBatchState` mapping job results to exact deduplicated
//! `file_ids` & `work_ids` without guessing by import date.

use crate::error::UiError;
use crate::workspace::JobsBadge;
use rust_state::{Context, Feature, Input, TaskId};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

/// Maximum delay (ms) after stream disconnect before marking an observation stale and stopping ETA (E07).
pub const OBSERVATION_STALE_AFTER_MS: u64 = 1_000;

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
    pub fn is_stale_incoming(&self, incoming: &Self) -> bool {
        if incoming.attempt < self.attempt {
            return true;
        }
        if incoming.attempt == self.attempt && incoming.generation < self.generation {
            return true;
        }
        if incoming.attempt == self.attempt
            && incoming.generation == self.generation
            && incoming.observation_id == self.observation_id
            && incoming.sequence < self.sequence
        {
            return true;
        }
        false
    }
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure_label: Option<String>,
    pub stage_meters: Vec<StageMeterView>,
}

/// Whole-job two-level progress snapshot (§09, D01–D05).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JobProgressView {
    pub watermark: ObservationWatermark,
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
    pub skipped_count: u64,
    pub failed_count: u64,
    pub quarantined_count: u64,
    pub directory_count: u64,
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
            skipped_count: 0,
            failed_count: 0,
            quarantined_count: 0,
            directory_count: 0,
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
        self.imported_file_ids.len()
    }

    pub fn imported_work_count(&self) -> usize {
        self.imported_work_ids.len()
    }

    /// Fold one `ListJobResults` page into exact deduplicated batch counts and IDs (D06).
    pub fn apply_page(
        &mut self,
        coverage: ResultsCoverage,
        entries: &[BatchResultEntry],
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

        for entry in entries {
            self.processed_count = self.processed_count.saturating_add(1);
            if entry.quarantined || entry.outcome == BatchResultOutcome::Quarantined {
                self.quarantined_count = self.quarantined_count.saturating_add(1);
                continue;
            }
            if entry.directory || entry.outcome == BatchResultOutcome::Directory {
                self.directory_count = self.directory_count.saturating_add(1);
                continue;
            }
            match entry.outcome {
                BatchResultOutcome::Added | BatchResultOutcome::Updated => {
                    if !entry.projected {
                        missing_set.insert(entry.target_key.clone());
                        continue;
                    }
                    if entry.outcome == BatchResultOutcome::Added {
                        self.added_projected_files = self.added_projected_files.saturating_add(1);
                    } else {
                        self.updated_projected_files =
                            self.updated_projected_files.saturating_add(1);
                    }
                    match &entry.file_id {
                        Some(fid) => {
                            file_set.insert(fid.clone());
                            let locally_visible =
                                local_visible_files.is_none_or(|vis| vis.contains(fid));
                            if !locally_visible {
                                lag_set.insert(fid.clone());
                            } else if let Some(wid) = &entry.work_id {
                                work_set.insert(wid.clone());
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
                    self.unchanged_count = self.unchanged_count.saturating_add(1);
                }
                BatchResultOutcome::Skipped => {
                    self.skipped_count = self.skipped_count.saturating_add(1);
                }
                BatchResultOutcome::Failed => {
                    self.failed_count = self.failed_count.saturating_add(1);
                }
                BatchResultOutcome::Directory | BatchResultOutcome::Quarantined => {}
            }
        }

        self.imported_file_ids = file_set.into_iter().collect();
        self.imported_work_ids = work_set.into_iter().collect();
        self.missing_mapping_targets = missing_set.into_iter().collect();
        self.unowned_file_ids = unowned_set.into_iter().collect();
        self.sync_lag_file_ids = lag_set.into_iter().collect();
        self.recompute_status();
    }

    /// Re-verify local replica visibility for previously lagging/unowned file IDs after sync catches up.
    pub fn apply_local_recheck(
        &mut self,
        visible_file_to_works: &BTreeMap<String, Vec<String>>,
    ) {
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
        self.status = if matches!(
            self.coverage,
            ResultsCoverage::Expired | ResultsCoverage::Evicted | ResultsCoverage::Unavailable
        ) {
            BatchViewStatus::ResultsExpired
        } else if !self.sync_lag_file_ids.is_empty() {
            BatchViewStatus::SyncLag
        } else if !self.missing_mapping_targets.is_empty() && self.imported_file_ids.is_empty() {
            BatchViewStatus::MissingMapping
        } else if !self.unowned_file_ids.is_empty() && self.imported_work_ids.is_empty() {
            BatchViewStatus::Unowned
        } else if self.imported_file_ids.is_empty() {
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
    disconnected_at_ms: Option<u64>,
}

/// Snapshot emitted by `ActivitySession`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ActivitySnapshot {
    pub node_id: String,
    pub workspace_id: String,
    pub jobs: Vec<JobRowState>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
    pub has_more: bool,
    pub badge: JobsBadge,
    pub active_observation_counts: BTreeMap<String, usize>,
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
    LoadJobs {
        status_filter: Option<String>,
        provider_filter: Option<String>,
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
        key: JobObservationKey,
        progress: Box<JobProgressView>,
        active_targets: Vec<JobTargetRowState>,
    },
    /// Mark a watch stream disconnected; starts disconnect staleness check (`<= 1000ms`) and durable recovery.
    StreamDisconnected {
        key: JobObservationKey,
    },
    /// Periodic logical-clock check enforcing `OBSERVATION_STALE_AFTER_MS = 1000` staleness & stopping ETA!
    TickStaleness,
    /// Expand/collapse a job row and load its paginated `JobTarget` rows when expanded.
    SetJobExpanded {
        run_command_id: String,
        expanded: bool,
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
        after: String,
        limit: u32,
    },
    StartWatchJobProgress {
        key: JobObservationKey,
    },
    StopWatchJobProgress {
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
        workspace_id: String,
        run_command_id: String,
    },
    ResumeJob {
        workspace_id: String,
        run_command_id: String,
    },
    CancelJob {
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
    jobs: BTreeMap<String, JobRowState>,
    ordered_job_ids: Vec<String>,
    next_cursor: Option<String>,
    has_more: bool,
    status_filter: Option<String>,
    provider_filter: Option<String>,
    observations: BTreeMap<JobObservationKey, SharedObservationEntry>,
    view_this_batch: Option<ViewThisBatchState>,
    jobs_slot: Option<TaskId>,
    loading: bool,
    last_error: Option<UiError>,
    closed: bool,
}

impl ActivitySession {
    pub fn new(node_id: impl Into<String>, workspace_id: impl Into<String>) -> Self {
        Self {
            node_id: node_id.into(),
            workspace_id: workspace_id.into(),
            jobs: BTreeMap::new(),
            ordered_job_ids: Vec::new(),
            next_cursor: None,
            has_more: false,
            status_filter: None,
            provider_filter: None,
            observations: BTreeMap::new(),
            view_this_batch: None,
            jobs_slot: None,
            loading: false,
            last_error: None,
            closed: false,
        }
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

    fn merge_job(&mut self, incoming: JobRowState) {
        let id = incoming.run_command_id.clone();
        if !self.ordered_job_ids.contains(&id) {
            self.ordered_job_ids.push(id.clone());
        }
        if let Some(existing) = self.jobs.get_mut(&id) {
            let expanded = existing.expanded;
            let targets = existing.targets.clone();
            let next_target_cursor = existing.next_target_cursor.clone();
            let has_more_targets = existing.has_more_targets;
            *existing = incoming;
            existing.expanded = expanded;
            if existing.targets.is_empty() {
                existing.targets = targets;
                existing.next_target_cursor = next_target_cursor;
                existing.has_more_targets = has_more_targets;
            }
            existing.progress.clamp_display_percent();
        } else {
            let mut job = incoming;
            job.progress.clamp_display_percent();
            self.jobs.insert(id, job);
        }
    }

    fn merge_target(job: &mut JobRowState, target: JobTargetRowState) {
        if let Some(existing) = job.targets.get(&target.target_key)
            && existing.watermark.is_stale_incoming(&target.watermark)
        {
            return;
        }
        job.targets.insert(target.target_key.clone(), target);
    }

    fn mark_job_stale(&mut self, key: &JobObservationKey, cx: &mut Context<ActivityWork, ActivityFact>) {
        if let Some(job) = self.jobs.get_mut(&key.run_command_id)
            && !job.progress.state.is_terminal()
            && !job.progress.observation_stale
        {
            job.progress.mark_stale_disconnected();
            for target in job.targets.values_mut() {
                target.observation_stale = true;
                target.eta_seconds = None;
                target.rate_per_sec = None;
                target.waiting_reason = WaitingReason::Disconnected;
            }
            cx.fact(ActivityFact::ObservationMarkedStale { key: key.clone() });
        }
    }
}

impl Feature for ActivitySession {
    const SCHEMA: &'static str = "trove.ui.activity/v1";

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
            .filter_map(|id| self.jobs.get(id).cloned())
            .collect();
        let active_observation_counts = self
            .observations
            .iter()
            .map(|(k, v)| (k.run_command_id.clone(), v.observers.len()))
            .collect();
        ActivitySnapshot {
            node_id: self.node_id.clone(),
            workspace_id: self.workspace_id.clone(),
            jobs,
            next_cursor: self.next_cursor.clone(),
            has_more: self.has_more,
            badge: self.badge(),
            active_observation_counts,
            view_this_batch: self.view_this_batch.clone(),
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
        if self.closed {
            return;
        }
        match input {
            Input::Send(intent) => match intent {
                ActivityIntent::LoadJobs {
                    status_filter,
                    provider_filter,
                    reset,
                } => {
                    self.status_filter = status_filter.clone();
                    self.provider_filter = provider_filter.clone();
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
                    let was_empty = entry.observers.is_empty();
                    entry.observers.insert(observer_id.clone());
                    // Start ONE shared `WatchJobProgress` stream only when ref-count transitions 0 -> 1!
                    if was_empty && entry.watch_task.is_none() {
                        let task = cx.run(ActivityWork::StartWatchJobProgress { key: key.clone() });
                        entry.watch_task = Some(task);
                    }
                }
                ActivityIntent::ReleaseObservation { key, observer_id } => {
                    let should_stop = if let Some(entry) = self.observations.get_mut(key) {
                        entry.observers.remove(observer_id);
                        entry.observers.is_empty()
                    } else {
                        false
                    };
                    if should_stop
                        && let Some(entry) = self.observations.remove(key)
                    {
                        if let Some(tid) = entry.watch_task {
                            cx.cancel(tid);
                        }
                        // Stopping observation NEVER cancels the underlying job!
                        cx.run(ActivityWork::StopWatchJobProgress { key: key.clone() });
                        cx.fact(ActivityFact::ObservationStoppedWithoutCancellingJob {
                            key: key.clone(),
                        });
                    }
                }
                ActivityIntent::ReceiveProgressFrame {
                    key,
                    progress,
                    active_targets,
                } => {
                    if key.workspace_id != self.workspace_id || key.node_id != self.node_id {
                        return;
                    }
                    if let Some(obs) = self.observations.get_mut(key) {
                        obs.disconnected_at_ms = None;
                    }
                    if let Some(existing) = self.jobs.get(&key.run_command_id)
                        && existing.progress.watermark.is_stale_incoming(&progress.watermark)
                    {
                        cx.fact(ActivityFact::StaleFrameRejected {
                            run_command_id: key.run_command_id.clone(),
                            observed_sequence: progress.watermark.sequence,
                            current_sequence: existing.progress.watermark.sequence,
                        });
                        return;
                    }

                    let mut next_progress = (**progress).clone();
                    next_progress.last_sample_at_ms = cx.now_ms();
                    next_progress.clamp_display_percent();

                    if !self.jobs.contains_key(&key.run_command_id) {
                        self.merge_job(JobRowState {
                            run_command_id: key.run_command_id.clone(),
                            namespace: key.namespace.clone(),
                            workspace_id: key.workspace_id.clone(),
                            node_id: key.node_id.clone(),
                            name: key.run_command_id.clone(),
                            provider_id: String::new(),
                            progress: next_progress,
                            expanded: false,
                            targets: BTreeMap::new(),
                            next_target_cursor: None,
                            has_more_targets: false,
                            supports_pause: false,
                            supports_resume: false,
                            supports_cancel: false,
                            supports_retry: false,
                            error_id: None,
                        });
                    } else if let Some(job) = self.jobs.get_mut(&key.run_command_id) {
                        job.progress = next_progress;
                    }

                    if let Some(job) = self.jobs.get_mut(&key.run_command_id) {
                        for target in active_targets {
                            Self::merge_target(job, target.clone());
                        }
                    }
                }
                ActivityIntent::StreamDisconnected { key } => {
                    if let Some(obs) = self.observations.get_mut(key) {
                        obs.disconnected_at_ms = Some(cx.now_ms());
                        if let Some(tid) = obs.watch_task.take() {
                            cx.cancel(tid);
                        }
                    }
                    // Immediately mark stale & stop ETA countdown (`<= 1000ms` budget guaranteed)
                    // and read durable state before re-establishing the stream!
                    self.mark_job_stale(key, cx);
                    cx.run(ActivityWork::ReadDurableJobState { key: key.clone() });
                }
                ActivityIntent::TickStaleness => {
                    let now = cx.now_ms();
                    let stale_keys: Vec<JobObservationKey> = self
                        .observations
                        .iter()
                        .filter_map(|(key, entry)| {
                            let by_disconnect = entry
                                .disconnected_at_ms
                                .is_some_and(|t| now.saturating_sub(t) >= OBSERVATION_STALE_AFTER_MS);
                            let by_silence = self.jobs.get(&key.run_command_id).is_some_and(|j| {
                                j.progress.state.is_active()
                                    && j.progress.last_sample_at_ms > 0
                                    && now.saturating_sub(j.progress.last_sample_at_ms)
                                        >= OBSERVATION_STALE_AFTER_MS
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
                    let should_load = if let Some(job) = self.jobs.get_mut(run_command_id) {
                        job.expanded = *expanded;
                        *expanded && job.targets.is_empty()
                    } else {
                        false
                    };
                    if should_load {
                        cx.run(ActivityWork::ListJobTargets {
                            workspace_id: self.workspace_id.clone(),
                            run_command_id: run_command_id.clone(),
                            after_target_key: String::new(),
                            limit: 64,
                        });
                    }
                }
                ActivityIntent::LoadMoreTargets { run_command_id } => {
                    let Some(job) = self.jobs.get(run_command_id) else {
                        return;
                    };
                    if !job.has_more_targets {
                        return;
                    }
                    cx.run(ActivityWork::ListJobTargets {
                        workspace_id: self.workspace_id.clone(),
                        run_command_id: run_command_id.clone(),
                        after_target_key: job.next_target_cursor.clone().unwrap_or_default(),
                        limit: 64,
                    });
                }
                ActivityIntent::PauseJob { run_command_id } => {
                    if self
                        .jobs
                        .get(run_command_id)
                        .is_some_and(|j| j.supports_pause && !j.progress.state.is_terminal())
                    {
                        cx.run(ActivityWork::PauseJob {
                            workspace_id: self.workspace_id.clone(),
                            run_command_id: run_command_id.clone(),
                        });
                    }
                }
                ActivityIntent::ResumeJob { run_command_id } => {
                    if self
                        .jobs
                        .get(run_command_id)
                        .is_some_and(|j| j.supports_resume && j.progress.state == ObservedJobState::Paused)
                    {
                        cx.run(ActivityWork::ResumeJob {
                            workspace_id: self.workspace_id.clone(),
                            run_command_id: run_command_id.clone(),
                        });
                    }
                }
                ActivityIntent::CancelJob { run_command_id } => {
                    if self
                        .jobs
                        .get(run_command_id)
                        .is_some_and(|j| j.supports_cancel && !j.progress.state.is_terminal())
                    {
                        cx.run(ActivityWork::CancelJob {
                            workspace_id: self.workspace_id.clone(),
                            run_command_id: run_command_id.clone(),
                        });
                    }
                }
                ActivityIntent::OpenViewThisBatch { run_command_id } => {
                    self.view_this_batch = Some(ViewThisBatchState::loading(run_command_id.clone()));
                    cx.run(ActivityWork::ListJobResults {
                        workspace_id: self.workspace_id.clone(),
                        run_command_id: run_command_id.clone(),
                        after: String::new(),
                        limit: 64,
                    });
                }
                ActivityIntent::LoadNextBatchResultsPage => {
                    let Some(batch) = &self.view_this_batch else {
                        return;
                    };
                    if !batch.has_more {
                        return;
                    }
                    cx.run(ActivityWork::ListJobResults {
                        workspace_id: self.workspace_id.clone(),
                        run_command_id: batch.run_command_id.clone(),
                        after: batch.next_cursor.clone().unwrap_or_default(),
                        limit: 64,
                    });
                }
                ActivityIntent::RecheckBatchLocalVisibility => {
                    let Some(batch) = &self.view_this_batch else {
                        return;
                    };
                    if batch.imported_file_ids.is_empty() {
                        return;
                    }
                    cx.run(ActivityWork::CheckLocalFileVisibility {
                        workspace_id: self.workspace_id.clone(),
                        run_command_id: batch.run_command_id.clone(),
                        file_ids: batch.imported_file_ids.clone(),
                    });
                }
                ActivityIntent::CloseViewThisBatch => {
                    self.view_this_batch = None;
                }
                ActivityIntent::Close => {
                    self.closed = true;
                    cx.cancel_slot(&mut self.jobs_slot);
                    // Stop all active progress observations WITHOUT cancelling any running jobs!
                    for (key, entry) in std::mem::take(&mut self.observations) {
                        if let Some(tid) = entry.watch_task {
                            cx.cancel(tid);
                        }
                        cx.run(ActivityWork::StopWatchJobProgress { key });
                    }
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
                    self.merge_job((**job).clone());
                    let is_terminal = job.progress.state.is_terminal();
                    // Re-establish watch stream if observers are still attached and job is non-terminal!
                    if !is_terminal
                        && let Some(obs) = self.observations.get_mut(key)
                        && !obs.observers.is_empty()
                        && obs.watch_task.is_none()
                    {
                        obs.disconnected_at_ms = None;
                        let task = cx.run(ActivityWork::StartWatchJobProgress { key: key.clone() });
                        obs.watch_task = Some(task);
                    }
                }
                ActivityReply::TargetsLoaded {
                    run_command_id,
                    targets,
                    next_target_key,
                    append,
                } => {
                    if let Some(job) = self.jobs.get_mut(run_command_id) {
                        if !*append {
                            job.targets.clear();
                        }
                        for target in targets {
                            Self::merge_target(job, target.clone());
                        }
                        job.next_target_cursor = next_target_key.clone();
                        job.has_more_targets =
                            next_target_key.as_ref().is_some_and(|c| !c.is_empty());
                    }
                }
                ActivityReply::JobControlApplied { job } => {
                    self.merge_job((**job).clone());
                }
                ActivityReply::JobResultsLoaded {
                    run_command_id,
                    coverage,
                    entries,
                    next_cursor,
                    local_visible_files,
                } => {
                    if let Some(batch) = &mut self.view_this_batch
                        && batch.run_command_id == *run_command_id
                    {
                        batch.apply_page(
                            *coverage,
                            entries,
                            next_cursor.clone(),
                            local_visible_files.as_ref(),
                        );
                        if batch.status == BatchViewStatus::Ready {
                            cx.fact(ActivityFact::BatchReadyToOpen {
                                run_command_id: run_command_id.clone(),
                                imported_file_count: batch.imported_file_count(),
                                imported_work_count: batch.imported_work_count(),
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
                            });
                        }
                    }
                }
                ActivityReply::WatchAcknowledged { .. } => {}
                ActivityReply::Failed { error } => {
                    if self.jobs_slot == Some(*id) {
                        self.jobs_slot = None;
                    }
                    self.loading = false;
                    self.last_error = Some(error.clone());
                }
            },
        }
    }
}
