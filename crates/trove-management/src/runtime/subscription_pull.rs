//! A frozen subscription binding authorizes work on its NAS job. Discovery,
//! placement, files and completion share the ordinary Weft job tables.
use super::*;
use crate::store::{
    entities::{subscription_run as runs, subscription_runtime as states},
    subscriptions::PullSubscriptionAssignment,
};
use connectrpc::ErrorCode;
use sea_orm::{ColumnTrait, EntityTrait, QueryFilter, sea_query::Expr};
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicI64, Ordering};
use weft_ingest::jobs::{
    self, DiscoveryPage, FailureKind, FileDelivery, JobClaim, JobError, JobLeaseProof, JobStore,
    MAX_PAGE, PublicationReceipt, SourceTarget, SubmitJob,
};

pub const LEASE_MS: u32 = 30_000;
pub use super::progress::{DELEGATED_DISCONNECT_TIMEOUT, DELEGATED_REPORT_INTERVAL};
const OPERATION: &str = "subscription_pull";
const MAX_DELEGATED_REPORT_TARGETS: usize = 128;

#[derive(Default)]
struct ReporterInner {
    sequence: u64,
    dirty: bool,
    focused_target_key: Option<String>,
    run_stage: Option<TaskStage>,
    targets: BTreeMap<(String, i32, i32), DelegatedTargetStageObservation>,
    pending_terminal: BTreeMap<String, DelegatedTargetStageObservation>,
    target_names: BTreeMap<String, String>,
    targets_known: Option<u64>,
    targets_done: Option<u64>,
    targets_final: Option<bool>,
    bytes_done_total: Option<u64>,
    bytes_total: Option<u64>,
    total_kind: TaskTotalKind,
}

/// Thread-safe, monotonic stage/target progress collector for a delegated pull worker.
/// Target names stay strictly in memory for authorized progress projection and never enter logs.
pub struct DelegatedProgressReporter {
    command_id: String,
    attempt: u64,
    execution_node_id: String,
    observation_id: String,
    started_at: std::time::Instant,
    inner: Mutex<ReporterInner>,
}

impl DelegatedProgressReporter {
    pub fn new(
        command_id: impl Into<String>,
        attempt: u64,
        execution_node_id: impl Into<String>,
    ) -> Self {
        Self {
            command_id: command_id.into(),
            attempt,
            execution_node_id: execution_node_id.into(),
            observation_id: uuid::Uuid::now_v7().to_string(),
            started_at: std::time::Instant::now(),
            inner: Mutex::new(ReporterInner {
                total_kind: TaskTotalKind::Unspecified,
                ..Default::default()
            }),
        }
    }

    pub fn observation_id(&self) -> &str {
        &self.observation_id
    }

    pub fn set_current_target(&self, target_key: Option<String>, target_name: Option<String>) {
        let mut inner = self.inner.lock().expect("delegated progress reporter");
        if let (Some(key), Some(name)) = (&target_key, target_name)
            && !name.is_empty()
        {
            inner.target_names.insert(key.clone(), name);
        }
        inner.focused_target_key = target_key;
        inner.dirty = true;
    }

    pub fn set_run_stage(&self, stage: TaskStage) {
        let mut inner = self.inner.lock().expect("delegated progress reporter");
        inner.run_stage = Some(stage);
        inner.dirty = true;
    }

    pub fn clear_run_stage(&self) {
        let mut inner = self.inner.lock().expect("delegated progress reporter");
        if inner.run_stage.take().is_some() {
            inner.dirty = true;
        }
    }

    pub fn set_totals(
        &self,
        targets_known: Option<u64>,
        targets_done: Option<u64>,
        targets_final: Option<bool>,
        bytes_done_total: Option<u64>,
        bytes_total: Option<u64>,
        total_kind: TaskTotalKind,
    ) {
        let mut inner = self.inner.lock().expect("delegated progress reporter");
        inner.targets_known = targets_known;
        inner.targets_done = targets_done;
        inner.targets_final = targets_final;
        inner.bytes_done_total = bytes_done_total;
        inner.bytes_total = bytes_total;
        inner.total_kind = total_kind;
        inner.dirty = true;
    }

    /// Transition a target to a terminal state (`Succeeded`, `Failed`, or `Cancelled`),
    /// removing all prior active stages and queueing a single terminal departure frame.
    pub fn finish_target(&self, target_key: &str, terminal_state: TaskState) {
        let mut inner = self.inner.lock().expect("delegated progress reporter");
        inner.targets.retain(|(k, _, _), _| k != target_key);
        let name = inner.target_names.remove(target_key);
        if inner.focused_target_key.as_deref() == Some(target_key) {
            inner.focused_target_key = None;
        }
        let phase = match terminal_state {
            TaskState::Failed => TaskPhase::Failed,
            TaskState::Cancelled => TaskPhase::Cancelled,
            _ => TaskPhase::Done,
        };
        inner.pending_terminal.insert(
            target_key.to_owned(),
            DelegatedTargetStageObservation {
                target_key: target_key.to_owned(),
                target_name: name,
                phase: phase.into(),
                unit: TaskUnit::Items.into(),
                stage_state: TaskStageState::Finished.into(),
                stage_instance: 1,
                completed: u64::from(terminal_state == TaskState::Succeeded),
                total: Some(1),
                total_kind: TaskTotalKind::Exact.into(),
                waiting_reason: ProgressWaitingReason::None.into(),
                duration_ms: self.started_at.elapsed().as_millis() as u64,
                target_status: terminal_state.into(),
                ..Default::default()
            },
        );
        inner.dirty = true;
    }

    /// Clear any active in-flight stages for `target_key` (e.g., before retrying a transient
    /// target error or aborting an attempt) so stale `Running` stages never accumulate.
    pub fn clear_target(&self, target_key: &str) {
        let mut inner = self.inner.lock().expect("delegated progress reporter");
        let before = inner.targets.len();
        inner.targets.retain(|(k, _, _), _| k != target_key);
        if inner.focused_target_key.as_deref() == Some(target_key) {
            inner.focused_target_key = None;
            inner.dirty = true;
        } else if inner.targets.len() != before {
            inner.dirty = true;
        }
    }

    pub fn observe_target_stage(&self, mut obs: DelegatedTargetStageObservation) {
        let mut inner = self.inner.lock().expect("delegated progress reporter");
        if let Some(name) = obs.target_name.as_ref().filter(|n| !n.is_empty()) {
            if inner.target_names.len() >= 512 && !inner.target_names.contains_key(&obs.target_key)
            {
                inner.target_names.pop_first();
            }
            inner
                .target_names
                .insert(obs.target_key.clone(), name.clone());
        } else if let Some(known_name) = inner.target_names.get(&obs.target_key) {
            obs.target_name = Some(known_name.clone());
        }
        if obs.duration_ms == 0 {
            obs.duration_ms = self.started_at.elapsed().as_millis() as u64;
        }
        if obs.target_status == TaskState::Unspecified {
            obs.target_status = if obs.stage_state == TaskStageState::Finished
                && matches!(
                    obs.phase.as_known(),
                    Some(TaskPhase::Publish | TaskPhase::Cleanup | TaskPhase::Done)
                ) {
                TaskState::Succeeded
            } else if obs.phase == TaskPhase::Failed {
                TaskState::Failed
            } else if obs.phase == TaskPhase::Cancelled {
                TaskState::Cancelled
            } else {
                TaskState::Running
            }
            .into();
        }
        if progress::is_delegated_target_terminal(&obs) {
            inner.targets.retain(|(k, _, _), _| k != &obs.target_key);
            inner.target_names.remove(&obs.target_key);
            if inner.focused_target_key.as_deref() == Some(obs.target_key.as_str()) {
                inner.focused_target_key = None;
            }
            inner.pending_terminal.insert(obs.target_key.clone(), obs);
            inner.dirty = true;
            return;
        }
        inner.pending_terminal.remove(&obs.target_key);
        let key = (
            obs.target_key.clone(),
            obs.phase.to_i32(),
            obs.unit.to_i32(),
        );
        if inner.targets.len() >= MAX_DELEGATED_REPORT_TARGETS
            && !inner.targets.contains_key(&key)
            && let Some(evict) = inner
                .targets
                .iter()
                .find(|(_, v)| v.stage_state == TaskStageState::Finished)
                .map(|(k, _)| k.clone())
        {
            inner.targets.remove(&evict);
        }
        inner.focused_target_key = Some(obs.target_key.clone());
        if inner.targets.len() < MAX_DELEGATED_REPORT_TARGETS || inner.targets.contains_key(&key) {
            inner.targets.insert(key, obs);
        }
        inner.dirty = true;
    }

    pub fn observe_provider_progress(
        &self,
        target_key: Option<&str>,
        target_name: Option<&str>,
        update: &weft_plugin_host::ProgressUpdate,
    ) {
        let Some(progress) = update.progress.as_ref() else {
            return;
        };
        let duration_ms = self.started_at.elapsed().as_millis() as u64;
        if let Some(key) = target_key {
            self.observe_target_stage(DelegatedTargetStageObservation {
                target_key: key.to_owned(),
                target_name: target_name.map(str::to_owned),
                phase: progress.phase.to_i32().into(),
                unit: progress.unit.to_i32().into(),
                stage_state: progress.stage_state.to_i32().into(),
                stage_instance: progress.stage_instance,
                completed: progress.completed,
                total: progress.total,
                total_kind: progress.total_kind.to_i32().into(),
                waiting_reason: if progress.stage_state
                    == weft_plugin_sdk::ProgressStageState::Reused
                {
                    ProgressWaitingReason::Reused
                } else {
                    ProgressWaitingReason::None
                }
                .into(),
                duration_ms,
                target_status: TaskState::Running.into(),
                ..Default::default()
            });
        } else {
            self.set_run_stage(TaskStage {
                completed: progress.completed,
                total: progress.total,
                phase: progress.phase.to_i32().into(),
                unit: progress.unit.to_i32().into(),
                total_kind: progress.total_kind.to_i32().into(),
                stage_state: progress.stage_state.to_i32().into(),
                stage_instance: progress.stage_instance,
                ..Default::default()
            });
        }
    }

    /// Build the next periodic report: emits full stage observations when anything changed,
    /// or a lightweight `heartbeat_only` liveness sample when counters are flat (e.g. 0 B/s stall).
    pub fn next_report(&self) -> DelegatedProgressReport {
        let mut inner = self.inner.lock().expect("delegated progress reporter");
        inner.sequence = inner.sequence.saturating_add(1);
        let heartbeat_only = !inner.dirty && inner.pending_terminal.is_empty();
        inner.dirty = false;
        self.build_report_locked(&mut inner, heartbeat_only)
    }

    /// Build a full snapshot report (e.g. to attach alongside a lease renewal heartbeat).
    pub fn latest_report(&self) -> DelegatedProgressReport {
        let mut inner = self.inner.lock().expect("delegated progress reporter");
        inner.sequence = inner.sequence.saturating_add(1);
        inner.dirty = false;
        let has_data = !inner.targets.is_empty()
            || !inner.pending_terminal.is_empty()
            || inner.run_stage.is_some();
        self.build_report_locked(&mut inner, !has_data)
    }

    fn build_report_locked(
        &self,
        inner: &mut ReporterInner,
        heartbeat_only: bool,
    ) -> DelegatedProgressReport {
        let targets = if heartbeat_only {
            Vec::new()
        } else {
            let mut out = Vec::with_capacity(
                (inner.targets.len() + inner.pending_terminal.len())
                    .min(MAX_DELEGATED_REPORT_TARGETS),
            );
            for obs in inner.targets.values() {
                if out.len() >= MAX_DELEGATED_REPORT_TARGETS {
                    break;
                }
                out.push(obs.clone());
            }
            while out.len() < MAX_DELEGATED_REPORT_TARGETS {
                let Some((_, term)) = inner.pending_terminal.pop_first() else {
                    break;
                };
                out.push(term);
            }
            // Prune already-emitted finished intermediate stages so completed stages never
            // accumulate toward the 128-slot cap on long multi-target runs.
            inner
                .targets
                .retain(|_, v| v.stage_state != TaskStageState::Finished);
            if !inner.pending_terminal.is_empty() {
                inner.dirty = true;
            }
            out
        };
        DelegatedProgressReport {
            command_id: self.command_id.clone(),
            attempt: self.attempt,
            execution_node_id: self.execution_node_id.clone(),
            observation_id: self.observation_id.clone(),
            sequence: inner.sequence,
            target_key: inner.focused_target_key.clone(),
            run_stage: if heartbeat_only {
                None
            } else {
                inner.run_stage.clone()
            }
            .into(),
            targets,
            targets_known: inner.targets_known,
            targets_done: inner.targets_done,
            targets_final: inner.targets_final,
            bytes_done_total: inner.bytes_done_total,
            bytes_total: inner.bytes_total,
            total_kind: inner.total_kind.into(),
            heartbeat_only,
            sampled_at_ms: Some(scheduler::now_ms()),
            ..Default::default()
        }
    }
}

fn validate_delegated_progress_report(
    claim: &JobClaim,
    report: &DelegatedProgressReport,
) -> Result<()> {
    let snapshot = claim.snapshot();
    if report.command_id != snapshot.request.key.command_id
        || report.attempt != snapshot.attempt
        || report.attempt == 0
    {
        return Err(Error::Conflict);
    }
    if !report.execution_node_id.is_empty()
        && snapshot.worker_id.as_deref() != Some(report.execution_node_id.as_str())
    {
        return Err(Error::Conflict);
    }
    if !report.observation_id.is_empty() {
        store::text(&report.observation_id, 128)?;
    }
    if let Some(target_key) = &report.target_key {
        store::text(target_key, 512)?;
    }
    if report.targets.len() > MAX_DELEGATED_REPORT_TARGETS {
        return Err(Error::Capacity);
    }
    for obs in &report.targets {
        store::text(&obs.target_key, 512)?;
        if let Some(name) = &obs.target_name {
            store::text(name, 512)?;
        }
    }
    Ok(())
}

pub enum PullClaim<T> {
    Assigned(T),
    Waiting(CredentialWait),
    Idle,
}

pub struct CredentialWait {
    pub command_id: String,
    pub failed_attempt: u64,
    pub account_id: String,
    pub failed_revision: u64,
}

pub struct CredentialReady {
    pub command_id: String,
    pub failed_attempt: u64,
    pub revision: u64,
}

pub(super) fn failed_credential_revision(failure: &jobs::JobFailure) -> Option<i64> {
    if failure.kind != FailureKind::Authentication || failure.operation != OPERATION {
        return None;
    }
    let revision: i64 = failure.detail.parse().ok()?;
    (revision >= 0 && revision.to_string() == failure.detail).then_some(revision)
}

fn failed_pull_attempt(job: &jobs::JobSnapshot, node: &str, failed_revision: i64) -> Option<u64> {
    (job.state == JobState::Failed
        && !job.paused_by_user
        && job.worker_id.as_deref() == Some(node)
        && job.failure.as_ref().and_then(failed_credential_revision) == Some(failed_revision))
    .then_some(job.attempt)
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum PullWork {
    Root,
    Directory {
        target: SourceTarget,
        cursor: Vec<u8>,
        root: bool,
    },
    File {
        target: SourceTarget,
        parent_item_id: Option<String>,
        name: String,
    },
    Complete,
}

pub enum PullAdmission {
    Transfer,
    VerifyRecorded(PublicationReceipt),
    Acknowledge(Option<PublicationReceipt>),
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum PullUpdate {
    Root(SourceTarget),
    Page {
        directory: String,
        cursor: Vec<u8>,
        next_cursor: Vec<u8>,
        targets: Vec<SourceTarget>,
        candidate_checkpoint: Vec<u8>,
        confirmed_skips: u64,
        skip_counts: Vec<weft_plugin_sdk::DiscoverySkip>,
        checkpoints: Vec<weft_plugin_sdk::TargetCheckpoint>,
    },
    Resolved(SourceTarget),
    TargetFailed {
        target_key: String,
        code: i32,
    },
    RetryAfter {
        wait_ms: i64,
        code: i32,
        credential_revision: Option<u64>,
    },
    Failed {
        kind: FailureKind,
        credential_revision: Option<u64>,
    },
}

/// Observe only direct provider data RPCs, before cleanup and error redaction.
/// An uncertain NAS transfer or acknowledgement never supplies a provider wait.
#[derive(Default)]
pub struct PullRetry(AtomicI64);

impl weft_plugin_host::DataCallPolicy for PullRetry {
    fn admit(&self) -> std::result::Result<(), connectrpc::ConnectError> {
        if self.0.load(Ordering::Acquire) > 0 {
            return Err(connectrpc::ConnectError::unavailable(
                "subscription provider wait",
            ));
        }
        Ok(())
    }

    fn failed(&self, error: &connectrpc::ConnectError) {
        if error.source_arc().is_some() {
            return;
        }
        self.0.fetch_max(
            store::retry::rpc_wait_ms(error, scheduler::now_ms()),
            Ordering::AcqRel,
        );
    }
}

impl PullRetry {
    pub fn failure(&self, code: ErrorCode, revision: Option<u64>) -> Option<PullUpdate> {
        let kind = failure_kind(code);
        let credential_revision = revision.filter(|_| kind == Some(FailureKind::Authentication));
        let wait_ms = self.0.load(Ordering::Acquire);
        if wait_ms > 0 {
            return Some(PullUpdate::RetryAfter {
                wait_ms,
                code: code.grpc_code() as i32,
                credential_revision,
            });
        }
        Some(PullUpdate::Failed {
            kind: kind?,
            credential_revision,
        })
    }
}

// Unknown transport outcomes resume from the durable NAS frontier.
fn failure_kind(code: ErrorCode) -> Option<FailureKind> {
    Some(match code {
        ErrorCode::Unavailable
        | ErrorCode::DeadlineExceeded
        | ErrorCode::Aborted
        | ErrorCode::Canceled => return None,
        ErrorCode::Unauthenticated | ErrorCode::PermissionDenied => FailureKind::Authentication,
        ErrorCode::DataLoss | ErrorCode::FailedPrecondition => FailureKind::SourceChanged,
        ErrorCode::OutOfRange | ErrorCode::ResourceExhausted => FailureKind::Capacity,
        _ => FailureKind::Provider,
    })
}

// Anonymous pulls have no account to share. Isolate their deadline by subscription.
fn pull_scope<'a>(
    provider: &'a str,
    account: Option<&'a str>,
    subscription: &'a str,
) -> (std::borrow::Cow<'a, str>, &'a str) {
    match account {
        Some(account) => (provider.into(), account),
        None => (
            format!("anonymous/{}", blake3::hash(provider.as_bytes())).into(),
            subscription,
        ),
    }
}

pub use weft_ingest::target_failure_kind;

pub(super) fn target_failure_code(failure: &jobs::JobFailure) -> Option<connectrpc::ErrorCode> {
    let code = failure.detail.parse().ok()?;
    (failure.operation == OPERATION && target_failure_kind(code).as_ref() == Some(&failure.kind))
        .then_some(code)
}

impl Management {
    pub async fn claim_subscription_pull(
        &self,
        node: &str,
        workspace: &str,
        after_waiting_command: &str,
        ready: Option<&CredentialReady>,
    ) -> Result<PullClaim<(String, Start, JobClaim)>> {
        if !after_waiting_command.is_empty() {
            store::uuid(after_waiting_command)?;
        }
        if let Some(ready) = ready {
            let assignment = self
                .store
                .pull_subscription_assignment(node, &ready.command_id)
                .await?;
            return match self
                .inspect_pull(assignment, node, workspace, false, Some(ready))
                .await?
            {
                claim @ PullClaim::Assigned(_) => Ok(claim),
                _ => Err(Error::Conflict),
            };
        }
        let mut after = String::new();
        let mut waiting = PullClaim::Idle;
        loop {
            if self.stop.is_cancelled() {
                return Err(Error::Closed);
            }
            let page = self
                .store
                .pull_subscription_assignments(node, &after, MAX_PAGE)
                .await?;
            let full_page = page.len() == MAX_PAGE as usize;
            for assignment in page {
                after.clone_from(&assignment.request.key.command_id);
                let offer_wait =
                    matches!(waiting, PullClaim::Idle) && after.as_str() > after_waiting_command;
                match self
                    .inspect_pull(assignment, node, workspace, offer_wait, None)
                    .await?
                {
                    claim @ PullClaim::Assigned(_) => return Ok(claim),
                    hint @ PullClaim::Waiting(_) => waiting = hint,
                    PullClaim::Idle => {}
                }
            }
            if !full_page {
                // Only a frozen assignment may cross the fence, never an idle
                // poll or a request to refresh credentials.
                self.admission
                    .lock()
                    .expect("management admission")
                    .require_open()?;
                return Ok(waiting);
            }
        }
    }

    async fn has_active_pull_lease_for_account(
        &self,
        node: &str,
        account_id: &str,
        exclude_command: &str,
    ) -> Result<bool> {
        let now = scheduler::now_ms();
        let candidates = runs::Entity::find()
            .filter(runs::Column::ExecutionNodeId.eq(node))
            .filter(runs::Column::DryRequest.is_null())
            .filter(runs::Column::FinishedAtMs.is_null())
            .filter(runs::Column::CommandId.ne(exclude_command))
            .filter(runs::Column::State.ne("projecting"))
            .filter(runs::Column::State.ne("failed"))
            .all(&self.store.connection)
            .await?;
        let jobs = self.ingest.jobs();
        for other in candidates {
            if crate::store::subscriptions::selectors(&other)?
                .account_id
                .as_deref()
                != Some(account_id)
            {
                continue;
            }
            if let JobRecord::Full(job) = jobs.query(&store::job_key(&other.command_id)?).await?
                && job.state == JobState::Running
                && !job.paused_by_user
                && job.lease_until_ms.is_some_and(|until| until > now)
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    async fn inspect_pull(
        &self,
        assignment: PullSubscriptionAssignment,
        node: &str,
        workspace: &str,
        offer_wait: bool,
        ready: Option<&CredentialReady>,
    ) -> Result<PullClaim<(String, Start, JobClaim)>> {
        let request = &assignment.request;
        if request.space.workspace_id != workspace
            || request.space.app_id != "trove"
            || request.target_node != self.store.node_id
            || assignment.execution_node_id != node
        {
            return Ok(PullClaim::Idle);
        }
        let _gate = self.store.subscription_gate.lock().await;
        if self.stop.is_cancelled() {
            return Err(Error::Closed);
        }
        let command = &request.key.command_id;
        let Some(state) = states::Entity::find_by_id(&assignment.subscription_id)
            .filter(states::Column::WorkspaceId.eq(workspace))
            .filter(states::Column::ActiveCommandId.eq(command))
            .one(&self.store.connection)
            .await?
        else {
            return Ok(PullClaim::Idle);
        };
        let run = runs::Entity::find_by_id(command)
            .one(&self.store.connection)
            .await?
            .ok_or(Error::Schema)?;
        if run.finished_at_ms.is_some() {
            return Ok(PullClaim::Idle);
        }
        let jobs = self.ingest.jobs();
        // The assignment page may predate the drain. Only the active command
        // rechecked under the subscription gate can continue its original run.
        let (retry, _work) = match (run.state.as_str(), state.paused_reason.as_deref()) {
            ("running" | "retrying", None) if ready.is_none() => {
                (run.state == "retrying", self.continue_work()?)
            }
            ("failed", Some("credentials")) if offer_wait || ready.is_some() => {
                let work = match self.admit_work() {
                    // A paused assignment must not hide a later active one.
                    Err(Error::Conflict) if ready.is_none() => return Ok(PullClaim::Idle),
                    result => result?,
                };
                (true, work)
            }
            _ => return Ok(PullClaim::Idle),
        };
        let account = assignment.start.account_id.as_deref();
        let (provider, scope) =
            pull_scope(&request.plugin_id, account, &assignment.subscription_id);
        if store::records::provider_hold_until(&self.store.connection, workspace, &provider, scope)
            .await?
            .is_some_and(|until| until > self.store.now_ms())
        {
            return Ok(PullClaim::Idle);
        }
        if let Some(account_id) = account
            && self
                .has_active_pull_lease_for_account(node, account_id, command)
                .await?
        {
            return Ok(PullClaim::Idle);
        }
        if retry {
            let (Some(account), Some(failed_revision)) = (
                &assignment.start.account_id,
                state.paused_credential_revision,
            ) else {
                return Ok(PullClaim::Idle);
            };
            let item = match self
                .store
                .library(workspace)?
                .catalog()
                .subscription(assignment.subscription_id.clone())
                .await
            {
                Ok(item) => item,
                Err(error) if error.code == connectrpc::ErrorCode::NotFound => {
                    return Ok(PullClaim::Idle);
                }
                Err(error) => return Err(super::subscriptions::catalog_error(error)),
            };
            let config = &item.subscription.config;
            if !config.enabled
                || config.execution_node_id != node
                || config.account_ref.as_ref() != Some(account)
            {
                return Ok(PullClaim::Idle);
            }
            if run.state == "failed" {
                let JobRecord::Full(job) = jobs.query(&request.key).await? else {
                    return Ok(PullClaim::Idle);
                };
                let Some(epoch) = failed_pull_attempt(&job, node, failed_revision) else {
                    return Ok(PullClaim::Idle);
                };
                let Some(ready) = ready else {
                    return Ok(PullClaim::Waiting(CredentialWait {
                        command_id: command.clone(),
                        failed_attempt: epoch,
                        account_id: account.clone(),
                        failed_revision: failed_revision as u64,
                    }));
                };
                if ready.failed_attempt != epoch
                    || ready.revision <= failed_revision as u64
                    || ready.revision > i64::MAX as u64
                {
                    return Ok(PullClaim::Idle);
                }
                if !self
                    .store
                    .resume_credential_run(&item, &run, failed_revision, scheduler::now_ms())
                    .await?
                {
                    return Ok(PullClaim::Idle);
                }
            }
        }
        let (record, _, inspected) = jobs.query_for_claim(&request.key).await?;
        let JobRecord::Full(job) = record else {
            return Ok(PullClaim::Idle);
        };
        let eligible = match job.state {
            JobState::Failed if retry => state
                .paused_credential_revision
                .and_then(|r| failed_pull_attempt(&job, node, r))
                .is_some_and(|epoch| ready.is_none_or(|r| r.failed_attempt == epoch)),
            state => !state.is_terminal() && ready.is_none(),
        };
        if job.paused_by_user || !eligible {
            return Ok(PullClaim::Idle);
        }
        let claim = match jobs
            .claim_inspected(inspected, &request.target_node, node, LEASE_MS)
            .await
        {
            Ok(claim) => claim,
            Err(JobError::LeaseLost) => return Ok(PullClaim::Idle),
            Err(error) => return Err(error.into()),
        };
        if retry {
            // A crash before this write leaves an undisclosed lease. After expiry
            // the same retrying run can claim it and finish this transition.
            let tx = self.store.begin().await?;
            let result = async {
                ManagementStore::lock(&tx).await?;
                let updated = runs::Entity::update_many()
                    .col_expr(runs::Column::State, Expr::val("running"))
                    .filter(runs::Column::CommandId.eq(command))
                    .filter(runs::Column::State.eq("retrying"))
                    .filter(runs::Column::FinishedAtMs.is_null())
                    .exec(&tx)
                    .await?;
                if updated.rows_affected != 1 {
                    return Err(Error::Conflict);
                }
                Ok(())
            }
            .await;
            store::finish(tx, result).await?;
        }
        self.attach_delegated_progress(&claim, node).await?;
        Ok(PullClaim::Assigned((
            assignment.subscription_id,
            assignment.start,
            claim,
        )))
    }

    async fn attach_delegated_progress(
        &self,
        claim: &JobClaim,
        worker_node_id: &str,
    ) -> Result<progress::DelegatedExecution> {
        let snapshot = claim.snapshot();
        let command_id = &snapshot.request.key.command_id;
        let proof = claim.lease_proof();
        let (record, transfer) = self
            .ingest
            .jobs()
            .query_with_transfer(&snapshot.request.key)
            .await?;
        let JobRecord::Full(durable) = &record else {
            return Err(Error::Conflict);
        };
        if durable.state != JobState::Running
            || durable.paused_by_user
            || durable.attempt != snapshot.attempt
            || durable.worker_id.as_deref() != Some(worker_node_id)
        {
            return Err(Error::Conflict);
        }
        // Re-verify the lease token after the async durable lookup so a concurrent pause,
        // cancel, or completion cannot race with attaching a live delegated monitor.
        let verified = self.ingest.jobs().bind_lease(&proof).await?;
        if verified.snapshot().attempt != snapshot.attempt {
            return Err(Error::Conflict);
        }
        let mut admission = self.admission.lock().expect("management admission");
        if admission.closed {
            return Err(Error::Closed);
        }
        if admission
            .delegated_settled_attempts
            .get(command_id)
            .is_some_and(|&settled| settled >= snapshot.attempt)
        {
            return Err(Error::Conflict);
        }
        if let Some(existing) = admission.delegated.get_mut(command_id) {
            if existing.attempt > snapshot.attempt {
                return Err(Error::Conflict);
            }
            if existing.attempt == snapshot.attempt {
                if existing.done.completed().is_some() || existing.claim_token != proof.token {
                    return Err(Error::Conflict);
                }
                existing
                    .progress
                    .sync_delegated_durable(&record, &transfer, true);
                return Ok(existing.clone());
            }
            if existing.done.completed().is_none() {
                existing.rebind_attempt(
                    worker_node_id,
                    snapshot.attempt,
                    proof.token,
                    &record,
                    &transfer,
                );
                return Ok(existing.clone());
            }
        }
        let delegated = progress::DelegatedExecution::start(
            &snapshot.request.key,
            &snapshot.request.target_node,
            worker_node_id,
            &snapshot.request.space.workspace_id,
            snapshot.attempt,
            proof.token,
            &record,
            &transfer,
            &self.stop,
        );
        if admission.delegated.len() >= 256 {
            admission
                .delegated
                .retain(|k, d| k == command_id || d.done.completed().is_none());
        }
        admission
            .delegated
            .insert(command_id.clone(), delegated.clone());
        Ok(delegated)
    }

    async fn refresh_delegated_durable(
        &self,
        key: &weft_ingest::JobKey,
        touch_liveness: bool,
    ) -> Result<()> {
        let delegated = self
            .admission
            .lock()
            .expect("management admission")
            .delegated
            .get(&key.command_id)
            .filter(|d| d.done.completed().is_none())
            .cloned();
        let Some(delegated) = delegated else {
            return Ok(());
        };
        if let Ok((record, transfer)) = self.ingest.jobs().query_with_transfer(key).await {
            delegated
                .progress
                .sync_delegated_durable(&record, &transfer, touch_liveness);
        }
        Ok(())
    }

    pub(crate) fn settle_delegated_progress(
        &self,
        command_id: &str,
        attempt: Option<u64>,
        result: std::result::Result<Job, Failure>,
    ) {
        let delegated = {
            let mut admission = self.admission.lock().expect("management admission");
            let existing = admission.delegated.get(command_id).cloned();
            let settled_attempt = attempt
                .or_else(|| result.as_ref().ok().and_then(|job| job.attempt))
                .or_else(|| existing.as_ref().map(|d| d.attempt))
                .unwrap_or(0);
            if settled_attempt > 0 {
                let entry = admission
                    .delegated_settled_attempts
                    .entry(command_id.to_owned())
                    .or_insert(0);
                *entry = (*entry).max(settled_attempt);
                if admission.delegated_settled_attempts.len() > 512 {
                    let active_keys: std::collections::BTreeSet<String> =
                        admission.delegated.keys().cloned().collect();
                    admission
                        .delegated_settled_attempts
                        .retain(|k, _| k == command_id || active_keys.contains(k));
                }
            }
            existing
        };
        if let Some(delegated) = delegated {
            delegated.settle(result);
        }
    }

    /// This lookup also authorizes ACK replay after job compaction. The
    /// execution node belongs to the original binding even after reassignment.
    pub async fn pull_request(
        &self,
        node: &str,
        workspace: &str,
        proof: &JobLeaseProof,
    ) -> Result<SubmitJob> {
        if self.stop.is_cancelled() {
            return Err(Error::Closed);
        }
        let bound = self
            .store
            .pull_subscription_assignment(node, &proof.key.command_id)
            .await?;
        let request = bound.request;
        if request.key != proof.key
            || request.space.app_id != "trove"
            || request.space.workspace_id != workspace
            || request.target_node != self.store.node_id
        {
            return Err(Error::Conflict);
        }
        Ok(request)
    }

    pub async fn heartbeat_subscription_pull(&self, proof: &JobLeaseProof) -> Result<()> {
        self.heartbeat_subscription_pull_with_progress(proof, None)
            .await
    }

    pub async fn heartbeat_subscription_pull_with_progress(
        &self,
        proof: &JobLeaseProof,
        mut progress: Option<DelegatedProgressReport>,
    ) -> Result<()> {
        let _work = self.continue_work()?;
        let jobs = self.ingest.jobs();
        let claim = jobs.bind_lease(proof).await?;
        let worker_node = claim
            .snapshot()
            .worker_id
            .clone()
            .unwrap_or_else(|| self.store.node_id.clone());
        // Validate any attached progress report BEFORE renewing the lease in SQL so an
        // invalid or wrong-worker report can never extend a lease.
        if let Some(report) = progress.as_mut() {
            if report.execution_node_id.is_empty() {
                report.execution_node_id.clone_from(&worker_node);
            }
            validate_delegated_progress_report(&claim, report)?;
        }
        jobs.heartbeat(&claim, LEASE_MS).await?;
        let delegated = self.attach_delegated_progress(&claim, &worker_node).await?;
        if let Some(report) = progress {
            let durable = jobs.query_with_transfer(&proof.key).await.ok();
            let durable_ref = durable.as_ref().map(|(r, t)| (r, t));
            let ack = delegated.ingest_report(&report, durable_ref);
            if !ack.accepted && delegated.done.completed().is_some() {
                return Err(Error::Conflict);
            }
        }
        Ok(())
    }

    pub async fn report_subscription_pull_progress(
        &self,
        proof: &JobLeaseProof,
        mut report: DelegatedProgressReport,
    ) -> Result<ReportDelegatedProgressResponse> {
        let _work = self.continue_work()?;
        let jobs = self.ingest.jobs();
        let claim = jobs.bind_lease(proof).await?;
        let worker_node = claim
            .snapshot()
            .worker_id
            .clone()
            .unwrap_or_else(|| self.store.node_id.clone());
        if report.execution_node_id.is_empty() {
            report.execution_node_id.clone_from(&worker_node);
        }
        validate_delegated_progress_report(&claim, &report)?;
        let delegated = self.attach_delegated_progress(&claim, &worker_node).await?;
        let durable = jobs.query_with_transfer(&proof.key).await.ok();
        let durable_ref = durable.as_ref().map(|(r, t)| (r, t));
        let ack = delegated.ingest_report(&report, durable_ref);
        if !ack.accepted && delegated.done.completed().is_some() {
            return Err(Error::Conflict);
        }
        Ok(ack)
    }

    pub async fn next_subscription_pull_work(&self, proof: &JobLeaseProof) -> Result<PullWork> {
        let _work = self.continue_work()?;
        let jobs = self.ingest.jobs();
        let claim = jobs
            .bind_lease(proof)
            .await?
            .with_target_exclusion(crate::recently_deleted::SUBSCRIBED_MEMBER_EXCLUSION);
        let Some(root) = claim.snapshot().root_target.as_ref() else {
            return Ok(PullWork::Root);
        };
        while let Some(file) = jobs.pending_files(&proof.key, "", 1).await?.pop() {
            if !jobs.exclude_if_needed(&claim, &file).await? {
                return Ok(PullWork::File {
                    target: file.source,
                    parent_item_id: file.parent_item_id,
                    name: file.name,
                });
            }
        }
        if let Some(directory) = jobs.next_directory(&proof.key).await? {
            if directory.item_id.is_none() {
                jobs.pin_publication(&claim, &directory.key).await?;
                jobs.prepare(&claim, &directory.key, None).await?;
                jobs::publish_job_target(&self.platform, &claim, &directory.key).await?;
            }
            return Ok(PullWork::Directory {
                root: directory.key == *root,
                target: directory.source,
                cursor: directory.cursor,
            });
        }
        Ok(PullWork::Complete)
    }

    async fn hold_subscription_pull(&self, claim: &JobClaim, wait_ms: i64) -> Result<()> {
        if !(1..=86_400_000).contains(&wait_ms) {
            return Err(Error::Invalid("invalid pull retry delay"));
        }
        let job = claim.snapshot();
        let request = &job.request;
        let command = &request.key.command_id;
        let workspace = &request.space.workspace_id;
        let tx = self.store.begin().await?;
        self.ingest.jobs().guard_in_transaction(&tx, claim).await?;
        let binding = self.store.binding_connection(&tx, command).await?;
        let run = runs::Entity::find_by_id(command)
            .filter(runs::Column::FinishedAtMs.is_null())
            .filter(runs::Column::DryRequest.is_null())
            .filter(runs::Column::State.eq("running"))
            .one(&tx)
            .await?
            .ok_or(Error::Conflict)?;
        let start = store::subscriptions::selectors(&run)?;
        if binding.request != *request
            || request.incremental.is_none()
            || request.space.app_id != "trove"
            || binding.source_id != run.subscription_item_id
            || job.worker_id.as_ref() != Some(&run.execution_node_id)
            || run.execution_node_id == self.store.node_id
            || start.command_id != *command
            || start.anonymous == start.account_id.is_some()
            || states::Entity::find_by_id(&run.subscription_item_id)
                .filter(states::Column::ActiveCommandId.eq(command))
                .filter(states::Column::WorkspaceId.eq(workspace))
                .filter(states::Column::ProviderId.eq(&request.plugin_id))
                .one(&tx)
                .await?
                .is_none()
        {
            return Err(Error::Conflict);
        }
        let (provider, scope) = pull_scope(
            &request.plugin_id,
            start.account_id.as_deref(),
            &run.subscription_item_id,
        );
        let until = self.store.now_ms().saturating_add(wait_ms);
        store::records::extend_provider_hold(&tx, workspace, &provider, scope, until).await?;
        tx.commit().await?;
        if let Some(account) = start.account_id.as_deref() {
            self.store
                .observe_provider_hold(workspace, &request.plugin_id, account, until)?;
        }
        Ok(())
    }

    pub async fn record_subscription_pull(
        &self,
        proof: &JobLeaseProof,
        update: PullUpdate,
    ) -> Result<bool> {
        let _work = self.continue_work()?;
        let jobs: &JobStore = self.ingest.jobs();
        let claim = jobs
            .bind_lease(proof)
            .await?
            .with_target_exclusion(crate::recently_deleted::SUBSCRIBED_MEMBER_EXCLUSION);
        let (kind, credential_revision, wait_ms) = match update {
            PullUpdate::Root(source) => {
                jobs.record_root(&claim, source).await?;
                self.refresh_delegated_durable(&proof.key, true).await?;
                return Ok(false);
            }
            PullUpdate::Page {
                directory,
                cursor,
                next_cursor,
                targets,
                candidate_checkpoint,
                confirmed_skips,
                skip_counts,
                checkpoints,
            } => {
                jobs.record_page(
                    &claim,
                    &directory,
                    &cursor,
                    DiscoveryPage {
                        targets: &targets,
                        next_cursor: &next_cursor,
                        candidate_checkpoint: &candidate_checkpoint,
                        confirmed_skips,
                        skip_counts: &skip_counts,
                        checkpoints: &checkpoints,
                    },
                )
                .await?;
                self.refresh_delegated_durable(&proof.key, true).await?;
                return Ok(false);
            }
            PullUpdate::Resolved(source) => {
                let target = jobs.resolved(&claim, &source.key(), source).await?;
                let excluded = jobs.exclude_if_needed(&claim, &target).await?;
                self.refresh_delegated_durable(&proof.key, true).await?;
                return Ok(excluded);
            }
            PullUpdate::TargetFailed { target_key, code } => {
                let code = connectrpc::ErrorCode::from_grpc_code(code as u32)
                    .ok_or(Error::Invalid("invalid target failure code"))?;
                let kind = target_failure_kind(code)
                    .ok_or(Error::Invalid("invalid target failure code"))?;
                jobs.mark_target_failed(
                    &claim,
                    &target_key,
                    jobs::JobFailure {
                        kind,
                        operation: OPERATION.into(),
                        detail: code.as_str().into(),
                    },
                )
                .await?;
                self.refresh_delegated_durable(&proof.key, true).await?;
                return Ok(false);
            }
            PullUpdate::Failed {
                kind,
                credential_revision,
            } => (Some(kind), credential_revision, None),
            PullUpdate::RetryAfter {
                wait_ms,
                code,
                credential_revision,
            } => {
                let code = ErrorCode::from_grpc_code(code as u32)
                    .ok_or(Error::Invalid("invalid pull failure code"))?;
                (failure_kind(code), credential_revision, Some(wait_ms))
            }
        };
        let detail = match credential_revision {
            None => String::new(),
            Some(r) if kind == Some(FailureKind::Authentication) && i64::try_from(r).is_ok() => {
                r.to_string()
            }
            Some(_) => return Err(Error::Invalid("invalid pull credential revision")),
        };
        // Serialize the floor with inspection and persist it before giving up the lease.
        let _gate = if let Some(wait_ms) = wait_ms {
            let gate = self.store.subscription_gate.lock().await;
            self.hold_subscription_pull(&claim, wait_ms).await?;
            Some(gate)
        } else {
            None
        };
        let Some(kind) = kind else {
            jobs.pause(&claim).await?;
            if let Some(delegated) = self
                .admission
                .lock()
                .expect("management admission")
                .delegated
                .get(&proof.key.command_id)
                .filter(|d| d.done.completed().is_none())
                .cloned()
            {
                delegated.progress.mark_delegated_backoff();
            }
            if let Ok(job) = self.job(&proof.key.command_id).await {
                self.settle_delegated_progress(&proof.key.command_id, Some(proof.attempt), Ok(job));
            }
            self.wake_subscription_scheduler();
            return Ok(false);
        };
        let label = crate::error::publication_label(&kind);
        jobs.fail(
            &claim,
            jobs::JobFailure {
                kind,
                operation: OPERATION.into(),
                detail,
            },
        )
        .await?;
        self.store
            .set_job_diagnostic(&proof.key.command_id, Some(label))
            .await?;
        if let Ok(job) = self.job(&proof.key.command_id).await {
            self.settle_delegated_progress(&proof.key.command_id, Some(proof.attempt), Ok(job));
        }
        tracing::warn!(target: "trove::management", job_id = %proof.key.command_id,
            provider_id = %claim.snapshot().request.plugin_id, diagnostic_label = label,
            phase = crate::api::TaskPhase::Failed as i32, "subscription pull failed");
        self.wake_subscription_scheduler();
        Ok(false)
    }

    /// Validate the exact recorded command before cold I/O. A deleted member
    /// may acknowledge an earlier success without repopulating the NAS cache.
    pub async fn admit_pull_download(
        &self,
        request: &SubmitJob,
        proof: &JobLeaseProof,
        file: &FileDelivery,
        file_use: &weft_core::files::FileUse,
    ) -> Result<PullAdmission> {
        let _work = self.continue_work()?;
        let jobs = self.ingest.jobs();
        let mut lost = false;
        loop {
            if let Some(recorded) = jobs.recorded_delivery(&proof.key, file).await? {
                let Some(receipt) = recorded.receipt else {
                    return Ok(PullAdmission::Acknowledge(None));
                };
                if let Some(identity) = recorded.source_identity {
                    let excluded = match crate::recently_deleted::ownership::parse_target_identity(
                        &identity,
                    ) {
                        crate::recently_deleted::ownership::ParsedTargetIdentity::Owned {
                            member_key,
                            variant_key,
                            ..
                        }
                        | crate::recently_deleted::ownership::ParsedTargetIdentity::LegacyMember {
                            member_key,
                            variant_key,
                        } => {
                            ManagementStore::recently_deleted_excludes_variant_in_transaction(
                                &self.store.connection,
                                &request.space.workspace_id,
                                &member_key,
                                &variant_key,
                            )
                            .await?
                        }
                        crate::recently_deleted::ownership::ParsedTargetIdentity::LocalSlot {
                            slot_key,
                            ..
                        } => {
                            if let Some(persisted) =
                                crate::store::records::read_local_member_metadata_in(
                                    &self.store.connection,
                                    &request.space.workspace_id,
                                    &request.plugin_id,
                                    &slot_key,
                                )
                                .await?
                            {
                                let (_, member_key, variant_key) =
                                    crate::runtime::scheduler::publications::local_target_owner_keys(
                                        &request.plugin_id,
                                        &persisted.metadata,
                                    )?;
                                ManagementStore::recently_deleted_excludes_variant_in_transaction(
                                    &self.store.connection,
                                    &request.space.workspace_id,
                                    &member_key,
                                    &variant_key,
                                )
                                .await?
                            } else {
                                false
                            }
                        }
                        crate::recently_deleted::ownership::ParsedTargetIdentity::Unparsed {
                            ..
                        } => false,
                    };
                    if excluded {
                        return Ok(PullAdmission::Acknowledge(Some(receipt)));
                    }
                }
                return Ok(PullAdmission::VerifyRecorded(receipt));
            }
            if lost {
                return Err(JobError::LeaseLost.into());
            }
            let claim = match jobs.bind_lease(proof).await {
                Ok(claim) => claim
                    .with_target_exclusion(crate::recently_deleted::SUBSCRIBED_MEMBER_EXCLUSION),
                Err(JobError::LeaseLost) => {
                    lost = true;
                    continue;
                }
                Err(error) => return Err(error.into()),
            };
            let target = match jobs.target(&proof.key, &file.target_key).await {
                Ok(target) => target,
                Err(JobError::NotFound)
                    if !matches!(jobs.query(&proof.key).await?, JobRecord::Full(_)) =>
                {
                    lost = true;
                    continue;
                }
                Err(error) => return Err(error.into()),
            };
            if target.source.directory
                || target.source.version != file.source_version
                || target.parent_item_id != file.parent_item_id
                || target.name != file.name
                || target.source.size.is_some_and(|n| n != file.file.size)
                || target
                    .publication
                    .as_ref()
                    .is_some_and(|r| r.object.file.as_ref() != Some(&file.file))
            {
                return Err(Error::Conflict);
            }
            if jobs.exclude_if_needed(&claim, &target).await? {
                // This target is durably excluded for this command even if the member is restored.
                let receipt = self
                    .publish_subscription_pull(proof, file, file_use)
                    .await?;
                return Ok(PullAdmission::Acknowledge(receipt));
            }
            return Ok(PullAdmission::Transfer);
        }
    }

    pub async fn publish_subscription_pull(
        &self,
        proof: &JobLeaseProof,
        delivery: &FileDelivery,
        _use: &weft_core::files::FileUse,
    ) -> Result<Option<PublicationReceipt>> {
        let _work = self.continue_work()?;
        let receipt = jobs::deliver_with_exclusion(
            &self.platform,
            proof,
            delivery,
            Some(crate::recently_deleted::SUBSCRIBED_MEMBER_EXCLUSION),
        )
        .await?;
        self.refresh_delegated_durable(&proof.key, true).await?;
        self.wake_subscription_scheduler();
        Ok(receipt)
    }

    pub async fn complete_subscription_pull(&self, proof: &JobLeaseProof) -> Result<()> {
        let _work = self.continue_work()?;
        let jobs = self.ingest.jobs();
        let claim = jobs
            .bind_lease(proof)
            .await?
            .with_target_exclusion(crate::recently_deleted::SUBSCRIBED_MEMBER_EXCLUSION);
        while let Some(edge) = jobs.next_placement(&proof.key).await? {
            jobs::publish_job_placement(
                &self.platform,
                &claim,
                &edge.parent_item_id,
                &edge.target_key,
            )
            .await?;
        }
        jobs.complete_pull(&claim).await?;
        if let Ok(job) = self.job(&proof.key.command_id).await {
            self.settle_delegated_progress(&proof.key.command_id, Some(proof.attempt), Ok(job));
        }
        self.wake_subscription_scheduler();
        Ok(())
    }
}

pub fn rpc_error(error: Error) -> connectrpc::ConnectError {
    connectrpc::ConnectError::new(error.code(), "subscription pull operation failed")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_pull_authentication_carries_a_local_revision() {
        let revision = |kind, operation: &str, detail: &str| {
            failed_credential_revision(&jobs::JobFailure {
                kind,
                operation: operation.into(),
                detail: detail.into(),
            })
        };
        assert_eq!(
            revision(FailureKind::Authentication, OPERATION, "0"),
            Some(0)
        );
        assert_eq!(
            revision(FailureKind::Authentication, OPERATION, "17"),
            Some(17)
        );
        for detail in ["", "-1", "+2", "02", "9223372036854775808", "detail"] {
            assert_eq!(
                revision(FailureKind::Authentication, OPERATION, detail),
                None
            );
        }
        assert_eq!(revision(FailureKind::Authentication, "read", "17"), None);
        assert_eq!(revision(FailureKind::Provider, OPERATION, "17"), None);
    }
}
