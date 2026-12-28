mod browser_credentials;
mod capture;
pub(crate) mod scheduler;
mod subscriptions;
pub use capture::CaptureWritebackPage;
mod controls;
mod dispatch;
mod drain;
pub use drain::DrainStatus;
pub use execution::HandoffRouteSink;
pub(crate) mod lifecycle;
pub use lifecycle::OwnerLifecycle;
pub use scheduler::{AdoptedAccountGuard, AdoptedRunKind};
pub use versions::StartupTimings;
pub(crate) mod enrichment;
pub(crate) mod execution;
mod external;
pub(crate) mod operations;
mod paid_sync;
mod plugin_usage;
mod plugins;
mod processing;
mod progress;
#[cfg(test)]
mod quota_recovery_tests;
#[path = "placement/release/admission.rs"]
mod release_admission;
pub mod subscription_pull;
pub mod versions;
pub use plugins::{PluginCacheSnapshot, PluginHealth, PluginObserver};
pub use progress::JobProgressStream;

use crate::{
    Error, Failure, ManagementStore, Result,
    api::*,
    store::{self, Binding},
};
use futures::FutureExt;
use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    sync::{Arc, Mutex, Weak},
    time::Duration,
};
use tokio_util::sync::CancellationToken;
use tokio_util::task::{TaskTracker, task_tracker::TaskTrackerToken};
use trove_browser_contract::rules::{Declaration, ValidatedDeclaration};
use trove_core::library::views::{ProviderManifestMetadata, ProviderViewSpec};
use weft_core::task::Owned;
use weft_host_logging::Logging;
use weft_ingest::{DownloadAdmission, IngestRuntime, JobRecord, JobState};
use weft_plugin_host::{Host, PluginHandle, Registration};
use weft_route::RouteRuntime;
use weft_storage::Store;

/// Shared observation of one owned execution. Dropping it never drops the work.
#[derive(Clone)]
pub struct Execution {
    recovered_placement: Option<Start>,
    done: Completion<Job>,
    cancel: CancellationToken,
    pause: CancellationToken,
    progress: progress::ProgressState,
    handed_off: Arc<std::sync::atomic::AtomicBool>,
}
impl Execution {
    pub async fn wait(&self) -> std::result::Result<Job, Failure> {
        self.done.wait().await
    }

    pub(crate) fn is_handed_off(&self) -> bool {
        self.handed_off.load(std::sync::atomic::Ordering::Acquire)
    }
}
pub(crate) struct Admission {
    pub(crate) closed: bool,
    pub(crate) paused: bool,
    drain: Option<drain::Lease>,
    publication_drain: Option<CancellationToken>,
    work: TaskTracker,
    pub(crate) retentions: crate::placement::retention::admission::RetentionAdmission,
    external: external::ExternalAdmission,
    executions: BTreeMap<String, Execution>,
    delegated: BTreeMap<String, progress::DelegatedExecution>,
    delegated_settled_attempts: BTreeMap<String, u64>,
    retry_in_flight: BTreeSet<String>,
}

/// Join handles for the 6 background owner loops so `demote_owner()` and
/// `prepare_handoff()` can stop and await all 6 to full quiescence without
/// setting `admission.closed` or cancelling `process_stop`.
#[derive(Default)]
pub(crate) struct ActiveLoops {
    pub(crate) dispatcher: Option<Completion<()>>,
    pub(crate) projection_repairs: Option<Completion<()>>,
    pub(crate) inventory: Option<Completion<()>>,
    pub(crate) maintenance: Option<Completion<()>>,
    pub(crate) residency: Option<Completion<()>>,
    pub(crate) scheduler: Option<(String, Completion<()>)>,
    /// Timed-out loop handles retained across bounded handoff waits so later
    /// lifecycle drains (`demote_owner`/`activate_owner`/`resume_from_handoff`/`close`)
    /// always join every previous loop before discarding its handle.
    pub(crate) draining: Vec<Completion<()>>,
}

enum HandoffMode {
    Prepare { timeout_ms: u64, auto_unwind: bool },
    Demote { deadline: tokio::time::Instant },
}

/// Summary returned by [`Management::prepare_handoff`].
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize)]
pub struct HandoffQuiesceSummary {
    pub active_detached_transfers: u64,
    pub active_external: u64,
    pub active_billing: u64,
    pub drained_cleanly: bool,
}

/// Structured phase report returned by [`Management::activate_owner`].
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize)]
pub struct ActivationReport {
    pub epoch: u64,
    pub artifact_verify_ms: u64,
    pub binding_recover_ms: u64,
    pub ready_ms: u64,
    pub restored_bindings: u64,
}
pub(crate) type Completion<T> = Owned<std::result::Result<T, Failure>>;

/// Strict observers keep the original failure. Shutdown additionally needs the
/// first independent fault, even after a later run replaces an execution.
#[derive(Default)]
pub(crate) struct Failures {
    first: Option<Failure>,
    shutdown: Option<Failure>,
    pending_subscriptions: BTreeMap<String, Failure>,
}

impl Failures {
    pub(crate) fn retain(&mut self, failure: Failure, persisted: Option<&operations::JobLog>) {
        self.first.get_or_insert_with(|| failure.clone());
        match persisted {
            Some(job) if job.subscription_id.is_some() => {
                self.pending_subscriptions
                    .insert(job.job_id.clone(), failure);
            }
            Some(_) => {}
            None => {
                self.shutdown.get_or_insert(failure);
            }
        }
    }
}

struct JobCompletion {
    log: operations::JobLog,
    store: ManagementStore,
    previous_attempt: u64,
}

impl JobCompletion {
    async fn persist(&self, label: &str, failure: &Failure) -> Result<bool> {
        let provider = matches!(
            &failure.cause,
            Error::Ingest(error)
                if error.is_provider_failure()
                    || matches!(
                        error,
                        weft_ingest::Error::Job(
                            weft_ingest::jobs::JobError::SourceChanged
                                | weft_ingest::jobs::JobError::FileSizeLimit { .. }
                        )
                    )
        );
        // Keep the response wait on the job until projection settles. Cancellation
        // must not turn an uncommitted wait into a new subscription hold.
        let binding_with_wait = if self.log.subscription_id.is_some() {
            Some(store::retry::history_label(
                scheduler::subscription_error_code(&failure.cause),
                label.to_owned(),
                store::retry::server_wait_ms(&failure.cause, self.store.now_ms()),
            )?)
        } else {
            None
        };
        self.store
            .persist_job_failure(
                &self.log.job_id,
                Some(label),
                binding_with_wait.as_deref(),
                Some(&failure.id),
                provider.then_some(self.previous_attempt),
            )
            .await
    }
}

enum CompletionOrigin {
    Worker,
    Job(Arc<JobCompletion>),
    Withdrawal,
}

fn retain_shutdown_failure(failures: &Mutex<Failures>, error: Error, operation: &'static str) {
    let failure = Failure::record(error, operation);
    failures
        .lock()
        .expect("management failure")
        .shutdown
        .get_or_insert(failure);
}

/// Both the task and its shared join retain failures even without an observer.
pub(crate) fn owned<T: Clone + Send + Sync + 'static>(
    work: impl Future<Output = Result<T>> + Send + 'static,
    operation: &'static str,
    logging: &Logging,
    failures: Arc<Mutex<Failures>>,
) -> Completion<T> {
    owned_with_origin(work, operation, logging, failures, CompletionOrigin::Worker)
}

fn owned_with_origin<T: Clone + Send + Sync + 'static>(
    work: impl Future<Output = Result<T>> + Send + 'static,
    operation: &'static str,
    logging: &Logging,
    failures: Arc<Mutex<Failures>>,
    origin: CompletionOrigin,
) -> Completion<T> {
    use tracing::instrument::WithSubscriber;
    let (job, withdrawal) = match origin {
        CompletionOrigin::Worker => (None, false),
        CompletionOrigin::Job(job) => (Some(job), false),
        CompletionOrigin::Withdrawal => (None, true),
    };
    let scope = job.as_ref().map(|job| job.log.clone());
    let inherited_diagnostics = scope
        .as_ref()
        .and_then(|job| job.diagnostics.clone())
        .or_else(operations::current_diagnostics);
    let retain = move |error: Error| {
        let job = job.clone();
        let failures = failures.clone();
        async move {
            let (mut failure, label) =
                Failure::record_for(error, operation, job.as_ref().map(|job| &job.log));
            let benign_handoff = failure.cause.is_fenced()
                || matches!(&failure.cause, Error::Ingest(weft_ingest::Error::HandedOff));
            let mut persisted = None;
            if !benign_handoff && let Some(job) = &job {
                match job.persist(&label, &failure).await {
                    Ok(true) => persisted = Some(&job.log),
                    Ok(false) => {}
                    Err(cleanup) if cleanup.is_fenced() => {}
                    Err(cleanup) => {
                        failure = Failure::record(
                            Error::Cleanup {
                                cause: Arc::new(failure.cause),
                                cleanup: Arc::new(cleanup),
                            },
                            "persist_job_diagnostic",
                        );
                    }
                }
            }
            if !benign_handoff && !storage_exhausted(&failure.cause) {
                let mut failures = failures.lock().expect("management failure");
                if withdrawal
                    && matches!(&failure.cause, Error::Ingest(error) if error.is_provider_failure())
                {
                    // Withdrawal never invokes the provider. Only ingest retains
                    // the original claim's settlement proof across this replay.
                    // Its shutdown join still reports unconfirmed work and cleanup.
                    failures.first.get_or_insert_with(|| failure.clone());
                } else {
                    failures.retain(failure.clone(), persisted);
                }
            }
            failure
        }
    };
    let work = Box::pin(work);
    let task_retain = retain.clone();
    let task = tokio::spawn(
        async move {
            let work = async move {
                match work.await {
                    Ok(value) => Ok(value),
                    Err(error) => Err(task_retain(error).await),
                }
            };
            match scope {
                Some(job) => operations::JOB_LOG.scope(job, work).await,
                None => {
                    operations::OPERATION_SCOPE
                        .scope(operations::OperationScope::new(inherited_diagnostics), work)
                        .await
                }
            }
        }
        .with_subscriber(logging.dispatch()),
    );
    Owned::observe(
        async move {
            match task.await {
                Ok(result) => result,
                Err(error) => Err(retain(error.into()).await),
            }
        }
        .with_subscriber(logging.dispatch()),
        completion_lost,
    )
}

fn completion_lost<T>() -> std::result::Result<T, Failure> {
    Err(Failure::record(Error::WorkerLost, "management_completion"))
}
impl Admission {
    pub(crate) fn execution_capacity(&self, id: &str) -> Result<()> {
        if self.closed {
            return Err(Error::Closed);
        }
        if self
            .executions
            .values()
            .filter(|e| e.done.completed().is_none())
            .count()
            + self.retentions.active()
            >= 136
            || !self.executions.contains_key(id)
                && self.executions.len() >= weft_ingest::jobs::MAX_JOBS as usize
        {
            return Err(Error::Capacity);
        }
        Ok(())
    }
}

async fn check_download(admit: &Option<DownloadAdmission>) -> Result<()> {
    if let Some(check) = admit.clone() {
        tokio::task::spawn_blocking(move || check())
            .await?
            .map_err(|error| weft_ingest::Error::DownloadAdmission(Arc::new(error)))?;
    }
    Ok(())
}

fn storage_exhausted(error: &Error) -> bool {
    matches!(error, Error::Ingest(weft_ingest::Error::DownloadAdmission(reason))
        if reason.code == weft_core::ErrorCode::ResourceExhausted)
}

use crate::scratch::{ScratchAdmission, ScratchWaitError};
use plugins::{PluginRegistry, RegisteredPlugin, RegisteredPlugins, RestartSpec};

const MAX_PENDING_PROJECTION_REPAIRS: usize = 512;
const MAX_BACKGROUND_PROJECTION_REPAIRS: u8 = 8;

pub(crate) fn enqueue_projection_repair(
    queue: &Mutex<BTreeMap<String, (u8, tokio::time::Instant)>>,
    wake: &tokio::sync::Notify,
    command_id: String,
) {
    enqueue_projection_repair_after(queue, wake, command_id, Duration::from_secs(2));
}

pub(crate) fn enqueue_projection_repair_after(
    queue: &Mutex<BTreeMap<String, (u8, tokio::time::Instant)>>,
    wake: &tokio::sync::Notify,
    command_id: String,
    delay: Duration,
) {
    let mut guard = queue.lock().expect("projection repair queue");
    let due_at = tokio::time::Instant::now() + delay;
    if let Some((attempts, existing_due)) = guard.get_mut(&command_id) {
        if due_at < *existing_due {
            *attempts = 0;
            *existing_due = due_at;
            drop(guard);
            wake.notify_one();
        }
        return;
    }
    if guard.len() >= MAX_PENDING_PROJECTION_REPAIRS {
        tracing::warn!(
            target: "trove::management",
            job_id = %command_id,
            capacity = MAX_PENDING_PROJECTION_REPAIRS,
            "background projection repair queue at capacity; operator can run RepairProjections"
        );
        return;
    }
    guard.insert(command_id, (0, due_at));
    drop(guard);
    wake.notify_one();
}

async fn run_projection_repairs(
    manager: std::sync::Weak<Management>,
    stop: CancellationToken,
    queue: Arc<Mutex<BTreeMap<String, (u8, tokio::time::Instant)>>>,
    wake: Arc<tokio::sync::Notify>,
) -> Result<()> {
    #[cfg(test)]
    let _active_loop_guard = {
        struct ActiveLoopGuard(Arc<std::sync::atomic::AtomicUsize>);
        impl Drop for ActiveLoopGuard {
            fn drop(&mut self) {
                self.0.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
            }
        }
        manager.upgrade().map(|m| {
            m.active_projection_repair_loops
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            ActiveLoopGuard(m.active_projection_repair_loops.clone())
        })
    };
    loop {
        if stop.is_cancelled() {
            return Ok(());
        }
        let next_due = {
            let now = tokio::time::Instant::now();
            let guard = queue.lock().expect("projection repair queue");
            let mut ready: Option<(String, u8)> = None;
            let mut earliest: Option<tokio::time::Instant> = None;
            for (id, (attempts, due_at)) in guard.iter() {
                if *due_at <= now {
                    ready = Some((id.clone(), *attempts));
                    break;
                }
                earliest = Some(match earliest {
                    Some(prev) => prev.min(*due_at),
                    None => *due_at,
                });
            }
            (ready, earliest)
        };
        match next_due {
            (Some((id, attempts)), _) => {
                queue.lock().expect("projection repair queue").remove(&id);
                let Some(manager) = manager.upgrade() else {
                    return Ok(());
                };
                if stop.is_cancelled() || !manager.is_owner_active() {
                    return Ok(());
                }
                match Box::pin(manager.repair_pending_projections_detailed(Some(&id), None)).await {
                    Ok((_, false)) => {}
                    Ok((_, true)) => {
                        if stop.is_cancelled() || !manager.is_owner_active() {
                            return Ok(());
                        }
                        if attempts + 1 < MAX_BACKGROUND_PROJECTION_REPAIRS {
                            let delay = Duration::from_secs((2u64 << attempts.min(4)).min(30));
                            queue
                                .lock()
                                .expect("projection repair queue")
                                .entry(id)
                                .or_insert((attempts + 1, tokio::time::Instant::now() + delay));
                        }
                    }
                    Err(error)
                        if error.is_fenced()
                            || matches!(error, Error::Closed)
                            || stop.is_cancelled()
                            || !manager.is_owner_active() =>
                    {
                        return Ok(());
                    }
                    Err(Error::NotFound) => {}
                    Err(error) => {
                        Failure::record(error, "repair_projections");
                        if attempts + 1 < MAX_BACKGROUND_PROJECTION_REPAIRS {
                            let delay = Duration::from_secs((2u64 << attempts.min(4)).min(30));
                            queue
                                .lock()
                                .expect("projection repair queue")
                                .entry(id)
                                .or_insert((attempts + 1, tokio::time::Instant::now() + delay));
                        }
                    }
                }
            }
            (None, Some(deadline)) => {
                tokio::select! {
                    _ = stop.cancelled() => return Ok(()),
                    _ = wake.notified() => {}
                    _ = tokio::time::sleep_until(deadline) => {}
                }
            }
            (None, None) => {
                tokio::select! {
                    _ = stop.cancelled() => return Ok(()),
                    _ = wake.notified() => {}
                }
            }
        }
    }
}

struct RetryInFlightGuard {
    management: Arc<Management>,
    command_id: String,
}

impl Drop for RetryInFlightGuard {
    fn drop(&mut self) {
        self.management
            .admission
            .lock()
            .expect("management admission")
            .retry_in_flight
            .remove(&self.command_id);
    }
}

#[cfg(test)]
type AsyncTestHook = Arc<dyn Fn() -> futures::future::BoxFuture<'static, ()> + Send + Sync>;

#[cfg(test)]
type VersionCommitHook = Arc<
    dyn Fn(versions::VersionCommitHookPoint) -> futures::future::BoxFuture<'static, ()>
        + Send
        + Sync,
>;

/// The native product coordinator borrows shared services. `close` pauses and
/// joins ingest and releases every route; host then closes Host/routes/files/DB
/// and finally its single logging owner.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WorkBodyConflictResolution {
    /// Preserve the user's edited body and summary by verifying `work_item_id`
    /// matches the fenced `work_key` and locking both fields on the Work before
    /// clearing the conflict fence so pending attachments can finish.
    KeepUserBody { work_item_id: String },
    /// Discard the conflict fence and allow pending provider projections to write
    /// the provider's body and summary onto the Work. Rejects with `Error::Conflict`
    /// if `body` or `summary` is currently locked unless `unlock_locked_fields` is
    /// explicitly set by an authorized operator.
    AcceptProviderBody { unlock_locked_fields: bool },
}

pub struct Management {
    pub store: ManagementStore,
    self_weak: std::sync::OnceLock<std::sync::Weak<Self>>,
    processing: Arc<processing::ProcessingQueue>,
    dispatcher: Mutex<Option<tokio::sync::mpsc::Sender<dispatch::Command>>>,
    pub(crate) active_loops: Mutex<ActiveLoops>,
    pub(crate) last_scheduler_workspace: Mutex<Option<String>>,
    lifecycle_lock: tokio::sync::Mutex<()>,
    pub(crate) owner_gate: lifecycle::OwnerGenerationGate,
    handoff_route_sink: Arc<std::sync::RwLock<Option<execution::HandoffRouteSink>>>,
    adopted_claims: Mutex<BTreeMap<String, weft_ingest::jobs::JobClaim>>,
    projection_repair_queue: Arc<Mutex<BTreeMap<String, (u8, tokio::time::Instant)>>>,
    projection_repair_wake: Arc<tokio::sync::Notify>,
    projection_repair_locks: Arc<Mutex<BTreeMap<String, Weak<tokio::sync::Mutex<()>>>>>,
    #[cfg(test)]
    pub(crate) active_projection_repair_loops: Arc<std::sync::atomic::AtomicUsize>,
    #[cfg(test)]
    pub(crate) retry_after_bind_hook: Arc<Mutex<Option<AsyncTestHook>>>,
    #[cfg(test)]
    pub(crate) allowance_claim_hook: Mutex<Option<AsyncTestHook>>,
    #[cfg(test)]
    pub(crate) start_before_remember_hook: Arc<Mutex<Option<AsyncTestHook>>>,
    #[cfg(test)]
    pub(crate) start_before_insert_hook: Arc<Mutex<Option<AsyncTestHook>>>,
    #[cfg(test)]
    pub(crate) version_commit_hook: Mutex<Option<VersionCommitHook>>,
    #[cfg(test)]
    prepare_handoff_fail_once: Mutex<Option<Error>>,
    residency: versions::Residency,
    discovery_queries: TaskTracker,
    pub(crate) maintenance_execution: Mutex<crate::maintenance::Execution>,
    pub(crate) placement_recovery: Mutex<Option<crate::placement::PlacementRecovery>>,
    admitted: tokio::sync::watch::Sender<()>,
    pub(crate) subscription_accounts:
        Arc<Mutex<BTreeMap<String, scheduler::SubscriptionAccountSlot>>>,
    projection_locks: Arc<Mutex<BTreeMap<String, Arc<tokio::sync::Mutex<()>>>>>,
    download_admission: Option<DownloadAdmission>,
    scratch_admission: Option<Arc<ScratchAdmission>>,
    pub(crate) platform: Arc<Store>,
    pub(crate) ingest: Arc<IngestRuntime>,
    host: Arc<Host>,
    pub(crate) routes: std::sync::OnceLock<Arc<RouteRuntime>>,
    route_import: tokio::sync::Mutex<()>,
    pub(crate) logging: Arc<Logging>,
    log_index: operations::LogIndex,
    plugins: RegisteredPlugins,
    registration_lock: Arc<tokio::sync::Mutex<Option<versions::Catalog>>>,
    registry: PluginRegistry,
    pub(crate) diagnostics: crate::error::ProviderDiagnostics,
    pub(crate) admission: Mutex<Admission>,
    /// Process-exit cancellation token (`process_stop`). Never cancelled on demotion.
    pub(crate) stop: CancellationToken,
    /// Per-active-epoch child of `stop`, cancelled on `prepare_handoff` / `demote_owner`.
    pub(crate) active_token: Mutex<Option<CancellationToken>>,
    pub(crate) startup_timings: Mutex<Option<StartupTimings>>,
    pub(crate) failures: Arc<Mutex<Failures>>,
    pub(crate) browser_credential_states:
        Mutex<Option<tokio::sync::watch::Receiver<crate::browser_credentials::AutomaticSnapshot>>>,
    pub(crate) enrichment: enrichment::EnrichmentRuntime,
}
impl Management {
    pub fn new(
        store: ManagementStore,
        platform: Arc<Store>,
        ingest: Arc<IngestRuntime>,
        host: Arc<Host>,
        routes: Option<Arc<RouteRuntime>>,
        logging: Arc<Logging>,
    ) -> Arc<Self> {
        Self::new_with_admissions(store, platform, ingest, host, routes, logging, None, None)
    }

    pub fn scheduler_running(&self) -> bool {
        self.scheduled_workspace().is_some()
    }

    pub(crate) async fn registered_plugin_ids(&self) -> Vec<String> {
        self.plugins.lock().await.current.keys().cloned().collect()
    }

    pub(crate) async fn healthy_plugin_handle(&self, provider_id: &str) -> Result<PluginHandle> {
        self.registry.ensure_healthy_plugin(provider_id).await
    }

    fn scheduled_workspace(&self) -> Option<String> {
        if self.is_epoch_stopped() {
            return None;
        }
        self.active_loops
            .lock()
            .expect("management active loops")
            .scheduler
            .as_ref()
            .filter(|(_, task)| task.completed().is_none())
            .map(|(workspace, _)| workspace.clone())
    }

    pub(crate) fn self_weak(&self) -> std::sync::Weak<Self> {
        self.self_weak.get().cloned().unwrap_or_default()
    }

    pub fn owner_lifecycle(&self) -> OwnerLifecycle {
        self.owner_gate.lifecycle()
    }

    /// Return the cancellation token for the current active ownership epoch.
    /// Cancelled immediately when `prepare_handoff`, `demote_owner`, or `close`
    /// begins. Returns an already-cancelled token when not active.
    pub fn owner_epoch_token(&self) -> CancellationToken {
        self.current_active_token()
    }

    /// Install or clear a host-owned [`HandoffRouteSink`] invoked when an active
    /// ingest execution detaches cleanly on rolling handoff (`Error::HandedOff`),
    /// transferring its live [`weft_route::DetachedRouteLease`] without closing
    /// the underlying proxy engine or TCP connection.
    pub fn set_handoff_route_sink(&self, sink: Option<execution::HandoffRouteSink>) {
        *self.handoff_route_sink.write().expect("handoff route sink") = sink;
    }

    /// Replace the adopted job-claim table with live claims adopted from an
    /// outgoing host generation so `Management` resumes each job through
    /// `weft_ingest::IngestRuntime::start_adopted_resumable`.
    pub fn install_adopted_claims(&self, claims: Vec<weft_ingest::jobs::JobClaim>) {
        let mut table = self.adopted_claims.lock().expect("adopted job claims");
        table.clear();
        let mut adopted_ids = self
            .store
            .adopted_commands
            .lock()
            .expect("adopted commands");
        for claim in claims {
            let command_id = claim.snapshot().request.key.command_id.clone();
            adopted_ids.insert(command_id.clone());
            table.insert(command_id, claim);
        }
    }

    /// Register one adopted live [`weft_ingest::jobs::JobClaim`] for resumption
    /// through `weft_ingest::IngestRuntime::start_adopted_resumable`.
    pub fn register_adopted_claim(&self, claim: weft_ingest::jobs::JobClaim) {
        let command_id = claim.snapshot().request.key.command_id.clone();
        self.store
            .adopted_commands
            .lock()
            .expect("adopted commands")
            .insert(command_id.clone());
        self.adopted_claims
            .lock()
            .expect("adopted job claims")
            .insert(command_id, claim);
    }

    /// Resolve the live pinned `PluginHandle` for `(executor, plugin_id, artifact)`
    /// from this host's `PluginRegistry` (used for in-host reads carrying an
    /// executor-bound Describe lease).
    pub async fn pinned_plugin_handle(
        &self,
        executor: &str,
        plugin_id: &str,
        artifact: &str,
    ) -> Result<PluginHandle> {
        let registry = self.registry.for_run(executor).await?;
        registry.pinned(plugin_id, artifact).await
    }

    /// Enforce active `DataCallPolicy` admission (account holds and open
    /// provider windows) and record dispatch accounting on behalf of a detached
    /// transfer worker before it invokes `provider.read(...)`.
    pub async fn admit_detached_read(
        &self,
        workspace_id: &str,
        provider_id: &str,
        account_id: Option<&str>,
        _transfer_id: Option<&str>,
    ) -> std::result::Result<(), connectrpc::ConnectError> {
        use weft_plugin_host::DataCallPolicy as _;
        if !self.is_owner_active()
            || matches!(
                self.store.writer_fence(),
                weft_storage::WriterFence::ReadOnly
            )
        {
            return Err(connectrpc::ConnectError::failed_precondition(
                "management owner is not active",
            ));
        }
        let Some(account) = account_id.filter(|a| !a.is_empty()) else {
            return Ok(());
        };
        let live_calls = self
            .store
            .live_provider_calls_for(workspace_id, provider_id, account);
        if let Some(calls) = live_calls
            .iter()
            .find(|c| c.has_open_window())
            .or_else(|| live_calls.first())
        {
            calls.admit()?;
            calls.dispatched();
            return Ok(());
        }
        match self
            .store
            .check_account_hold(workspace_id, provider_id, account)
            .await
        {
            Ok(Some(remaining)) => {
                let mut denied =
                    connectrpc::ConnectError::resource_exhausted("provider wait in effect");
                let seconds = (remaining.min(86_400_000) + 999) / 1000;
                denied
                    .response_headers_mut()
                    .insert("retry-after", seconds.into());
                Err(denied)
            }
            Ok(None) => Ok(()),
            Err(error) if error.is_fenced() => Err(connectrpc::ConnectError::failed_precondition(
                "management writer epoch fenced",
            )),
            Err(error) => Err(connectrpc::ConnectError::new(
                error.code(),
                format!("detached read policy check failed: {error}"),
            )),
        }
    }

    /// Immediately report a provider `Read` failure observed by a detached
    /// transfer worker into active `DataCallPolicy` / `ProviderHold` state so
    /// concurrent siblings and SQL persistence reflect the cooldown without
    /// waiting for worker settlement.
    pub async fn observe_detached_read_failure(
        &self,
        workspace_id: &str,
        provider_id: &str,
        account_id: Option<&str>,
        error: &connectrpc::ConnectError,
    ) -> std::result::Result<(), connectrpc::ConnectError> {
        use weft_plugin_host::DataCallPolicy as _;
        if !self.is_owner_active()
            || matches!(
                self.store.writer_fence(),
                weft_storage::WriterFence::ReadOnly
            )
        {
            return Err(connectrpc::ConnectError::failed_precondition(
                "management owner is not active",
            ));
        }
        let Some(account) = account_id.filter(|a| !a.is_empty()) else {
            return Ok(());
        };
        let live_calls = self
            .store
            .live_provider_calls_for(workspace_id, provider_id, account);
        if let Some(calls) = live_calls.first() {
            calls.failed(error);
            return Ok(());
        }
        let now = self.store.now_ms();
        let after = store::retry::rpc_wait_ms(error, now)
            .max(self.diagnostics.registered_wait_ms(provider_id, error));
        if after == 0 {
            return Ok(());
        }
        let until = now.saturating_add(after);
        self.store
            .observe_provider_hold(workspace_id, provider_id, account, until)
            .map_err(|err| connectrpc::ConnectError::new(err.code(), err.to_string()))?;
        match self
            .store
            .extend_provider_hold(workspace_id, provider_id, account, until)
            .await
        {
            Ok(()) => Ok(()),
            Err(err) if err.is_fenced() => Err(connectrpc::ConnectError::failed_precondition(
                "provider hold extension fenced",
            )),
            Err(err) => Err(connectrpc::ConnectError::new(
                err.code(),
                format!("provider hold extension failed: {err}"),
            )),
        }
    }

    /// Return `true` when `command_id` currently has an installed adopted claim
    /// waiting to be resumed through `start_adopted_resumable`.
    pub fn has_adopted_claim(&self, command_id: &str) -> bool {
        self.adopted_claims
            .lock()
            .expect("adopted job claims")
            .contains_key(command_id)
    }

    pub(crate) fn take_adopted_claim(
        &self,
        command_id: &str,
    ) -> Option<weft_ingest::jobs::JobClaim> {
        self.adopted_claims
            .lock()
            .expect("adopted job claims")
            .remove(command_id)
    }

    pub(crate) fn adopted_claim_ids(&self) -> std::collections::BTreeSet<String> {
        self.adopted_claims
            .lock()
            .expect("adopted job claims")
            .keys()
            .cloned()
            .collect()
    }

    fn adopted_job_keys(&self) -> std::collections::BTreeSet<weft_ingest::JobKey> {
        let mut keys = std::collections::BTreeSet::new();
        for claim in self
            .adopted_claims
            .lock()
            .expect("adopted job claims")
            .values()
        {
            keys.insert(claim.snapshot().request.key.clone());
        }
        for command_id in self
            .store
            .adopted_commands
            .lock()
            .expect("adopted commands")
            .iter()
        {
            if let Ok(key) = store::job_key(command_id) {
                keys.insert(key);
            }
        }
        keys
    }

    fn clear_adopted_claims(&self) {
        self.adopted_claims
            .lock()
            .expect("adopted job claims")
            .clear();
    }

    /// Wake the subscription scheduler and trigger direct-job dispatch recovery
    /// for any installed adopted claims.
    pub async fn resume_adopted_jobs(&self) -> Result<u64> {
        let _work = self.continue_work()?;
        self.store.schedule_changed.notify_one();
        self.dispatch_restored(dispatch::Recovery::Adopted).await
    }

    /// Install live adopted claims and promote this `Management` instance to
    /// active ownership at monotonic writer epoch `epoch`.
    pub async fn activate_owner_with_adopted(
        &self,
        workspace_id: &str,
        epoch: u64,
        adopted_claims: Vec<weft_ingest::jobs::JobClaim>,
    ) -> Result<ActivationReport> {
        let adopted_ids: std::collections::BTreeSet<String> = adopted_claims
            .iter()
            .map(|claim| claim.snapshot().request.key.command_id.clone())
            .collect();
        self.install_adopted_claims(adopted_claims);
        self.activate_owner(workspace_id, epoch, &adopted_ids).await
    }

    pub(crate) fn acquire_owner_generation_guard(&self) -> Result<lifecycle::OwnerGenerationGuard> {
        if self.stop.is_cancelled() || self.admission.lock().expect("management admission").closed {
            return Err(Error::Closed);
        }
        self.owner_gate.acquire(&self.store.writer_fence)
    }

    #[cfg(test)]
    pub(crate) fn set_version_commit_hook(&self, hook: Option<VersionCommitHook>) {
        *self
            .version_commit_hook
            .lock()
            .expect("version commit hook") = hook;
    }

    #[cfg(test)]
    pub(crate) async fn run_version_commit_hook(&self, point: versions::VersionCommitHookPoint) {
        let hook = self
            .version_commit_hook
            .lock()
            .expect("version commit hook")
            .clone();
        if let Some(hook) = hook {
            hook(point).await;
        }
    }

    #[cfg(test)]
    pub(crate) fn inject_prepare_handoff_failure_for_test(&self, error: Error) {
        *self
            .prepare_handoff_fail_once
            .lock()
            .expect("prepare_handoff test hook") = Some(error);
    }

    pub(crate) fn is_owner_active(&self) -> bool {
        !self.stop.is_cancelled()
            && matches!(self.owner_gate.lifecycle(), OwnerLifecycle::Active { .. })
            && self
                .active_token
                .lock()
                .expect("management active token")
                .as_ref()
                .is_some_and(|token| !token.is_cancelled())
    }

    pub(crate) fn is_epoch_stopped(&self) -> bool {
        !self.is_owner_active()
    }

    pub(crate) fn current_active_token(&self) -> CancellationToken {
        self.active_token
            .lock()
            .expect("management active token")
            .clone()
            .unwrap_or_else(|| {
                let cancelled = CancellationToken::new();
                cancelled.cancel();
                cancelled
            })
    }

    /// Attach an activated [`RouteRuntime`] in-place to a standby `Management`
    /// instance during whole-host rolling promotion without rebuilding or
    /// closing the shared [`IngestRuntime`].
    pub fn attach_routes(&self, routes: Arc<RouteRuntime>) -> Result<()> {
        self.routes.set(routes).map_err(|_| Error::Conflict)
    }

    pub(crate) fn routes_runtime(&self) -> Option<&Arc<RouteRuntime>> {
        self.routes.get()
    }

    /// Return the latest disaggregated startup/activation timing snapshot.
    pub fn startup_timings(&self) -> Option<StartupTimings> {
        *self
            .startup_timings
            .lock()
            .expect("management startup timings")
    }

    /// Remove a live adopted command from the skip set once its detached
    /// transfer settles or is relinquished.
    pub fn unregister_adopted_command(&self, command_id: &str) {
        self.store.unregister_adopted_command(command_id);
    }

    /// Construct a standby `Management` instance that does NOT spawn any of the
    /// 5 background loops (`dispatcher`, `inventory`, `maintenance`, `residency`,
    /// `scheduler`) and keeps admission paused until [`Management::activate_owner`]
    /// promotes it under an active writer epoch.
    #[allow(clippy::too_many_arguments)]
    pub fn new_standby(
        store: ManagementStore,
        platform: Arc<Store>,
        ingest: Arc<IngestRuntime>,
        host: Arc<Host>,
        routes: Option<Arc<RouteRuntime>>,
        logging: Arc<Logging>,
        download_admission: Option<DownloadAdmission>,
        scratch_admission: Option<Arc<ScratchAdmission>>,
    ) -> Arc<Self> {
        let stop = CancellationToken::new();
        let diagnostics = crate::error::ProviderDiagnostics::default();
        let registry = PluginRegistry::new(
            host.clone(),
            logging.clone(),
            diagnostics.clone(),
            store.clock(),
            stop.clone(),
        );
        Self::build(
            store,
            platform,
            ingest,
            host,
            routes,
            logging,
            download_admission,
            scratch_admission,
            diagnostics,
            registry,
            stop,
            true,
        )
    }

    pub fn new_with_download_admission(
        store: ManagementStore,
        platform: Arc<Store>,
        ingest: Arc<IngestRuntime>,
        host: Arc<Host>,
        routes: Option<Arc<RouteRuntime>>,
        logging: Arc<Logging>,
        download_admission: Option<DownloadAdmission>,
    ) -> Arc<Self> {
        Self::new_with_admissions(
            store,
            platform,
            ingest,
            host,
            routes,
            logging,
            download_admission,
            None,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn new_with_admissions(
        store: ManagementStore,
        platform: Arc<Store>,
        ingest: Arc<IngestRuntime>,
        host: Arc<Host>,
        routes: Option<Arc<RouteRuntime>>,
        logging: Arc<Logging>,
        download_admission: Option<DownloadAdmission>,
        scratch_admission: Option<Arc<ScratchAdmission>>,
    ) -> Arc<Self> {
        let stop = CancellationToken::new();
        let diagnostics = crate::error::ProviderDiagnostics::default();
        let registry = PluginRegistry::new(
            host.clone(),
            logging.clone(),
            diagnostics.clone(),
            store.clock(),
            stop.clone(),
        );
        Self::build(
            store,
            platform,
            ingest,
            host,
            routes,
            logging,
            download_admission,
            scratch_admission,
            diagnostics,
            registry,
            stop,
            false,
        )
    }

    #[doc(hidden)]
    #[allow(clippy::too_many_arguments)]
    pub fn new_with_plugin_observer(
        store: ManagementStore,
        platform: Arc<Store>,
        ingest: Arc<IngestRuntime>,
        host: Arc<Host>,
        routes: Option<Arc<RouteRuntime>>,
        logging: Arc<Logging>,
        download_admission: Option<DownloadAdmission>,
        scratch_admission: Option<Arc<ScratchAdmission>>,
        observer: Arc<dyn PluginObserver>,
    ) -> Arc<Self> {
        let stop = CancellationToken::new();
        let diagnostics = crate::error::ProviderDiagnostics::default();
        let registry = PluginRegistry::with_observer(
            host.clone(),
            observer,
            logging.clone(),
            diagnostics.clone(),
            store.clock(),
            stop.clone(),
        );
        Self::build(
            store,
            platform,
            ingest,
            host,
            routes,
            logging,
            download_admission,
            scratch_admission,
            diagnostics,
            registry,
            stop,
            false,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn build(
        store: ManagementStore,
        platform: Arc<Store>,
        ingest: Arc<IngestRuntime>,
        host: Arc<Host>,
        routes: Option<Arc<RouteRuntime>>,
        logging: Arc<Logging>,
        download_admission: Option<DownloadAdmission>,
        scratch_admission: Option<Arc<ScratchAdmission>>,
        diagnostics: crate::error::ProviderDiagnostics,
        registry: PluginRegistry,
        stop: CancellationToken,
        standby: bool,
    ) -> Arc<Self> {
        let plugins = registry.plugins.clone();
        store.catalog_init.attach_platform(&platform);
        let routes_cell = std::sync::OnceLock::new();
        if let Some(routes) = routes {
            let _ = routes_cell.set(routes);
        }
        let (owner_gate, initial_epoch_stop) = if standby {
            (lifecycle::OwnerGenerationGate::new_standby(), None)
        } else {
            let initial_epoch = match store.writer_fence() {
                weft_storage::WriterFence::Active { epoch, .. } => {
                    u64::try_from(epoch).unwrap_or(0)
                }
                weft_storage::WriterFence::Unfenced | weft_storage::WriterFence::ReadOnly => 0,
            };
            let (gate, cancel) = lifecycle::OwnerGenerationGate::new_active(initial_epoch, &stop);
            (gate, Some(cancel))
        };
        let this = Arc::new(Self {
            store,
            self_weak: std::sync::OnceLock::new(),
            dispatcher: Mutex::new(None),
            active_loops: Mutex::new(ActiveLoops::default()),
            last_scheduler_workspace: Mutex::new(None),
            lifecycle_lock: tokio::sync::Mutex::new(()),
            owner_gate,
            handoff_route_sink: Arc::new(std::sync::RwLock::new(None)),
            adopted_claims: Mutex::new(BTreeMap::new()),
            projection_repair_queue: Arc::new(Mutex::new(BTreeMap::new())),
            projection_repair_wake: Arc::new(tokio::sync::Notify::new()),
            projection_repair_locks: Arc::new(Mutex::new(BTreeMap::new())),
            #[cfg(test)]
            active_projection_repair_loops: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            #[cfg(test)]
            retry_after_bind_hook: Default::default(),
            #[cfg(test)]
            allowance_claim_hook: Default::default(),
            #[cfg(test)]
            start_before_remember_hook: Default::default(),
            #[cfg(test)]
            start_before_insert_hook: Default::default(),
            #[cfg(test)]
            version_commit_hook: Mutex::new(None),
            #[cfg(test)]
            prepare_handoff_fail_once: Mutex::new(None),
            residency: Default::default(),
            discovery_queries: TaskTracker::new(),
            maintenance_execution: Default::default(),
            placement_recovery: Default::default(),
            admitted: tokio::sync::watch::channel(()).0,
            subscription_accounts: Arc::new(Mutex::new(BTreeMap::new())),
            projection_locks: Arc::new(Mutex::new(BTreeMap::new())),
            processing: Arc::new(processing::ProcessingQueue::new()),
            platform,
            download_admission,
            scratch_admission,
            ingest,
            host,
            routes: routes_cell,
            route_import: Default::default(),
            logging,
            log_index: Default::default(),
            plugins,
            registration_lock: Default::default(),
            registry,
            diagnostics,
            admission: Mutex::new(Admission {
                closed: false,
                paused: standby,
                drain: None,
                publication_drain: None,
                work: TaskTracker::new(),
                retentions: Default::default(),
                external: Default::default(),
                executions: BTreeMap::new(),
                delegated: BTreeMap::new(),
                delegated_settled_attempts: BTreeMap::new(),
                retry_in_flight: BTreeSet::new(),
            }),
            stop,
            active_token: Mutex::new(None),
            startup_timings: Mutex::new(None),
            failures: Default::default(),
            browser_credential_states: Mutex::new(None),
            enrichment: Default::default(),
        });
        let _ = this.self_weak.set(Arc::downgrade(&this));
        this.residency.attach(&this);
        if let Some(epoch_stop) = initial_epoch_stop {
            *this.active_token.lock().expect("management active token") = Some(epoch_stop.clone());
            this.start_dispatcher_loop(&epoch_stop);
            this.start_projection_repairs_loop(&epoch_stop);
            let mut loops = this.active_loops.lock().expect("management active loops");
            loops.inventory = Some(this.spawn_account_inventory_schedule(epoch_stop.clone()));
            loops.maintenance = Some(this.spawn_maintenance(epoch_stop));
        }
        this
    }

    fn start_dispatcher_loop(self: &Arc<Self>, stop: &CancellationToken) {
        let (tx, rx) = tokio::sync::mpsc::channel(128);
        *self.dispatcher.lock().expect("management dispatcher") = Some(tx);
        let task = owned(
            dispatch::run(Arc::downgrade(self), stop.clone(), rx),
            "dispatch_jobs",
            &self.logging,
            self.failures.clone(),
        );
        self.active_loops
            .lock()
            .expect("management active loops")
            .dispatcher = Some(task);
    }

    fn start_projection_repairs_loop(self: &Arc<Self>, stop: &CancellationToken) {
        let task = owned(
            run_projection_repairs(
                Arc::downgrade(self),
                stop.clone(),
                self.projection_repair_queue.clone(),
                self.projection_repair_wake.clone(),
            ),
            "repair_projections",
            &self.logging,
            self.failures.clone(),
        );
        self.active_loops
            .lock()
            .expect("management active loops")
            .projection_repairs = Some(task);
    }

    async fn stop_active_loops(&self, deadline: Option<tokio::time::Instant>) -> bool {
        if let Some(token) = self
            .active_token
            .lock()
            .expect("management active token")
            .take()
        {
            token.cancel();
        }
        *self.dispatcher.lock().expect("management dispatcher") = None;
        let loops =
            std::mem::take(&mut *self.active_loops.lock().expect("management active loops"));
        let tasks = [
            loops.dispatcher,
            loops.projection_repairs,
            loops.residency,
            loops.inventory,
            loops.maintenance,
            loops.scheduler.map(|(_, task)| task),
        ]
        .into_iter()
        .flatten()
        .chain(loops.draining);
        let mut timed_out = Vec::new();
        for task in tasks {
            if task.completed().is_some() {
                self.join_owned(task).await;
                continue;
            }
            let joined = match deadline {
                Some(at) => tokio::time::timeout_at(at, self.join_owned(task.clone()))
                    .await
                    .is_ok(),
                None => {
                    self.join_owned(task.clone()).await;
                    true
                }
            };
            if !joined {
                timed_out.push(task);
            }
        }
        let all_joined = timed_out.is_empty();
        if !timed_out.is_empty() {
            self.active_loops
                .lock()
                .expect("management active loops")
                .draining
                .extend(timed_out);
        }
        all_joined
    }

    fn restore_active_owner_loops(&self, epoch: u64, workspace_id: Option<&str>) -> Result<()> {
        if self.stop.is_cancelled() {
            return Err(Error::Closed);
        }
        let owner = self.self_weak().upgrade().ok_or(Error::Closed)?;
        {
            let admission = self.admission.lock().expect("management admission");
            if admission.closed {
                return Err(Error::Closed);
            }
        }
        let (_prior, epoch_stop) = self.owner_gate.activate(epoch, &self.stop);
        *self.active_token.lock().expect("management active token") = Some(epoch_stop.clone());
        {
            let mut admission = self.admission.lock().expect("management admission");
            if admission.closed {
                let _ = self.owner_gate.transition_to_demoted();
                epoch_stop.cancel();
                return Err(Error::Closed);
            }
            admission.paused = false;
        }
        self.projection_repair_queue
            .lock()
            .expect("projection repair queue")
            .clear();
        owner.start_dispatcher_loop(&epoch_stop);
        owner.start_projection_repairs_loop(&epoch_stop);
        {
            let mut loops = self.active_loops.lock().expect("management active loops");
            loops.inventory = Some(owner.spawn_account_inventory_schedule(epoch_stop.clone()));
            loops.maintenance = Some(owner.spawn_maintenance(epoch_stop.clone()));
            if self.residency.is_catalog_installed() {
                loops.residency = Some(self.residency.spawn_loop(self, epoch_stop.clone()));
            }
        }
        if let Some(workspace_id) = workspace_id {
            owner.start_scheduler(workspace_id);
        }
        self.store.schedule_changed.notify_one();
        self.store.inventory_wake.notify_one();
        Ok(())
    }

    /// Reversible rolling-handoff preparation on the outgoing active owner:
    /// transitions lifecycle to `PreparingHandoff`, pauses new admission without
    /// sealing `process_stop`, stops all 5 `ActiveLoops`, drains all outstanding
    /// `OwnerGenerationGuard`s (in-flight `plugin-versions.json` commits and
    /// `enrichment.sqlite` writes/workers) and closes `enrichment.sqlite`, waits
    /// (up to `timeout_ms`) for short atomic critical sections (external
    /// `dispatch_fenced`, in-flight billing cancels, maintenance turn completion)
    /// WITHOUT waiting for detached transfers, flushes pending provider holds,
    /// and closes open non-detached provider windows.
    ///
    /// If any fallible step after pausing admission/stopping loops fails with a
    /// non-fenced error, automatically unwinds back to `OwnerLifecycle::Active`
    /// with admission reopened and all background loops restarted so the host is
    /// never stranded.
    pub async fn prepare_handoff(&self, timeout_ms: u64) -> Result<HandoffQuiesceSummary> {
        self.prepare_handoff_inner(HandoffMode::Prepare {
            timeout_ms,
            auto_unwind: true,
        })
        .await
    }

    /// Host-controlled variant of [`Self::prepare_handoff`] that does NOT
    /// perform a partial internal auto-unwind on non-fenced failures so the
    /// rolling host controller can execute full detached-transfer
    /// reconciliation, lease adoption/reclaim, `update_lease`, and
    /// `resume_from_handoff` before restoring active ownership.
    pub async fn prepare_handoff_for_host(&self, timeout_ms: u64) -> Result<HandoffQuiesceSummary> {
        self.prepare_handoff_inner(HandoffMode::Prepare {
            timeout_ms,
            auto_unwind: false,
        })
        .await
    }

    /// Detach transfers and join admitted file tails before the host revokes
    /// ownership. A hung paid dispatch must remain fenced for the next owner.
    pub async fn drain_files_for_demotion(&self, deadline: tokio::time::Instant) -> Result<()> {
        self.prepare_handoff_inner(HandoffMode::Demote { deadline })
            .await
            .map(drop)
    }

    async fn unwind_detached_handoff(
        &self,
        epoch: u64,
        saved_workspace: Option<&str>,
        handed_off_keys: &std::collections::BTreeSet<weft_ingest::JobKey>,
    ) {
        match self
            .ingest
            .activate_writer(&std::collections::BTreeSet::new(), handed_off_keys)
            .await
        {
            Ok(()) | Err(weft_ingest::Error::Invalid("ingest writer is already active")) => {}
            Err(weft_ingest::Error::Fenced) => {
                let _ = self.owner_gate.transition_to_demoted();
                return;
            }
            Err(_) => {}
        }

        let mut reclaimed_claims = Vec::new();
        for key in handed_off_keys {
            if key.namespace != "trove" || self.has_adopted_claim(&key.command_id) {
                continue;
            }
            let Ok(Some(info)) = self.store.job_binding_info(&key.command_id).await else {
                continue;
            };
            if !info.is_handoff_adoptable() {
                continue;
            }
            if let Ok(Some(snap)) = self.ingest.jobs().current_claim_snapshot(key).await {
                match self
                    .ingest
                    .jobs()
                    .reclaim_interrupted_handoff_lease(
                        key,
                        snap.attempt,
                        &snap.precondition(),
                        &snap.worker_id,
                        u64::from(weft_ingest::jobs::MAX_LEASE_MS),
                    )
                    .await
                {
                    Ok(claim) => reclaimed_claims.push(claim),
                    Err(weft_ingest::jobs::JobError::Fenced) => {
                        let _ = self.owner_gate.transition_to_demoted();
                        return;
                    }
                    Err(_) => {}
                }
            }
        }
        if !reclaimed_claims.is_empty() {
            self.install_adopted_claims(reclaimed_claims);
        }
        let _ = self.stop_active_loops(None).await;
        if self
            .restore_active_owner_loops(epoch, saved_workspace)
            .is_err()
        {
            return;
        }
        let plugin_ids: std::collections::BTreeSet<String> =
            self.plugins.lock().await.current.keys().cloned().collect();
        if !plugin_ids.is_empty() {
            let _ = self
                .dispatch_restored(dispatch::Recovery::Restored(plugin_ids))
                .await;
        }
        if !self.adopted_claim_ids().is_empty() {
            let _ = self.dispatch_restored(dispatch::Recovery::Adopted).await;
        }
    }

    async fn prepare_handoff_inner(&self, mode: HandoffMode) -> Result<HandoffQuiesceSummary> {
        let _lifecycle = self.lifecycle_lock.lock().await;
        if self.stop.is_cancelled() {
            return Err(Error::Closed);
        }
        {
            let admission = self.admission.lock().expect("management admission");
            if admission.closed {
                return Err(Error::Closed);
            }
        }
        let saved_workspace = self
            .active_loops
            .lock()
            .expect("management active loops")
            .scheduler
            .as_ref()
            .map(|(workspace, _)| workspace.clone())
            .or_else(|| {
                self.last_scheduler_workspace
                    .lock()
                    .expect("management last scheduler workspace")
                    .clone()
            });
        let (deadline, auto_unwind) = match mode {
            HandoffMode::Prepare {
                timeout_ms,
                auto_unwind,
            } => (
                tokio::time::Instant::now() + Duration::from_millis(timeout_ms),
                auto_unwind,
            ),
            HandoffMode::Demote { deadline } => (deadline, false),
        };
        let direct = matches!(mode, HandoffMode::Demote { .. });
        // Publish the tail permit under the same lock that closes admission.
        // An execution observing epoch cancellation cannot miss the handoff.
        let drain = self.stop.child_token();
        let drain_guard = drain.clone().drop_guard();
        let (epoch, draining_gen, in_flight_executions) = {
            let mut admission = self.admission.lock().expect("management admission");
            if admission.closed {
                return Err(Error::Closed);
            }
            let (epoch, draining_gen) = self.owner_gate.begin_preparing_handoff()?;
            admission.paused = true;
            admission.publication_drain = Some(drain);
            let executions = admission
                .executions
                .iter()
                .filter(|(_, execution)| execution.done.completed().is_none())
                .map(|(id, execution)| {
                    execution.progress.draining();
                    // Wake pre-claim waits (scratch/backoff/window) without
                    // cancelling already-claimed ingest attempts.
                    execution.pause.cancel();
                    (id.clone(), execution.clone())
                })
                .collect::<Vec<_>>();
            (epoch, draining_gen, executions)
        };
        // Stop admitting new scheduled/dispatched work before signalling handoff
        // on `IngestRuntime`, while keeping already-spawned tasks alive to drain.
        if let Some(token) = self
            .active_token
            .lock()
            .expect("management active token")
            .take()
        {
            token.cancel();
        }
        self.store.begin_reset_catalog_inits();
        self.cancel_enrichment_runs();
        // Signal handoff on `IngestRuntime` so detached-read jobs return
        // `Error::HandedOff` and detach their proxy route leases cleanly BEFORE
        // awaiting background loops and in-flight direct executions.
        if let Err(error) = self.ingest.deactivate_writer_for_handoff().await {
            drop(drain_guard);
            // The generation was already removed from the gate. Even a failed
            // handoff must join admitted imports before demotion or reactivation.
            if let Some(generation) = &draining_gen {
                generation.drain().await;
            }
            let err: Error = error.into();
            if err.is_fenced() || matches!(err, Error::Closed) {
                let _ = self.owner_gate.transition_to_demoted();
            } else if auto_unwind {
                let adopted = self.adopted_job_keys();
                self.unwind_detached_handoff(epoch, saved_workspace.as_deref(), &adopted)
                    .await;
            }
            return Err(err);
        }
        // Direct demotion joins the cancelled owner loops in demote_owner.
        let loops_stopped = !direct && self.stop_active_loops(Some(deadline)).await;
        let mut execution_error = None;
        let mut handed_off_keys = self.adopted_job_keys();
        for (id, execution) in in_flight_executions {
            let joined =
                match tokio::time::timeout_at(deadline, self.join_owned(execution.done.clone()))
                    .await
                {
                    Ok(()) => true,
                    Err(_) => false,
                };
            if !joined {
                execution_error.get_or_insert(Error::Conflict);
            } else if execution.is_handed_off() {
                if let Ok(key) = store::job_key(&id) {
                    handed_off_keys.insert(key);
                }
                self.admission
                    .lock()
                    .expect("management admission")
                    .executions
                    .remove(&id);
            } else if let Some(Err(failure)) = execution.done.completed()
                && (failure.cause.is_fenced() || execution_error.is_none())
            {
                // A lost writer must never enter the non-fenced rollback path.
                execution_error = Some(failure.cause);
            }
        }
        drop(drain_guard);
        // Drain every in-flight generation-scoped sidecar/version mutation
        // (`plugin-versions.json` commits and `enrichment.sqlite` writes/workers)
        // BEFORE closing `enrichment.sqlite` or returning to release `host.lock`.
        if let Some(generation) = draining_gen {
            generation.drain().await;
        }
        if direct {
            // Never run the reversible handoff's critical-section wait or
            // provider flush. The host must finish demotion even on error.
            return execution_error.map_or_else(|| Ok(HandoffQuiesceSummary::default()), Err);
        }
        self.store.reset_catalog_inits().await;
        self.close_enrichment().await;

        let step_result: Result<HandoffQuiesceSummary> = async {
            if let Some(error) = execution_error {
                return Err(error);
            }
            #[cfg(test)]
            if let Some(err) = self
                .prepare_handoff_fail_once
                .lock()
                .expect("prepare_handoff test hook")
                .take()
            {
                return Err(err);
            }

            let mut active_external;
            let mut active_billing;
            let mut active_detached_transfers;
            let mut maintenance_busy;
            loop {
                let counts = self.store.drain_counts_detailed().await?;
                let in_memory_external = self
                    .admission
                    .lock()
                    .expect("management admission")
                    .external
                    .running() as u64;
                let adopted_count = self
                    .store
                    .adopted_commands
                    .lock()
                    .expect("adopted commands")
                    .len() as u64;
                active_external = in_memory_external.max(counts.external_dispatch_fenced);
                active_billing = counts.billing_cancel_fenced;
                active_detached_transfers = adopted_count.max(counts.running_ingest_jobs);
                maintenance_busy = self
                    .maintenance_execution
                    .lock()
                    .expect("maintenance execution")
                    .is_busy();
                if active_external == 0 && active_billing == 0 && !maintenance_busy {
                    break;
                }
                let now = tokio::time::Instant::now();
                if now >= deadline {
                    break;
                }
                let step = (deadline - now).min(Duration::from_millis(10));
                tokio::time::sleep(step).await;
            }

            // Always flush pending hold writes and close open non-detached provider
            // windows during handoff preparation, even when the critical-section
            // wait loop reached `timeout_ms` due to remaining external/billing RPCs.
            let holds_drained = match self.store.drain_provider_calls_for_handoff().await {
                Ok(()) => true,
                Err(error) if error.is_fenced() => true,
                Err(error) => return Err(error),
            };

            Ok(HandoffQuiesceSummary {
                active_detached_transfers,
                active_external,
                active_billing,
                drained_cleanly: loops_stopped
                    && active_external == 0
                    && active_billing == 0
                    && !maintenance_busy
                    && holds_drained,
            })
        }
        .await;

        match step_result {
            Ok(summary) => Ok(summary),
            Err(err) => {
                if err.is_fenced() {
                    let _ = self.owner_gate.transition_to_demoted();
                } else if auto_unwind {
                    self.unwind_detached_handoff(
                        epoch,
                        saved_workspace.as_deref(),
                        &handed_off_keys,
                    )
                    .await;
                }
                Err(err)
            }
        }
    }

    /// Reopen admission and restart all 5 `ActiveLoops` if a rolling handoff
    /// is aborted before the candidate host promotes the writer epoch.
    pub async fn resume_from_handoff(&self, workspace_id: &str) -> Result<()> {
        let _lifecycle = self.lifecycle_lock.lock().await;
        if self.stop.is_cancelled() {
            return Err(Error::Closed);
        }
        let current_lifecycle = self.owner_gate.lifecycle();
        if matches!(current_lifecycle, OwnerLifecycle::Standby) {
            return Err(Error::Fenced);
        }
        self.store.verify_sidecar_writable().await?;
        let epoch = match self.store.writer_fence() {
            weft_storage::WriterFence::Active { epoch, .. } => {
                u64::try_from(epoch).map_err(|_| Error::Invalid("writer epoch"))?
            }
            weft_storage::WriterFence::Unfenced => match current_lifecycle {
                OwnerLifecycle::Active { epoch } | OwnerLifecycle::PreparingHandoff { epoch } => {
                    epoch
                }
                OwnerLifecycle::Demoted | OwnerLifecycle::Standby => 0,
            },
            weft_storage::WriterFence::ReadOnly => return Err(Error::Fenced),
        };
        self.store.hydrate_active_holds().await?;
        if matches!(current_lifecycle, OwnerLifecycle::Active { epoch: active } if active == epoch)
            && self.is_owner_active()
            && !self.admission.lock().expect("management admission").paused
        {
            if let Some(owner) = self.self_weak().upgrade() {
                owner.start_scheduler(workspace_id);
            }
            if !self.adopted_claim_ids().is_empty() {
                let _ = self.dispatch_restored(dispatch::Recovery::Adopted).await?;
            }
            self.store.schedule_changed.notify_one();
            self.store.inventory_wake.notify_one();
            return Ok(());
        }
        let prior = self.owner_gate.transition_to_demoted();
        let _ = self.stop_active_loops(None).await;
        if let Some(generation) = prior {
            generation.drain().await;
        }
        let skip_keys = self.adopted_job_keys();
        match self
            .ingest
            .activate_writer(&std::collections::BTreeSet::new(), &skip_keys)
            .await
        {
            Ok(()) | Err(weft_ingest::Error::Invalid("ingest writer is already active")) => {}
            Err(error) => return Err(error.into()),
        }
        self.restore_active_owner_loops(epoch, Some(workspace_id))?;
        let plugin_ids: std::collections::BTreeSet<String> =
            self.plugins.lock().await.current.keys().cloned().collect();
        let has_placement_recovery = self
            .placement_recovery
            .lock()
            .expect("placement recovery")
            .is_some();
        if !plugin_ids.is_empty() {
            let _ = self
                .dispatch_restored(dispatch::Recovery::Restored(plugin_ids))
                .await?;
        } else if has_placement_recovery {
            let _ = self
                .dispatch_restored(dispatch::Recovery::Placement)
                .await?;
        }
        if !self.adopted_claim_ids().is_empty() {
            let _ = self.dispatch_restored(dispatch::Recovery::Adopted).await?;
        }
        Ok(())
    }

    /// Promote a standby or demoted `Management` instance to active ownership
    /// at monotonic writer epoch `epoch`, clearing stale in-memory caches,
    /// re-hydrating persisted SQL provider holds, running safe post-fence
    /// recovery (skipping live `adopted_command_ids`), and starting all 5 `ActiveLoops`.
    pub async fn activate_owner(
        &self,
        workspace_id: &str,
        epoch: u64,
        adopted_command_ids: &std::collections::BTreeSet<String>,
    ) -> Result<ActivationReport> {
        let _lifecycle = self.lifecycle_lock.lock().await;
        let activation_started = std::time::Instant::now();
        if self.stop.is_cancelled() {
            return Err(Error::Closed);
        }
        let expected_epoch = i64::try_from(epoch).map_err(|_| Error::Invalid("writer epoch"))?;
        match self.store.writer_fence() {
            weft_storage::WriterFence::Active {
                epoch: active_epoch,
                ..
            } if active_epoch == expected_epoch => {}
            _ => return Err(Error::Fenced),
        }
        self.store.verify_sidecar_writable().await?;

        let prior_gen = self.owner_gate.transition_to_demoted();
        self.store.begin_reset_catalog_inits();
        self.cancel_enrichment_runs();
        let _ = self.stop_active_loops(None).await;
        if let Some(generation) = prior_gen {
            generation.drain().await;
        }
        self.store.reset_catalog_inits().await;

        // Clear stale in-memory caches and hydrate persisted SQL provider holds
        // so 429 / Retry-After deadlines from previous generations stay enforced.
        self.projection_repair_queue
            .lock()
            .expect("projection repair queue")
            .clear();
        self.store.paid_inventory.clear();
        self.store.hydrate_active_holds().await?;
        let mut all_adopted = adopted_command_ids.clone();
        all_adopted.extend(self.adopted_claim_ids());
        self.store.set_adopted_commands(&all_adopted);

        // Safe post-fence recovery under the newly active writer epoch.
        self.store.recover_dispatches_on_owner_start().await?;
        self.store.expire_recently_deleted_now().await?;
        self.reconcile_route_attempts().await?;

        let owner = self.self_weak().upgrade().ok_or(Error::Closed)?;
        let (_prior, epoch_stop) = self.owner_gate.activate(epoch, &self.stop);
        *self.active_token.lock().expect("management active token") = Some(epoch_stop.clone());
        {
            let mut admission = self.admission.lock().expect("management admission");
            if admission.closed {
                let _ = self.owner_gate.transition_to_demoted();
                epoch_stop.cancel();
                return Err(Error::Closed);
            }
            admission.paused = false;
        }
        owner.start_dispatcher_loop(&epoch_stop);

        // Run one batched binding-recovery pass across currently registered plugins
        // (skipping live adopted detached commands).
        let recover_started = std::time::Instant::now();
        let plugin_ids: std::collections::BTreeSet<String> =
            self.plugins.lock().await.current.keys().cloned().collect();
        let has_placement_recovery = self
            .placement_recovery
            .lock()
            .expect("placement recovery")
            .is_some();
        let has_adopted_claims = !self.adopted_claim_ids().is_empty();
        let restored_bindings = match async {
            let mut count = if !plugin_ids.is_empty() {
                self.dispatch_restored(dispatch::Recovery::Restored(plugin_ids))
                    .await?
            } else if has_placement_recovery {
                self.dispatch_restored(dispatch::Recovery::Placement)
                    .await?
            } else {
                0
            };
            if has_adopted_claims && !self.adopted_claim_ids().is_empty() {
                count = count
                    .saturating_add(self.dispatch_restored(dispatch::Recovery::Adopted).await?);
            }
            Ok::<_, Error>(count)
        }
        .await
        {
            Ok(count) => count,
            Err(err) => {
                self.admission.lock().expect("management admission").paused = true;
                let failed_gen = self.owner_gate.transition_to_demoted();
                let _ = self.stop_active_loops(None).await;
                if let Some(generation) = failed_gen {
                    generation.drain().await;
                }
                return Err(err);
            }
        };
        let binding_recover_ms = recover_started.elapsed().as_millis() as u64;

        {
            let mut loops = self.active_loops.lock().expect("management active loops");
            loops.inventory = Some(owner.spawn_account_inventory_schedule(epoch_stop.clone()));
            loops.maintenance = Some(owner.spawn_maintenance(epoch_stop.clone()));
            if self.residency.is_catalog_installed() {
                loops.residency = Some(self.residency.spawn_loop(self, epoch_stop.clone()));
            }
        }
        owner.start_projection_repairs_loop(&epoch_stop);
        owner.start_scheduler(workspace_id);
        self.store.schedule_changed.notify_one();
        self.store.inventory_wake.notify_one();
        if let Err(err) = self.store.notify_storage_changed().await {
            self.admission.lock().expect("management admission").paused = true;
            let failed_gen = self.owner_gate.transition_to_demoted();
            let _ = self.stop_active_loops(None).await;
            if let Some(generation) = failed_gen {
                generation.drain().await;
            }
            return Err(err);
        }

        let ready_ms = activation_started.elapsed().as_millis() as u64;
        let artifact_verify_ms = {
            let mut timings = self
                .startup_timings
                .lock()
                .expect("management startup timings");
            if let Some(current) = timings.as_mut() {
                current.binding_recover_ms = binding_recover_ms;
                current.ready_ms = current.artifact_verify_ms.saturating_add(ready_ms);
                current.artifact_verify_ms
            } else {
                0
            }
        };
        tracing::info!(
            target: "trove::management",
            epoch,
            artifact_verify_ms,
            binding_recover_ms,
            ready_ms,
            restored_bindings,
            "management owner activated"
        );
        Ok(ActivationReport {
            epoch,
            artifact_verify_ms,
            binding_recover_ms,
            ready_ms,
            restored_bindings,
        })
    }

    /// Demote an active owner back to read-only standby: transitions lifecycle
    /// to `Demoted`, cancels `active_token`, awaits all 5 `ActiveLoops` and all
    /// outstanding `OwnerGenerationGuard`s (version commits & enrichment
    /// writes/workers) to full quiescence, closes `enrichment.sqlite`, switches
    /// `ManagementStore` to `WriterFence::ReadOnly`, and pauses admission without
    /// cancelling `process_stop` or setting irreversible `admission.closed = true`.
    pub async fn demote_owner(&self) -> Result<()> {
        let _lifecycle = self.lifecycle_lock.lock().await;
        let delegated_monitors = {
            let mut admission = self.admission.lock().expect("management admission");
            admission.paused = true;
            let drained_delegated = std::mem::take(&mut admission.delegated);
            drained_delegated
                .values()
                .filter_map(progress::DelegatedExecution::stop_for_shutdown)
                .collect::<Vec<_>>()
        };
        let draining_gen = self.owner_gate.transition_to_demoted();
        self.store.begin_reset_catalog_inits();
        self.cancel_enrichment_runs();
        for monitor in delegated_monitors {
            let _ = monitor.await;
        }
        let _ = self.stop_active_loops(None).await;
        self.projection_repair_queue
            .lock()
            .expect("projection repair queue")
            .clear();
        if let Some(generation) = draining_gen {
            generation.drain().await;
        }
        self.store.reset_catalog_inits().await;
        self.close_enrichment().await;
        self.clear_adopted_claims();
        self.store.clear_adopted_state();
        self.store
            .set_writer_fence(weft_storage::WriterFence::ReadOnly);
        Ok(())
    }

    /// Reclaim persisted route attempt fences for settled or ephemeral requests while
    /// preserving all claimable ingest jobs, active/queued route leases, and any claims
    /// admitted after the pre-scan watermark.
    pub async fn reconcile_route_attempts(&self) -> Result<u64> {
        let Some(routes) = self.routes_runtime() else {
            return Ok(0);
        };
        let watermark = routes.attempt_watermark();
        let keep = self.ingest.claimable_route_attempts().await?;
        routes
            .prune_attempts_except(keep, watermark)
            .await
            .map_err(Error::from)
    }

    pub async fn register(
        &self,
        registration: Registration,
        declaration: Option<Declaration>,
    ) -> Result<Plugin> {
        let _work = self.admit_work()?;
        if self.stop.is_cancelled() {
            return Err(Error::Closed);
        }
        let (browser_credentials, capture_account_policy) =
            validate_declaration(declaration, &registration.plugin_id, &registration.artifact)?;
        let restart_spec = RestartSpec::from_registration(&registration);
        let uses_scratch = plugins::registration_uses_scratch(&registration);
        let _reg_guard = self.registration_lock.lock().await;
        if _reg_guard.is_some() {
            return Err(Error::Conflict);
        }
        let mut plugins = self.plugins.lock().await;
        if self.stop.is_cancelled() {
            return Err(Error::Closed);
        }
        if plugins.current.contains_key(&registration.plugin_id) || plugins.current.len() >= 64 {
            return Err(Error::Conflict);
        }
        let plugin = self.host.register(registration).await?;
        let metadata = match ProviderManifestMetadata::parse(&plugin.manifest().metadata) {
            Ok(metadata) => metadata,
            Err(_) => {
                let _ = self.host.remove(&plugin.manifest().plugin_id).await;
                return Err(Error::Invalid("invalid plugin manifest metadata"));
            }
        };
        if let Some(view) = &metadata.view
            && plugins.current.values().any(|existing| {
                existing
                    .metadata
                    .view
                    .as_ref()
                    .is_some_and(|v| v.id == view.id)
            })
        {
            let _ = self.host.remove(&plugin.manifest().plugin_id).await;
            return Err(Error::Conflict);
        }
        let plugin_id = plugin.manifest().plugin_id.clone();
        self.diagnostics
            .register(&plugin_id, metadata.diagnostics.clone());
        let registered = RegisteredPlugin {
            handle: plugin,
            restart_spec,
            uses_scratch,
            restart_count: 0,
            recent_restarts_ms: Default::default(),
            quarantine_failure: None,
            last_failure_label: None,
            detached_from_host: false,
            per_plugin_lock: Default::default(),
            active_respawn: None,
            browser_credentials,
            capture_account_policy,
            metadata,
        };
        let result = self.registry.wire(&registered);
        plugins.current.insert(plugin_id.clone(), registered);
        drop(plugins);
        drop(_reg_guard);
        if let Err(error) = self.activate_plugin(&plugin_id).await {
            return Error::combine(Err(error), self.remove_registered_plugin(&plugin_id).await);
        }
        Ok(result)
    }
    /// Register a startup batch of plugins with bounded parallel process launch
    /// (up to 8 concurrent spawns) and a single post-batch storage wake instead
    /// of O(N) sequential spawns and O(N) `Owner::notify_storage_changed` stalls.
    ///
    /// Runs launch/validation/commit/rollback inside an owned task serialized by
    /// `registration_lock` so dropping/cancelling the caller future or racing
    /// concurrent registrations never leaks live child processes or strands IDs
    /// in `Host`.
    pub async fn register_batch(
        &self,
        items: Vec<(Registration, Option<Declaration>)>,
    ) -> Result<Vec<Plugin>> {
        if items.is_empty() {
            return Ok(Vec::new());
        }
        let work = self.admit_work()?;
        if self.stop.is_cancelled() {
            return Err(Error::Closed);
        }
        let mut prepared = Vec::with_capacity(items.len());
        let mut seen_ids = std::collections::BTreeSet::new();
        for (registration, declaration) in items {
            if !seen_ids.insert(registration.plugin_id.clone()) {
                return Err(Error::Conflict);
            }
            let (browser_credentials, capture_account_policy) =
                validate_declaration(declaration, &registration.plugin_id, &registration.artifact)?;
            let restart_spec = RestartSpec::from_registration(&registration);
            let uses_scratch = plugins::registration_uses_scratch(&registration);
            prepared.push((
                registration,
                restart_spec,
                uses_scratch,
                browser_credentials,
                capture_account_policy,
            ));
        }

        let task_cancel = self.stop.child_token();
        let cancel_guard = task_cancel.clone().drop_guard();
        let host = self.host.clone();
        let plugins_map = self.plugins.clone();
        let registration_lock = self.registration_lock.clone();
        let registry = self.registry.clone();
        let diagnostics = self.diagnostics.clone();

        let commit = work.clone();
        let owned_commit = tokio::spawn(async move {
            let _work = commit;
            let _reg_guard = registration_lock.lock_owned().await;
            if _reg_guard.is_some() {
                return Err(Error::Conflict);
            }
            if task_cancel.is_cancelled() {
                return Err(Error::Closed);
            }
            {
                let plugins = plugins_map.lock().await;
                if task_cancel.is_cancelled() {
                    return Err(Error::Closed);
                }
                if plugins.current.len() + prepared.len() > 64
                    || prepared
                        .iter()
                        .any(|(reg, ..)| plugins.current.contains_key(&reg.plugin_id))
                {
                    return Err(Error::Conflict);
                }
            }

            use futures::StreamExt;
            let launched: Vec<_> = futures::stream::iter(prepared.into_iter().map(
                |(
                    registration,
                    restart_spec,
                    uses_scratch,
                    browser_credentials,
                    capture_account_policy,
                )| {
                    let host = host.clone();
                    let cancel = task_cancel.clone();
                    async move {
                        let plugin_id = registration.plugin_id.clone();
                        if cancel.is_cancelled() {
                            return (plugin_id, false, Err(Error::Closed));
                        }
                        let registered = tokio::select! {
                            biased;
                            _ = cancel.cancelled() => Err(Error::Closed),
                            res = host.register(registration) => res.map_err(Error::from),
                        };
                        match registered {
                            Ok(plugin) => (
                                plugin_id,
                                true,
                                Ok((
                                    plugin,
                                    restart_spec,
                                    uses_scratch,
                                    browser_credentials,
                                    capture_account_policy,
                                )),
                            ),
                            Err(error) => (plugin_id, true, Err(error)),
                        }
                    }
                },
            ))
            .buffer_unordered(8)
            .collect()
            .await;

            let mut attempted_ids = Vec::with_capacity(launched.len());
            let mut succeeded = Vec::with_capacity(launched.len());
            let mut first_error = None;
            for (plugin_id, attempted, outcome) in launched {
                if attempted {
                    attempted_ids.push(plugin_id);
                }
                match outcome {
                    Ok(entry) => succeeded.push(entry),
                    Err(error) => {
                        if first_error.is_none() {
                            first_error = Some(error);
                        }
                    }
                }
            }
            if task_cancel.is_cancelled() || first_error.is_some() {
                for id in attempted_ids {
                    let _ = host.remove(&id).await;
                }
                return Err(first_error.unwrap_or(Error::Closed));
            }

            let mut plugins = plugins_map.lock().await;
            if task_cancel.is_cancelled() {
                drop(plugins);
                for id in attempted_ids {
                    let _ = host.remove(&id).await;
                }
                return Err(Error::Closed);
            }
            let mut parsed = Vec::with_capacity(succeeded.len());
            let mut batch_view_ids = std::collections::BTreeSet::new();
            for (plugin, restart_spec, uses_scratch, browser_credentials, capture_account_policy) in
                succeeded
            {
                let plugin_id = plugin.manifest().plugin_id.clone();
                let validation_error = if plugins.current.contains_key(&plugin_id)
                    || plugins.current.len() + parsed.len() >= 64
                {
                    Some(Error::Conflict)
                } else {
                    match ProviderManifestMetadata::parse(&plugin.manifest().metadata) {
                        Err(_) => Some(Error::Invalid("invalid plugin manifest metadata")),
                        Ok(metadata) => {
                            if let Some(view) = &metadata.view
                                && (!batch_view_ids.insert(view.id.clone())
                                    || plugins.current.values().any(|existing| {
                                        existing
                                            .metadata
                                            .view
                                            .as_ref()
                                            .is_some_and(|v| v.id == view.id)
                                    }))
                            {
                                Some(Error::Conflict)
                            } else {
                                parsed.push((
                                    plugin,
                                    restart_spec,
                                    uses_scratch,
                                    browser_credentials,
                                    capture_account_policy,
                                    metadata,
                                ));
                                continue;
                            }
                        }
                    }
                };
                if let Some(error) = validation_error {
                    drop(plugins);
                    for id in attempted_ids {
                        let _ = host.remove(&id).await;
                    }
                    return Err(error);
                }
            }

            let mut results = Vec::with_capacity(parsed.len());
            let mut committed_ids = Vec::with_capacity(parsed.len());
            for (
                plugin,
                restart_spec,
                uses_scratch,
                browser_credentials,
                capture_account_policy,
                metadata,
            ) in parsed
            {
                let plugin_id = plugin.manifest().plugin_id.clone();
                diagnostics.register(&plugin_id, metadata.diagnostics.clone());
                let registered = RegisteredPlugin {
                    handle: plugin,
                    restart_spec,
                    uses_scratch,
                    restart_count: 0,
                    recent_restarts_ms: Default::default(),
                    quarantine_failure: None,
                    last_failure_label: None,
                    detached_from_host: false,
                    per_plugin_lock: Default::default(),
                    active_respawn: None,
                    browser_credentials,
                    capture_account_policy,
                    metadata,
                };
                results.push(registry.wire(&registered));
                plugins.current.insert(plugin_id.clone(), registered);
                committed_ids.push(plugin_id);
            }
            Ok((results, committed_ids))
        });

        let (results, committed_ids) = owned_commit.await.map_err(|_| Error::WorkerLost)??;
        cancel_guard.disarm();

        let committed_set: std::collections::BTreeSet<String> =
            committed_ids.iter().cloned().collect();
        if !committed_set.is_empty()
            && let Err(error) = self
                .dispatch_restored(dispatch::Recovery::Restored(committed_set))
                .await
        {
            let mut err = Err(error);
            for id in &committed_ids {
                err = Error::combine(err, self.remove_registered_plugin(id).await);
            }
            return err;
        }
        self.store.schedule_changed.notify_one();
        if let Err(error) = self.store.notify_storage_changed().await {
            let mut err = Err(error);
            for id in &committed_ids {
                err = Error::combine(err, self.remove_registered_plugin(id).await);
            }
            return err;
        }
        Ok(results)
    }
    /// Attach a handle already registered by host without owning another host.
    pub async fn attach_plugin(
        &self,
        plugin: PluginHandle,
        declaration: Option<Declaration>,
    ) -> Result<()> {
        let _work = self.admit_work()?;
        if self.stop.is_cancelled() {
            return Err(Error::Closed);
        }
        let (browser_credentials, capture_account_policy) = validate_declaration(
            declaration,
            &plugin.manifest().plugin_id,
            &plugin.manifest().artifact,
        )?;
        let _reg_guard = self.registration_lock.lock().await;
        if _reg_guard.is_some() {
            return Err(Error::Conflict);
        }
        let mut plugins = self.plugins.lock().await;
        if self.stop.is_cancelled() {
            return Err(Error::Closed);
        }
        let id = plugin.manifest().plugin_id.clone();
        if plugins.current.contains_key(&id) || plugins.current.len() >= 64 {
            return Err(Error::Conflict);
        }
        let metadata = ProviderManifestMetadata::parse(&plugin.manifest().metadata)
            .map_err(|_| Error::Invalid("invalid plugin manifest metadata"))?;
        if let Some(view) = &metadata.view
            && plugins.current.values().any(|existing| {
                existing
                    .metadata
                    .view
                    .as_ref()
                    .is_some_and(|v| v.id == view.id)
            })
        {
            return Err(Error::Conflict);
        }
        self.diagnostics.register(&id, metadata.diagnostics.clone());
        plugins.current.insert(
            id.clone(),
            RegisteredPlugin {
                handle: plugin,
                restart_spec: None,
                uses_scratch: true,
                restart_count: 0,
                recent_restarts_ms: Default::default(),
                quarantine_failure: None,
                last_failure_label: None,
                detached_from_host: false,
                per_plugin_lock: Default::default(),
                active_respawn: None,
                browser_credentials,
                capture_account_policy,
                metadata,
            },
        );
        drop(plugins);
        drop(_reg_guard);
        if let Err(error) = self.activate_plugin(&id).await {
            self.plugins.lock().await.current.remove(&id);
            self.diagnostics.unregister(&id);
            return Err(error);
        }
        Ok(())
    }

    async fn activate_plugin(&self, id: &str) -> Result<()> {
        self.dispatch_recovery(Some(id.to_owned())).await?;
        self.store.schedule_changed.notify_one();
        self.store.notify_storage_changed().await
    }
    pub async fn remove_plugin(&self, id: &str) -> Result<()> {
        let _work = self.admit_work()?;
        self.remove_registered_plugin(id).await
    }
    async fn remove_registered_plugin(&self, id: &str) -> Result<()> {
        let guard = self.registration_lock.lock().await;
        if guard.is_some() {
            return Err(Error::Conflict);
        }
        let result = self.registry.remove(id).await;
        drop(guard);
        self.store.schedule_changed.notify_one();
        // Removal changed the registry even when the original host close failed.
        // Wake its consumers after releasing registration, retaining both failures.
        Error::combine(result, self.store.notify_storage_changed().await)
    }
    pub async fn provider_views(&self) -> Vec<ProviderViewSpec> {
        self.plugins
            .lock()
            .await
            .current
            .values()
            .filter_map(|plugin| plugin.metadata.view.clone())
            .collect()
    }
    pub(crate) async fn provider_view(&self, provider_id: &str) -> Option<ProviderViewSpec> {
        self.plugins
            .lock()
            .await
            .current
            .get(provider_id)
            .and_then(|plugin| plugin.metadata.view.clone())
    }
    pub async fn plugins(&self) -> Plugins {
        self.registry.list().await
    }
    pub(crate) async fn plugin(&self, id: &str) -> Result<PluginHandle> {
        self.ensure_healthy_plugin(id).await
    }
    /// Look up a registered plugin, auto-respawning it within its rolling budget
    /// if it stopped due to a non-protocol failure.
    pub async fn ensure_healthy_plugin(&self, id: &str) -> Result<PluginHandle> {
        self.registry.ensure_healthy_plugin(id).await
    }
    pub async fn submit(&self, input: Submit) -> Result<Job> {
        let work = self.admit_work()?;
        let dispatcher = self
            .dispatcher
            .lock()
            .expect("management dispatcher")
            .clone()
            .ok_or(Error::Closed)?;
        let (reply, response) = tokio::sync::oneshot::channel();
        dispatcher
            .send(dispatch::Command::Submit(input, reply, work))
            .await
            .map_err(|_| Error::Closed)?;
        response.await.map_err(|_| Error::Closed)?
    }

    pub(crate) async fn dispatch_recovery(&self, plugin: Option<String>) -> Result<()> {
        self.dispatch_restored(
            plugin.map_or(dispatch::Recovery::Placement, dispatch::Recovery::Plugin),
        )
        .await
        .map(|_| ())
    }

    async fn dispatch_restored(&self, plugin: dispatch::Recovery) -> Result<u64> {
        let work = self.continue_work()?;
        let dispatcher = self
            .dispatcher
            .lock()
            .expect("management dispatcher")
            .clone()
            .ok_or(Error::Closed)?;
        let (reply, response) = tokio::sync::oneshot::channel();
        dispatcher
            .send(dispatch::Command::Recover(plugin, reply, work))
            .await
            .map_err(|_| Error::Closed)?;
        response.await.map_err(|_| Error::Closed)?
    }

    pub(crate) async fn binding_in_workspace(
        &self,
        command_id: &str,
        workspace_id: Option<&str>,
    ) -> Result<Binding> {
        let binding = self.store.binding(command_id).await?;
        if let Some(expected) = workspace_id.filter(|w| !w.is_empty()) {
            store::text(expected, 256)?;
            if binding.request.space.workspace_id != expected {
                return Err(Error::NotFound);
            }
        }
        Ok(binding)
    }

    pub(crate) async fn job_is_restartable(&self, binding: &Binding) -> Result<bool> {
        let recovery = self
            .placement_recovery
            .lock()
            .expect("placement recovery")
            .clone();
        job_binding_is_restartable(&self.store, recovery.as_ref(), binding).await
    }

    /// Authoritatively compute `(can_pause, can_resume)` matching `PauseJob` / `ResumeJob`
    /// eligibility across `GetJob`, `ListJobs`, `Submit`, `GetStatusDigest`, `PauseJob`, and `ResumeJob`.
    pub(crate) async fn apply_job_capabilities(
        &self,
        binding: &Binding,
        job: &mut Job,
    ) -> Result<()> {
        let recovery = self
            .placement_recovery
            .lock()
            .expect("placement recovery")
            .clone();
        apply_authoritative_job_capabilities(&self.store, recovery.as_ref(), binding, job).await
    }

    pub async fn pause(&self, id: &str) -> Result<Job> {
        self.pause_in_workspace(id, None).await
    }

    pub async fn pause_in_workspace(&self, id: &str, workspace_id: Option<&str>) -> Result<Job> {
        let _work = self.continue_work()?;
        let binding = self.binding_in_workspace(id, workspace_id).await?;
        if !self.job_is_restartable(&binding).await? {
            return Err(Error::Catalog(Arc::new(
                weft_core::ConnectError::failed_precondition(
                    if binding.capture_writeback.is_some() {
                        "one-shot browser capture job cannot be paused because it cannot be resumed"
                    } else if binding.placement.is_some() {
                        "placement job cannot be paused because this host cannot recover it"
                    } else if binding.request.incremental.is_some() {
                        "subscription run cannot be paused because it cannot be resumed"
                    } else {
                        "non-restartable job cannot be paused without restart parameters"
                    },
                ),
            )));
        }
        let _ = self.ingest.pause_by_user(&binding.request.key).await?;
        // Wake any active execution still waiting on scratch admission or pre-claim
        // backoff and let it finish cleanly as `Paused` so WaitJob unblocks and
        // subsequent restarts do not see a stale active execution conflict.
        let active = {
            let admission = self.admission.lock().expect("management admission");
            admission
                .executions
                .get(id)
                .filter(|execution| execution.done.completed().is_none())
                .map(|execution| {
                    execution.progress.draining();
                    execution.pause.cancel();
                    execution.done.clone()
                })
        };
        if let Some(done) = active {
            let _ = done.wait().await;
        }
        let (record, transfer) = self
            .ingest
            .jobs()
            .query_with_transfer(&binding.request.key)
            .await?;
        let job = self.job_receipt(&binding, &record, Some(&transfer)).await?;
        self.settle_delegated_progress(id, job.attempt, Ok(job.clone()));
        Ok(job)
    }

    pub async fn resume(&self, id: &str) -> Result<Job> {
        self.resume_in_workspace(id, None).await
    }

    /// Resume a paused job or subscription run by its original `command_id`, preserving
    /// durable transfer progress and retry counters. Terminal, unstarted, unknown, or
    /// non-restartable runs are rejected cleanly.
    pub async fn resume_in_workspace(&self, id: &str, workspace_id: Option<&str>) -> Result<Job> {
        let _work = self.admit_work()?;
        store::uuid(id)?;
        let binding = self.binding_in_workspace(id, workspace_id).await?;
        let failed_precondition = |msg: &'static str| {
            Error::Catalog(Arc::new(weft_core::ConnectError::failed_precondition(msg)))
        };

        if binding.request.incremental.is_some() {
            // If an interrupted execution from a concurrent PauseJob is still draining, wait for
            // it to finish exiting BEFORE acquiring `subscription_gate` and calling
            // `resume_paused_subscription_run`. Otherwise `resume_paused_subscription_run` could
            // observe `JobState::Running` while the outgoing attempt is draining into `Paused`.
            for _ in 0..8 {
                let record = self.ingest.jobs().query(&binding.request.key).await?;
                let draining_done = {
                    let admission = self.admission.lock().expect("management admission");
                    match admission
                        .executions
                        .get(id)
                        .filter(|execution| execution.done.completed().is_none())
                    {
                        Some(execution) => {
                            let draining =
                                execution.pause.is_cancelled() || execution.cancel.is_cancelled();
                            if !draining
                                && matches!(&record, JobRecord::Full(s) if s.paused_by_user)
                            {
                                execution.progress.draining();
                                execution.pause.cancel();
                                Some(execution.done.clone())
                            } else if draining {
                                Some(execution.done.clone())
                            } else {
                                None
                            }
                        }
                        None => None,
                    }
                };
                if let Some(done) = draining_done {
                    let _ = done.wait().await;
                    continue;
                }
                break;
            }
            let wake = {
                let _gate = self.store.subscription_gate.lock().await;
                let run = self
                    .store
                    .subscription_run_by_command(id)
                    .await?
                    .ok_or(Error::NotFound)?;
                if run.dry_request.is_some() {
                    return Err(failed_precondition(
                        "dry-run subscription preview cannot be resumed",
                    ));
                }
                let library = self.store.library(&binding.request.space.workspace_id)?;
                let item = match library
                    .catalog()
                    .subscription(run.subscription_item_id.clone())
                    .await
                {
                    Ok(item) => item,
                    Err(err) if err.code == connectrpc::ErrorCode::NotFound => {
                        return Err(Error::NotFound);
                    }
                    Err(err) => return Err(subscriptions::catalog_error(err)),
                };
                if run.window_id.is_none() && !item.subscription.config.enabled {
                    return Err(Error::Disabled);
                }
                self.store
                    .resume_paused_subscription_run(
                        &binding.request.key,
                        &run.subscription_item_id,
                        self.store.now_ms(),
                    )
                    .await?
            };
            {
                let mut admission = self.admission.lock().expect("management admission");
                if admission
                    .delegated
                    .get(id)
                    .is_some_and(|d| d.done.completed().is_some())
                {
                    admission.delegated.remove(id);
                }
            }
            if wake {
                self.wake_subscription_scheduler();
            }
            let (record, transfer) = self
                .ingest
                .jobs()
                .query_with_transfer(&binding.request.key)
                .await?;
            return self.job_receipt(&binding, &record, Some(&transfer)).await;
        }

        // Coordinate cleanly with any concurrent draining pause/cancel execution so `resume`
        // NEVER returns success while only a draining-pause execution is present.
        const MAX_RESUME_HANDOFFS: usize = 8;
        for attempt in 0..MAX_RESUME_HANDOFFS {
            let (record, transfer) = self
                .ingest
                .jobs()
                .query_with_transfer(&binding.request.key)
                .await?;
            let (active_done, is_draining) = {
                let admission = self.admission.lock().expect("management admission");
                match admission
                    .executions
                    .get(id)
                    .filter(|execution| execution.done.completed().is_none())
                {
                    Some(execution) => {
                        let draining =
                            execution.pause.is_cancelled() || execution.cancel.is_cancelled();
                        if !draining && matches!(&record, JobRecord::Full(s) if s.paused_by_user) {
                            // `ingest.pause_by_user` already committed in SQL before `PauseJob`
                            // signalled the execution's local pause token; signal it so the
                            // outgoing execution drains promptly and we can admit a replacement.
                            execution.progress.draining();
                            execution.pause.cancel();
                            (Some(execution.done.clone()), true)
                        } else {
                            (Some(execution.done.clone()), draining)
                        }
                    }
                    None => (None, false),
                }
            };

            if is_draining && let Some(done) = active_done {
                let _ = done.wait().await;
                continue;
            }
            let live_non_draining = active_done.is_some();

            match &record {
                JobRecord::Compacting(_) | JobRecord::Compacted(_) => {
                    return Err(failed_precondition("completed job cannot be resumed"));
                }
                JobRecord::CompactingUnsuccessful(_) | JobRecord::CompactedUnsuccessful(_) => {
                    return Err(failed_precondition("terminal job cannot be resumed"));
                }
                JobRecord::Full(snapshot) => match snapshot.state {
                    JobState::Completed | JobState::Cancelled | JobState::Failed => {
                        return Err(failed_precondition("terminal job cannot be resumed"));
                    }
                    JobState::Running if !snapshot.paused_by_user && live_non_draining => {
                        return self.job_receipt(&binding, &record, Some(&transfer)).await;
                    }
                    JobState::Running if !snapshot.paused_by_user => {
                        // Orphaned/remote running row with no local execution; return receipt.
                        return self.job_receipt(&binding, &record, Some(&transfer)).await;
                    }
                    JobState::Pending if live_non_draining && !snapshot.paused_by_user => {
                        return self.job_receipt(&binding, &record, Some(&transfer)).await;
                    }
                    JobState::Pending if !snapshot.paused_by_user => {
                        return Err(failed_precondition(
                            "unstarted pending job cannot be resumed; start it first",
                        ));
                    }
                    JobState::Paused if live_non_draining && !snapshot.paused_by_user => {
                        return self.job_receipt(&binding, &record, Some(&transfer)).await;
                    }
                    JobState::Paused | JobState::Running | JobState::Pending => {
                        // Either paused durably or `paused_by_user == true` with no active
                        // draining execution left — proceed to admit a fresh live execution.
                    }
                },
            }

            if binding.capture_writeback.is_some() {
                return Err(failed_precondition(
                    "one-shot browser capture job cannot be resumed without fresh capture material",
                ));
            }
            let Some(start) = binding.recovery_start.clone() else {
                return Err(failed_precondition(
                    "job has no restartable selectors to resume",
                ));
            };
            let processor = if let Some(placement) = &binding.placement {
                let ready = self
                    .placement_recovery
                    .lock()
                    .expect("placement recovery")
                    .as_ref()
                    .and_then(|prepare| prepare(placement));
                let Some((processor, files)) = ready else {
                    return Err(failed_precondition(
                        "placement recovery is unavailable for this job",
                    ));
                };
                let guard = files
                    .acquire_use()
                    .await
                    .map_err(|error| Error::Ingest(weft_ingest::Error::Cas(Arc::new(error))))?;
                Some((processor, guard))
            } else {
                None
            };
            match self
                .start_file(start, processor, Some(binding.clone()), None)
                .await
            {
                Ok(_) => {
                    let (record, transfer) = self
                        .ingest
                        .jobs()
                        .query_with_transfer(&binding.request.key)
                        .await?;
                    return self.job_receipt(&binding, &record, Some(&transfer)).await;
                }
                Err(Error::Conflict) => {
                    let conflicting = {
                        let admission = self.admission.lock().expect("management admission");
                        admission
                            .executions
                            .get(id)
                            .filter(|execution| execution.done.completed().is_none())
                            .map(|execution| {
                                (
                                    execution.done.clone(),
                                    execution.pause.is_cancelled()
                                        || execution.cancel.is_cancelled(),
                                )
                            })
                    };
                    match conflicting {
                        Some((done, true)) => {
                            let _ = done.wait().await;
                            continue;
                        }
                        Some((done, false)) => {
                            let (record, transfer) = self
                                .ingest
                                .jobs()
                                .query_with_transfer(&binding.request.key)
                                .await?;
                            if matches!(&record, JobRecord::Full(s) if s.paused_by_user) {
                                let _ = done.wait().await;
                                continue;
                            }
                            // Another concurrent caller genuinely admitted a non-draining
                            // replacement execution; return the fresh receipt.
                            return self.job_receipt(&binding, &record, Some(&transfer)).await;
                        }
                        None if attempt + 1 < MAX_RESUME_HANDOFFS => {
                            // The conflicting execution completed between admission rejection and
                            // inspection; loop to re-check durable state and admit cleanly.
                            continue;
                        }
                        None => return Err(Error::Conflict),
                    }
                }
                Err(error) => return Err(error),
            }
        }
        Err(Error::Conflict)
    }

    pub(crate) fn projection_lock(&self, workspace_id: &str) -> Arc<tokio::sync::Mutex<()>> {
        self.projection_locks
            .lock()
            .expect("management projection locks")
            .entry(workspace_id.to_owned())
            .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(())))
            .clone()
    }

    pub(crate) fn projection_repair_lock(&self, command_id: &str) -> Arc<tokio::sync::Mutex<()>> {
        let mut locks = self
            .projection_repair_locks
            .lock()
            .expect("management projection repair locks");
        if let Some(existing) = locks.get(command_id).and_then(Weak::upgrade) {
            return existing;
        }
        locks.retain(|_, weak| weak.strong_count() > 0);
        let lock = Arc::new(tokio::sync::Mutex::new(()));
        locks.insert(command_id.to_owned(), Arc::downgrade(&lock));
        lock
    }

    pub async fn repair_pending_projections(
        &self,
        command_id: Option<&str>,
    ) -> Result<RepairProjectionsResponse> {
        self.repair_pending_projections_in_workspace(command_id, None)
            .await
    }

    pub async fn repair_pending_projections_in_workspace(
        &self,
        command_id: Option<&str>,
        workspace_id: Option<&str>,
    ) -> Result<RepairProjectionsResponse> {
        Box::pin(self.repair_pending_projections_detailed(command_id, workspace_id))
            .await
            .map(|(resp, _)| resp)
    }

    /// Explicitly resolve an active Work body conflict fence so blocked targets
    /// on that Work can resume projection cleanly:
    /// - Requires an active fence for `(workspace_id, work_key)` (and matching
    ///   `expected_conflict_id` if provided) so stale resolutions can never erase
    ///   a newer unconflicted baseline or a newer conflict generation.
    /// - `KeepUserBody`: verifies `work_item_id` matches the live `trove:work`
    ///   item's `trove:external_id` (`work_key`) and the active fence BEFORE
    ///   locking `["body", "summary"]` and clearing the conflict.
    /// - `AcceptProviderBody`: rejects with `Error::Conflict` if `body` or
    ///   `summary` is locked unless `unlock_locked_fields` is `true` (in which
    ///   case both fields are explicitly unlocked before clearing the fence).
    pub async fn resolve_work_body_conflict(
        &self,
        workspace_id: &str,
        work_key: &str,
        expected_conflict_id: Option<&str>,
        resolution: WorkBodyConflictResolution,
    ) -> Result<Vec<String>> {
        use trove_core::library::catalog::{EXTERNAL_ID_PROPERTY, WORK_TYPE, facts};

        let gen_guard = self.acquire_owner_generation_guard()?;
        let _work = self.admit_work()?;
        gen_guard.verify_before_commit(&self.store).await?;
        store::text(workspace_id, 256)?;
        store::text(work_key, 4096)?;
        if let Some(conflict_id) = expected_conflict_id {
            store::uuid(conflict_id)?;
        }
        // Serialize conflict resolution against concurrent resolutions, conflict-affecting
        // catalog patches, and workspace projections. Acquired strictly AFTER `gen_guard`
        // and `_work` to preserve lock ordering.
        let projection_lock = self.projection_lock(workspace_id);
        let projection_guard = projection_lock.lock().await;
        gen_guard.verify_local_active(&self.store.writer_fence)?;
        let fence = self
            .store
            .work_body_conflict_fence(workspace_id, work_key)
            .await?
            .ok_or(Error::NotFound)?;
        if expected_conflict_id.is_some_and(|expected| fence.conflict_id != expected) {
            return Err(Error::Conflict);
        }

        let library = self.store.library(workspace_id)?;
        let catalog = library.catalog();
        let resolved_work_id = catalog
            .lookup_work_id_by_key(work_key)
            .await
            .map_err(subscriptions::catalog_error)?;

        match resolution {
            WorkBodyConflictResolution::KeepUserBody { work_item_id } => {
                store::uuid(&work_item_id)?;
                if fence
                    .work_item_id
                    .as_deref()
                    .is_some_and(|expected| expected != work_item_id)
                    || resolved_work_id
                        .as_deref()
                        .is_some_and(|expected| expected != work_item_id)
                {
                    return Err(Error::Conflict);
                }
                let work_item = library
                    .get(work_item_id.clone())
                    .await
                    .map_err(subscriptions::catalog_error)?;
                let item_work_key = work_item
                    .properties
                    .get(EXTERNAL_ID_PROPERTY)
                    .and_then(serde_json::Value::as_str);
                if !work_item.summary.alive
                    || !work_item.summary.types.iter().any(|t| t == WORK_TYPE)
                    || item_work_key != Some(work_key)
                {
                    return Err(Error::Conflict);
                }
                gen_guard.verify_local_active(&self.store.writer_fence)?;
                if let Err(err) = catalog
                    .patch_work_metadata(
                        &work_item_id,
                        &trove_core::library::catalog::projection::WorkMetadataPatch {
                            lock_fields: vec!["body".into(), "summary".into()],
                            ..Default::default()
                        },
                        None,
                        None,
                    )
                    .await
                {
                    if err.code == connectrpc::ErrorCode::FailedPrecondition
                        && self.store.verify_sidecar_writable().await.is_err()
                    {
                        return Err(Error::Fenced);
                    }
                    return Err(subscriptions::catalog_error(err));
                }
            }
            WorkBodyConflictResolution::AcceptProviderBody {
                unlock_locked_fields,
            } => {
                if let Some(work_id) = resolved_work_id.or_else(|| fence.work_item_id.clone()) {
                    let work_item = library
                        .get(work_id.clone())
                        .await
                        .map_err(subscriptions::catalog_error)?;
                    if work_item.summary.alive {
                        let locked = facts::read_locked_fields(&work_item);
                        let body_locked = facts::is_field_locked(&locked, "body");
                        let summary_locked = facts::is_field_locked(&locked, "summary");
                        if body_locked || summary_locked {
                            if !unlock_locked_fields {
                                return Err(Error::Conflict);
                            }
                            let mut to_unlock = Vec::new();
                            if body_locked {
                                to_unlock.push("body".into());
                            }
                            if summary_locked {
                                to_unlock.push("summary".into());
                            }
                            gen_guard.verify_local_active(&self.store.writer_fence)?;
                            if let Err(err) = catalog
                                .patch_work_metadata(
                                    &work_id,
                                    &trove_core::library::catalog::projection::WorkMetadataPatch {
                                        unlock_fields: to_unlock,
                                        ..Default::default()
                                    },
                                    None,
                                    None,
                                )
                                .await
                            {
                                if err.code == connectrpc::ErrorCode::FailedPrecondition
                                    && self.store.verify_sidecar_writable().await.is_err()
                                {
                                    return Err(Error::Fenced);
                                }
                                return Err(subscriptions::catalog_error(err));
                            }
                        }
                    }
                }
            }
        }

        gen_guard.verify_local_active(&self.store.writer_fence)?;
        let affected = self
            .store
            .clear_work_body_conflict_atomically(workspace_id, work_key, &fence.conflict_id)
            .await?
            .ok_or(Error::Conflict)?;
        drop(projection_guard);
        self.wake_after_body_conflict_resolution(&affected).await;
        Ok(affected)
    }

    pub(crate) async fn wake_after_body_conflict_resolution(&self, affected_commands: &[String]) {
        if !self.is_owner_active() {
            return;
        }
        for command_id in affected_commands {
            if let Ok(binding) = self.store.binding(command_id).await
                && binding.request.incremental.is_none()
            {
                enqueue_projection_repair_after(
                    &self.projection_repair_queue,
                    &self.projection_repair_wake,
                    command_id.clone(),
                    Duration::ZERO,
                );
            }
        }
        self.wake_subscription_scheduler();
    }

    async fn repair_pending_projections_detailed(
        &self,
        command_id: Option<&str>,
        workspace_id: Option<&str>,
    ) -> Result<(RepairProjectionsResponse, bool)> {
        let gen_guard = self.acquire_owner_generation_guard()?;
        let _work = self.admit_work()?;
        gen_guard.verify_before_commit(&self.store).await?;
        let epoch_stop = gen_guard.cancel_token();
        Box::pin(self.repair_pending_projections_with_cancel(command_id, workspace_id, &epoch_stop))
            .await
    }

    async fn repair_pending_projections_with_cancel(
        &self,
        command_id: Option<&str>,
        workspace_id: Option<&str>,
        epoch_stop: &CancellationToken,
    ) -> Result<(RepairProjectionsResponse, bool)> {
        if let Some(id) = command_id {
            store::uuid(id)?;
        }
        if let Some(ws) = workspace_id {
            store::text(ws, 256)?;
        }
        if !self.store.has_catalog() {
            return Ok((RepairProjectionsResponse::default(), false));
        }

        let mut response = RepairProjectionsResponse::default();
        let mut has_retryable_failure = false;
        let jobs = self.ingest.jobs();

        let ids: Vec<String> = if let Some(id) = command_id {
            let binding = self.store.binding(id).await?;
            if let Some(ws) = workspace_id
                && binding.request.space.workspace_id != ws
            {
                return Err(Error::NotFound);
            }
            if binding.request.incremental.is_some() {
                return Err(Error::Conflict);
            }
            vec![id.to_owned()]
        } else {
            let mut all = Vec::new();
            let mut after = String::new();
            loop {
                if epoch_stop.is_cancelled() {
                    return Err(if self.stop.is_cancelled() {
                        Error::Closed
                    } else {
                        Error::Fenced
                    });
                }
                let (page, has_more) = if workspace_id.is_some() {
                    self.store
                        .filtered_binding_ids(
                            &after,
                            store::MAX_PAGE,
                            None,
                            None,
                            workspace_id,
                            None,
                            false,
                        )
                        .await?
                } else {
                    let page = self.store.binding_ids(&after, store::MAX_PAGE).await?;
                    let has_more = page.len() == store::MAX_PAGE as usize;
                    (page, has_more)
                };
                let Some(last) = page.last().cloned() else {
                    break;
                };
                after = last;
                all.extend(page);
                if !has_more {
                    break;
                }
            }
            all
        };

        for id in ids {
            if epoch_stop.is_cancelled() {
                return Err(if self.stop.is_cancelled() {
                    Error::Closed
                } else {
                    Error::Fenced
                });
            }
            let binding = match self.store.binding(&id).await {
                Ok(binding) => binding,
                Err(Error::NotFound) if command_id.is_none() => continue,
                Err(error) => return Err(error),
            };
            if let Some(ws) = workspace_id
                && binding.request.space.workspace_id != ws
            {
                continue;
            }
            if binding.request.incremental.is_some() {
                continue;
            }
            let repair_lock = self.projection_repair_lock(&id);
            let _repair_guard = repair_lock.lock().await;
            if epoch_stop.is_cancelled() {
                return Err(if self.stop.is_cancelled() {
                    Error::Closed
                } else {
                    Error::Fenced
                });
            }
            let active = self
                .admission
                .lock()
                .expect("management admission")
                .executions
                .get(&id)
                .is_some_and(|e| e.done.completed().is_none())
                || self.store.is_command_adopted(&id);
            if active {
                response.skipped_active += 1;
                has_retryable_failure = true;
                continue;
            }
            let record = match jobs.query(&binding.request.key).await {
                Ok(record) => record,
                Err(weft_ingest::jobs::JobError::NotFound) => continue,
                Err(error) => return Err(error.into()),
            };
            let JobRecord::Full(snapshot) = &record else {
                continue;
            };
            let before_pending = count_pending_projections(jobs, &binding.request.key).await?;
            if before_pending == 0 {
                continue;
            }
            response.jobs_scanned += 1;
            let library = self.store.library(&binding.request.space.workspace_id)?;
            let mut publications = match self.publication_consumer_checked(&binding).await {
                Ok(publications) => publications,
                Err(Error::NotFound) => {
                    tracing::warn!(
                        target: "trove::management",
                        job_id = %id,
                        provider_id = %binding.request.plugin_id,
                        artifact = %binding.request.artifact,
                        targets_remaining = before_pending,
                        "leaving legacy unprojected targets pending because binding view is not frozen and pinned plugin artifact is unavailable"
                    );
                    let _ = self
                        .store
                        .set_job_diagnostic(&id, Some("projection_view_unverified"))
                        .await;
                    if command_id.is_none() {
                        response.targets_remaining += before_pending;
                        continue;
                    }
                    return Err(Error::NotFound);
                }
                Err(error) => return Err(error),
            };
            let drain_result = Box::pin(publications.drain_with_retry(
                &library,
                jobs,
                &binding.request,
                epoch_stop,
            ))
            .await;
            if let Err(scheduler::ProjectionFailure::Retry(ref err)) = drain_result
                && err.is_fenced()
            {
                return Err(Error::Fenced);
            }
            let projected_now = publications.confirmed_projected();
            let after_pending = count_pending_projections(jobs, &binding.request.key).await?;
            response.targets_projected += projected_now;
            response.targets_remaining += after_pending;
            if projected_now > 0 {
                response.jobs_repaired += 1;
            }
            if let Err(failure) = drain_result {
                if matches!(failure, scheduler::ProjectionFailure::Retry(_)) {
                    has_retryable_failure = true;
                }
                tracing::warn!(
                    target: "trove::management",
                    job_id = %id,
                    targets_projected = projected_now,
                    targets_remaining = after_pending,
                    error = %failure.into_error(),
                    "repair_pending_projections left unprojected targets"
                );
            } else if snapshot.state == JobState::Completed && after_pending == 0 {
                if let Err(error) = self
                    .store
                    .index_job_results(jobs, &binding.request.key)
                    .await
                {
                    if error.is_fenced() {
                        return Err(Error::Fenced);
                    }
                    retain_shutdown_failure(&self.failures, error, "index_job_results");
                }
                let _ = self.store.set_job_diagnostic(&id, None).await;
            }
        }
        Ok((response, has_retryable_failure))
    }

    /// Retry a failed non-incremental job from its durable replay input
    /// (`CaptureReplaySpec` or `recovery_start`). Resumes the same `command_id`
    /// when the plugin artifact and source revision match; atomically binds and
    /// hands off a replacement `command_id` on the same `source_id` when the
    /// plugin artifact has been upgraded. Binding-to-admission ownership lives
    /// in a host-owned task tracked by the active `OwnerGenerationGuard` so
    /// caller disconnects cannot leave orphaned pending jobs or duplicate
    /// replacements, and handoff/demote drains in-flight retries cleanly.
    pub async fn retry_job(&self, request: RetryJobRequest) -> Result<(String, Execution)> {
        store::uuid(&request.command_id)?;
        if let Some(ws) = request.workspace_id.as_deref() {
            store::text(ws, 256)?;
        }
        let manager = self.self_weak().upgrade().ok_or(Error::Closed)?;

        // Fail closed on Standby/PreparingHandoff/Demoted/Closed before waking
        // any plugin or reserving retry state, and acquire the generation guard
        // + admission work token under the SAME admission mutex so `prepare_handoff`
        // / `demote_owner` / `close` deterministically drain every admitted retry.
        {
            let _probe_guard = self.acquire_owner_generation_guard()?;
            let _probe_work = self.admit_work()?;
        }

        // Check workspace authorization & basic eligibility BEFORE acquiring
        // host-owned retry resources or waking any plugin.
        let initial_binding = self.store.binding(&request.command_id).await?;
        if let Some(ws) = request.workspace_id.as_deref()
            && initial_binding.request.space.workspace_id != ws
        {
            return Err(Error::NotFound);
        }
        if initial_binding.request.incremental.is_some() || initial_binding.placement.is_some() {
            return Err(Error::Conflict);
        }

        let (gen_guard, work_token) = {
            let mut admission = self.admission.lock().expect("management admission");
            if admission.closed || self.stop.is_cancelled() {
                return Err(Error::Closed);
            }
            let gen_guard = self.owner_gate.acquire(&self.store.writer_fence)?;
            admission.require_open()?;
            if admission
                .executions
                .get(&request.command_id)
                .is_some_and(|e| e.done.completed().is_none())
            {
                return Err(Error::Conflict);
            }
            if !admission.retry_in_flight.insert(request.command_id.clone()) {
                return Err(Error::Conflict);
            }
            (gen_guard, admission.work.token())
        };
        let in_flight_guard = RetryInFlightGuard {
            management: manager.clone(),
            command_id: request.command_id.clone(),
        };

        let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            let _work = work_token;
            let _in_flight = in_flight_guard;
            let outcome = manager.retry_job_owned(request, gen_guard).await;
            let _ = reply_tx.send(outcome);
        });
        reply_rx.await.map_err(|_| Error::Closed)?
    }

    async fn retry_job_owned(
        &self,
        request: RetryJobRequest,
        gen_guard: lifecycle::OwnerGenerationGuard,
    ) -> Result<(String, Execution)> {
        let cancel_token = gen_guard.cancel_token();
        gen_guard.verify_local_active(&self.store.writer_fence)?;
        let binding = self.store.binding(&request.command_id).await?;
        if let Some(ws) = request.workspace_id.as_deref()
            && binding.request.space.workspace_id != ws
        {
            return Err(Error::NotFound);
        }
        if binding.request.incremental.is_some() || binding.placement.is_some() {
            return Err(Error::Conflict);
        }

        // Durable replacement link: if `A` was already superseded by `B`, NEVER
        // create a third command `C`. If `B` was bound right before a crash/failover
        // and is still `Pending (attempt == 0)` and unstarted, adopt `B`; otherwise
        // reject clearly with `Conflict`.
        if let Some(existing_replacement) = binding.replaced_by_command_id.as_deref() {
            return self
                .adopt_or_reject_existing_replacement(
                    existing_replacement,
                    request.workspace_id.as_deref(),
                    request.route.as_option(),
                    &gen_guard,
                )
                .await;
        }

        // First drain any already-downloaded unprojected targets on the failed job
        // so already-published work is visible before attempting a retry.
        if self.store.has_catalog() {
            match Box::pin(self.repair_pending_projections_with_cancel(
                Some(&request.command_id),
                request.workspace_id.as_deref(),
                &cancel_token,
            ))
            .await
            {
                Ok(_) => {}
                Err(error) if error.is_fenced() || matches!(error, Error::Closed) => {
                    return Err(error);
                }
                Err(_) => {}
            }
        }
        gen_guard.verify_local_active(&self.store.writer_fence)?;
        let (record, _) = self
            .ingest
            .jobs()
            .query_with_transfer(&binding.request.key)
            .await?;
        if record.state() != JobState::Failed {
            return Err(Error::Conflict);
        }
        if binding.capture_replay.is_none() && binding.recovery_start.is_none() {
            return Err(Error::Invalid("job does not have durable retry input"));
        }
        let source_record = self
            .store
            .get(Key {
                kind: "source".into(),
                id: binding.source_id.clone(),
                ..Default::default()
            })
            .await?;
        let Some(record::Value::Source(source)) = &source_record.value else {
            return Err(Error::Schema);
        };
        if !source.enabled {
            return Err(Error::Disabled);
        }
        let (current_artifact, current_view) = {
            let plugins = tokio::select! {
                _ = cancel_token.cancelled() => {
                    return Err(if self.stop.is_cancelled() {
                        Error::Closed
                    } else {
                        Error::Fenced
                    });
                }
                guard = self.plugins.lock() => guard,
            };
            let registered = plugins
                .current
                .get(&binding.request.plugin_id)
                .ok_or(Error::NotFound)?;
            (
                registered.handle.manifest().artifact.clone(),
                registered.metadata.view.clone(),
            )
        };
        gen_guard.verify_local_active(&self.store.writer_fence)?;
        let reuse_command = current_artifact == binding.request.artifact
            && source_record.revision == binding.source_revision;

        let prepared = prepare_retry_input(&binding, request.route.as_option())?;

        check_download(&self.download_admission).await?;
        let candidate_command_id = if reuse_command {
            binding.request.key.command_id.clone()
        } else {
            uuid::Uuid::now_v7().to_string()
        };
        {
            let admission = self.admission.lock().expect("management admission");
            admission.execution_capacity(&candidate_command_id)?;
        }

        gen_guard.verify_local_active(&self.store.writer_fence)?;
        let (target_command_id, target_binding, newly_bound) = if reuse_command {
            (
                binding.request.key.command_id.clone(),
                binding.clone(),
                false,
            )
        } else {
            let (initial_replay, initial_recovery) = match &prepared {
                PreparedRetry::Capture { persisted_spec, .. } => {
                    (Some((**persisted_spec).clone()), None)
                }
                PreparedRetry::Selectors { start } => {
                    let mut recovery = start.clone();
                    recovery.command_id = candidate_command_id.clone();
                    (None, Some(recovery))
                }
            };
            match self
                .store
                .bind_replacement_retry_job(
                    &request.command_id,
                    Submit {
                        command_id: candidate_command_id.clone(),
                        source_id: binding.source_id.clone(),
                        artifact: current_artifact,
                        max_file_bytes: binding.request.max_file_bytes,
                        start: Some(false),
                        browser_capture: binding.browser_capture
                            || binding.capture_replay.is_some()
                            || binding.capture_writeback.is_some(),
                        ..Default::default()
                    },
                    initial_replay,
                    initial_recovery,
                    current_view,
                )
                .await?
            {
                store::jobs::BindReplacementOutcome::Created {
                    binding: new_binding,
                    ..
                } => (candidate_command_id, *new_binding, true),
                store::jobs::BindReplacementOutcome::AlreadyReplaced(existing_id) => {
                    return self
                        .adopt_or_reject_existing_replacement(
                            &existing_id,
                            request.workspace_id.as_deref(),
                            request.route.as_option(),
                            &gen_guard,
                        )
                        .await;
                }
            }
        };

        #[cfg(test)]
        if newly_bound {
            let hook = self
                .retry_after_bind_hook
                .lock()
                .expect("retry_after_bind_hook")
                .clone();
            if let Some(hook) = hook {
                hook().await;
            }
        }

        // Verify active epoch immediately before starting `target_command_id`.
        // CRITICAL: if the host is now fenced, handing off, or shutting down,
        // do NOT compensate `B` — leave the single atomically bound
        // `Pending (attempt == 0)` replacement `B` in SQL so the incoming host
        // adopts `B` without ever creating a 3rd command `C`.
        if let Err(err) = gen_guard.verify_local_active(&self.store.writer_fence) {
            return Err(if self.stop.is_cancelled() {
                Error::Closed
            } else {
                err
            });
        }
        let start_result = self
            .start_prepared_retry(&target_command_id, &target_binding, prepared, &gen_guard)
            .await;
        match start_result {
            Ok(execution) => Ok((target_command_id.clone(), execution)),
            Err(error) => {
                let handoff_or_fenced = error.is_fenced()
                    || matches!(&error, Error::Ingest(weft_ingest::Error::HandedOff))
                    || self.is_epoch_stopped()
                    || self.stop.is_cancelled()
                    || self.admission.lock().expect("management admission").paused;
                if newly_bound && !handoff_or_fenced {
                    self.compensate_unstarted_replacement(&request.command_id, &target_binding)
                        .await;
                }
                Err(error)
            }
        }
    }

    async fn adopt_or_reject_existing_replacement(
        &self,
        replacement_id: &str,
        workspace_id: Option<&str>,
        route_override: Option<&RouteChoice>,
        gen_guard: &lifecycle::OwnerGenerationGuard,
    ) -> Result<(String, Execution)> {
        gen_guard.verify_local_active(&self.store.writer_fence)?;
        let replacement = self.store.binding(replacement_id).await?;
        if let Some(ws) = workspace_id
            && replacement.request.space.workspace_id != ws
        {
            return Err(Error::NotFound);
        }
        let active = self
            .admission
            .lock()
            .expect("management admission")
            .executions
            .get(replacement_id)
            .is_some_and(|e| e.done.completed().is_none());
        if active {
            return Err(Error::Conflict);
        }
        let (record, _) = self
            .ingest
            .jobs()
            .query_with_transfer(&replacement.request.key)
            .await?;
        let unstarted = matches!(
            record,
            JobRecord::Full(ref snapshot)
                if snapshot.state == JobState::Pending && snapshot.attempt == 0
        );
        if !unstarted {
            return Err(Error::Conflict);
        }
        let prepared = prepare_retry_input(&replacement, route_override)?;
        check_download(&self.download_admission).await?;
        {
            let admission = self.admission.lock().expect("management admission");
            admission.execution_capacity(replacement_id)?;
        }
        gen_guard.verify_local_active(&self.store.writer_fence)?;
        let execution = self
            .start_prepared_retry(replacement_id, &replacement, prepared, gen_guard)
            .await?;
        Ok((replacement_id.to_owned(), execution))
    }

    async fn start_prepared_retry(
        &self,
        target_command_id: &str,
        target_binding: &Binding,
        prepared: PreparedRetry,
        gen_guard: &lifecycle::OwnerGenerationGuard,
    ) -> Result<Execution> {
        match prepared {
            PreparedRetry::Capture {
                captured,
                persisted_spec,
                route,
            } => {
                let start = Start {
                    command_id: target_command_id.to_owned(),
                    anonymous: true,
                    route: Some(route).into(),
                    return_on_admission: false,
                    ..Default::default()
                };
                self.start_file_with_capture(
                    start,
                    Some(captured),
                    Some(*persisted_spec),
                    None,
                    Some(target_binding.clone()),
                    None,
                    Some(gen_guard),
                )
                .await
            }
            PreparedRetry::Selectors { mut start } => {
                start.command_id = target_command_id.to_owned();
                self.start_file_with_capture(
                    start,
                    None,
                    None,
                    None,
                    Some(target_binding.clone()),
                    None,
                    Some(gen_guard),
                )
                .await
            }
        }
    }

    async fn compensate_unstarted_replacement(
        &self,
        original_command_id: &str,
        replacement: &Binding,
    ) {
        let replacement_id = &replacement.request.key.command_id;
        let active = self
            .admission
            .lock()
            .expect("management admission")
            .executions
            .get(replacement_id)
            .is_some_and(|e| e.done.completed().is_none());
        if active {
            return;
        }
        execution::compensate_pre_claim_replacement(
            &self.store,
            &self.ingest,
            original_command_id,
            replacement,
        )
        .await;
    }

    pub async fn job(&self, command_id: &str) -> Result<Job> {
        self.job_in_workspace(command_id, None).await
    }

    pub async fn job_in_workspace(
        &self,
        command_id: &str,
        workspace_id: Option<&str>,
    ) -> Result<Job> {
        let binding = self.binding_in_workspace(command_id, workspace_id).await?;
        let (snapshot, transfer) = self
            .ingest
            .jobs()
            .query_with_transfer(&binding.request.key)
            .await?;
        self.job_receipt(&binding, &snapshot, Some(&transfer)).await
    }

    pub async fn progress_in_workspace(
        &self,
        command_id: &str,
        workspace_id: Option<&str>,
    ) -> Result<JobProgress> {
        match workspace_id.filter(|w| !w.is_empty()) {
            Some(workspace) => {
                store::text(workspace, 256)?;
                let space = weft_storage::items::ItemSpaceKey {
                    app_id: "trove".into(),
                    workspace_id: workspace.to_owned(),
                };
                Ok(self
                    .watch_workspace_progress(command_id, &space)
                    .await?
                    .latest())
            }
            None => self.progress(command_id).await,
        }
    }

    async fn job_receipt(
        &self,
        binding: &Binding,
        snapshot: &JobRecord,
        transfer: Option<&weft_ingest::jobs::JobTransfer>,
    ) -> Result<Job> {
        let mut cache = JobDisplayCache::default();
        self.job_receipt_with_cache(binding, snapshot, transfer, &mut cache)
            .await
    }

    #[allow(clippy::type_complexity)]
    fn resolve_job_display_meta<'a>(
        &'a self,
        binding: &'a Binding,
        cache: &'a mut JobDisplayCache,
    ) -> std::pin::Pin<Box<dyn Future<Output = (Option<String>, &'static str)> + Send + 'a>> {
        resolve_job_display_meta_with_store(&self.store, binding, cache)
    }

    fn job_receipt_with_cache<'a>(
        &'a self,
        binding: &'a Binding,
        snapshot: &'a JobRecord,
        transfer: Option<&'a weft_ingest::jobs::JobTransfer>,
        cache: &'a mut JobDisplayCache,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<Job>> + Send + 'a>> {
        Box::pin(async move {
            let mut value = job_wire(binding, snapshot, transfer)?;
            if let Some(failure) = value.failure.as_option_mut()
                && let Some(label) = self
                    .store
                    .job_diagnostic(&binding.request.key.command_id)
                    .await?
            {
                failure.diagnostic_label = Some(label);
                value.error_id = store::records::job_error_id(
                    &self.store.connection,
                    &binding.request.key.command_id,
                )
                .await?;
            }
            let (active_execution, completed_error_id, retry_in_flight) = {
                let admission = self.admission.lock().expect("management admission");
                let retry_in_flight = admission
                    .retry_in_flight
                    .contains(&binding.request.key.command_id);
                let (active, err_id) =
                    match admission.executions.get(&binding.request.key.command_id) {
                        Some(execution) => match execution.done.completed() {
                            None => (
                                !execution.pause.is_cancelled() && !execution.cancel.is_cancelled(),
                                None,
                            ),
                            Some(Err(failure)) => (false, Some(failure.id)),
                            Some(Ok(_)) => (false, None),
                        },
                        None => (false, None),
                    };
                (active, err_id, retry_in_flight)
            };
            if retry_in_flight {
                value.can_retry = false;
            }
            if let Some(error_id) = completed_error_id {
                value.error_id = Some(error_id);
            }
            if value.state == "paused" && !value.paused_by_user {
                let queued_resume = active_execution
                    || (binding.request.incremental.is_some()
                        && self
                            .store
                            .is_active_subscription_run(
                                &binding.source_id,
                                &binding.request.key.command_id,
                            )
                            .await?);
                if queued_resume {
                    value.state = "pending".into();
                }
            }
            self.apply_job_capabilities(binding, &mut value).await?;
            let (title, origin) = self.resolve_job_display_meta(binding, cache).await;
            value.title = title;
            value.origin = Some(origin.into());
            Ok(value)
        })
    }
    pub async fn jobs(&self, page: JobPage) -> Result<Jobs> {
        self.jobs_in_workspace(page, None).await
    }

    pub async fn jobs_in_workspace(
        &self,
        page: JobPage,
        workspace_id: Option<&str>,
    ) -> Result<Jobs> {
        Box::pin(self.jobs_in_workspace_inner(page, workspace_id)).await
    }

    async fn jobs_in_workspace_inner(
        &self,
        page: JobPage,
        workspace_id: Option<&str>,
    ) -> Result<Jobs> {
        if !page.after.is_empty() {
            store::uuid(&page.after)?;
        }
        if !(1..=store::MAX_PAGE).contains(&page.limit) {
            return Err(Error::Invalid("invalid page size"));
        }
        if let Some(ws) = workspace_id {
            store::text(ws, 256)?;
        }
        let state_filter = match page.state.as_deref() {
            None | Some("") => None,
            Some("pending" | "queued") => Some("pending"),
            Some("running") => Some("running"),
            Some("paused") => Some("paused"),
            Some("completed") => Some("completed"),
            Some("cancelled") => Some("cancelled"),
            Some("failed") => Some("failed"),
            Some(_) => return Err(Error::Invalid("invalid job state filter")),
        };
        let provider_filter = match page.provider_id.as_deref() {
            None | Some("") => None,
            Some(provider) => {
                // Match the same bounded provider identity validator used for `Source.provider`
                // so valid provider IDs such as `archive:v2` are accepted.
                store::text(provider, 128)?;
                Some(provider)
            }
        };
        let (origin_sql_filter, exact_origin_filter) = match page.origin.as_deref() {
            None | Some("") => (None, None),
            Some(JOB_ORIGIN_SUBSCRIPTION) => (
                Some(store::jobs::JobOriginSqlFilter::Subscription),
                Some(JOB_ORIGIN_SUBSCRIPTION),
            ),
            Some("non_subscription") => {
                (Some(store::jobs::JobOriginSqlFilter::NonSubscription), None)
            }
            Some(JOB_ORIGIN_CAPTURE) => (
                Some(store::jobs::JobOriginSqlFilter::NonSubscription),
                Some(JOB_ORIGIN_CAPTURE),
            ),
            Some(JOB_ORIGIN_SOURCE) => (
                Some(store::jobs::JobOriginSqlFilter::NonSubscription),
                Some(JOB_ORIGIN_SOURCE),
            ),
            Some(_) => return Err(Error::Invalid("invalid job origin filter")),
        };
        let workspace_filter = match (
            workspace_id.filter(|ws| !ws.is_empty()),
            page.workspace_id.as_deref().filter(|ws| !ws.is_empty()),
        ) {
            (Some(bound), Some(req)) if bound != req => {
                return Err(Error::Invalid("workspace scope mismatch"));
            }
            (Some(bound), _) => Some(bound),
            (None, Some(req)) => Some(req),
            (None, None) => None,
        };
        if let Some(workspace) = workspace_filter {
            store::text(workspace, 256)?;
        }
        let mut display_cache = JobDisplayCache::default();
        if matches!(
            exact_origin_filter,
            Some(JOB_ORIGIN_CAPTURE | JOB_ORIGIN_SOURCE)
        ) {
            const MAX_ORIGIN_SCAN_PAGES: usize = 8;
            let limit = page.limit as usize;
            let batch_limit = page.limit.clamp(32, store::MAX_PAGE);
            let mut jobs = Vec::with_capacity(limit);
            let mut cursor = page.after.clone();
            let mut found_extra_match = false;
            let mut last_sql_has_more = false;
            for _ in 0..MAX_ORIGIN_SCAN_PAGES {
                let (ids, sql_has_more) = self
                    .store
                    .filtered_binding_ids(
                        &cursor,
                        batch_limit,
                        state_filter,
                        provider_filter,
                        workspace_filter,
                        origin_sql_filter,
                        page.newest_first,
                    )
                    .await?;
                last_sql_has_more = sql_has_more;
                if ids.is_empty() {
                    break;
                }
                for id in ids {
                    let binding = self.store.binding(&id).await?;
                    if let Some(expected_workspace) = workspace_filter
                        && binding.request.space.workspace_id != expected_workspace
                    {
                        cursor = id;
                        continue;
                    }
                    let (record, transfer) = match self
                        .ingest
                        .jobs()
                        .query_with_transfer(&binding.request.key)
                        .await
                    {
                        Ok(pair) => pair,
                        Err(weft_ingest::jobs::JobError::NotFound) => {
                            cursor = id;
                            continue;
                        }
                        Err(error) => return Err(error.into()),
                    };
                    let receipt = self
                        .job_receipt_with_cache(
                            &binding,
                            &record,
                            Some(&transfer),
                            &mut display_cache,
                        )
                        .await?;
                    if let Some(expected_state) = state_filter
                        && receipt.state != expected_state
                    {
                        cursor = id;
                        continue;
                    }
                    if let Some(expected_provider) = provider_filter
                        && receipt.provider_id != expected_provider
                    {
                        cursor = id;
                        continue;
                    }
                    if receipt.origin.as_deref() == exact_origin_filter {
                        if jobs.len() < limit {
                            jobs.push(receipt);
                            cursor = id;
                        } else {
                            found_extra_match = true;
                            break;
                        }
                    } else {
                        cursor = id;
                    }
                }
                if found_extra_match || !sql_has_more {
                    break;
                }
            }
            let next = if found_extra_match {
                jobs.last()
                    .map(|j| j.command_id.clone())
                    .unwrap_or_default()
            } else if last_sql_has_more {
                cursor
            } else {
                String::new()
            };
            return Ok(Jobs {
                jobs,
                next,
                ..Default::default()
            });
        }

        let (ids, next) = if state_filter.is_some()
            || provider_filter.is_some()
            || workspace_filter.is_some()
            || origin_sql_filter.is_some()
        {
            let (ids, has_more) = self
                .store
                .filtered_binding_ids(
                    &page.after,
                    page.limit,
                    state_filter,
                    provider_filter,
                    workspace_filter,
                    origin_sql_filter,
                    page.newest_first,
                )
                .await?;
            let next = if has_more {
                ids.last().cloned().unwrap_or_default()
            } else {
                String::new()
            };
            (ids, next)
        } else {
            let (ids, has_more) = self
                .store
                .binding_ids_ordered(&page.after, page.limit, page.newest_first)
                .await?;
            let next = if has_more {
                ids.last().cloned().unwrap_or_default()
            } else {
                String::new()
            };
            (ids, next)
        };
        let mut jobs = Vec::with_capacity(ids.len());
        for id in ids {
            let binding = self.store.binding(&id).await?;
            if let Some(expected_workspace) = workspace_filter
                && binding.request.space.workspace_id != expected_workspace
            {
                continue;
            }
            let (record, transfer) = match self
                .ingest
                .jobs()
                .query_with_transfer(&binding.request.key)
                .await
            {
                Ok(pair) => pair,
                // Persisted intent may precede weft-ingest submission. Advance the
                // intent cursor without inventing a job or a successful result.
                Err(weft_ingest::jobs::JobError::NotFound) => continue,
                Err(error) => return Err(error.into()),
            };
            let receipt = self
                .job_receipt_with_cache(&binding, &record, Some(&transfer), &mut display_cache)
                .await?;
            if let Some(expected_state) = state_filter
                && receipt.state != expected_state
            {
                continue;
            }
            if let Some(expected_provider) = provider_filter
                && receipt.provider_id != expected_provider
            {
                continue;
            }
            if let Some(expected_origin) = exact_origin_filter
                && receipt.origin.as_deref() != Some(expected_origin)
            {
                continue;
            }
            if origin_sql_filter == Some(store::jobs::JobOriginSqlFilter::NonSubscription)
                && receipt.origin.as_deref() == Some(JOB_ORIGIN_SUBSCRIPTION)
            {
                continue;
            }
            jobs.push(receipt);
        }
        Ok(Jobs {
            jobs,
            next,
            ..Default::default()
        })
    }
    /// Bounded, server-filtered per-target inspection for one validated Management job.
    pub async fn job_targets(
        &self,
        request: ListJobTargetsRequest,
    ) -> Result<ListJobTargetsResponse> {
        let binding = self
            .binding_in_workspace(&request.command_id, request.workspace_id.as_deref())
            .await?;
        validate_target_cursor(&request.after_target_key)?;
        let limit = match request.limit {
            0 => 50,
            1..=store::MAX_PAGE => request.limit,
            _ => return Err(Error::Invalid("page limit exceeds 128")),
        };
        let filter = request
            .filter
            .as_known()
            .ok_or(Error::Invalid("invalid job target filter"))?;
        let (mut targets, next_target_key) = self
            .store
            .job_targets(
                &binding.request.key,
                &request.after_target_key,
                limit,
                filter,
                self.store.has_catalog(),
            )
            .await?;
        let live_meter = {
            let admission = self.admission.lock().expect("management admission");
            admission
                .executions
                .get(&request.command_id)
                .map(Execution::meter_snapshot)
                .or_else(|| {
                    admission
                        .delegated
                        .get(&request.command_id)
                        .filter(|d| d.done.completed().is_none())
                        .map(progress::DelegatedExecution::meter_snapshot)
                })
        };
        let durable_attempt = self
            .ingest
            .jobs()
            .query(&binding.request.key)
            .await
            .ok()
            .and_then(|record| match record {
                JobRecord::Full(snapshot) => {
                    Some(u32::try_from(snapshot.attempt).unwrap_or(u32::MAX))
                }
                JobRecord::CompactingUnsuccessful(receipt)
                | JobRecord::CompactedUnsuccessful(receipt) => {
                    Some(u32::try_from(receipt.attempt).unwrap_or(u32::MAX))
                }
                JobRecord::Compacting(_) | JobRecord::Compacted(_) => None,
            })
            .unwrap_or(1);
        for target in &mut targets {
            if let Some(meter) = live_meter
                .as_ref()
                .and_then(|snap| snap.targets.get(&target.target_key))
            {
                progress::apply_target_meter_to_job_target(target, meter);
            } else {
                target.attempt = durable_attempt;
                target.generation = live_meter.as_ref().map_or(1, |snap| snap.generation);
                target.completed = target.high_water_bytes;
                target.unit = TaskUnit::Bytes.into();
                target.total_kind = TaskTotalKind::Unknown.into();
                if target.failure.is_set() {
                    target.phase = TaskPhase::Failed.into();
                    target.waiting_reason = ProgressWaitingReason::None.into();
                } else if target.projected || (target.sealed && !self.store.has_catalog()) {
                    target.phase = TaskPhase::Done.into();
                    target.waiting_reason = ProgressWaitingReason::None.into();
                } else if target.sealed {
                    target.phase = TaskPhase::Publish.into();
                    target.waiting_reason = ProgressWaitingReason::None.into();
                } else {
                    target.phase = TaskPhase::Queued.into();
                    target.waiting_reason = ProgressWaitingReason::Queued.into();
                }
            }
        }
        Ok(ListJobTargetsResponse {
            targets,
            next_target_key,
            ..Default::default()
        })
    }
    /// The mapping is the weft-ingest transaction's durable result, not a second catalog
    /// populated after a successful-looking provider response.
    pub async fn mappings(&self, page: MappingPage) -> Result<Mappings> {
        let binding = self
            .binding_in_workspace(&page.command_id, page.workspace_id.as_deref())
            .await?;
        validate_target_cursor(&page.after)?;
        let targets = self
            .ingest
            .jobs()
            .targets(&binding.request.key, &page.after, page.limit)
            .await?;
        let next = if targets.len() == page.limit as usize {
            targets.last().map(|r| r.key.clone()).unwrap_or_default()
        } else {
            String::new()
        };
        let mappings = targets
            .into_iter()
            .filter_map(|target| {
                let item_id = target.item_id?;
                Some(Mapping {
                    provider: binding.request.plugin_id.clone(),
                    source_id: binding.source_id.clone(),
                    remote_id: target.source.id,
                    version: target.source.version,
                    directory: target.source.directory,
                    item_id,
                    entry_id: target.edge_id,
                    parent_item_id: target.parent_item_id,
                    target_key: target.key,
                    ..Default::default()
                })
            })
            .collect();
        Ok(Mappings {
            mappings,
            next,
            ..Default::default()
        })
    }
    pub async fn resolve_local_source(&self, request: ResolveLocal) -> Result<Receipt> {
        let _work = self.admit_work()?;
        store::uuid(&request.command_id)?;
        store::uuid(&request.source_id)?;
        let root = std::path::Path::new(&request.root);
        if !root.is_absolute() || request.root.len() > 4096 {
            return Err(Error::Invalid("absolute local root required"));
        }
        let plugin = self.plugin("weft.local-import").await?;
        operations::bind_operation_provider(&plugin.manifest().plugin_id);
        let attempt = weft_plugin_host::Attempt::new(request.command_id.clone(), 1)?;
        let context = serde_json::to_vec(&serde_json::json!({"root": request.root}))
            .map_err(|_| Error::Invalid("local root"))?;
        let target = plugin
            .describe(
                &attempt,
                weft_plugin_sdk::DiscoverRequest {
                    context,
                    ..Default::default()
                },
                Duration::from_secs(30),
            )
            .await?;
        self.store
            .mutate(Mutation {
                command_id: request.command_id,
                record: Some(Record {
                    value: Some(record::Value::Source(
                        Source {
                            id: request.source_id,
                            workspace_id: request.workspace_id,
                            provider: "weft.local-import".into(),
                            execution_node_id: self.store.node_id.clone(),
                            remote_id: target.id,
                            label: target.display_name,
                            entry_name: request.entry_name,
                            parent_item_id: request.parent_item_id,
                            enabled: true,
                            ..Default::default()
                        }
                        .into(),
                    )),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            })
            .await
    }
    pub async fn wait(&self, command_id: &str) -> std::result::Result<Job, Failure> {
        self.wait_in_workspace(command_id, None).await
    }

    pub async fn wait_in_workspace(
        &self,
        command_id: &str,
        workspace_id: Option<&str>,
    ) -> std::result::Result<Job, Failure> {
        if workspace_id.is_some_and(|w| !w.is_empty()) {
            self.binding_in_workspace(command_id, workspace_id)
                .await
                .map_err(|e| Failure::record(e, "wait_job"))?;
        }
        let mut admitted = self.admitted.subscribe();
        loop {
            let execution = self
                .admission
                .lock()
                .expect("management admission")
                .executions
                .get(command_id)
                .cloned();
            if let Some(execution) = execution {
                return execution.wait().await;
            }
            let job = self
                .job_in_workspace(command_id, workspace_id)
                .await
                .map_err(|e| Failure::record(e, "get_job"))?;
            // Recovery selectors do not schedule another attempt after a failure.
            if matches!(
                job.state.as_str(),
                "completed" | "cancelled" | "failed" | "paused"
            ) {
                return Ok(job);
            }
            let binding = self
                .binding_in_workspace(command_id, workspace_id)
                .await
                .map_err(|e| Failure::record(e, "get_job"))?;
            if binding.recovery_start.is_none()
                || !self
                    .plugins
                    .lock()
                    .await
                    .version(&binding.request.plugin_id, &binding.request.artifact)
                    .is_some()
            {
                return Err(Failure::record(
                    Error::Invalid("job has no local execution; explicitly start it"),
                    "get_job",
                ));
            }
            tokio::select! {
                _ = self.stop.cancelled() => return Err(Failure::record(Error::Closed, "get_job")),
                _ = admitted.changed() => {}
            }
        }
    }
    pub async fn cancel(&self, command_id: &str) -> std::result::Result<Job, Failure> {
        self.cancel_in_workspace(command_id, None).await
    }

    pub async fn cancel_in_workspace(
        &self,
        command_id: &str,
        workspace_id: Option<&str>,
    ) -> std::result::Result<Job, Failure> {
        if workspace_id.is_some_and(|w| !w.is_empty()) {
            self.binding_in_workspace(command_id, workspace_id)
                .await
                .map_err(|e| Failure::record(e, "cancel_job"))?;
        }
        let execution = self
            .cancel_execution(command_id)
            .map_err(|e| Failure::record(e, "cancel_job"))?;
        execution.wait().await
    }
    pub async fn close(&self) -> std::result::Result<(), Failure> {
        self.close_inner(false).await
    }

    /// Drain the same owned work as close, excluding only proven, settled
    /// provider failures. Strict execution and close observers keep their IDs.
    pub async fn close_for_shutdown(&self) -> std::result::Result<(), Failure> {
        self.close_inner(true).await
    }

    fn retain_fault(&self, error: Error, operation: &'static str) {
        retain_shutdown_failure(&self.failures, error, operation);
    }

    async fn join_owned<T: Clone + Send + Sync + 'static>(&self, done: Completion<T>) {
        // Normal errors were classified before completion. Only the observer's
        // lost-completion fallback can bypass that path.
        let outcome = done.wait_outcome().await;
        if outcome.business.is_err() || outcome.cleanup.is_err() {
            let failure = match done.wait().await {
                Err(failure) if matches!(failure.cause, Error::WorkerLost) => failure,
                _ => Failure::record(Error::WorkerLost, "management_completion"),
            };
            self.failures
                .lock()
                .expect("management failure")
                .retain(failure, None);
        }
    }

    async fn close_inner(&self, shutdown: bool) -> std::result::Result<(), Failure> {
        let delegated_monitors = {
            let mut admission = self.admission.lock().expect("management admission");
            admission.closed = true;
            for execution in admission.executions.values() {
                if execution.done.completed().is_none() {
                    execution.progress.draining();
                }
            }
            let drained_delegated = std::mem::take(&mut admission.delegated);
            let monitors = drained_delegated
                .values()
                .filter_map(progress::DelegatedExecution::stop_for_shutdown)
                .collect::<Vec<_>>();
            self.stop.cancel();
            monitors
        };
        let draining_gen = self.owner_gate.transition_to_demoted();
        self.store.begin_shutdown_catalog_inits();
        self.cancel_enrichment_runs();
        for monitor in delegated_monitors {
            let _ = monitor.await;
        }
        // Accepted integration workers first drain their original Action/weft-ingest
        // work and routes. Product ownership closes shared services afterwards.
        let _ = self.stop_active_loops(None).await;
        self.projection_repair_queue
            .lock()
            .expect("projection repair queue")
            .clear();
        if let Some(generation) = draining_gen {
            generation.drain().await;
        }
        self.discovery_queries.close();
        self.discovery_queries.wait().await;
        let executions = {
            let admission = self.admission.lock().expect("management admission");
            admission.executions.values().cloned().collect::<Vec<_>>()
        };
        self.close_external().await;
        self.close_retentions().await;
        self.close_enrichment().await;
        let _registration = self.registration_lock.lock().await;
        if let Err(error) = self.registry.drain_respawns().await {
            self.retain_fault(error, "drain_respawns");
        }
        let groups: Vec<_> = self
            .plugins
            .lock()
            .await
            .executors
            .values()
            .cloned()
            .collect();
        for group in groups {
            if let Err(error) = group.drain_respawns().await {
                self.retain_fault(error, "drain_respawns");
            }
        }
        self.ingest.begin_close();
        let result = if shutdown {
            self.ingest.close_for_shutdown().await
        } else {
            self.ingest.close().await
        };
        for execution in executions {
            self.join_owned(execution.done).await;
        }
        self.store.shutdown_catalog_inits().await;
        let mut failures = self.failures.lock().expect("management failure");
        let slot = if shutdown {
            &mut failures.shutdown
        } else {
            &mut failures.first
        };
        if let Err(error) = result {
            slot.get_or_insert_with(|| Failure::record(error.into(), "close"));
        }
        if let Some(failure) = slot {
            return Err(failure.clone());
        }
        if shutdown && let Some(failure) = failures.pending_subscriptions.values().next() {
            return Err(failure.clone());
        }
        Ok(())
    }
}
impl Drop for Management {
    fn drop(&mut self) {
        self.stop.cancel();
        self.ingest.begin_close();
    }
}
fn validate_declaration(
    declaration: Option<Declaration>,
    provider: &str,
    artifact: &str,
) -> Result<(
    Option<ValidatedDeclaration>,
    Option<Arc<capture::CaptureAccountPolicy>>,
)> {
    match declaration {
        None => Ok((None, None)),
        Some(declaration) => {
            let validated = declaration.validate()?;
            if validated.provider() != provider {
                return Err(Error::Conflict);
            }
            validated.rule_ref(artifact)?;
            let policy = Arc::new(capture::CaptureAccountPolicy::from_declaration(
                &declaration,
            ));
            Ok((Some(validated), Some(policy)))
        }
    }
}
pub(crate) fn valid_target_key(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
}

fn validate_target_cursor(after: &str) -> Result<()> {
    if !after.is_empty() && !valid_target_key(after) {
        return Err(Error::Invalid("invalid target cursor"));
    }
    Ok(())
}

pub fn provider_views_from_plugins(plugins: &Plugins) -> Result<Vec<ProviderViewSpec>> {
    let mut specs = Vec::new();
    for plugin in &plugins.plugins {
        let metadata = ProviderManifestMetadata::parse(&plugin.metadata)
            .map_err(|_| Error::Invalid("invalid plugin manifest metadata"))?;
        if let Some(view) = metadata.view {
            specs.push(view);
        }
    }
    Ok(specs)
}
enum PreparedRetry {
    Capture {
        captured: capture::Input,
        persisted_spec: Box<store::CaptureReplaySpec>,
        route: RouteChoice,
    },
    Selectors {
        start: Start,
    },
}

fn prepare_retry_input(
    binding: &Binding,
    route_override: Option<&RouteChoice>,
) -> Result<PreparedRetry> {
    if let Some(spec) = &binding.capture_replay {
        let (captured, resolved_route) = capture::Input::from_replay_spec(spec, route_override)?;
        let persisted_spec = Box::new(spec.with_route(resolved_route.clone()));
        Ok(PreparedRetry::Capture {
            captured,
            persisted_spec,
            route: resolved_route.to_route_choice(),
        })
    } else if let Some(saved_start) = &binding.recovery_start {
        let mut start = saved_start.clone();
        start.return_on_admission = false;
        if let Some(choice) = route_override
            && let Some(selection) = choice.selection.as_ref()
        {
            match selection {
                route_choice::Selection::Local(true)
                    if binding.request.plugin_id == "weft.local-import" => {}
                route_choice::Selection::Direct(true) => {}
                route_choice::Selection::Node(id) | route_choice::Selection::Pool(id) => {
                    weft_route::validate_route_id(id)
                        .map_err(|_| Error::Invalid("invalid retry route choice"))?;
                }
                _ => return Err(Error::Invalid("invalid retry route choice")),
            }
            start.route = Some(choice.clone()).into();
        }
        Ok(PreparedRetry::Selectors { start })
    } else {
        Err(Error::Invalid("job does not have durable retry input"))
    }
}

async fn count_pending_projections(
    jobs: &weft_ingest::jobs::JobStore,
    key: &weft_ingest::jobs::JobKey,
) -> Result<u64> {
    let mut after = String::new();
    let mut total = 0u64;
    loop {
        let page = jobs
            .pending_projections(key, &after, store::MAX_PAGE)
            .await?;
        let count = page.len();
        total += count as u64;
        let Some(last) = page.last() else {
            break;
        };
        after.clone_from(&last.key);
        if count < store::MAX_PAGE as usize {
            break;
        }
    }
    Ok(total)
}

const JOB_ORIGIN_CAPTURE: &str = "capture";
const JOB_ORIGIN_SUBSCRIPTION: &str = "subscription";
const JOB_ORIGIN_SOURCE: &str = "source";
const MAX_JOB_TITLE_CHARS: usize = 160;

#[derive(Default)]
struct JobDisplayCache {
    sources: std::collections::HashMap<String, Option<Source>>,
    subscription_titles: std::collections::HashMap<(String, String), Option<String>>,
}

#[allow(clippy::type_complexity)]
fn resolve_job_display_meta_with_store<'a>(
    store: &'a ManagementStore,
    binding: &'a Binding,
    cache: &'a mut JobDisplayCache,
) -> std::pin::Pin<Box<dyn Future<Output = (Option<String>, &'static str)> + Send + 'a>> {
    Box::pin(async move {
        if binding.request.incremental.is_some() {
            let key = (
                binding.request.space.workspace_id.clone(),
                binding.source_id.clone(),
            );
            let title = if let Some(cached) = cache.subscription_titles.get(&key) {
                cached.clone()
            } else {
                let resolved = match store.library(&binding.request.space.workspace_id) {
                    Ok(library) => match library.catalog().get(binding.source_id.clone()).await {
                        Ok(item) => sanitize_job_title(&item.summary.title),
                        Err(_) => None,
                    },
                    Err(_) => None,
                };
                cache.subscription_titles.insert(key, resolved.clone());
                resolved
            };
            return (title, JOB_ORIGIN_SUBSCRIPTION);
        }

        let source = if let Some(cached) = cache.sources.get(&binding.source_id) {
            cached.clone()
        } else {
            let resolved = match store
                .get(Key {
                    kind: "source".into(),
                    id: binding.source_id.clone(),
                    ..Default::default()
                })
                .await
            {
                Ok(record) => match record.value {
                    Some(record::Value::Source(source)) => Some(*source),
                    _ => None,
                },
                Err(_) => None,
            };
            cache
                .sources
                .insert(binding.source_id.clone(), resolved.clone());
            resolved
        };

        let is_capture = binding.browser_capture
            || binding.capture_replay.is_some()
            || binding.capture_writeback.is_some();
        if is_capture {
            let title = binding
                .capture_replay
                .as_ref()
                .and_then(capture_replay_title)
                .or_else(|| {
                    source
                        .as_ref()
                        .and_then(|s| sanitize_job_title(&s.entry_name))
                })
                .or_else(|| source.as_ref().and_then(|s| sanitize_job_title(&s.label)));
            (title, JOB_ORIGIN_CAPTURE)
        } else {
            let title = source
                .as_ref()
                .and_then(|s| sanitize_job_title(&s.label))
                .or_else(|| {
                    source
                        .as_ref()
                        .and_then(|s| sanitize_job_title(&s.entry_name))
                });
            (title, JOB_ORIGIN_SOURCE)
        }
    })
}

pub(super) fn populate_job_display_meta<'a>(
    store: &'a ManagementStore,
    binding: &'a Binding,
    job: &'a mut Job,
) -> std::pin::Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
    Box::pin(async move {
        let mut cache = JobDisplayCache::default();
        let (title, origin) = resolve_job_display_meta_with_store(store, binding, &mut cache).await;
        job.title = title;
        job.origin = Some(origin.into());
    })
}

fn looks_like_sensitive_url_title(text: &str) -> bool {
    let lower = text.to_ascii_lowercase();
    if lower.contains("://")
        || lower.contains("%3a%2f%2f")
        || lower.starts_with("http:")
        || lower.starts_with("https:")
        || lower.starts_with("ftp:")
        || lower.starts_with("file:")
        || lower.starts_with("data:")
        || lower.starts_with("blob:")
    {
        return true;
    }
    if (lower.contains('?') || lower.contains('&')) && lower.contains('=') {
        return true;
    }
    if (lower.contains("%3f") || lower.contains("%26")) && lower.contains("%3d") {
        return true;
    }
    for marker in [
        "authorization:",
        "bearer ",
        "basic ",
        "cookie:",
        "set-cookie:",
        "x-api-key:",
        "x-trove-management:",
        "sig=",
        "token=",
        "auth=",
        "cookie=",
        "password=",
        "secret=",
        "apikey=",
        "api_key=",
        "access_key=",
    ] {
        if lower.contains(marker) {
            return true;
        }
    }
    false
}

fn sanitize_job_title(raw: &str) -> Option<String> {
    let mut normalized = String::new();
    let mut prev_space = true;
    for ch in raw.chars() {
        if ch.is_control() || ch.is_whitespace() {
            if !prev_space {
                normalized.push(' ');
                prev_space = true;
            }
        } else {
            normalized.push(ch);
            prev_space = false;
        }
    }
    let trimmed = normalized.trim_end();
    if trimmed.is_empty()
        || looks_like_sensitive_url_title(trimmed)
        || trove_core::library::catalog::facts::validate_replay_public_text(trimmed, "job title")
            .is_err()
    {
        return None;
    }
    let count = trimmed.chars().count();
    if count <= MAX_JOB_TITLE_CHARS {
        Some(trimmed.to_owned())
    } else {
        let mut out: String = trimmed
            .chars()
            .take(MAX_JOB_TITLE_CHARS.saturating_sub(1))
            .collect();
        while out.ends_with(' ') {
            out.pop();
        }
        out.push('…');
        Some(out)
    }
}

fn capture_replay_title(spec: &store::jobs::CaptureReplaySpec) -> Option<String> {
    spec.observed_snapshot
        .as_ref()
        .and_then(|s| s.title.as_deref())
        .and_then(sanitize_job_title)
        .or_else(|| {
            spec.page_metadata
                .as_ref()
                .and_then(|m| m.title.as_deref())
                .and_then(sanitize_job_title)
        })
        .or_else(|| sanitize_job_title(&spec.page.title))
        .or_else(|| {
            spec.media
                .first()
                .and_then(|m| sanitize_job_title(&m.display_name))
        })
}

fn job_wire(
    binding: &Binding,
    record: &JobRecord,
    transfer: Option<&weft_ingest::jobs::JobTransfer>,
) -> Result<Job> {
    if record.key() != &binding.request.key
        || record.request_digest() != binding.request.digest()?
    {
        return Err(Error::Conflict);
    }
    let mut value = Job {
        command_id: record.key().command_id.clone(),
        source_id: binding.source_id.clone(),
        provider_id: binding.request.plugin_id.clone(),
        workspace_id: binding.request.space.workspace_id.clone(),
        state: match record.state() {
            JobState::Pending => "pending",
            JobState::Running => "running",
            JobState::Paused => "paused",
            JobState::Completed => "completed",
            JobState::Cancelled => "cancelled",
            JobState::Failed => "failed",
        }
        .into(),
        can_retry: binding.request.incremental.is_none()
            && binding.placement.is_none()
            && binding.replaced_by_command_id.is_none()
            && matches!(record, JobRecord::Full(snapshot) if snapshot.state == JobState::Failed)
            && (binding.capture_replay.is_some() || binding.recovery_start.is_some()),
        replaced_by_command_id: binding.replaced_by_command_id.clone(),
        replaces_command_id: binding.replaces_command_id.clone(),
        ..Default::default()
    };
    if let Some(transfer) = transfer {
        value.bytes_done_total = transfer.bytes_done_total;
        value.bytes_retried = transfer.bytes_retried;
        value.known_bytes = transfer.known_bytes;
        value.files_known = transfer.files_known;
        value.files_without_size = transfer.files_without_size;
        value.directories_pending = transfer.directories_pending;
    }
    match record {
        JobRecord::Full(snapshot) => {
            value.paused_by_user = snapshot.paused_by_user;
            value.attempt = Some(snapshot.attempt);
            value.revision = Some(snapshot.revision);
            value.targets = snapshot.targets;
            value.published_files = snapshot.published_files;
            value.published_bytes = snapshot.published_bytes;
            value.confirmed_skips = snapshot.confirmed_skips;
            value.skip_counts = crate::skips::wire(&snapshot.skip_counts);
            value.failure_kind = snapshot.failure.as_ref().map(|f| format!("{:?}", f.kind));
            value.failure = snapshot
                .failure
                .clone()
                .map(operations::results::public_failure)
                .into();
        }
        JobRecord::Compacting(receipt) | JobRecord::Compacted(receipt) => {
            value.targets = receipt.targets;
            value.published_files = receipt.published_files;
            value.published_bytes = receipt.published_bytes;
            value.confirmed_skips = receipt.confirmed_skips;
            value.skip_counts = crate::skips::wire(&receipt.skip_counts);
            let receipt = PublicationCompleted::from(receipt.clone());
            value.compacted_result = Some(match record {
                JobRecord::Compacting(_) => job::CompactedResult::Compacting(receipt.into()),
                _ => job::CompactedResult::Compacted(receipt.into()),
            });
        }
        JobRecord::CompactingUnsuccessful(receipt) | JobRecord::CompactedUnsuccessful(receipt) => {
            value.can_retry = false;
            value.attempt = Some(receipt.attempt);
            value.revision = Some(receipt.revision);
            value.targets = receipt.targets;
            value.published_files = receipt.published_files;
            value.published_bytes = receipt.published_bytes;
            value.confirmed_skips = receipt.confirmed_skips;
            value.skip_counts = crate::skips::wire(&receipt.skip_counts);
            value.failure_kind = receipt.failure.as_ref().map(|f| format!("{:?}", f.kind));
            value.failure = receipt
                .failure
                .clone()
                .map(operations::results::public_failure)
                .into();
            value.compacted_result = None;
        }
    }
    Ok(value)
}

pub(crate) async fn job_binding_is_restartable(
    store: &ManagementStore,
    placement_recovery: Option<&crate::placement::PlacementRecovery>,
    binding: &Binding,
) -> Result<bool> {
    if binding.request.incremental.is_some() {
        let Some((subscription_item_id, requires_enabled)) =
            store.subscription_run_resume_eligible(binding).await?
        else {
            return Ok(false);
        };
        let library = match store.library(&binding.request.space.workspace_id) {
            Ok(library) => library,
            Err(Error::NotFound) => return Ok(false),
            Err(err) => return Err(err),
        };
        let item = match library.catalog().subscription(subscription_item_id).await {
            Ok(item) => item,
            Err(err) if err.code == connectrpc::ErrorCode::NotFound => return Ok(false),
            Err(err) => return Err(subscriptions::catalog_error(err)),
        };
        if requires_enabled && !item.subscription.config.enabled {
            return Ok(false);
        }
        return Ok(true);
    }
    if binding.capture_writeback.is_some() || binding.recovery_start.is_none() {
        return Ok(false);
    }
    if let Some(placement) = &binding.placement {
        return Ok(placement_recovery.is_some_and(|prepare| prepare(placement).is_some()));
    }
    Ok(true)
}

pub(crate) async fn apply_authoritative_job_capabilities(
    store: &ManagementStore,
    placement_recovery: Option<&crate::placement::PlacementRecovery>,
    binding: &Binding,
    job: &mut Job,
) -> Result<()> {
    let active = matches!(job.state.as_str(), "pending" | "running");
    let paused = job.state == "paused";
    if (!active || job.paused_by_user) && !paused {
        job.can_pause = false;
        job.can_resume = false;
        return Ok(());
    }
    let restartable = job_binding_is_restartable(store, placement_recovery, binding).await?;
    job.can_pause = restartable && active && !job.paused_by_user;
    job.can_resume = restartable && paused;
    Ok(())
}

#[cfg(test)]
mod resume_drain_tests {
    use super::*;
    use tokio::net::UnixListener;
    use weft_plugin_host::{Endpoint, Registration};
    use weft_plugin_sdk::{
        Call, DiscoverRequest, DiscoveryFrame, DiscoveryStream, Manifest, Plugin, PluginStream,
        ReadFrame, ReadRequest, Server as PluginServer, Target,
    };

    struct MinimalFilePlugin;

    impl Plugin for MinimalFilePlugin {
        fn manifest(&self) -> Manifest {
            Manifest {
                plugin_id: "weft.local-import".into(),
                artifact: "v1".into(),
                protocol_version: weft_plugin_sdk::PROTOCOL_VERSION,
                capabilities: vec!["discover".into(), "read".into()],
                ..Default::default()
            }
        }

        async fn discover_stream(
            &self,
            call: Call,
            request: DiscoverRequest,
        ) -> std::result::Result<DiscoveryStream, weft_plugin_sdk::ConnectError> {
            let body = b"resumed-payload";
            let frame = DiscoveryFrame {
                invocation: Some(call.invocation).into(),
                entry: Some(Target {
                    id: request.target,
                    display_name: "file.bin".into(),
                    version: "v1".into(),
                    size: Some(body.len() as u64),
                    directory: false,
                    ..Default::default()
                })
                .into(),
                sequence: 1,
                r#final: true,
                ..Default::default()
            };
            Ok(Box::pin(futures::stream::iter([Ok(frame)])))
        }

        async fn read(
            &self,
            call: Call,
            request: ReadRequest,
        ) -> std::result::Result<PluginStream, weft_plugin_sdk::ConnectError> {
            let body = b"resumed-payload";
            let size = body.len() as u64;
            let mut frames = Vec::new();
            if request.offset < size {
                frames.push(Ok(ReadFrame {
                    invocation: Some(call.invocation.clone()).into(),
                    sequence: 1,
                    offset: request.offset,
                    data: body[request.offset as usize..].to_vec(),
                    ..Default::default()
                }));
            }
            frames.push(Ok(ReadFrame {
                invocation: Some(call.invocation).into(),
                sequence: 2,
                offset: size,
                complete: true,
                ..Default::default()
            }));
            Ok(Box::pin(futures::stream::iter(frames)))
        }
    }

    /// Deterministic concurrency regression test:
    /// When `PauseJob` has committed `paused_by_user = true` and the outgoing execution is STILL
    /// draining in `admission.executions`, `Management::resume` MUST wait for that draining
    /// execution to exit (never swallowing `Error::Conflict` while the job exits paused), then
    /// launch a fresh replacement execution and drive the job to `completed` on the same
    /// original `command_id`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 3)]
    async fn resume_waits_for_draining_pause_execution_and_launches_replacement() {
        let root = tempfile::tempdir().unwrap();
        let db_url = format!("sqlite:{}", root.path().join("drain.db").display());
        let owner = weft_core::service::Owner::open(&db_url).await.unwrap();
        let platform = Arc::new(weft_storage::Store::open(&db_url).await.unwrap());
        let mut store = ManagementStore::open(&platform).await.unwrap();
        store.attach_owner(&owner);
        let logs = root.path().join("logs");
        let cas = root.path().join("cas");
        store.attach_host_operations(logs.clone(), cas.clone());
        let host = Arc::new(weft_plugin_host::Host::new());
        let files = Arc::new(weft_core::managed_files::ManagedFiles::new(
            weft_core::files::FileStore::open(&cas).unwrap(),
        ));
        let ingest = Arc::new(
            weft_ingest::IngestRuntime::open(
                platform.clone(),
                files,
                root.path().join("staging"),
                weft_ingest::Config {
                    provider_capacity: host.capacity(),
                    lease_ms: 60_000,
                    call_timeout: Duration::from_secs(60),
                    max_staging_bytes: 2 * 1024 * 1024,
                },
            )
            .await
            .unwrap(),
        );
        let logging = Arc::new(weft_host_logging::Logging::open(&logs, "info").unwrap());
        let management = Management::new(
            store.clone(),
            platform.clone(),
            ingest.clone(),
            host.clone(),
            None,
            logging,
        );

        let socket = root.path().join("plugin.sock");
        let listener = UnixListener::bind(&socket).unwrap();
        let server_stop = CancellationToken::new();
        let server_stop_bg = server_stop.clone();
        let server = PluginServer::new(MinimalFilePlugin).unwrap();
        let server_task = tokio::spawn(async move { server.serve(listener, server_stop_bg).await });
        let handle = host
            .register(Registration {
                plugin_id: "weft.local-import".into(),
                artifact: "v1".into(),
                endpoint: Endpoint::DevelopmentSocket(socket),
                startup_timeout: Duration::from_secs(10),
                shutdown_timeout: Duration::from_secs(5),
            })
            .await
            .unwrap();
        management.attach_plugin(handle, None).await.unwrap();

        let source_id = uuid::Uuid::now_v7().to_string();
        let node_id = platform.identity().await.unwrap();
        management
            .store
            .mutate(Mutation {
                command_id: uuid::Uuid::now_v7().to_string(),
                expected_revision: 0,
                record: Some(Record {
                    value: Some(record::Value::Source(
                        Source {
                            id: source_id.clone(),
                            workspace_id: "ws-drain".into(),
                            provider: "weft.local-import".into(),
                            remote_id: "target-1".into(),
                            label: "Target 1".into(),
                            entry_name: "file.bin".into(),
                            execution_node_id: node_id,
                            enabled: true,
                            ..Default::default()
                        }
                        .into(),
                    )),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            })
            .await
            .unwrap();

        let cmd_id = uuid::Uuid::now_v7().to_string();
        management
            .submit(Submit {
                command_id: cmd_id.clone(),
                source_id,
                artifact: "v1".into(),
                max_file_bytes: 1024 * 1024,
                start: Some(false),
                ..Default::default()
            })
            .await
            .unwrap();

        let start = Start {
            command_id: cmd_id.clone(),
            anonymous: true,
            route: Some(RouteChoice {
                selection: Some(route_choice::Selection::Local(true)),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        };
        store
            .remember_start(&start, false, false, None, None)
            .await
            .unwrap();
        let binding = store.binding(&cmd_id).await.unwrap();
        let _ = ingest.pause_by_user(&binding.request.key).await.unwrap();

        // Install a draining-pause Execution in `admission.executions` whose `pause` token is
        // cancelled and whose `done` future is still draining (simulating the exact window where
        // PauseJob committed `paused_by_user = true` while the outgoing execution is draining).
        let (finish_drain, drain_done) =
            Owned::channel(weft_core::CancellationToken::new(), completion_lost);
        let drain_pause = CancellationToken::new();
        drain_pause.cancel();
        let drain_progress =
            progress::ProgressState::new(&binding.request.key, &binding.request.target_node);
        drain_progress.draining();
        management
            .admission
            .lock()
            .expect("management admission")
            .executions
            .insert(
                cmd_id.clone(),
                Execution {
                    recovered_placement: None,
                    done: drain_done,
                    cancel: CancellationToken::new(),
                    pause: drain_pause,
                    progress: drain_progress,
                    handed_off: Arc::new(std::sync::atomic::AtomicBool::new(false)),
                },
            );

        // Spawn `resume` while the old execution is actively draining its pause.
        let resume_mgmt = management.clone();
        let resume_cmd = cmd_id.clone();
        let mut resume_task = tokio::spawn(async move { resume_mgmt.resume(&resume_cmd).await });

        // `resume` MUST NOT falsely ack while the old draining execution is still running!
        assert!(
            tokio::time::timeout(Duration::from_millis(120), &mut resume_task)
                .await
                .is_err(),
            "resume must block until the draining pause execution finishes"
        );

        // Complete the draining execution as `paused`.
        finish_drain.finish(Ok(Job {
            command_id: cmd_id.clone(),
            state: "paused".into(),
            paused_by_user: true,
            ..Default::default()
        }));

        // `resume` must now hand off cleanly, launch a real replacement execution, and NOT
        // leave the job paused.
        let resumed = tokio::time::timeout(Duration::from_secs(5), resume_task)
            .await
            .expect("resume completes after draining execution finishes")
            .unwrap()
            .unwrap();
        assert_eq!(resumed.command_id, cmd_id);
        assert!(
            matches!(resumed.state.as_str(), "pending" | "running" | "completed"),
            "resumed receipt must be active/completed, got {}",
            resumed.state
        );
        assert!(!resumed.paused_by_user);

        // Wait on the replacement execution and verify the job genuinely completes!
        let finished = management.wait(&cmd_id).await.unwrap();
        assert_eq!(finished.command_id, cmd_id);
        assert_eq!(finished.state, "completed");
        assert_eq!(finished.published_files, 1);

        server_stop.cancel();
        let _ = management.close().await;
        let _ = tokio::time::timeout(Duration::from_secs(5), server_task).await;
    }
}

#[cfg(all(test, unix))]
mod body_conflict_recovery_tests;
#[cfg(all(test, unix))]
mod list_jobs_tests;
#[cfg(all(test, unix))]
mod retry_repair_tests;
