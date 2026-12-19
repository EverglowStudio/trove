use super::scheduler::{ProjectionFailure, publications::Publications};
use super::*;
use crate::error::ProviderDiagnostics;
use crate::scratch::ScratchReservation;
use futures::future::BoxFuture;
pub(crate) mod context;
#[cfg(test)]
mod diagnostics;
use context::{Preparation, SubscriptionExecution};
use weft_route::RouteError;

const DETACHED_CLAIM_LEASE_MS: u32 = 60_000;

/// Typed job descriptor passed from [`Management`] to a host-installed
/// [`DetachedTransferExecutor`] (e.g., rolling NAS `TransferWorker` supervisor).
#[derive(Clone, PartialEq, Eq)]
pub struct DetachedTransferRequest {
    pub namespace: String,
    pub command_id: String,
    pub attempt: i64,
    pub claim_token: String,
    pub worker_id: String,
    pub plugin_id: String,
    pub artifact: String,
    pub executor: String,
    pub source: String,
    pub account_id: Option<String>,
    pub subscription_item_id: Option<String>,
    pub run_kind: String,
    pub context_json: String,
    pub checkpoint: Option<Vec<u8>>,
    pub expected_bytes: Option<u64>,
}

impl std::fmt::Debug for DetachedTransferRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DetachedTransferRequest")
            .field("namespace", &self.namespace)
            .field("command_id", &self.command_id)
            .field("attempt", &self.attempt)
            .field("claim_token", &"<redacted>")
            .field("worker_id", &self.worker_id)
            .field("plugin_id", &self.plugin_id)
            .field("artifact", &self.artifact)
            .field("executor", &self.executor)
            .field("source", &self.source)
            .field("account_id", &self.account_id)
            .field("subscription_item_id", &self.subscription_item_id)
            .field("run_kind", &self.run_kind)
            .field("context_json_len", &self.context_json.len())
            .field("has_checkpoint", &self.checkpoint.is_some())
            .field("expected_bytes", &self.expected_bytes)
            .finish()
    }
}

/// Terminal or handoff outcome returned by [`DetachedTransferExecutor::run_detached`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DetachedTransferOutcome {
    /// Completed and durably published/settled by the detached transfer watcher.
    Completed,
    /// Detached across a host handoff; another host adopted settlement (do not fail or cancel the job!).
    HandedOff,
}

/// Host-installed detached transfer hook used by rolling NAS hosts so real
/// management-submitted and scheduled jobs execute via detached transfer workers.
pub trait DetachedTransferExecutor: Send + Sync {
    fn run_detached(
        &self,
        req: DetachedTransferRequest,
    ) -> BoxFuture<'_, Result<DetachedTransferOutcome>>;
}

enum LocalRunOutcome {
    Record(JobRecord),
    HandedOff,
}

pub(super) struct Control {
    pub(super) download_admission: Option<DownloadAdmission>,
    pub(super) scratch_admission: Option<Arc<ScratchAdmission>>,
    pub(super) detached_executor: Option<Arc<dyn DetachedTransferExecutor>>,
    pub(super) run_kind: &'static str,
    pub(super) per_provider: usize,
    pub(super) wait_for_capacity: bool,
    pub(super) shutdown: CancellationToken,
    pub(super) cancel: CancellationToken,
    pub(super) pause: CancellationToken,
    pub(super) progress: super::progress::ProgressState,
}

pub(crate) struct DispatchedJob {
    pub previous: (JobRecord, weft_ingest::jobs::JobTransfer),
    pub scratch: Option<ScratchReservation>,
    pub run_kind: Option<&'static str>,
}

struct Input {
    snapshot: Option<JobRecord>,
    transfer: Option<weft_ingest::jobs::JobTransfer>,
    start: Start,
    call_diagnostics: Option<ProviderDiagnostics>,
    captured: Option<super::capture::Input>,
    scratch: Option<ScratchReservation>,
}

impl Management {
    pub(super) async fn publication_consumer(&self, binding: &Binding) -> Publications {
        let plugins = self.plugins.lock().await;
        let view = plugins
            .version(&binding.request.plugin_id, &binding.request.artifact)
            .and_then(|registered| registered.metadata.view.as_ref());
        Publications::new(
            &self.store,
            &self.platform,
            binding.view.clone().or_else(|| view.cloned()),
        )
    }

    /// Admission owns the complete future, including route acquisition/release.
    /// Credentials are read afresh inside each explicitly requested attempt.
    pub async fn start(&self, request: Start) -> Result<Execution> {
        let _work = self.admit_work()?;
        self.start_file(request, None, None, None).await
    }

    pub(crate) async fn start_file(
        &self,
        mut request: Start,
        processor: Option<(
            Arc<dyn crate::placement::PlacementProcessor>,
            weft_core::files::FileUse,
        )>,
        binding: Option<Binding>,
        dispatched: Option<DispatchedJob>,
    ) -> Result<Execution> {
        store::uuid(&request.command_id)?;
        if request.anonymous == request.account_id.is_some() {
            return Err(Error::Invalid("select one account or anonymous"));
        }
        if let Some(account) = &request.account_id {
            store::uuid(account)?;
        }
        let choice = request
            .route
            .as_option()
            .and_then(|r| r.selection.as_ref())
            .ok_or(Error::Invalid("route required"))?;
        match choice {
            route_choice::Selection::Local(true) | route_choice::Selection::Direct(true) => {}
            route_choice::Selection::Node(id) | route_choice::Selection::Pool(id) => {
                store::text(id, 128)?
            }
            _ => return Err(Error::Invalid("invalid route choice")),
        }
        let captured = super::capture::Input::take(&mut request)?;
        if !request.context_json.is_empty() {
            let selectors = store::json_context(&request.context_json)?;
            if binding
                .as_ref()
                .is_none_or(|b| b.request.incremental.is_none())
                && selectors
                    .contains_key(trove_core::library::catalog::SUBSCRIPTION_RUN_CONTEXT_KEY)
            {
                return Err(Error::Invalid(
                    "subscription_run is reserved for scheduled subscriptions",
                ));
            }
        }
        // The RPC owner chooses when to return. This flag is not an execution selector.
        request.return_on_admission = false;
        let binding = match binding {
            Some(binding) => binding,
            None => self.store.binding(&request.command_id).await?,
        };
        if let Some(input) = &captured {
            input.check_binding(&self.store, &binding).await?;
        }
        if binding.request.incremental.is_some() && dispatched.is_none() {
            return Err(Error::Conflict);
        }
        if binding.placement.is_some() != processor.is_some() {
            return Err(Error::Conflict);
        }
        let explicit_start = dispatched.is_none();
        let (previous, scratch, dispatched_run_kind) = match dispatched {
            Some(job) => (Some(job.previous), job.scratch, job.run_kind),
            None => match self
                .ingest
                .jobs()
                .query_with_transfer(&binding.request.key)
                .await
            {
                Ok(job) => (Some(job), None, None),
                Err(weft_ingest::jobs::JobError::NotFound) => (None, None, None),
                Err(error) => return Err(error.into()),
            },
        };
        let run_kind = dispatched_run_kind.unwrap_or_else(|| {
            match &binding.request.incremental {
                Some(weft_ingest::jobs::IncrementalDiscovery::Backfill { after, .. })
                    if after == store::subscriptions::HISTORY_MARKER =>
                {
                    "history"
                }
                Some(_) => "ordinary",
                None => "file",
            }
        });
        let terminal_receipt = previous.as_ref().is_some_and(|(job, _)| {
            matches!(job.state(), JobState::Completed | JobState::Cancelled)
        });
        let published = processor.is_some() && terminal_receipt;
        // Only a new explicit Run may recover a previously cancelled Original.
        // Counts admit proof verification; they never stand in for that proof.
        let recover_cancelled_original = matches!(
            &previous,
            Some((JobRecord::Full(job), _))
                if job.state == JobState::Cancelled
                    && job.targets == 1 && job.published_files == 1
        ) && binding.placement.as_ref().is_some_and(|placement| {
            placement.intent.processing == crate::placement::Processing::Original
        });
        // Terminal receipt replays never require a registered or healthy plugin.
        // For live work, only check registration/artifact identity here and resolve
        // the live PluginHandle AFTER scratch admission so waiting jobs pick up any
        // respawn that happened while waiting.
        if !terminal_receipt {
            self.ensure_binding_generation(&binding).await?;
        }
        let publications = if binding.request.incremental.is_none() && self.store.has_catalog() {
            Some(self.publication_consumer(&binding).await)
        } else {
            None
        };
        let processing = self.processing.clone();
        let store = self.store.clone();
        let ingest = self.ingest.clone();
        let routes = self.routes_runtime().cloned();
        let registry = self.registry.clone();
        let cancel = CancellationToken::new();
        let pause = CancellationToken::new();
        let progress =
            super::progress::ProgressState::new(&binding.request.key, &binding.request.target_node);
        if let Some((record, transfer)) = previous.as_ref() {
            progress.restore(record, transfer);
        }
        let control = Control {
            download_admission: self.download_admission.clone(),
            scratch_admission: self.scratch_admission.clone(),
            detached_executor: self.detached_transfer_executor(),
            run_kind,
            per_provider: self.host.capacity().per_provider(),
            wait_for_capacity: !explicit_start,
            shutdown: self.stop.clone(),
            cancel: cancel.clone(),
            pause: pause.clone(),
            progress: progress.clone(),
        };
        // Perform disk I/O outside the admission lock. An existing execution or
        // terminal receipt takes precedence over a new transfer reservation.
        let download = if terminal_receipt {
            Ok(())
        } else {
            check_download(&self.download_admission).await
        };
        let (saved, persisted) = tokio::sync::oneshot::channel();
        let execution = {
            let mut admission = self.admission.lock().expect("management admission");
            if admission.closed {
                return Err(Error::Closed);
            }
            if let Some(active) = admission.executions.get(&request.command_id)
                && active.done.completed().is_none()
            {
                // An explicit retry can race the startup replay of this same
                // frozen placement. Join its owner before launching any worker.
                if processor.is_some()
                    && captured.is_none()
                    && active.recovered_placement.as_ref() == Some(&request)
                {
                    return Ok(active.clone());
                }
                return Err(Error::Conflict);
            }
            if captured.is_some()
                && let Some(previous) = admission.executions.get(&request.command_id)
            {
                match previous.done.completed() {
                    Some(Ok(job)) if matches!(job.state.as_str(), "completed" | "cancelled") => {
                        return Ok(previous.clone());
                    }
                    _ => return Err(Error::Conflict),
                }
            }
            download?;
            admission.execution_capacity(&request.command_id)?;
            let id = request.command_id.clone();
            let subscription_id = binding
                .request
                .incremental
                .as_ref()
                .map(|_| binding.source_id.clone());
            // The pinned instance binds these rules before its first RPC. Keep
            // the same registry through failure logging and durable settlement,
            // even if a different artifact becomes the default in the meantime.
            let call_diagnostics = (subscription_id.is_some() && request.account_id.is_some())
                .then(ProviderDiagnostics::default);
            let log = super::operations::JobLog {
                job_id: id.clone(),
                provider_id: binding.request.plugin_id.clone(),
                subscription_id,
                diagnostics: Some(
                    call_diagnostics
                        .clone()
                        .unwrap_or_else(|| self.diagnostics.clone()),
                ),
            };
            let completion = JobCompletion {
                log,
                store: self.store.clone(),
                previous_attempt: match &previous {
                    Some((JobRecord::Full(job), _)) => job.attempt,
                    _ => 0,
                },
            };
            let failures = self.failures.clone();
            let placement_recovery = self
                .placement_recovery
                .lock()
                .expect("placement recovery")
                .clone();
            let release = self.residency.release();
            let heartbeat_progress = progress.clone();
            let handed_off = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let task_handed_off = handed_off.clone();
            let execution = Execution {
                recovered_placement: (!explicit_start && processor.is_some() && published)
                    .then(|| request.clone()),
                done: owned_with_origin(
                    async move {
                        heartbeat_progress
                            .drive_heartbeats(async move {
                                let _release = release;
                                let started_at = std::time::Instant::now();
                                super::operations::JobLog::target_phase(
                                    TaskPhase::Queued,
                                    None,
                                    Some("queued"),
                                    None,
                                    None,
                                );
                                // This pair is already captured before the owned task's first poll.
                                // Retain the guard through run/route cleanup and the entire tail.
                                let (processor, _file_use) = match processor {
                                    Some((processor, file_use)) => (Some(processor), Some(file_use)),
                                    None => (None, None),
                                };
                                if explicit_start {
                                    let result =
                                        store.remember_start(&request, captured.is_some()).await;
                                    let _ = saved.send(result.clone());
                                    result?;
                                }
                                let placement = binding.placement.clone();
                                let processing_cancel = control.cancel.clone();
                                let processing_shutdown = control.shutdown.clone();
                                let processing_store = store.clone();
                                if previous
                                    .as_ref()
                                    .is_some_and(|(record, _)| record.state() == JobState::Failed)
                                {
                                    store
                                        .set_job_diagnostic(
                                            &binding.request.key.command_id,
                                            None,
                                        )
                                        .await?;
                                }
                                let submission = &binding.request;
                                let progress = control.progress.consumer();
                                let ingestion = ingest.clone();
                                let (previous_snapshot, previous_transfer) = match previous {
                                    Some((record, transfer)) => (Some(record), Some(transfer)),
                                    None => (None, None),
                                };
                                let running = run(
                                    store,
                                    ingest,
                                    routes,
                                    registry,
                                    &binding,
                                    Input {
                                        snapshot: previous_snapshot,
                                        transfer: previous_transfer,
                                        start: request,
                                        call_diagnostics,
                                        captured,
                                        scratch,
                                    },
                                    control,
                                    &failures,
                                );
                                let jobs = ingestion.jobs();
                                let outcome = if let Some(mut publications) = publications {
                                    let library = processing_store
                                        .library(&submission.space.workspace_id)?;
                                    let result = Box::pin(publications.observe(
                                        progress, running, &library, jobs, submission,
                                    ))
                                    .await;
                                    if matches!(&result, Ok(LocalRunOutcome::HandedOff)) {
                                        result?
                                    } else {
                                        let projection = Box::pin(
                                            publications.drain(&library, jobs, submission),
                                        )
                                        .await
                                        .map_err(ProjectionFailure::into_error);
                                        Error::combine(result, projection)?
                                    }
                                } else {
                                    running.await?
                                };
                                if matches!(outcome, LocalRunOutcome::HandedOff) {
                                    task_handed_off
                                        .store(true, std::sync::atomic::Ordering::Release);
                                    let job = match jobs.query_with_transfer(&submission.key).await {
                                        Ok((record, transfer)) => {
                                            job_wire(&binding, &record, Some(&transfer))?
                                        }
                                        Err(_) => Job {
                                            command_id: submission.key.command_id.clone(),
                                            source_id: binding.source_id.clone(),
                                            provider_id: submission.plugin_id.clone(),
                                            state: "running".into(),
                                            ..Default::default()
                                        },
                                    };
                                    return Ok(job);
                                }
                                let (record, transfer) =
                                    jobs.query_with_transfer(&submission.key).await?;
                                let mut job = job_wire(&binding, &record, Some(&transfer))?;
                                let latest_binding = processing_store
                                    .binding(&submission.key.command_id)
                                    .await
                                    .unwrap_or_else(|_| binding.clone());
                                apply_authoritative_job_capabilities(
                                    &processing_store,
                                    placement_recovery.as_ref(),
                                    &latest_binding,
                                    &mut job,
                                )
                                .await?;
                                // Subscription projections can outlive execution. Their durable settlement
                                // schedules indexing and compaction together, including after a restart.
                                if job.state == "completed"
                                    && submission.incremental.is_none()
                                    && let Err(error) = processing_store
                                        .index_job_results(jobs, &submission.key)
                                        .await
                                {
                                    // An observation failure cannot undo a committed publication.
                                    retain_shutdown_failure(
                                        &failures,
                                        error,
                                        "index_job_results",
                                    );
                                }
                                if (job.state == "completed"
                                    || recover_cancelled_original
                                        && job.state == "cancelled"
                                        && !processing_cancel.is_cancelled()
                                        && !processing_shutdown.is_cancelled())
                                    && let (Some(processor), Some(placement)) =
                                        (processor, placement)
                                {
                                    let _slot = processing
                                        .acquire(&processing_cancel, &processing_shutdown)
                                        .await?;
                                    processor
                                        .process(
                                            processing_store,
                                            placement,
                                            processing_cancel,
                                            processing_shutdown,
                                        )
                                        .await?;
                                }
                                let (phase, stage_state) = match job.state.as_str() {
                                    "completed" => (TaskPhase::Done, "completed"),
                                    "cancelled" => (TaskPhase::Cancelled, "cancelled"),
                                    "paused" | "pending" => (TaskPhase::Paused, "paused"),
                                    "failed" => (TaskPhase::Failed, "failed"),
                                    _ => (TaskPhase::Queued, "queued"),
                                };
                                super::operations::JobLog::target_phase(
                                    phase,
                                    None,
                                    Some(stage_state),
                                    None,
                                    Some(started_at.elapsed().as_millis() as u64),
                                );
                                Ok(job)
                            })
                            .await
                    },
                    "run_job",
                    &self.logging,
                    self.failures.clone(),
                    CompletionOrigin::Job(Arc::new(completion)),
                ),
                cancel,
                pause,
                progress,
                handed_off,
            };
            admission.executions.insert(id, execution.clone());
            self.admitted.send_replace(());
            execution
        };
        if explicit_start {
            // The owner persists intent even if its caller disconnects during admission.
            persisted.await.map_err(|_| Error::Closed)??;
        }
        Ok(execution)
    }

    /// Signal before awaiting SQL. The owning execution submits and withdraws in
    /// order, so NotFound can never discard a delayed submission's cancellation.
    pub(super) fn cancel_execution(&self, id: &str) -> Result<Execution> {
        store::uuid(id)?;
        let mut admission = self.admission.lock().expect("management admission");
        if let Some(execution) = admission.executions.get(id) {
            match execution.done.completed() {
                None => {
                    execution.progress.draining();
                    execution.cancel.cancel();
                    return Ok(execution.clone());
                }
                Some(Ok(job)) if matches!(job.state.as_str(), "completed" | "cancelled") => {
                    return Ok(execution.clone());
                }
                _ => {}
            }
        }
        admission.execution_capacity(id)?;
        let store = self.store.clone();
        let ingest = self.ingest.clone();
        let placement_recovery = self
            .placement_recovery
            .lock()
            .expect("management placement recovery")
            .clone();
        let delegated_to_settle = admission.delegated.remove(id);
        if let Some(ref delegated) = delegated_to_settle {
            let entry = admission
                .delegated_settled_attempts
                .entry(id.to_owned())
                .or_insert(0);
            *entry = (*entry).max(delegated.attempt);
        }
        let command_id = id.to_owned();
        let cancel = CancellationToken::new();
        cancel.cancel();
        let progress = super::progress::ProgressState::new(&store::job_key(id)?, &store.node_id);
        let retained_progress = progress.clone();
        let execution = Execution {
            recovered_placement: None,
            done: owned_with_origin(
                async move {
                    let outcome: Result<Job> = async {
                        let binding = store.binding(&command_id).await?;
                        // A file binding may have only a product intent. Persist its
                        // weft-ingest identity before withdrawal, without starting a provider.
                        let snapshot = ingest.submit(binding.request.clone()).await?;
                        retained_progress.durable(&snapshot);
                        retained_progress.draining();
                        let _ = withdraw(&ingest, &binding).await?;
                        let (record, transfer) = ingest
                            .jobs()
                            .query_with_transfer(&binding.request.key)
                            .await?;
                        let mut job = job_wire(&binding, &record, Some(&transfer))?;
                        apply_authoritative_job_capabilities(
                            &store,
                            placement_recovery.as_ref(),
                            &binding,
                            &mut job,
                        )
                        .await?;
                        Ok(job)
                    }
                    .await;
                    if let Some(delegated) = delegated_to_settle {
                        match &outcome {
                            Ok(job) => delegated.settle(Ok(job.clone())),
                            Err(_) => delegated.settle(Err(Failure::record(
                                Error::Conflict,
                                "cancel_job",
                            ))),
                        }
                    }
                    outcome
                },
                "cancel_job",
                &self.logging,
                self.failures.clone(),
                CompletionOrigin::Withdrawal,
            ),
            cancel,
            pause: CancellationToken::new(),
            progress,
            handed_off: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        };
        admission.executions.insert(id.into(), execution.clone());
        Ok(execution)
    }
}
#[allow(clippy::too_many_arguments)]
async fn run(
    store: ManagementStore,
    ingest: Arc<IngestRuntime>,
    routes: Option<Arc<RouteRuntime>>,
    registry: PluginRegistry,
    binding: &Binding,
    input: Input,
    control: Control,
    failures: &Mutex<Failures>,
) -> Result<LocalRunOutcome> {
    if control.shutdown.is_cancelled() {
        return Err(Error::Closed);
    }
    let snapshot = match input.snapshot {
        Some(record) if record.request_digest() == binding.request.digest()? => record,
        Some(_) => return Err(Error::Conflict),
        None => ingest.submit(binding.request.clone()).await?,
    };
    control.progress.durable(&snapshot);
    if snapshot.state() == JobState::Completed {
        return Ok(LocalRunOutcome::Record(snapshot));
    }
    if snapshot.state() == JobState::Cancelled || control.cancel.is_cancelled() {
        return withdraw(&ingest, binding).await.map(LocalRunOutcome::Record);
    }
    if control.pause.is_cancelled() {
        return pause_receipt(&ingest, binding, &control.progress)
            .await
            .map(LocalRunOutcome::Record);
    }
    if control.shutdown.is_cancelled() {
        return Ok(LocalRunOutcome::Record(snapshot));
    }
    store.check_placement_source(binding).await?;
    if let Some(captured) = input.captured {
        if !matches!(&snapshot, JobRecord::Full(record) if record.state == JobState::Pending && record.attempt == 0)
        {
            return Err(Error::Conflict);
        }
        return super::capture::execute(
            store, &ingest, routes, &registry, binding, captured, &control,
        )
        .await
        .map(LocalRunOutcome::Record);
    }
    // Only the lease owner prepares context, checkpoints and publishes. A
    // worker can produce data only for the generation fixed by this binding.
    let registry = registry.for_run(&binding.executor).await?;
    if let Some(root) = binding.request.expected_root.as_ref() {
        store
            .reserve_publication_owner(ingest.jobs(), &binding.request, None, root)
            .await?;
    }
    // Only replay the read-only data plane after a confirmed process loss.
    // Each new claim obtains a fresh route and resumes its durable frontier.
    let mut remaining = plugins::MAX_RESPAWNS_PER_WINDOW;
    let mut snapshot = snapshot;
    let mut transfer = input.transfer;
    let mut scratch = input.scratch;
    let (prepared, result, release) = loop {
        let mut prepared = Preparation::new(
            store.clone(),
            routes.clone(),
            binding.request.plugin_id.clone(),
            input.start.clone(),
            binding
                .request
                .incremental
                .is_some()
                .then_some(SubscriptionExecution::Local),
        );
        if let (Some(diagnostics), Some(account)) =
            (&input.call_diagnostics, input.start.account_id.as_deref())
        {
            prepared.calls = Some(
                store::provider_calls::ProviderCalls::attach(
                    &store,
                    &binding.request.space.workspace_id,
                    &binding.request.plugin_id,
                    account,
                    diagnostics.clone(),
                )
                .await?,
            );
        }
        let prepared = Arc::new(prepared);
        let result = execute(
            &ingest,
            binding,
            &registry,
            (&snapshot, transfer.as_ref()),
            scratch.take(),
            &prepared,
            &control,
        )
        .await;
        let handed_off = matches!(&result, Ok(LocalRunOutcome::HandedOff));
        let release = match prepared.release().await {
            Err(error) if handed_off && error.is_fenced() => Ok(()),
            other => other,
        };
        if handed_off {
            break (prepared, result, release);
        }
        if control.cancel.is_cancelled()
            && matches!(result, Err(Error::Ingest(weft_ingest::Error::ProviderLost)))
        {
            break (
                prepared,
                withdraw(&ingest, binding).await.map(LocalRunOutcome::Record),
                release,
            );
        }
        if remaining == 0
            || release.is_err()
            || control.shutdown.is_cancelled()
            || control.cancel.is_cancelled()
            || control.pause.is_cancelled()
            || !matches!(
                &result,
                Err(Error::Ingest(weft_ingest::Error::ProviderLost))
            )
        {
            break (prepared, result, release);
        }
        let (record, saved) = ingest
            .jobs()
            .query_with_transfer(&binding.request.key)
            .await?;
        if !matches!(&record, JobRecord::Full(job) if job.state == JobState::Paused && !job.paused_by_user)
        {
            break (prepared, result, release);
        }
        remaining -= 1;
        control.progress.restore(&record, &saved);
        snapshot = record;
        transfer = Some(saved);
    };
    if release.is_ok()
        && let Ok(LocalRunOutcome::Record(ref record)) = result
        && matches!(record.state(), JobState::Completed | JobState::Cancelled)
        && let Some(routes) = prepared.routes()
    {
        let attempt = match record {
            JobRecord::Full(snapshot) => snapshot.attempt,
            JobRecord::Compacting(_) | JobRecord::Compacted(_) => i64::MAX as u64,
        };
        if attempt > 0 {
            let retirement: Result<()> = async {
                routes
                    .retire_attempt(
                        binding.request.plugin_id.clone(),
                        binding.request.key.request_id()?,
                        attempt,
                    )
                    .await?;
                Ok(())
            }
            .await;
            if let Err(error) = retirement {
                // Publication is durable. Keep indexing and placement running.
                retain_shutdown_failure(failures, error, "retire_route_attempt");
            }
        }
    }
    Error::combine(result, release)
}
async fn execute(
    ingest: &IngestRuntime,
    binding: &Binding,
    registry: &PluginRegistry,
    (snapshot, transfer): (&JobRecord, Option<&weft_ingest::jobs::JobTransfer>),
    mut reserved: Option<ScratchReservation>,
    prepared: &Arc<Preparation>,
    control: &Control,
) -> Result<LocalRunOutcome> {
    if control.cancel.is_cancelled() {
        return withdraw(ingest, binding).await.map(LocalRunOutcome::Record);
    }
    if control.pause.is_cancelled() {
        return pause_receipt(ingest, binding, &control.progress)
            .await
            .map(LocalRunOutcome::Record);
    }
    if control.shutdown.is_cancelled() {
        return normalize(
            ingest,
            binding,
            Err(Error::Ingest(weft_ingest::Error::Closed)),
        )
        .await
        .map(LocalRunOutcome::Record);
    }
    // Admission owns its SQL even if cancel, pause, or close arrives while it waits.
    let mut delay = Duration::from_millis(250);
    loop {
        let scratch_guard = match &control.scratch_admission {
            Some(scratch)
                if registry
                    .plugin_uses_scratch(&binding.request.plugin_id, &binding.request.artifact)
                    .await =>
            {
                let bytes = scratch.reservation_for_job(
                    &binding.request,
                    Some(snapshot),
                    transfer,
                    control.per_provider,
                );
                let demand = if binding
                    .request
                    .expected_root
                    .as_ref()
                    .is_some_and(|r| !r.directory)
                {
                    bytes.into()
                } else {
                    scratch.subscription_demand(
                        bytes,
                        binding.request.max_file_bytes,
                        &registry.host,
                        &binding.request.space.workspace_id,
                        &binding.request.plugin_id,
                        prepared.subscription_account(),
                    )?
                };
                // Consume the scheduler's reservation once. Capacity retries and
                // provider restarts acquire against their own transfer state.
                let acquired = match reserved.take() {
                    Some(guard) if guard.matches(&demand) => Ok(guard),
                    Some(_) => return Err(Error::Conflict),
                    None => {
                        scratch
                            .acquire_demand(
                                demand,
                                &control.cancel,
                                &control.pause,
                                &control.shutdown,
                            )
                            .await
                    }
                };
                match acquired {
                    Ok(guard) => Some(guard),
                    Err(ScratchWaitError::Cancelled) => {
                        return withdraw(ingest, binding).await.map(LocalRunOutcome::Record);
                    }
                    Err(ScratchWaitError::Paused) => {
                        return pause_receipt(ingest, binding, &control.progress)
                            .await
                            .map(LocalRunOutcome::Record);
                    }
                    Err(ScratchWaitError::Closed) => {
                        return normalize(
                            ingest,
                            binding,
                            Err(Error::Ingest(weft_ingest::Error::Closed)),
                        )
                        .await
                        .map(LocalRunOutcome::Record);
                    }
                    Err(ScratchWaitError::ExceedsBudget) => return Err(Error::Capacity),
                    Err(ScratchWaitError::Io(error)) => return Err(Error::Io(Arc::new(error))),
                    Err(ScratchWaitError::Worker(error)) => {
                        return Err(Error::Worker(Arc::new(error)));
                    }
                }
            }
            _ => None,
        };
        if control.cancel.is_cancelled() {
            drop(scratch_guard);
            return withdraw(ingest, binding).await.map(LocalRunOutcome::Record);
        }
        if control.pause.is_cancelled() {
            drop(scratch_guard);
            return pause_receipt(ingest, binding, &control.progress)
                .await
                .map(LocalRunOutcome::Record);
        }
        if control.shutdown.is_cancelled() {
            drop(scratch_guard);
            return normalize(
                ingest,
                binding,
                Err(Error::Ingest(weft_ingest::Error::Closed)),
            )
            .await
            .map(LocalRunOutcome::Record);
        }
        // Scratch and capacity waits can outlive an entitlement. This worker
        // owns the local pre-claim attempt and has not started a provider yet.
        if binding.request.incremental.is_some()
            && matches!(snapshot, JobRecord::Full(job)
                if (job.state == JobState::Pending && job.attempt == 0) || job.state == JobState::Failed)
            && !Box::pin(prepared.subscription_claim_allowed(binding)).await?
        {
            drop(scratch_guard);
            if snapshot.state() == JobState::Failed {
                // Leave the credential failure available for normal settlement.
                return Ok(LocalRunOutcome::Record(snapshot.clone()));
            }
            return withdraw(ingest, binding).await.map(LocalRunOutcome::Record);
        }
        // Resolve the live plugin AFTER scratch admission completes so waiting jobs
        // pick up any plugin respawn that occurred while blocked on headroom.
        let plugin = match registry
            .pinned(&binding.request.plugin_id, &binding.request.artifact)
            .await
        {
            Ok(plugin) => plugin,
            Err(error) => {
                drop(scratch_guard);
                return Err(error);
            }
        };
        if let Some(calls) = &prepared.calls {
            let manifest = plugin.manifest();
            calls.bind_manifest(&manifest.metadata)?;
            if let Some(wait) = calls
                .enter_window(&binding.executor, &manifest.artifact, &manifest.instance_id)
                .await?
            {
                // The pinned process has changed. Release scratch and resolve
                // both the entitlement and process again after the wait.
                drop(plugin);
                drop(scratch_guard);
                tokio::select! {
                    _ = control.shutdown.cancelled() => return normalize(ingest, binding, Err(Error::Ingest(weft_ingest::Error::Closed))).await.map(LocalRunOutcome::Record),
                    _ = control.cancel.cancelled() => return withdraw(ingest, binding).await.map(LocalRunOutcome::Record),
                    _ = control.pause.cancelled() => return pause_receipt(ingest, binding, &control.progress).await.map(LocalRunOutcome::Record),
                    _ = wait.wait(calls) => {}
                }
                continue;
            }
        }
        if let Some(detached) = &control.detached_executor {
            let outcome = execute_detached(
                ingest,
                binding,
                transfer,
                plugin,
                prepared,
                control,
                detached.as_ref(),
            )
            .await;
            drop(scratch_guard);
            return outcome;
        }
        match ingest
            .start_resumable(
                &binding.request.key,
                plugin,
                prepared.callback(),
                crate::recently_deleted::SUBSCRIBED_MEMBER_EXCLUSION,
            )
            .await
        {
            Ok(handle) => {
                let waiting = async {
                    tokio::select! { biased;
                        _ = control.cancel.cancelled() => {
                            control.progress.draining();
                            cancel_join(ingest, binding, &handle, prepared).await
                        },
                        _ = control.shutdown.cancelled() => {
                            control.progress.draining();
                            ingest.begin_close();
                            prepared.join(&handle).await
                        }
                        _ = prepared.revoked() => {
                            control.progress.draining();
                            // A concurrent host close keeps its original close/pause
                            // path instead of submitting a new withdrawal.
                            if control.shutdown.is_cancelled() {
                                ingest.begin_close();
                                prepared.join(&handle).await
                            } else {
                                match cancel_join(ingest, binding, &handle, prepared).await {
                                    Err(error) if !interrupted(&error) => Err(error),
                                    _ => Err(Error::Route(RouteError::Cancelled)),
                                }
                            }
                        }
                        result = prepared.join(&handle) => result,
                    }
                };
                let outcome = control.progress.observe(handle.progress(), waiting).await;
                drop(scratch_guard);
                if !control.wait_for_capacity || !matches!(&outcome, Err(e) if storage_exhausted(e))
                {
                    return normalize(ingest, binding, outcome)
                        .await
                        .map(LocalRunOutcome::Record);
                }
                control.progress.requeue_before_claim();
            }
            Err(weft_ingest::Error::Capacity) if control.wait_for_capacity => {
                drop(scratch_guard);
            }
            Err(error) => {
                drop(scratch_guard);
                return normalize(ingest, binding, Err(error.into()))
                    .await
                    .map(LocalRunOutcome::Record);
            }
        }
        if let Some(calls) = &prepared.calls {
            calls.release_window().await?;
        }
        // A refused pre-claim has released both permits. Keep the same durable
        // intent and observers, without querying PG while storage remains full.
        loop {
            tokio::select! {
                _ = control.shutdown.cancelled() => return normalize(ingest, binding, Err(Error::Ingest(weft_ingest::Error::Closed))).await.map(LocalRunOutcome::Record),
                _ = control.cancel.cancelled() => return withdraw(ingest, binding).await.map(LocalRunOutcome::Record),
                _ = control.pause.cancelled() => return pause_receipt(ingest, binding, &control.progress).await.map(LocalRunOutcome::Record),
                _ = tokio::time::sleep(delay) => {}
            }
            delay = (delay * 2).min(Duration::from_secs(4));
            match check_download(&control.download_admission).await {
                Ok(()) => break,
                Err(error) if storage_exhausted(&error) => {}
                Err(error) => return Err(error),
            }
        }
    }
}

async fn execute_detached(
    ingest: &IngestRuntime,
    binding: &Binding,
    transfer: Option<&weft_ingest::jobs::JobTransfer>,
    plugin: PluginHandle,
    prepared: &Arc<Preparation>,
    control: &Control,
    detached: &dyn DetachedTransferExecutor,
) -> Result<LocalRunOutcome> {
    if control.cancel.is_cancelled() {
        return withdraw(ingest, binding).await.map(LocalRunOutcome::Record);
    }
    if control.pause.is_cancelled() {
        return pause_receipt(ingest, binding, &control.progress)
            .await
            .map(LocalRunOutcome::Record);
    }
    if control.shutdown.is_cancelled() {
        return normalize(
            ingest,
            binding,
            Err(Error::Ingest(weft_ingest::Error::Closed)),
        )
        .await
        .map(LocalRunOutcome::Record);
    }
    let worker_id = format!(
        "detached:{}:{}",
        binding.request.target_node,
        uuid::Uuid::now_v7()
    );
    let claim = match ingest
        .jobs()
        .claim(
            &binding.request.key,
            &binding.request.target_node,
            &worker_id,
            DETACHED_CLAIM_LEASE_MS,
        )
        .await
    {
        Ok(claim) => claim,
        Err(error) => {
            return normalize(ingest, binding, Err(error.into()))
                .await
                .map(LocalRunOutcome::Record);
        }
    };
    control
        .progress
        .durable(&JobRecord::Full(Box::new(claim.snapshot().clone())));
    let proof = claim.lease_proof();
    let attempt_i64 = match i64::try_from(proof.attempt) {
        Ok(attempt) => attempt,
        Err(_) => {
            let _ = ingest.jobs().pause(&claim).await;
            return Err(Error::Capacity);
        }
    };
    let attempt = match weft_plugin_host::Attempt::new(
        binding.request.key.request_id()?,
        proof.attempt,
    ) {
        Ok(attempt) => attempt,
        Err(error) => {
            let err = Error::from(error);
            let cleanup = settle_detached_claim_on_error(ingest, &claim, &err, control).await;
            return Error::combine(Err(err), cleanup);
        }
    };
    let prep_stop = CancellationToken::new();
    let cancel_bridge = {
        let prep_stop = prep_stop.clone();
        let cancel = control.cancel.clone();
        let pause = control.pause.clone();
        let shutdown = control.shutdown.clone();
        tokio::spawn(async move {
            tokio::select! {
                _ = prep_stop.cancelled() => {}
                _ = cancel.cancelled() => prep_stop.cancel(),
                _ = pause.cancelled() => prep_stop.cancel(),
                _ = shutdown.cancelled() => prep_stop.cancel(),
            }
        })
    };
    let prep_res = prepared.prepare(&attempt, &prep_stop).await;
    prep_stop.cancel();
    let _ = cancel_bridge.await;

    if control.cancel.is_cancelled() {
        return withdraw(ingest, binding).await.map(LocalRunOutcome::Record);
    }
    if control.pause.is_cancelled() {
        let _ = ingest.jobs().pause(&claim).await;
        return pause_receipt(ingest, binding, &control.progress)
            .await
            .map(LocalRunOutcome::Record);
    }
    let context_bytes = match prep_res {
        Ok(bytes) => bytes,
        Err(error) => {
            let cleanup = settle_detached_claim_on_error(ingest, &claim, &error, control).await;
            let combined = Error::combine(Err::<JobRecord, _>(error), cleanup);
            return normalize(ingest, binding, combined)
                .await
                .map(LocalRunOutcome::Record);
        }
    };
    let context_json = match String::from_utf8(context_bytes) {
        Ok(text) => text,
        Err(_) => {
            let err = Error::Invalid("prepared job context is not valid UTF-8");
            let cleanup = settle_detached_claim_on_error(ingest, &claim, &err, control).await;
            return Error::combine(Err(err), cleanup);
        }
    };

    let checkpoint = match &binding.request.incremental {
        Some(weft_ingest::jobs::IncrementalDiscovery::Checkpoint(checkpoint)) => {
            Some(checkpoint.clone())
        }
        Some(weft_ingest::jobs::IncrementalDiscovery::Backfill { after, .. }) => {
            Some(after.clone())
        }
        Some(weft_ingest::jobs::IncrementalDiscovery::Initial) | None => None,
    };
    let expected_bytes = binding
        .request
        .expected_root
        .as_ref()
        .and_then(|root| root.size)
        .or_else(|| transfer.and_then(|t| (t.known_bytes > 0).then_some(t.known_bytes)));

    let req = DetachedTransferRequest {
        namespace: proof.key.namespace,
        command_id: proof.key.command_id,
        attempt: attempt_i64,
        claim_token: proof.token,
        worker_id,
        plugin_id: binding.request.plugin_id.clone(),
        artifact: binding.request.artifact.clone(),
        executor: binding.executor.clone(),
        source: binding.request.source.clone(),
        account_id: prepared.account_id().map(str::to_owned),
        subscription_item_id: binding
            .request
            .incremental
            .as_ref()
            .map(|_| binding.source_id.clone()),
        run_kind: control.run_kind.to_owned(),
        context_json,
        checkpoint,
        expected_bytes,
    };
    // Release the local plugin handle borrow before delegating execution so
    // the detached worker is the sole execution owner.
    drop(plugin);

    match detached.run_detached(req).await {
        Ok(DetachedTransferOutcome::HandedOff) => Ok(LocalRunOutcome::HandedOff),
        Ok(DetachedTransferOutcome::Completed) => {
            let record = ingest.jobs().query(&binding.request.key).await?;
            control.progress.durable(&record);
            Ok(LocalRunOutcome::Record(record))
        }
        Err(error) => {
            let cleanup = if error.is_fenced() {
                Ok(())
            } else {
                settle_detached_claim_on_error(ingest, &claim, &error, control).await
            };
            let combined = Error::combine(Err::<JobRecord, _>(error), cleanup);
            normalize(ingest, binding, combined)
                .await
                .map(LocalRunOutcome::Record)
        }
    }
}

async fn settle_detached_claim_on_error(
    ingest: &IngestRuntime,
    claim: &weft_ingest::jobs::JobClaim,
    error: &Error,
    control: &Control,
) -> Result<()> {
    use weft_ingest::jobs::{FailureKind, JobError, JobFailure};
    let res = if error.is_fenced() {
        return Ok(());
    } else if interrupted(error) || control.shutdown.is_cancelled() || control.pause.is_cancelled() {
        ingest.jobs().pause(claim).await.map(|_| ())
    } else {
        let kind = match error {
            Error::CredentialUnavailable(_) => FailureKind::Authentication,
            Error::Route(_) => FailureKind::Route,
            Error::Capacity => FailureKind::Capacity,
            _ => FailureKind::Provider,
        };
        ingest
            .jobs()
            .fail(
                claim,
                JobFailure {
                    kind,
                    operation: "detached_transfer".into(),
                    detail: error.primary_diagnostic(),
                },
            )
            .await
            .map(|_| ())
    };
    match res {
        Ok(()) | Err(JobError::LeaseLost | JobError::Fenced) => Ok(()),
        Err(cleanup) => Err(cleanup.into()),
    }
}

async fn cancel_join(
    ingest: &IngestRuntime,
    binding: &Binding,
    handle: &weft_ingest::RunHandle,
    prepared: &Preparation,
) -> Result<JobRecord> {
    let cancelled = ingest
        .cancel_and_wait(&binding.request.key)
        .await
        .map_err(Error::from);
    // Always join the original handle, including failed withdrawal/close.
    let joined = prepared.join(handle).await;
    let cancelled = prepared.restore(cancelled);
    match joined {
        Err(error) if !interrupted(&error) => Error::combine(Err(error), cancelled.map(|_| ())),
        _ => cancelled,
    }
}
pub(super) async fn pause_receipt(
    ingest: &IngestRuntime,
    binding: &Binding,
    progress: &super::progress::ProgressState,
) -> Result<JobRecord> {
    let record = ingest.jobs().query(&binding.request.key).await?;
    progress.durable(&record);
    Ok(record)
}
pub(super) async fn withdraw(ingest: &IngestRuntime, binding: &Binding) -> Result<JobRecord> {
    Ok(ingest.cancel_and_wait(&binding.request.key).await?)
}
pub(super) async fn normalize(
    ingest: &IngestRuntime,
    binding: &Binding,
    outcome: Result<JobRecord>,
) -> Result<JobRecord> {
    match outcome {
        Ok(snapshot) => Ok(snapshot),
        Err(error) if interrupted(&error) => {
            let record = ingest.jobs().query(&binding.request.key).await?;
            if !matches!(
                record.state(),
                JobState::Cancelled | JobState::Paused | JobState::Pending
            ) {
                return Err(error);
            }
            Ok(record)
        }
        Err(error) => Err(error),
    }
}

pub(super) fn interrupted(error: &Error) -> bool {
    matches!(
        error,
        Error::Ingest(
            weft_ingest::Error::Cancelled
                | weft_ingest::Error::Closed
                | weft_ingest::Error::Job(weft_ingest::jobs::JobError::LeaseLost)
                | weft_ingest::Error::Provider(
                    weft_plugin_host::Error::Cancelled | weft_plugin_host::Error::StaleAttempt
                )
        )
    ) || matches!(error, Error::Ingest(weft_ingest::Error::Cas(error))
        if matches!(error.as_ref(), weft_core::managed_files::ManagedFileError::File(weft_core::files::FileError::Cancelled)))
}

#[derive(Default)]
pub(super) struct PreviewCounts {
    pub discovered: u64,
    pub skipped: u64,
    pub skip_counts: weft_plugin_sdk::SkipCounts,
}

impl Management {
    /// Enumerate and acknowledge only control frames. No Job, CAS writer or publication is created.
    pub(super) async fn preview_subscription(
        &self,
        request: &weft_ingest::jobs::SubmitJob,
        start: Start,
        counts: &mut PreviewCounts,
    ) -> Result<()> {
        let plugin = self
            .registry
            .pinned(&request.plugin_id, &request.artifact)
            .await?;
        let attempt = weft_plugin_host::Attempt::new(request.key.command_id.clone(), 1)?;
        let prepared = Arc::new(Preparation::new(
            self.store.clone(),
            self.routes_runtime().cloned(),
            request.plugin_id.clone(),
            start,
            Some(SubscriptionExecution::Local),
        ));
        let result = async {
            let context = prepared.prepare(&attempt, &self.stop).await?;
            let mut stream = plugin.discover_stream(
                &attempt,
                weft_plugin_sdk::DiscoverRequest {
                    target: request.source.clone(),
                    context,
                    page_size: store::MAX_PAGE,
                    incremental: request.incremental.as_ref().map(Into::into).into(),
                    ..Default::default()
                },
                Duration::from_secs(30),
            )?;
            loop {
                let frame = tokio::select! {
                    _ = self.stop.cancelled() => {
                        attempt.cancel();
                        stream.cancel_and_wait().await?;
                        return Err(Error::Closed);
                    }
                    _ = prepared.revoked() => {
                        attempt.cancel();
                        stream.cancel_and_wait().await?;
                        return Err(Error::Route(RouteError::Cancelled));
                    }
                    frame = stream.message() => frame?,
                };
                let Some(frame) = frame else { break };
                let discovered = counts
                    .discovered
                    .checked_add(frame.targets.len() as u64)
                    .and_then(|n| n.checked_add(frame.confirmed_skips))
                    .filter(|n| *n <= i64::MAX as u64)
                    .ok_or(Error::Capacity)?;
                let page = weft_plugin_sdk::SkipCounts::from_page(
                    frame.confirmed_skips,
                    &frame.skip_counts,
                )
                .map_err(|_| Error::Schema)?;
                counts
                    .skip_counts
                    .merge(&page)
                    .map_err(|_| Error::Capacity)?;
                counts.discovered = discovered;
                counts.skipped += frame.confirmed_skips;
            }
            Ok(())
        }
        .await;
        let cleanup = prepared.release_and_retire().await;
        if let Err(error) = &cleanup {
            // The scheduler converts the combined preview result to run history.
            self.retain_fault(error.clone(), "release_preview_route");
        }
        Error::combine(result, cleanup)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sea_orm::TransactionTrait;

    #[test]
    fn cancelled_primary_with_failed_cleanup_is_never_a_successful_interrupt() {
        let error = Error::Ingest(weft_ingest::Error::Provider(
            weft_plugin_host::Error::CallCleanup {
                cause: Arc::new(weft_plugin_host::Error::Cancelled),
                cleanup: Arc::new(weft_plugin_host::Error::Timeout),
            },
        ));
        assert!(!interrupted(&error));
    }

    #[test]
    fn cancelled_primary_with_failed_observation_is_never_a_successful_interrupt() {
        let error = Error::Ingest(weft_ingest::Error::Provider(
            weft_plugin_host::Error::CallObservation {
                cause: Arc::new(weft_plugin_host::Error::Cancelled),
                observation: Arc::new(weft_plugin_host::Error::Timeout),
            },
        ));
        assert!(!interrupted(&error));
        assert_eq!(error.code(), connectrpc::ErrorCode::Canceled);
    }

    #[tokio::test]
    async fn cancelled_preparation_does_not_wait_for_the_credential_pool() {
        let root = tempfile::tempdir().unwrap();
        let platform = Store::open(&format!("sqlite:{}", root.path().join("db").display()))
            .await
            .unwrap();
        let store = ManagementStore::open(&platform).await.unwrap();
        // The platform's SQLite pool has one connection. Hold it before the
        // real credential query; cancellation must finish while it stays held.
        let lock = platform.connection().begin().await.unwrap();
        let stop = CancellationToken::new();
        let request = Start {
            account_id: Some(uuid::Uuid::now_v7().to_string()),
            ..Default::default()
        };
        let revision = Default::default();
        let mut pending = Box::pin(context::account_context(
            &store, "fixture", &request, &stop, None, &revision,
        ));
        assert!(futures::poll!(pending.as_mut()).is_pending());
        stop.cancel();
        let result = tokio::time::timeout(Duration::from_secs(1), pending)
            .await
            .unwrap();
        assert!(matches!(
            result,
            Err(Error::Ingest(weft_ingest::Error::Cancelled))
        ));
        lock.rollback().await.unwrap();
        drop(store);
        platform.close().await.unwrap();
    }
}
