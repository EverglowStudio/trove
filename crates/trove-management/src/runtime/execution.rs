use super::scheduler::{ProjectionFailure, publications::Publications};
use super::*;
use crate::error::ProviderDiagnostics;
use crate::scratch::ScratchReservation;
use futures::future::BoxFuture;
pub(crate) mod context;
#[cfg(test)]
mod diagnostics;
use context::{Preparation, SubscriptionExecution};
use weft_route::{DetachedRouteLease, RouteError};

/// Host-installed sink invoked when an active ingest job detaches cleanly on
/// rolling handoff (`Error::HandedOff`), transferring ownership of its live
/// proxy route lease to the surviving detached transfer worker.
pub type HandoffRouteSink =
    Arc<dyn Fn(weft_ingest::JobKey, DetachedRouteLease) -> BoxFuture<'static, ()> + Send + Sync>;

#[allow(clippy::large_enum_variant)]
enum LocalRunOutcome {
    Record(JobRecord),
    HandedOff,
}

pub(super) struct Control {
    pub(super) download_admission: Option<DownloadAdmission>,
    pub(super) scratch_admission: Option<Arc<ScratchAdmission>>,
    pub(super) handoff_route_sink: Arc<std::sync::RwLock<Option<HandoffRouteSink>>>,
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
}

struct Input {
    snapshot: Option<JobRecord>,
    transfer: Option<weft_ingest::jobs::JobTransfer>,
    start: Start,
    call_diagnostics: Option<ProviderDiagnostics>,
    captured: Option<super::capture::Input>,
    scratch: Option<ScratchReservation>,
    adopted_claim: Option<weft_ingest::jobs::JobClaim>,
}

impl Management {
    fn publication_drain(
        &self,
        id: &str,
        task: &Arc<std::sync::atomic::AtomicBool>,
    ) -> Option<CancellationToken> {
        let admission = self.admission.lock().expect("management admission");
        let current = admission.executions.get(id)?;
        if admission.closed || !admission.paused || !Arc::ptr_eq(&current.handed_off, task) {
            return None;
        }
        admission
            .publication_drain
            .clone()
            .filter(|stop| !stop.is_cancelled())
    }

    /// Resolve the exact pinned `(plugin_id, artifact)`'s `ProviderViewSpec`.
    /// Returns `Some(view)` only when the exact pinned artifact is registered
    /// (or for `weft.local-import`, which explicitly has no provider view),
    /// never falling back to a different `current` plugin version.
    pub(super) async fn resolve_plugin_view_exact(
        &self,
        plugin_id: &str,
        artifact: &str,
    ) -> Option<Option<ProviderViewSpec>> {
        if plugin_id == "weft.local-import" {
            return Some(None);
        }
        let plugins = self.plugins.lock().await;
        plugins
            .version(plugin_id, artifact)
            .map(|registered| registered.metadata.view.clone())
    }

    /// Strict consumer for catalog projection and offline repair: requires either
    /// a frozen view on the binding (including an explicitly frozen `None`),
    /// `weft.local-import`, or the EXACT pinned `(plugin_id, artifact)` still
    /// registered. Never falls back to a newer `current` plugin version whose
    /// source provider or default author role could differ.
    pub(super) async fn publication_consumer_checked(
        &self,
        binding: &Binding,
    ) -> Result<Publications> {
        let view = if binding.view_frozen
            || binding.view.is_some()
            || binding.request.plugin_id == "weft.local-import"
        {
            binding.view.clone()
        } else {
            let plugins = self.plugins.lock().await;
            let registered = plugins
                .version(&binding.request.plugin_id, &binding.request.artifact)
                .ok_or(Error::NotFound)?;
            registered.metadata.view.clone()
        };
        Ok(Publications::new(&self.store, &self.platform, view)
            .with_projection_lock(self.projection_lock(&binding.request.space.workspace_id)))
    }

    /// Admission owns the complete future, including route acquisition/release.
    /// Credentials are read afresh inside each explicitly requested attempt.
    pub async fn start(&self, request: Start) -> Result<Execution> {
        let _work = self.admit_work()?;
        self.start_file(request, None, None, None).await
    }

    pub(crate) async fn start_file(
        &self,
        request: Start,
        processor: Option<(
            Arc<dyn crate::placement::PlacementProcessor>,
            weft_core::files::FileUse,
        )>,
        binding: Option<Binding>,
        dispatched: Option<DispatchedJob>,
    ) -> Result<Execution> {
        // Keep capture admission state off callers' stacks, including the
        // nested workspace and operation scopes of ResumeJob.
        Box::pin(
            self.start_file_with_capture(request, None, None, processor, binding, dispatched, None),
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn start_file_with_capture(
        &self,
        mut request: Start,
        captured_override: Option<super::capture::Input>,
        replay_spec_override: Option<store::CaptureReplaySpec>,
        processor: Option<(
            Arc<dyn crate::placement::PlacementProcessor>,
            weft_core::files::FileUse,
        )>,
        binding: Option<Binding>,
        dispatched: Option<DispatchedJob>,
        gen_guard: Option<&lifecycle::OwnerGenerationGuard>,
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
        let mut captured = match captured_override {
            Some(input) => Some(input),
            None => super::capture::Input::take(&mut request)?,
        };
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
        let mut binding = match binding {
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
        let (previous, scratch) = match dispatched {
            Some(job) => (Some(job.previous), job.scratch),
            None => match self
                .ingest
                .jobs()
                .query_with_transfer(&binding.request.key)
                .await
            {
                Ok(job) => (Some(job), None),
                Err(weft_ingest::jobs::JobError::NotFound) => (None, None),
                Err(error) => return Err(error.into()),
            },
        };
        let terminal_receipt = previous.as_ref().is_some_and(|(job, _)| {
            matches!(job.state(), JobState::Completed | JobState::Cancelled)
        });
        if !terminal_receipt && binding.replaced_by_command_id.is_some() {
            return Err(Error::Conflict);
        }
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
            if terminal_receipt {
                let has_pending = !self
                    .ingest
                    .jobs()
                    .pending_projections(&binding.request.key, "", 1)
                    .await?
                    .is_empty();
                if has_pending {
                    match self.publication_consumer_checked(&binding).await {
                        Ok(publications) => Some(publications),
                        Err(Error::NotFound) => {
                            let _ = self
                                .store
                                .set_job_diagnostic(
                                    &binding.request.key.command_id,
                                    Some("projection_view_unverified"),
                                )
                                .await;
                            return Err(Error::NotFound);
                        }
                        Err(error) => return Err(error),
                    }
                } else {
                    None
                }
            } else {
                Some(self.publication_consumer_checked(&binding).await?)
            }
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
            handoff_route_sink: self.handoff_route_sink.clone(),
            per_provider: self.host.capacity().per_provider(),
            wait_for_capacity: !explicit_start,
            shutdown: self.stop.clone(),
            cancel: cancel.clone(),
            pause: pause.clone(),
            progress: progress.clone(),
        };
        // Compute secret-free capture replay specification outside the admission
        // mutex so ready-account lookup never contends with admission state.
        let replay_spec_to_persist = if explicit_start
            && binding.request.incremental.is_none()
            && binding.placement.is_none()
        {
            match replay_spec_override {
                Some(spec) => Some(spec),
                None => match captured.as_mut() {
                    Some(input) => {
                        input
                            .build_replay_spec(&self.store, &self.registry, &binding)
                            .await
                    }
                    None => None,
                },
            }
        } else {
            None
        };
        let frozen_view = if !binding.view_frozen && binding.request.incremental.is_none() {
            self.resolve_plugin_view_exact(&binding.request.plugin_id, &binding.request.artifact)
                .await
        } else {
            None
        };
        let is_replay_retry = captured.as_ref().is_some_and(|c| c.replay_retry);
        let repair_queue = self.projection_repair_queue.clone();
        let repair_wake = self.projection_repair_wake.clone();
        let repair_owner = self.self_weak();
        #[cfg(test)]
        let before_remember_hook = self
            .start_before_remember_hook
            .lock()
            .expect("start_before_remember_hook")
            .clone();
        // Perform disk I/O outside the admission lock. An existing execution or
        // terminal receipt takes precedence over a new transfer reservation.
        let download = if terminal_receipt {
            Ok(())
        } else {
            check_download(&self.download_admission).await
        };
        let (saved, persisted) = tokio::sync::oneshot::channel();
        #[cfg(test)]
        {
            let before_insert_hook = self
                .start_before_insert_hook
                .lock()
                .expect("start_before_insert_hook")
                .clone();
            if let Some(hook) = before_insert_hook {
                hook().await;
            }
        }
        let execution = {
            let mut admission = self.admission.lock().expect("management admission");
            if admission.closed {
                return Err(Error::Closed);
            }
            if let Some(guard) = gen_guard {
                guard.verify_local_active(&self.store.writer_fence)?;
                admission.require_open()?;
            } else if admission.paused {
                return Err(Error::Conflict);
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
            if captured.as_ref().is_some_and(|c| !c.replay_retry)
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
            let adopted_claim = self.take_adopted_claim(&request.command_id);
            let is_adopted = adopted_claim.is_some();
            let completion = JobCompletion {
                log,
                store: self.store.clone(),
                previous_attempt: match &previous {
                    Some((JobRecord::Full(job), _)) if is_adopted => job.attempt.saturating_sub(1),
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
            let projection_stop = self.current_active_token();
            let execution = Execution {
                recovered_placement: (!explicit_start && processor.is_some() && published)
                    .then(|| request.clone()),
                done: owned_with_origin(
                    async move {
                        heartbeat_progress
                            .drive_heartbeats(Box::pin(async move {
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
                                    #[cfg(test)]
                                    if let Some(hook) = before_remember_hook {
                                        hook().await;
                                    }
                                    let result = store
                                        .remember_start(
                                            &request,
                                            captured.is_some(),
                                            is_replay_retry,
                                            replay_spec_to_persist.as_ref(),
                                            frozen_view.as_ref().map(|v| v.as_ref()),
                                        )
                                        .await;
                                    let _ = saved.send(result.clone());
                                    result?;
                                    if captured.is_some() {
                                        // Use only the selector committed for this Start.
                                        binding.capture_replay = replay_spec_to_persist;
                                    }
                                } else if let Some(view) = frozen_view {
                                    store
                                        .freeze_binding_view(&binding.request.key.command_id, view)
                                        .await?;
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
                                        adopted_claim,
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
                                        if let Err(ref err) = result
                                            && !err.is_fenced()
                                            && !matches!(
                                                err,
                                                Error::Ingest(weft_ingest::Error::HandedOff)
                                            )
                                            && !processing_shutdown.is_cancelled()
                                            && !projection_stop.is_cancelled()
                                            && repair_owner
                                                .upgrade()
                                                .is_some_and(|m| m.is_owner_active())
                                            && let Some(original_id) =
                                                binding.replaces_command_id.as_deref()
                                        {
                                            compensate_pre_claim_replacement(
                                                &processing_store,
                                                &ingestion,
                                                original_id,
                                                &binding,
                                            )
                                            .await;
                                        }
                                        if submission.incremental.is_none()
                                            && !matches!(&result, Err(error) if error.is_fenced())
                                        {
                                            processing_store
                                                .unregister_adopted_command(&submission.key.command_id);
                                        }
                                        // The public ingest handle closes before transfer detach.
                                        // Only this admitted tail may finish under the platform
                                        // writer fence, until its handoff join ends.
                                        let projection_raw = tokio::select! {
                                            biased;
                                            _ = projection_stop.cancelled() => {
                                                let permit = repair_owner.upgrade()
                                                    .filter(|_| !matches!(&result, Err(e) if e.is_fenced()))
                                                    .and_then(|owner| owner.publication_drain(&submission.key.command_id, &task_handed_off));
                                                let (tail_jobs, stop) = match (processing_store.publication_jobs.as_ref(), permit.as_ref()) {
                                                    (Some(store), Some(stop)) => (store, stop),
                                                    _ => (jobs, &projection_stop),
                                                };
                                                Box::pin(publications.drain_after_execution(
                                                    &library, tail_jobs, submission, stop,
                                                )).await
                                            }
                                            outcome = Box::pin(publications.drain_with_retry(
                                                &library, jobs, submission, &processing_shutdown,
                                            )) => outcome,
                                        };
                                        if let Err(ProjectionFailure::Retry(ref error)) =
                                            projection_raw
                                            && !error.is_fenced()
                                            && !matches!(
                                                &result,
                                                Err(Error::Ingest(weft_ingest::Error::HandedOff))
                                            )
                                            && !super::scheduler::publications::is_body_conflict_error(
                                                error,
                                            )
                                            && !processing_shutdown.is_cancelled()
                                            && !projection_stop.is_cancelled()
                                            && repair_owner
                                                .upgrade()
                                                .is_some_and(|m| m.is_owner_active())
                                        {
                                            enqueue_projection_repair(
                                                &repair_queue,
                                                &repair_wake,
                                                submission.key.command_id.clone(),
                                            );
                                        }
                                        let projection =
                                            projection_raw.map_err(ProjectionFailure::into_error);
                                        Error::combine(result, projection)?
                                    }
                                } else {
                                    let result = running.await;
                                    if let Err(ref err) = result
                                        && !err.is_fenced()
                                        && !matches!(
                                            err,
                                            Error::Ingest(weft_ingest::Error::HandedOff)
                                        )
                                        && !processing_shutdown.is_cancelled()
                                        && !projection_stop.is_cancelled()
                                        && repair_owner
                                            .upgrade()
                                            .is_some_and(|m| m.is_owner_active())
                                        && let Some(original_id) =
                                            binding.replaces_command_id.as_deref()
                                    {
                                        compensate_pre_claim_replacement(
                                            &processing_store,
                                            &ingestion,
                                            original_id,
                                            &binding,
                                        )
                                        .await;
                                    }
                                    if !matches!(&result, Ok(LocalRunOutcome::HandedOff))
                                        && !matches!(&result, Err(error) if error.is_fenced())
                                        && submission.incremental.is_none()
                                    {
                                        processing_store
                                            .unregister_adopted_command(&submission.key.command_id);
                                    }
                                    result?
                                };
                                if matches!(outcome, LocalRunOutcome::HandedOff) {
                                    task_handed_off
                                        .store(true, std::sync::atomic::Ordering::Release);
                                    let mut job = match jobs.query_with_transfer(&submission.key).await {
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
                                    populate_job_display_meta(
                                        &processing_store,
                                        &binding,
                                        &mut job,
                                    )
                                    .await;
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
                                populate_job_display_meta(
                                    &processing_store,
                                    &latest_binding,
                                    &mut job,
                                )
                                .await;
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
                            }))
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
        let routes = self.routes_runtime().cloned();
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
                        let pre_cancel_retry_wait = if binding.request.incremental.is_some() {
                            store
                                .subscription_run_by_command(&command_id)
                                .await?
                                .is_some_and(|run| run.state == "retry_wait")
                        } else {
                            false
                        };
                        match withdraw(&ingest, &binding).await {
                            Ok(_) => {}
                            Err(Error::Ingest(error))
                                if pre_cancel_retry_wait && error.is_provider_failure() =>
                            {
                                // `weft-ingest::cancel_and_wait` joins any prior completed
                                // attempt still in its active table and replays its settled
                                // provider failure even after durably committing `Cancelled`
                                // and removing stages. Re-verify both invariants fail-closed.
                                let record = ingest.jobs().query(&binding.request.key).await?;
                                if record.state() != JobState::Cancelled {
                                    return Err(Error::Ingest(error));
                                }
                                ingest.reclaim_settled_stages(&binding.request.key).await?;
                            }
                            Err(error) => return Err(error),
                        }
                        if binding.request.incremental.is_some() {
                            let settled_retry_wait = {
                                let _gate = store.subscription_gate.lock().await;
                                let item = if let Ok(library) =
                                    store.library(&binding.request.space.workspace_id)
                                {
                                    match library
                                        .catalog()
                                        .subscription(binding.source_id.clone())
                                        .await
                                    {
                                        Ok(item) => Some(item),
                                        Err(err) if err.code == connectrpc::ErrorCode::NotFound => {
                                            None
                                        }
                                        Err(err) => {
                                            return Err(super::subscriptions::catalog_error(err));
                                        }
                                    }
                                } else {
                                    None
                                };
                                store
                                    .settle_cancelled_retry_wait(
                                        item.as_ref(),
                                        &command_id,
                                        store.now_ms(),
                                    )
                                    .await?
                            };
                            if settled_retry_wait
                                && ingest.reclaim_settled_stages(&binding.request.key).await?
                                && let Some(routes) = routes.as_ref()
                                && let JobRecord::Full(snapshot) =
                                    ingest.jobs().query(&binding.request.key).await?
                                && snapshot.attempt > 0
                            {
                                routes
                                    .retire_attempt(
                                        snapshot.request.plugin_id,
                                        binding.request.key.request_id()?,
                                        snapshot.attempt,
                                    )
                                    .await?;
                            }
                            store.schedule_changed.notify_one();
                        }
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
                        populate_job_display_meta(&store, &binding, &mut job).await;
                        Ok(job)
                    }
                    .await;
                    if let Some(delegated) = delegated_to_settle {
                        match &outcome {
                            Ok(job) => delegated.settle(Ok(job.clone())),
                            Err(_) => delegated
                                .settle(Err(Failure::record(Error::Conflict, "cancel_job"))),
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
        return withdraw(&ingest, binding)
            .await
            .map(LocalRunOutcome::Record);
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
        let valid_state = match &snapshot {
            JobRecord::Full(record) if record.state == JobState::Pending && record.attempt == 0 => {
                true
            }
            JobRecord::Full(record)
                if captured.replay_retry
                    && ((record.state == JobState::Failed && record.attempt >= 1)
                        || (record.state == JobState::Paused
                            && !record.paused_by_user
                            && record.attempt >= 1)) =>
            {
                true
            }
            _ => false,
        };
        if !valid_state {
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
    let mut adopted_claim = input.adopted_claim;
    let (prepared, result, release) = loop {
        let attempt_adopted = adopted_claim.take();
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
            attempt_adopted.is_some(),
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
        let result = Box::pin(execute(
            &ingest,
            binding,
            &registry,
            (&snapshot, transfer.as_ref()),
            scratch.take(),
            attempt_adopted,
            &prepared,
            &control,
        ))
        .await;
        let handed_off = matches!(&result, Ok(LocalRunOutcome::HandedOff));
        if handed_off {
            let (detached, calls_result) = prepared.detach_for_handoff().await;
            let release = match detached {
                Ok(Some(detached_route)) => {
                    let sink = control
                        .handoff_route_sink
                        .read()
                        .expect("handoff route sink")
                        .clone();
                    if let Some(sink) = sink {
                        sink(binding.request.key.clone(), detached_route).await;
                    } else {
                        detached_route.cleanup().await;
                    }
                    calls_result
                }
                Ok(None) => calls_result,
                Err(error) => Error::combine(Err(error), calls_result),
            };
            let release = match release {
                Err(error) if error.is_fenced() => Ok(()),
                other => other,
            };
            break (prepared, result, release);
        }
        if let Err(error) = &result {
            prepared.record_provider_failure(error);
        }
        let release = prepared.release().await;
        if control.cancel.is_cancelled()
            && matches!(result, Err(Error::Ingest(weft_ingest::Error::ProviderLost)))
        {
            break (
                prepared,
                withdraw(&ingest, binding)
                    .await
                    .map(LocalRunOutcome::Record),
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
            JobRecord::CompactingUnsuccessful(receipt)
            | JobRecord::CompactedUnsuccessful(receipt) => receipt.attempt,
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
#[allow(clippy::too_many_arguments)]
async fn execute(
    ingest: &IngestRuntime,
    binding: &Binding,
    registry: &PluginRegistry,
    (snapshot, transfer): (&JobRecord, Option<&weft_ingest::jobs::JobTransfer>),
    mut reserved: Option<ScratchReservation>,
    mut adopted_claim: Option<weft_ingest::jobs::JobClaim>,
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
            if adopted_claim.is_some() {
                calls.enter_adopted_window()?;
            } else if let Some(wait) = calls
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
        let started = if let Some(claim) = adopted_claim.as_ref() {
            ingest
                .start_adopted_resumable(
                    claim.clone(),
                    plugin,
                    prepared.callback(),
                    crate::recently_deleted::SUBSCRIBED_MEMBER_EXCLUSION,
                )
                .await
        } else {
            ingest
                .start_resumable(
                    &binding.request.key,
                    plugin,
                    prepared.callback(),
                    crate::recently_deleted::SUBSCRIBED_MEMBER_EXCLUSION,
                )
                .await
        };
        match started {
            Ok(handle) => {
                adopted_claim = None;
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
                if matches!(&outcome, Err(Error::Ingest(weft_ingest::Error::HandedOff))) {
                    return Ok(LocalRunOutcome::HandedOff);
                }
                if !control.wait_for_capacity || !matches!(&outcome, Err(e) if storage_exhausted(e))
                {
                    return normalize(ingest, binding, outcome)
                        .await
                        .map(LocalRunOutcome::Record);
                }
                control.progress.requeue_before_claim();
            }
            Err(weft_ingest::Error::HandedOff) => {
                drop(scratch_guard);
                return Ok(LocalRunOutcome::HandedOff);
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

/// Withdraw a still-unstarted (`Pending, attempt == 0`) replacement job to
/// confirmed `Cancelled(attempt == 0)` and atomically unlink BOTH directions
/// of the replacement relation. Fails closed if withdrawal or status query fails.
pub(super) async fn compensate_pre_claim_replacement(
    store: &ManagementStore,
    ingest: &IngestRuntime,
    original_command_id: &str,
    replacement: &Binding,
) {
    let still_unstarted = matches!(
        ingest.jobs().query(&replacement.request.key).await,
        Ok(JobRecord::Full(snapshot))
            if snapshot.state == JobState::Pending && snapshot.attempt == 0
    );
    if !still_unstarted {
        return;
    }
    let Ok(record) = withdraw(ingest, replacement).await else {
        return;
    };
    let confirmed_cancelled_unstarted = matches!(
        record,
        JobRecord::Full(ref snapshot)
            if snapshot.state == JobState::Cancelled && snapshot.attempt == 0
    );
    if !confirmed_cancelled_unstarted {
        return;
    }
    let _ = store
        .clear_replacement_if_unstarted(original_command_id, &replacement.request.key.command_id)
        .await;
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
    error.interrupted()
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
            false,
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
