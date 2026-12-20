//! Own submitted start intents across caller cancellation and temporary admission pressure.
use super::scheduler::ProjectionFailure;
use super::*;
use std::{
    ops::Bound::{Excluded, Unbounded},
    sync::Weak,
};
use tokio::sync::{mpsc, oneshot};

pub(super) enum Recovery {
    Plugin(String),
    Placement,
    Restored(std::collections::BTreeSet<String>),
    Adopted,
}

pub(super) enum Command {
    Submit(Submit, oneshot::Sender<Result<Job>>, TaskTrackerToken),
    Recover(Recovery, oneshot::Sender<Result<u64>>, TaskTrackerToken),
}

pub(super) async fn run(
    manager: Weak<Management>,
    stop: CancellationToken,
    mut commands: mpsc::Receiver<Command>,
) -> Result<()> {
    let mut pending = BTreeMap::<String, TaskTrackerToken>::new();
    let mut cursor = String::new();
    let mut retry = tokio::time::interval(Duration::from_secs(1));
    retry.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            _ = stop.cancelled() => return Ok(()),
            _ = retry.tick(), if !pending.is_empty() => {
                let Some(manager) = manager.upgrade() else { return Ok(()) };
                // Under a common storage shortage, still give a terminal or processing
                // replay a turn. Bound PG work before returning to the command channel.
                let low = check_download(&manager.download_admission).await
                    .is_err_and(|e| storage_exhausted(&e));
                let batch = if low { 1 } else { 8 };
                for _ in 0..pending.len().min(batch) {
                    let id = pending.range::<String, _>((Excluded(&cursor), Unbounded)).next()
                        .or_else(|| pending.first_key_value()).expect("nonempty retry batch").0.clone();
                    if matches!(manager.admission.lock().expect("management admission").execution_capacity(&id), Err(Error::Capacity)) {
                        break;
                    }
                    cursor.clone_from(&id);
                    let _work = pending.remove(&id);
                    let attempt = async {
                        let binding = manager.store.binding(&id).await?;
                        dispatch(&manager, &binding, None, &mut pending, None, None).await.map(|_| ())
                    }.await;
                    if let Err(error) = attempt
                        && !error.is_fenced()
                    {
                        Failure::record(error, "retry_job_admission");
                    }
                }
            }
            command = commands.recv() => {
                let (Some(command), Some(manager)) = (command, manager.upgrade()) else { return Ok(()) };
                match command {
                    Command::Submit(input, reply, _work) => {
                        let result = async {
                            let frozen_view = manager.resolve_submit_frozen_view(&input).await;
                            let (binding, record) = manager
                                .store
                                .bind_job_with_frozen_view(input, frozen_view)
                                .await?;
                            if binding.start_on_submit {
                                dispatch(&manager, &binding, Some(&record), &mut pending, None, None).await?;
                            }
                            let (record, transfer) = manager
                                .ingest
                                .jobs()
                                .query_with_transfer(&binding.request.key)
                                .await?;
                            manager
                                .job_receipt(&binding, &record, Some(&transfer))
                                .await
                        }
                        .await;
                        let _ = reply.send(result);
                    }
                    Command::Recover(plugin, reply, _work) => {
                        let result = recover(&manager, &plugin, &mut pending).await;
                        let _ = reply.send(result);
                    }
                }
            }
        }
    }
}

async fn recover(
    manager: &Management,
    recovery: &Recovery,
    pending: &mut BTreeMap<String, TaskTrackerToken>,
) -> Result<u64> {
    let filter = match recovery {
        Recovery::Plugin(id) => store::jobs::RecoverySqlFilter::Plugin(id),
        Recovery::Placement => store::jobs::RecoverySqlFilter::Placement,
        Recovery::Restored(ids) => store::jobs::RecoverySqlFilter::Restored(ids),
        Recovery::Adopted => store::jobs::RecoverySqlFilter::Adopted,
    };
    let adopted_claim_ids = manager.adopted_claim_ids();
    let has_catalog = manager.store.has_catalog();
    let mut after = String::new();
    let mut recovered = 0u64;
    // Track unavailable generations across this recovery pass so a broken
    // release is attempted at most once instead of multiplying timeouts per job.
    let mut failed_generations = std::collections::BTreeSet::<(String, String, String)>::new();
    loop {
        if manager.is_epoch_stopped() {
            return Ok(recovered);
        }
        let (page, next) = manager
            .store
            .recoverable_bindings_page_with_adopted(
                &after,
                store::MAX_PAGE,
                filter,
                has_catalog,
                &adopted_claim_ids,
            )
            .await?;
        for item in page {
            if manager.is_epoch_stopped() {
                return Ok(recovered);
            }
            let result = async {
                let recoverable = item?;
                let id = &recoverable.binding.request.key.command_id;
                if manager.store.is_command_adopted(id) && !manager.has_adopted_claim(id) {
                    return Ok(false);
                }
                dispatch(
                    manager,
                    &recoverable.binding,
                    None,
                    pending,
                    Some(recoverable.has_pending_projections),
                    Some(&mut failed_generations),
                )
                .await
            }
            .await;
            match result {
                Ok(true) => recovered += 1,
                Ok(false) => {}
                Err(error) if error.is_fenced() => return Ok(recovered),
                Err(error) => {
                    Failure::record(error, "recover_job");
                }
            }
        }
        let Some(cursor) = next else {
            return Ok(recovered);
        };
        after = cursor;
    }
}

async fn dispatch(
    manager: &Management,
    binding: &Binding,
    submitted: Option<&JobRecord>,
    pending: &mut BTreeMap<String, TaskTrackerToken>,
    known_pending_projections: Option<bool>,
    failed_generations: Option<&mut std::collections::BTreeSet<(String, String, String)>>,
) -> Result<bool> {
    if binding.request.incremental.is_some() {
        return Ok(false);
    }
    let id = &binding.request.key.command_id;
    let has_adopted_claim = manager.has_adopted_claim(id);
    if manager.store.is_command_adopted(id) && !has_adopted_claim {
        return Ok(false);
    }
    if manager
        .admission
        .lock()
        .expect("management admission")
        .executions
        .get(id)
        .is_some_and(|e| e.done.completed().is_none())
    {
        return Ok(false);
    }
    // An unclaimed initial row has no transfer history. Readmission restores
    // the actual counters and state from a single versioned row.
    let previous = match submitted {
        Some(record @ JobRecord::Full(job)) if job.attempt == 0 && job.revision == 1 => {
            (record.clone(), weft_ingest::jobs::JobTransfer::default())
        }
        _ => {
            manager
                .ingest
                .jobs()
                .query_with_transfer(&binding.request.key)
                .await?
        }
    };
    let JobRecord::Full(snapshot) = &previous.0 else {
        return Ok(false);
    };
    let mut did_work = false;
    // A File may commit ahead of its Catalog acknowledgement. Recovery reads
    // these exact receipts even when a capture has no restartable selectors.
    if manager.store.has_catalog()
        && (snapshot.state.is_terminal() || snapshot.state == JobState::Paused)
    {
        let has_pending = match known_pending_projections {
            Some(false) => false,
            _ => !manager
                .ingest
                .jobs()
                .pending_projections(&binding.request.key, "", 1)
                .await?
                .is_empty(),
        };
        if has_pending {
            let repair_lock = manager.projection_repair_lock(id);
            let _repair_guard = repair_lock.lock().await;
            let library = manager.store.library(&binding.request.space.workspace_id)?;
            match manager.publication_consumer_checked(binding).await {
                Ok(mut publications) => {
                    let active_stop = manager.current_active_token();
                    if let Err(failure) = publications
                        .drain_with_retry(
                            &library,
                            manager.ingest.jobs(),
                            &binding.request,
                            &active_stop,
                        )
                        .await
                        && !matches!(failure, ProjectionFailure::BodyConflict(_))
                    {
                        return Err(failure.into_error());
                    }
                    did_work = true;
                }
                Err(Error::NotFound) => {
                    tracing::warn!(
                        target: "trove::management",
                        job_id = %id,
                        provider_id = %binding.request.plugin_id,
                        artifact = %binding.request.artifact,
                        "leaving legacy unprojected targets pending during recovery because binding view is not frozen and pinned plugin artifact is unavailable"
                    );
                    let _ = manager
                        .store
                        .set_job_diagnostic(id, Some("projection_view_unverified"))
                        .await;
                }
                Err(error) => return Err(error),
            }
        }
    }
    if snapshot.paused_by_user || binding.replaced_by_command_id.is_some() {
        return Ok(did_work);
    }
    if let Some(original) = binding.replaces_command_id.as_deref()
        && manager
            .admission
            .lock()
            .expect("management admission")
            .retry_in_flight
            .contains(original)
    {
        return Ok(did_work);
    }
    let replay_capture = if binding.recovery_start.is_none()
        && ((snapshot.state == JobState::Pending && snapshot.attempt == 0)
            || (snapshot.state == JobState::Paused
                && !snapshot.paused_by_user
                && snapshot.attempt >= 1))
    {
        binding.capture_replay.as_ref()
    } else {
        None
    };
    let Some(start) = &binding.recovery_start else {
        let Some(spec) = replay_capture else {
            return Ok(did_work);
        };
        let gen_key = (
            binding.executor.clone(),
            binding.request.plugin_id.clone(),
            binding.request.artifact.clone(),
        );
        if failed_generations
            .as_ref()
            .is_some_and(|failed| failed.contains(&gen_key))
        {
            return Ok(did_work);
        }
        if manager.ensure_binding_generation(binding).await.is_err() {
            if let Some(failed) = failed_generations {
                failed.insert(gen_key);
            }
            return Ok(did_work);
        }
        let (captured, resolved_route) = super::capture::Input::from_replay_spec(spec, None)?;
        let start = Start {
            command_id: id.to_owned(),
            anonymous: true,
            route: Some(resolved_route.to_route_choice()).into(),
            return_on_admission: false,
            ..Default::default()
        };
        return match manager
            .start_file_with_capture(
                start,
                Some(captured),
                Some(spec.clone()),
                None,
                Some(binding.clone()),
                Some(execution::DispatchedJob {
                    previous,
                    scratch: None,
                }),
                None,
            )
            .await
        {
            Ok(_) => Ok(true),
            Err(e) if matches!(e, Error::Capacity) || storage_exhausted(&e) => {
                pending.insert(id.to_owned(), manager.continue_work()?);
                Ok(did_work)
            }
            Err(Error::Conflict)
                if manager
                    .admission
                    .lock()
                    .expect("management admission")
                    .executions
                    .get(id)
                    .is_some_and(|e| e.done.completed().is_none()) =>
            {
                Ok(did_work)
            }
            Err(error) => Err(error),
        };
    };
    let download = matches!(snapshot.state, JobState::Pending | JobState::Paused)
        || (snapshot.state == JobState::Running && has_adopted_claim);
    let tail = snapshot.state == JobState::Completed
        && binding
            .placement
            .as_ref()
            .is_some_and(|p| p.artifact().is_none());
    if !(download || tail) {
        return Ok(did_work);
    }
    // Missing generations keep their original intent. One unavailable
    // release must not prevent unrelated recoveries or management startup.
    if download {
        let gen_key = (
            binding.executor.clone(),
            binding.request.plugin_id.clone(),
            binding.request.artifact.clone(),
        );
        if failed_generations
            .as_ref()
            .is_some_and(|failed| failed.contains(&gen_key))
        {
            return Ok(did_work);
        }
        // Historical recovery bindings stay `"stored"` at boot until an
        // actively recoverable job actually needs them, then load on demand.
        if manager.ensure_binding_generation(binding).await.is_err() {
            if let Some(failed) = failed_generations {
                failed.insert(gen_key);
            }
            return Ok(did_work);
        }
    }
    let processor = if let Some(placement) = &binding.placement {
        let ready = manager
            .placement_recovery
            .lock()
            .expect("placement recovery")
            .as_ref()
            .and_then(|prepare| prepare(placement));
        let Some((processor, files)) = ready else {
            return Ok(did_work);
        };
        let guard = files
            .acquire_use()
            .await
            .map_err(|error| Error::Ingest(weft_ingest::Error::Cas(Arc::new(error))))?;
        Some((processor, guard))
    } else {
        None
    };
    match manager
        .start_file(
            start.clone(),
            processor,
            Some(binding.clone()),
            Some(execution::DispatchedJob {
                previous,
                scratch: None,
            }),
        )
        .await
    {
        Ok(_) => Ok(true),
        Err(e) if matches!(e, Error::Capacity) || storage_exhausted(&e) => {
            // Capacity retries can belong to a paused attempt or a processing
            // tail with no pending SQL row. Retain ownership between turns.
            pending.insert(id.to_owned(), manager.continue_work()?);
            Ok(true)
        }
        Err(Error::Conflict)
            if manager
                .admission
                .lock()
                .expect("management admission")
                .executions
                .get(id)
                .is_some_and(|e| e.done.completed().is_none()) =>
        {
            Ok(did_work)
        }
        Err(error) => Err(error),
    }
}

impl Management {
    pub(crate) async fn resolve_submit_frozen_view(
        &self,
        submit: &Submit,
    ) -> Option<(String, Option<ProviderViewSpec>)> {
        let record = self
            .store
            .get(Key {
                kind: "source".into(),
                id: submit.source_id.clone(),
                ..Default::default()
            })
            .await
            .ok()?;
        let record::Value::Source(source) = record.value? else {
            return None;
        };
        if source.provider == "weft.local-import" {
            let artifact = if !submit.artifact.is_empty() {
                submit.artifact.clone()
            } else {
                let plugins = self.plugins.lock().await;
                plugins
                    .current
                    .get(&source.provider)
                    .map(|r| r.handle.manifest().artifact.clone())?
            };
            return Some((artifact, None));
        }
        let plugins = self.plugins.lock().await;
        let registered = if !submit.artifact.is_empty() {
            plugins.version(&source.provider, &submit.artifact)?
        } else {
            plugins.current.get(&source.provider)?
        };
        Some((
            registered.handle.manifest().artifact.clone(),
            registered.metadata.view.clone(),
        ))
    }
}

#[cfg(test)]
mod tests;
