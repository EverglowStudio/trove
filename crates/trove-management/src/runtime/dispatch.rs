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
}

pub(super) enum Command {
    Submit(Submit, oneshot::Sender<Result<Job>>, TaskTrackerToken),
    Recover(Recovery, oneshot::Sender<Result<()>>, TaskTrackerToken),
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
                        dispatch(&manager, &binding, None, &mut pending, false).await
                    }.await;
                    if let Err(error) = attempt {
                        Failure::record(error, "retry_job_admission");
                    }
                }
            }
            command = commands.recv() => {
                let (Some(command), Some(manager)) = (command, manager.upgrade()) else { return Ok(()) };
                match command {
                    Command::Submit(input, reply, _work) => {
                        let result = async {
                            let (binding, record) = manager.store.bind_job(input).await?;
                            if binding.start_on_submit {
                                dispatch(&manager, &binding, Some(&record), &mut pending, false).await?;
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
) -> Result<()> {
    let mut after = String::new();
    loop {
        let page = manager.store.binding_ids(&after, 128).await?;
        let Some(last) = page.last() else {
            return Ok(());
        };
        after.clone_from(last);
        for id in page {
            let result = async {
                let binding = manager.store.binding(&id).await?;
                let selected = match recovery {
                    Recovery::Plugin(id) => id == &binding.request.plugin_id,
                    Recovery::Placement => binding.placement.is_some(),
                    Recovery::Restored(ids) => ids.contains(&binding.request.plugin_id),
                };
                if selected {
                    dispatch(
                        manager,
                        &binding,
                        None,
                        pending,
                        matches!(recovery, Recovery::Restored(_)),
                    )
                    .await?;
                }
                Ok(())
            }
            .await;
            if let Err(error) = result {
                Failure::record(error, "recover_job");
            }
        }
    }
}

async fn dispatch(
    manager: &Management,
    binding: &Binding,
    submitted: Option<&JobRecord>,
    pending: &mut BTreeMap<String, TaskTrackerToken>,
    restored: bool,
) -> Result<()> {
    if binding.request.incremental.is_some() {
        return Ok(());
    }
    let id = &binding.request.key.command_id;
    if manager
        .admission
        .lock()
        .expect("management admission")
        .executions
        .get(id)
        .is_some_and(|e| e.done.completed().is_none())
    {
        return Ok(());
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
        return Ok(());
    };
    // A File may commit ahead of its Catalog acknowledgement. Recovery reads
    // these exact receipts even when a capture has no restartable selectors.
    if manager.store.has_catalog()
        && (snapshot.state.is_terminal() || snapshot.state == JobState::Paused)
        && (snapshot.published_files > 0
            || !manager
                .ingest
                .jobs()
                .pending_projections(&binding.request.key, "", 1)
                .await?
                .is_empty())
    {
        let library = manager.store.library(&binding.request.space.workspace_id)?;
        manager
            .publication_consumer(binding)
            .await
            .drain(&library, manager.ingest.jobs(), &binding.request)
            .await
            .map_err(ProjectionFailure::into_error)?;
    }
    let Some(start) = &binding.recovery_start else {
        return Ok(());
    };
    if snapshot.paused_by_user {
        return Ok(());
    }
    let download = matches!(snapshot.state, JobState::Pending | JobState::Paused);
    let tail = snapshot.state == JobState::Completed
        && binding
            .placement
            .as_ref()
            .is_some_and(|p| p.artifact().is_none());
    if !(download || tail) {
        return Ok(());
    }
    // Missing generations keep their original intent. One unavailable
    // release must not prevent unrelated recoveries or management startup.
    if download {
        // Startup has already attempted each pinned generation once. Do not
        // multiply a failed handshake timeout by the number of waiting jobs.
        if restored {
            if !manager.binding_resident(binding).await {
                return Ok(());
            }
        } else if manager.ensure_binding_generation(binding).await.is_err() {
            return Ok(());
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
            return Ok(());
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
        Ok(_) => Ok(()),
        Err(e) if matches!(e, Error::Capacity) || storage_exhausted(&e) => {
            // Capacity retries can belong to a paused attempt or a processing
            // tail with no pending SQL row. Retain ownership between turns.
            pending.insert(id.to_owned(), manager.continue_work()?);
            Ok(())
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
            Ok(())
        }
        Err(error) => Err(error),
    }
}

#[cfg(test)]
mod tests;
