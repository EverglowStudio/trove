//! Own submitted start intents across caller cancellation and temporary admission pressure.
use super::*;
use std::{collections::BTreeSet, sync::Weak};
use tokio::sync::{mpsc, oneshot};

pub(super) enum Command {
    Submit(Submit, oneshot::Sender<Result<Job>>),
    Recover(Option<String>, oneshot::Sender<Result<()>>),
}

pub(super) async fn run(
    manager: Weak<Management>,
    stop: CancellationToken,
    mut commands: mpsc::Receiver<Command>,
) -> Result<()> {
    let mut pending = BTreeSet::<String>::new();
    let mut retry = tokio::time::interval(Duration::from_millis(250));
    retry.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            biased;
            _ = stop.cancelled() => return Ok(()),
            _ = retry.tick(), if !pending.is_empty() => {
                let Some(manager) = manager.upgrade() else { return Ok(()) };
                let mut candidates = std::mem::take(&mut pending).into_iter();
                while let Some(id) = candidates.next() {
                    if matches!(manager.admission.lock().expect("management admission").execution_capacity(&id), Err(Error::Capacity)) {
                        pending.insert(id);
                        pending.extend(candidates);
                        break;
                    }
                    let attempt = async {
                        let binding = manager.store.binding(&id).await?;
                        dispatch(&manager, &binding, &mut pending).await
                    }.await;
                    if let Err(error) = attempt {
                        Failure::record(error, "retry_job_admission");
                    }
                }
            }
            command = commands.recv() => {
                let (Some(command), Some(manager)) = (command, manager.upgrade()) else { return Ok(()) };
                match command {
                    Command::Submit(input, reply) => {
                        let result = async {
                            let binding = manager.store.bind_job(input).await?;
                            if binding.start_on_submit {
                                dispatch(&manager, &binding, &mut pending).await?;
                            }
                            manager.job(&binding.request.key.command_id).await
                        }.await;
                        let _ = reply.send(result);
                    }
                    Command::Recover(plugin, reply) => {
                        let result = recover(&manager, plugin.as_deref(), &mut pending).await;
                        let _ = reply.send(result);
                    }
                }
            }
        }
    }
}

async fn recover(
    manager: &Management,
    plugin: Option<&str>,
    pending: &mut BTreeSet<String>,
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
                if plugin.map_or(binding.placement.is_some(), |plugin| {
                    plugin == binding.request.plugin_id
                }) {
                    dispatch(manager, &binding, pending).await?;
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
    pending: &mut BTreeSet<String>,
) -> Result<()> {
    let Some(start) = &binding.recovery_start else {
        return Ok(());
    };
    let id = &binding.request.key.command_id;
    if manager
        .admission
        .lock()
        .expect("management admission")
        .executions
        .get(id)
        .is_some_and(|e| e.done.clone().now_or_never().is_none())
    {
        return Ok(());
    }
    let JobRecord::Full(snapshot) = manager.ingest.jobs().query(&binding.request.key).await? else {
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
    if !(download || tail)
        || download
            && !manager
                .plugins
                .lock()
                .await
                .get(&binding.request.plugin_id)
                .is_some_and(|registered| {
                    registered.handle.manifest().artifact == binding.request.artifact
                })
    {
        return Ok(());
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
    match manager.start_file(start.clone(), processor, false).await {
        Ok(_) => Ok(()),
        Err(Error::Capacity) => {
            pending.insert(id.to_owned());
            Ok(())
        }
        Err(Error::Conflict)
            if manager
                .admission
                .lock()
                .expect("management admission")
                .executions
                .get(id)
                .is_some_and(|e| e.done.clone().now_or_never().is_none()) =>
        {
            Ok(())
        }
        Err(error) => Err(error),
    }
}

#[cfg(test)]
mod tests;
