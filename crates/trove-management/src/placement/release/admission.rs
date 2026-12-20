//! Included as runtime::release_admission to reuse its original private owner.
use super::*;
use crate::placement::{PlacementKey, release::ReleaseWorker};
use weft_core::files::FileUse;

impl Management {
    /// Explicit continuation of the same command after its previous owned join.
    /// No weft-ingest submit, provider retry, route, remux, new queue or task ID is made.
    pub async fn start_release(
        &self,
        key: &PlacementKey,
        work: (Arc<dyn ReleaseWorker>, FileUse),
    ) -> Result<Execution> {
        let _work = self.admit_work()?;
        let placement = self.store.placement(key).await?;
        if placement.artifact().is_none() {
            return Err(Error::Conflict);
        }
        let binding = self.store.binding(&key.job.command_id).await?;
        let (record, transfer) = self.ingest.jobs().query_with_transfer(&key.job).await?;
        if record.state() != JobState::Completed {
            return Err(Error::Evidence(
                "release requires a completed original publication",
            ));
        }
        let mut job = job_wire(&binding, &record, Some(&transfer))?;
        populate_job_display_meta(&self.store, &binding, &mut job).await;
        let store = self.store.clone();
        let platform = self.platform.clone();
        let cancel = CancellationToken::new();
        let progress = progress::ProgressState::new(&key.job, &key.execution_node_id);
        progress.durable(&record);
        let shutdown = self.stop.clone();
        let owned_cancel = cancel.clone();
        let mut admission = self.admission.lock().expect("management admission");
        if admission.closed {
            return Err(Error::Closed);
        }
        if admission
            .executions
            .get(&key.job.command_id)
            .is_some_and(|e| e.done.completed().is_none())
        {
            return Err(Error::Conflict);
        }
        admission.execution_capacity(&key.job.command_id)?;
        let execution = Execution {
            recovered_placement: None,
            done: owned(
                async move {
                    let (worker, file_use) = work;
                    worker
                        .release(store, platform, placement, file_use, owned_cancel, shutdown)
                        .await?;
                    Ok(job)
                },
                "release_placement",
                &self.logging,
                self.failures.clone(),
            ),
            cancel,
            pause: CancellationToken::new(),
            progress,
            handed_off: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        };
        admission
            .executions
            .insert(key.job.command_id.clone(), execution.clone());
        Ok(execution)
    }
}
