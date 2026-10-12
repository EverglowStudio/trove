use super::*;
use crate::{
    Error, Failure, Management,
    runtime::{Completion, owned},
};
use futures::FutureExt;
use std::{collections::BTreeMap, sync::Arc};

/// Observer only. Its drop does not cancel the original Management-owned future.
#[derive(Clone)]
pub struct RetentionRun {
    pub(crate) done: Completion<RetentionRecord>,
    cancel: CancellationToken,
    request_digest: String,
    run_id: String,
}
impl RetentionRun {
    /// Identity of this exact admission, stable across observers, never persisted.
    pub fn id(&self) -> &str {
        &self.run_id
    }

    pub async fn wait(&self) -> std::result::Result<RetentionRecord, Failure> {
        self.done.clone().await
    }
    pub fn cancel(&self) {
        self.cancel.cancel();
    }
}

/// In-memory joins in the original admission, not a persistent task queue/owner.
#[derive(Default)]
pub(crate) struct RetentionAdmission {
    pub(crate) runs: BTreeMap<String, RetentionRun>,
}
impl RetentionAdmission {
    pub(crate) fn active(&self) -> usize {
        self.runs
            .values()
            .filter(|r| r.done.clone().now_or_never().is_none())
            .count()
    }
}

impl Management {
    /// Capture only this accepted completion. A replaced/evicted/restarted run
    /// cannot be acknowledged by another Ensure or by a historical SQL row.
    pub fn retention_run(&self, request: &RetentionRequest, run_id: &str) -> Result<RetentionRun> {
        request.validate()?;
        crate::store::uuid(run_id)?;
        if request.target_node_id != self.store.node_id {
            return Err(Error::Conflict);
        }
        let key = request.key().storage_key()?;
        let digest = request.digest()?;
        let admission = self.admission.lock().expect("management admission");
        let run = admission.retentions.runs.get(&key).ok_or(Error::NotFound)?;
        if run.id() != run_id {
            return Err(Error::NotFound);
        }
        if run.request_digest != digest {
            return Err(Error::Conflict);
        }
        Ok(run.clone())
    }

    /// Exact-request cancellation for a remote Host adapter. No new work starts
    /// when the in-memory run is absent after a restart.
    pub async fn cancel_retention(&self, request: &RetentionRequest) -> Result<RetentionRecord> {
        request.validate()?;
        if request.target_node_id != self.store.node_id {
            return Err(Error::Conflict);
        }
        let key = request.key().storage_key()?;
        let digest = request.digest()?;
        let run = self
            .admission
            .lock()
            .expect("management admission")
            .retentions
            .runs
            .get(&key)
            .cloned();
        if let Some(run) = run {
            if run.request_digest != digest {
                return Err(Error::Conflict);
            }
            run.cancel();
            return run.wait().await.map_err(|e| e.cause);
        }
        let record = self.store.retention(&request.key()).await?;
        if record.request != *request {
            return Err(Error::Conflict);
        }
        Ok(record)
    }

    pub fn start_retention(
        &self,
        request: RetentionRequest,
        worker: Arc<dyn RetentionWorker>,
        file_use: weft_core::files::FileUse,
    ) -> Result<RetentionRun> {
        request.validate()?;
        if request.target_node_id != self.store.node_id {
            return Err(Error::Conflict);
        }
        let key = request.key().storage_key()?;
        let digest = request.digest()?;
        let mut admission = self.admission.lock().expect("management admission");
        if admission.closed {
            return Err(Error::Closed);
        }
        if let Some(previous) = admission.retentions.runs.get(&key) {
            if previous.request_digest != digest {
                return Err(Error::Conflict);
            }
            if previous.done.clone().now_or_never().is_none() {
                return Ok(previous.clone());
            }
        }
        // Reuse the original execution capacity. Completed observers are evicted
        // here; durable history belongs solely to the retention row.
        admission
            .retentions
            .runs
            .retain(|_, r| r.done.clone().now_or_never().is_none());
        admission.execution_capacity(&key)?;
        let cancel = CancellationToken::new();
        let run = RetentionRun {
            done: owned(
                run(
                    self.store.clone(),
                    request,
                    worker,
                    cancel.clone(),
                    self.stop.clone(),
                    file_use,
                ),
                "ensure_retention",
                &self.logging,
                self.first_failure.clone(),
            ),
            cancel,
            request_digest: digest,
            run_id: uuid::Uuid::new_v4().to_string(),
        };
        admission.retentions.runs.insert(key, run.clone());
        Ok(run)
    }

    pub(crate) async fn close_retentions(&self) {
        let runs = self
            .admission
            .lock()
            .expect("management admission")
            .retentions
            .runs
            .values()
            .cloned()
            .collect::<Vec<_>>();
        for run in runs {
            // Management::close already signalled the common shutdown token.
            if let Err(error) = run.wait().await {
                let mut failure = self.first_failure.lock().expect("management failure");
                if failure.is_none() {
                    *failure = Some(error);
                }
            }
        }
    }
}

async fn run(
    store: ManagementStore,
    request: RetentionRequest,
    worker: Arc<dyn RetentionWorker>,
    cancel: CancellationToken,
    shutdown: CancellationToken,
    file_use: weft_core::files::FileUse,
) -> Result<RetentionRecord> {
    // The original owned future captures this before its first poll, including
    // the initial SQL queue wait and the final error/cleanup recording below.
    let _file_use = file_use;
    // These started SQL calls are deliberately awaited without a cancellation
    // select. Even a lost observer cannot leave an admitted transaction detached.
    let record = store.ensure_retention_intent(request).await?;
    let record = store
        .record_retention(&record, RetentionPhase::Receiving, None)
        .await?;
    match worker
        .retain(store.clone(), record.clone(), cancel, shutdown)
        .await
    {
        Ok(done) => {
            if done.request != record.request {
                return Err(Error::Conflict);
            }
            done.current_receipt()?;
            Ok(done)
        }
        Err(error) => {
            let settle = async {
                let current = store.retention(&record.request.key()).await?;
                // An already committed receipt wins over an outer cancel/error.
                if current.phase == RetentionPhase::Retained {
                    return Ok(current);
                }
                let failure = RetentionFailure::from_error(&error);
                let phase = if failure == RetentionFailure::Cancelled {
                    RetentionPhase::Cancelled
                } else {
                    RetentionPhase::Failed
                };
                store.record_retention(&current, phase, Some(failure)).await
            }
            .await;
            match settle {
                Ok(current) if current.phase == RetentionPhase::Retained => Ok(current),
                Ok(_) => Err(error),
                Err(cleanup) => Error::combine(Err(error), Err(cleanup)),
            }
        }
    }
}
