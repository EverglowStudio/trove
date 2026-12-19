use super::*;
use crate::runtime::scheduler::{ProjectionFailure, publications::Publications};
use weft_ingest::jobs::{JobRecord, JobState};

impl Worker {
    pub(super) async fn publish(
        &self,
        input: PublishOperation,
        input_digest: wire::Digest,
    ) -> Result<OperationReceipt> {
        let source = self.store.external_plan(input.operation_id).await?;
        let selection: wire::SelectedMaterial = crate::external::codec::decode(&source.selection)?;
        let delegated_owner =
            crate::external::codec::selection_delegated_owner(&selection, &source.provider)?;
        let (view_provider, view_artifact) = match delegated_owner.as_ref() {
            Some(owner) if owner.provider != source.provider => (
                owner.provider.as_str(),
                selection.origin.provider.artifact.as_str(),
            ),
            _ => (source.provider.as_str(), source.artifact.as_str()),
        };
        let view = self
            .plugins
            .lock()
            .await
            .version(view_provider, view_artifact)
            .and_then(|plugin| plugin.metadata.view.clone());
        let mut plan = self
            .store
            .external_publication_plan(&input, input_digest, view)
            .await?;
        let key = store::job_key(&input.command_id.to_string())?;
        if plan.request.key != key {
            return Err(Error::Conflict);
        }
        if plan.completed.is_some()
            || plan
                .job
                .as_ref()
                .is_some_and(|job| job.state() == JobState::Failed)
        {
            return self.store.external_command(input.command_id).await;
        }
        if let Some(root) = plan.request.expected_root.as_ref() {
            self.store
                .reserve_publication_owner(
                    self.ingest.jobs(),
                    &plan.request,
                    plan.owner.as_ref(),
                    root,
                )
                .await?;
        }
        let mut record = self.ingest.submit(plan.request.clone()).await?;
        if record.key() != &key || record.request_digest() != plan.request.digest()? {
            return Err(Error::Conflict);
        }
        if !matches!(
            record.state(),
            JobState::Completed | JobState::Cancelled | JobState::Failed
        ) {
            if self.cancel.is_cancelled()
                || self
                    .store
                    .external_plan(input.operation_id)
                    .await?
                    .cancel_requested
            {
                record = self.ingest.cancel_and_wait(&key).await?;
            } else {
                check_download(&self.download_admission).await?;
                let row = self.store.external_plan(input.operation_id).await?;
                let lease: Arc<Mutex<Option<RoutePermit>>> = Arc::new(Mutex::new(None));
                let retained = lease.clone();
                let worker = self.clone();
                let route = input.route.clone();
                let additional = input.context.clone();
                let (revoked_tx, mut revoked_rx) =
                    tokio::sync::watch::channel(None::<CancellationToken>);
                let preparation_error = Arc::new(Mutex::new(None::<Error>));
                let error_slot = preparation_error.clone();
                let entered = Arc::new(std::sync::atomic::AtomicBool::new(false));
                let preparation: weft_ingest::ContextPreparation =
                    Arc::new(move |attempt, stopped| {
                        let worker = worker.clone();
                        let row = row.clone();
                        let route = route.clone();
                        let additional = additional.clone();
                        let retained = retained.clone();
                        let revoked_tx = revoked_tx.clone();
                        let error_slot = error_slot.clone();
                        let entered = entered.clone();
                        async move {
                            if entered.swap(true, std::sync::atomic::Ordering::AcqRel) {
                                return Err(connectrpc::ConnectError::failed_precondition(
                                    "duplicate context preparation",
                                ));
                            }
                            let (bytes, permit) = worker
                                .prepare(&row, &route, &additional, attempt.invocation(), stopped)
                                .await
                                .map_err(|error| {
                                    let code = error.code();
                                    *error_slot.lock().expect("external preparation error") =
                                        Some(error);
                                    connectrpc::ConnectError::new(
                                        code,
                                        "external context preparation failed",
                                    )
                                })?;
                            // There is one callback per original durable claim. The
                            // route remains owned here through the full RunHandle.
                            let cancellation = permit.cancellation();
                            let mut saved = retained.lock().expect("external route");
                            *saved = Some(permit);
                            drop(saved);
                            revoked_tx.send_replace(Some(cancellation));
                            Ok(bytes)
                        }
                        .boxed()
                    });
                let running = async {
                    let _scratch_guard = match &self.scratch_admission {
                        Some(scratch) => {
                            let bytes = scratch.reservation_for_request(&plan.request);
                            let never_pause = CancellationToken::new();
                            match scratch
                                .acquire(bytes, &self.cancel, &never_pause, &self.cancel)
                                .await
                            {
                                Ok(guard) => Some(guard),
                                Err(
                                    ScratchWaitError::Cancelled
                                    | ScratchWaitError::Paused
                                    | ScratchWaitError::Closed,
                                ) => {
                                    return self
                                        .ingest
                                        .cancel_and_wait(&key)
                                        .await
                                        .map_err(Error::from);
                                }
                                Err(ScratchWaitError::ExceedsBudget) => {
                                    return Err(Error::Capacity);
                                }
                                Err(ScratchWaitError::Io(error)) => {
                                    return Err(Error::Io(Arc::new(error)));
                                }
                                Err(ScratchWaitError::Worker(error)) => {
                                    return Err(Error::Worker(Arc::new(error)));
                                }
                            }
                        }
                        None => None,
                    };
                    // Resolve the live plugin AFTER scratch admission so waiting operations
                    // pick up any plugin respawn that occurred during the wait.
                    let row = self.store.external_plan(input.operation_id).await?;
                    let client = self.bound_client(&row.provider, Some(&row.artifact)).await?;
                    self.descriptor(&row, &client)?;
                    let handle = self
                        .ingest
                        .start_with_context(&key, client.handle().clone(), preparation)
                        .await?;
                    let revoked = async {
                        loop {
                            let token = revoked_rx.borrow().clone();
                            if let Some(token) = token { token.cancelled().await; return; }
                            if revoked_rx.changed().await.is_err() { std::future::pending::<()>().await; }
                        }
                    };
                    let result = tokio::select! { biased;
                        _ = self.cancel.cancelled() => {
                            let stopped = self.ingest.cancel_and_wait(&key).await.map(|_| ()).map_err(Error::from);
                            Error::combine(handle.wait().await.map_err(Error::from), stopped)
                        }
                        _ = revoked => {
                            let stopped = self.ingest.cancel_and_wait(&key).await.map(|_| ()).map_err(Error::from);
                            Error::combine(handle.wait().await.map_err(Error::from), stopped)
                        }
                        value = handle.wait() => value.map_err(Error::from),
                    };
                    result.map(|snapshot| JobRecord::Full(Box::new(snapshot)))
                }.await;
                let cause = preparation_error
                    .lock()
                    .expect("external preparation error")
                    .take();
                let running = match cause {
                    Some(cause) => Error::combine(Err(cause), running.map(|_| ())),
                    None => running,
                };
                let permit = lease.lock().expect("external route").take();
                let release = match permit {
                    Some(permit) => permit.release().await.map_err(Error::from),
                    None => Ok(()),
                };
                record = match Error::combine(running, release) {
                    Ok(record) => record,
                    Err(error) => {
                        // Ingest may have committed Failed before returning the run error.
                        // Keep that error primary even if saving the receipt also fails.
                        let saved = self.save_failed_publication(input.operation_id, plan).await;
                        return Error::combine(Err(error), saved);
                    }
                };
            }
        }
        plan.job = Some(record.clone());
        match record {
            JobRecord::Full(snapshot) if snapshot.state == JobState::Completed => {
                if snapshot.targets != 1
                    || snapshot.request.expected_root != plan.request.expected_root
                {
                    return Err(Error::Conflict);
                }
                let root = snapshot.root_target.as_deref().ok_or(Error::Schema)?;
                if self.store.has_catalog() {
                    let library = self.store.library(&snapshot.request.space.workspace_id)?;
                    Publications::with_delegated_owner(
                        &self.store,
                        &self.platform,
                        plan.view.clone(),
                        plan.owner.clone(),
                    )
                    .with_projection_lock(
                        self.projection_lock(&snapshot.request.space.workspace_id),
                    )
                    .drain_with_retry(
                        &library,
                        self.ingest.jobs(),
                        &snapshot.request,
                        &self.shutdown,
                    )
                    .await
                    .map_err(ProjectionFailure::into_error)?;
                }
                let target = self.ingest.jobs().target(&key, root).await?;
                plan.proof = Some(target);
                // Save the original target's receipt/source/intent/edge before
                // compacting any weft-ingest details. Latest object state is not proof.
                self.store
                    .external_publication_saved(input.operation_id, &plan, false)
                    .await?;
                plan.completed = Some(self.ingest.compact_completed(&key).await?);
            }
            JobRecord::Compacting(_) => {
                if plan.proof.is_none() {
                    return Err(Error::Schema);
                }
                plan.completed = Some(self.ingest.compact_completed(&key).await?);
            }
            JobRecord::Compacted(completed) => {
                if plan.proof.is_none() {
                    return Err(Error::Schema);
                }
                plan.completed = Some(completed);
            }
            _ => {}
        }
        let finished = plan.completed.is_some()
            || plan
                .job
                .as_ref()
                .is_some_and(|job| matches!(job.state(), JobState::Cancelled | JobState::Failed));
        self.store
            .external_publication_saved(input.operation_id, &plan, finished)
            .await
    }

    async fn save_failed_publication(
        &self,
        operation_id: Uuid,
        mut plan: OperationPublication,
    ) -> Result<()> {
        let job = self.ingest.jobs().query(&plan.request.key).await?;
        if job.key() != &plan.request.key || job.request_digest() != plan.request.digest()? {
            return Err(Error::Conflict);
        }
        if job.state() == JobState::Failed {
            plan.job = Some(job);
            self.store
                .external_publication_saved(operation_id, &plan, true)
                .await?;
        }
        Ok(())
    }
}
