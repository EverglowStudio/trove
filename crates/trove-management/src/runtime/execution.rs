use super::*;
use weft_core::routes::{AcquireRoute, RouteEndpoint, RoutePermit, RouteSelection};

pub(super) struct Control {
    pub(super) shutdown: CancellationToken,
    pub(super) cancel: CancellationToken,
}

struct Input {
    start: Start,
    captured: Option<super::capture::Input>,
}

impl Management {
    /// Admission owns the complete future, including route acquisition/release.
    /// Credentials are read afresh inside each explicitly requested attempt.
    pub async fn start(&self, mut request: Start) -> Result<Execution> {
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
            store::json_context(&request.context_json)?;
        }
        let binding = self.store.binding(&request.command_id).await?;
        if let Some(input) = &captured {
            input.check_binding(&self.store, &binding).await?;
        }
        let plugin = self.plugin(&binding.request.plugin_id).await?;
        if captured.is_some()
            && (plugin.manifest().plugin_id != binding.request.plugin_id
                || plugin.manifest().artifact != binding.request.artifact)
        {
            return Err(Error::Conflict);
        }
        let store = self.store.clone();
        let ingest = self.ingest.clone();
        let routes = self.routes.clone();
        let cancel = CancellationToken::new();
        let control = Control {
            shutdown: self.stop.clone(),
            cancel: cancel.clone(),
        };
        let mut admission = self.admission.lock().expect("management admission");
        if admission.closed {
            return Err(Error::Closed);
        }
        if admission
            .executions
            .get(&request.command_id)
            .is_some_and(|e| e.done.clone().now_or_never().is_none())
        {
            return Err(Error::Conflict);
        }
        if captured.is_some()
            && let Some(previous) = admission.executions.get(&request.command_id)
        {
            match previous.done.clone().now_or_never() {
                Some(Ok(job)) if matches!(job.state.as_str(), "completed" | "cancelled") => {
                    return Ok(previous.clone());
                }
                _ => return Err(Error::Conflict),
            }
        }
        admission.execution_capacity(&request.command_id)?;
        let id = request.command_id.clone();
        let execution = Execution {
            done: owned(
                run(
                    store,
                    ingest,
                    routes,
                    plugin,
                    binding,
                    Input {
                        start: request,
                        captured,
                    },
                    control,
                ),
                "run_job",
                &self.logging,
                self.first_failure.clone(),
            ),
            cancel,
        };
        admission.executions.insert(id, execution.clone());
        Ok(execution)
    }

    /// Signal before awaiting SQL. The owning execution submits and withdraws in
    /// order, so NotFound can never discard a delayed submission's cancellation.
    pub(super) fn cancel_execution(&self, id: &str) -> Result<Execution> {
        store::uuid(id)?;
        let mut admission = self.admission.lock().expect("management admission");
        if let Some(execution) = admission.executions.get(id) {
            match execution.done.clone().now_or_never() {
                None => {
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
        let command_id = id.to_owned();
        let cancel = CancellationToken::new();
        cancel.cancel();
        let execution = Execution {
            done: owned(
                async move {
                    let binding = store.binding(&command_id).await?;
                    // A file binding may have only a product intent. Persist its
                    // P12 identity before withdrawal, without starting a provider.
                    ingest.submit(binding.request.clone()).await?;
                    withdraw(&ingest, &binding).await
                },
                "cancel_job",
                &self.logging,
                self.first_failure.clone(),
            ),
            cancel,
        };
        admission.executions.insert(id.into(), execution.clone());
        Ok(execution)
    }
}
async fn run(
    store: ManagementStore,
    ingest: Arc<IngestRuntime>,
    routes: Option<Arc<RouteRuntime>>,
    plugin: PluginHandle,
    binding: Binding,
    input: Input,
    control: Control,
) -> Result<Job> {
    if control.shutdown.is_cancelled() {
        return Err(Error::Closed);
    }
    // Never select away from this owned SQL operation. A cancellation accepted
    // while it waits must withdraw the resulting durable job before completion.
    let snapshot = ingest.submit(binding.request.clone()).await?;
    if snapshot.state() == JobState::Completed {
        return job_wire(&binding, &snapshot);
    }
    if snapshot.state() == JobState::Cancelled || control.cancel.is_cancelled() {
        return withdraw(&ingest, &binding).await;
    }
    if control.shutdown.is_cancelled() {
        return job_wire(&binding, &snapshot);
    }
    if let Some(captured) = input.captured {
        if !matches!(&snapshot, JobRecord::Full(record) if record.state == JobState::Pending && record.attempt == 0)
            || snapshot.request_digest() != binding.request.digest()?
        {
            return Err(Error::Conflict);
        }
        return super::capture::execute(
            store, &ingest, routes, plugin, &binding, captured, &control,
        )
        .await;
    }
    let preparing = control.shutdown.child_token();
    let prepare = prepare_call(
        &store,
        routes,
        &binding.request.plugin_id,
        input.start,
        preparing.clone(),
    );
    tokio::pin!(prepare);
    let prepared = tokio::select! { biased;
        _ = control.cancel.cancelled() => {
            preparing.cancel();
            prepare.await
        }
        result = &mut prepare => result,
    };
    let (bytes, permit) = match prepared {
        Ok(value) => value,
        Err(error) => {
            let interrupted = matches!(
                error,
                Error::Closed | Error::Route(weft_core::routes::RouteError::Cancelled)
            );
            if control.cancel.is_cancelled() {
                let withdrawal = withdraw(&ingest, &binding).await;
                return if interrupted {
                    withdrawal
                } else {
                    Error::combine(Err(error), withdrawal.map(|_| ()))
                };
            }
            return if control.shutdown.is_cancelled() && interrupted {
                job_wire(&binding, &snapshot)
            } else {
                Err(error)
            };
        }
    };
    let result = execute(&ingest, &binding, plugin, bytes, permit.as_ref(), &control).await;
    let release = match permit {
        Some(permit) => permit.release().await.map_err(Error::from),
        None => Ok(()),
    };
    Error::combine(result, release)
}
pub(crate) async fn prepare_call(
    store: &ManagementStore,
    routes: Option<Arc<RouteRuntime>>,
    plugin_id: &str,
    request: Start,
    stop: CancellationToken,
) -> Result<(Vec<u8>, Option<RoutePermit>)> {
    if stop.is_cancelled() {
        return Err(Error::Closed);
    }
    let mut context = if let Some(account) = &request.account_id {
        let credentials = tokio::select! { biased;
            _ = stop.cancelled() => return Err(Error::Closed),
            credentials = store.credentials(account, plugin_id) => credentials?,
        };
        store::json_context(&credentials)?
    } else {
        serde_json::Map::new()
    };
    if !request.context_json.is_empty() {
        for (key, value) in store::json_context(&request.context_json)? {
            if context.insert(key, value).is_some() {
                return Err(Error::Invalid("call context overrides account context"));
            }
        }
    }
    if request.anonymous && context.contains_key("credentials") {
        return Err(Error::Invalid("anonymous context must omit credentials"));
    }
    let choice = request
        .route
        .into_option()
        .and_then(|r| r.selection)
        .ok_or(Error::Invalid("route required"))?;
    let permit = match choice {
        route_choice::Selection::Local(true)
            if plugin_id == "weft.local-import" && request.anonymous =>
        {
            None
        }
        route_choice::Selection::Local(_) => {
            return Err(Error::Invalid(
                "local route requires anonymous local-import",
            ));
        }
        choice => {
            if plugin_id == "weft.local-import" {
                return Err(Error::Invalid("local-import requires local route"));
            }
            let selection = match choice {
                route_choice::Selection::Direct(true) => RouteSelection::Direct,
                route_choice::Selection::Node(id) => RouteSelection::Node(id),
                route_choice::Selection::Pool(id) => RouteSelection::Pool(id),
                _ => return Err(Error::Invalid("route required")),
            };
            let routes = routes.ok_or(Error::Invalid("route runtime is not attached"))?;
            // This is a separate route operation identity, never a guessed P12
            // durable claim. P12 alone allocates its database-clock authority.
            let permit = routes
                .acquire(
                    AcquireRoute {
                        plugin_id: plugin_id.into(),
                        request_id: uuid::Uuid::new_v4().to_string(),
                        attempt: 1,
                        selection,
                    },
                    stop.clone(),
                )
                .await?;
            let route = match permit.lease().endpoint {
                RouteEndpoint::Direct => serde_json::json!({"kind":"direct"}),
                RouteEndpoint::Mixed { address } => {
                    serde_json::json!({"kind":"proxy", "url":format!("http://{address}")})
                }
            };
            context.insert("route".into(), route);
            Some(permit)
        }
    };
    let bytes = serde_json::to_vec(&context).map_err(|_| Error::Invalid("context JSON"));
    match bytes {
        Ok(bytes) if bytes.len() <= store::MAX_CONTEXT_BYTES => Ok((bytes, permit)),
        result => {
            let error = result.err().unwrap_or(Error::Capacity);
            let cleanup = match permit {
                Some(p) => p.release().await.map_err(Error::from),
                None => Ok(()),
            };
            Error::combine(Err(error), cleanup)
        }
    }
}
async fn execute(
    ingest: &IngestRuntime,
    binding: &Binding,
    plugin: PluginHandle,
    context: Vec<u8>,
    permit: Option<&RoutePermit>,
    control: &Control,
) -> Result<Job> {
    if control.cancel.is_cancelled() {
        return withdraw(ingest, binding).await;
    }
    if control.shutdown.is_cancelled() {
        return normalize(
            ingest,
            binding,
            Err(Error::Ingest(weft_ingest::Error::Closed)),
        )
        .await;
    }
    let handle = match ingest.start(&binding.request.key, plugin, context).await {
        Ok(handle) => handle,
        Err(error) => return normalize(ingest, binding, Err(error.into())).await,
    };
    let revoked = permit.map(|p| p.cancellation()).unwrap_or_default();
    let outcome = tokio::select! { biased;
        _ = control.cancel.cancelled() => ingest.cancel_and_wait(&binding.request.key).await.map_err(Error::from),
        _ = revoked.cancelled(), if permit.is_some() => {
            let cancellation = ingest.cancel_and_wait(&binding.request.key).await.map(|_| ()).map_err(Error::from);
            let finished = handle.wait().await.map(|v| JobRecord::Full(Box::new(v))).map_err(Error::from);
            Error::combine(finished, cancellation).and(Err(Error::Route(weft_core::routes::RouteError::Cancelled)))
        }
        _ = control.shutdown.cancelled() => {
            ingest.begin_close();
            handle.wait().await.map(|v| JobRecord::Full(Box::new(v))).map_err(Error::from)
        }
        result = handle.wait() => result.map(|v| JobRecord::Full(Box::new(v))).map_err(Error::from),
    };
    normalize(ingest, binding, outcome).await
}
pub(super) async fn withdraw(ingest: &IngestRuntime, binding: &Binding) -> Result<Job> {
    let snapshot = ingest.cancel_and_wait(&binding.request.key).await?;
    job_wire(binding, &snapshot)
}
pub(super) async fn normalize(
    ingest: &IngestRuntime,
    binding: &Binding,
    outcome: Result<JobRecord>,
) -> Result<Job> {
    let snapshot = match outcome {
        Ok(snapshot) => snapshot,
        Err(error) if interrupted(&error) => {
            let snapshot = ingest.jobs().query(&binding.request.key).await?;
            if !matches!(
                snapshot.state(),
                JobState::Cancelled | JobState::Paused | JobState::Pending
            ) {
                return Err(error);
            }
            snapshot
        }
        Err(error) => return Err(error),
    };
    job_wire(binding, &snapshot)
}

pub(super) fn interrupted(error: &Error) -> bool {
    matches!(
        error,
        Error::Ingest(
            weft_ingest::Error::Cancelled
                | weft_ingest::Error::Closed
                | weft_ingest::Error::Job(weft_storage::jobs::JobError::LeaseLost)
                | weft_ingest::Error::Provider(
                    weft_plugin_host::Error::Cancelled | weft_plugin_host::Error::StaleAttempt
                )
        )
    ) || matches!(error, Error::Ingest(weft_ingest::Error::Cas(error))
        if matches!(error.as_ref(), weft_core::managed_files::ManagedFileError::File(weft_core::files::FileError::Cancelled)))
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
        let mut pending = Box::pin(prepare_call(
            &store,
            None,
            "fixture",
            Start {
                account_id: Some(uuid::Uuid::new_v4().to_string()),
                ..Default::default()
            },
            stop.clone(),
        ));
        assert!(futures::poll!(pending.as_mut()).is_pending());
        stop.cancel();
        let result = tokio::time::timeout(Duration::from_secs(1), pending)
            .await
            .unwrap();
        assert!(matches!(result, Err(Error::Closed)));
        lock.rollback().await.unwrap();
        drop(store);
        platform.close().await.unwrap();
    }
}
