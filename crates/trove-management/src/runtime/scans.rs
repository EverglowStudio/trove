use super::*;
use crate::scan::{self, PrepareScan, Scan, ScanCall, ScanState};
use trove_integration_sdk::{CallError, Client};
use uuid::Uuid;
use weft_plugin_host::Attempt;

/// Shared observation only. Dropping any waiter cannot drop accepted work.
#[derive(Clone)]
pub struct ScanExecution {
    done: Completion<Scan>,
    cancel: CancellationToken,
}
impl ScanExecution {
    pub async fn wait(&self) -> std::result::Result<Scan, Failure> {
        self.done.wait().await
    }
}

#[derive(Default)]
pub(crate) struct ScanAdmission {
    runs: BTreeMap<Uuid, ScanExecution>,
}
impl ScanAdmission {
    fn admit(&mut self, id: Uuid, host: &Host) -> Result<()> {
        self.runs.retain(|_, execution| !matches!(execution.done.completed(), Some(Ok(scan)) if scan.details == scan::ScanDetails::Archived));
        if self
            .runs
            .get(&id)
            .is_some_and(|e| e.done.completed().is_none())
        {
            return Err(Error::Conflict);
        }
        if self
            .runs
            .values()
            .filter(|e| e.done.completed().is_none())
            .count()
            >= host.capacity().global()
            || !self.runs.contains_key(&id) && self.runs.len() >= scan::MAX_FULL_SCANS as usize
        {
            return Err(Error::Capacity);
        }
        Ok(())
    }
}

impl Management {
    pub async fn prepare_scan(
        &self,
        request: PrepareScan,
        call: ScanCall,
    ) -> Result<ScanExecution> {
        let plugins = self.plugins.clone();
        let id = request.command_id;
        let store = self.store.clone();
        let routes = self.routes.clone();
        let stop = self.stop.clone();
        let cancel = CancellationToken::new();
        let worker_cancel = cancel.clone();
        let mut admission = self.admission.lock().expect("management admission");
        if admission.closed {
            return Err(Error::Closed);
        }
        admission.scans.admit(id, &self.host)?;
        let execution = ScanExecution {
            done: owned(
                observe(
                    store,
                    routes,
                    plugins,
                    request,
                    scan::ScanControl {
                        call,
                        stop,
                        cancel: worker_cancel,
                    },
                ),
                "prepare_scan",
                &self.logging,
                self.first_failure.clone(),
            ),
            cancel,
        };
        admission.scans.runs.insert(id, execution.clone());
        Ok(execution)
    }

    pub async fn commit_scan(&self, id: Uuid, call: ScanCall) -> Result<ScanExecution> {
        let store = self.store.clone();
        let ingest = self.ingest.clone();
        let routes = self.routes.clone();
        let plugins = self.plugins.clone();
        let stop = self.stop.clone();
        let cancel = CancellationToken::new();
        let worker_cancel = cancel.clone();
        let mut admission = self.admission.lock().expect("management admission");
        if admission.closed {
            return Err(Error::Closed);
        }
        admission.scans.admit(id, &self.host)?;
        let execution = ScanExecution {
            done: owned(
                commit(
                    store,
                    ingest,
                    routes,
                    plugins,
                    id,
                    scan::ScanControl {
                        call,
                        stop,
                        cancel: worker_cancel,
                    },
                ),
                "commit_scan",
                &self.logging,
                self.first_failure.clone(),
            ),
            cancel,
        };
        admission.scans.runs.insert(id, execution.clone());
        Ok(execution)
    }

    pub async fn wait_scan(&self, id: Uuid) -> std::result::Result<Scan, Failure> {
        let execution = self
            .admission
            .lock()
            .expect("management admission")
            .scans
            .runs
            .get(&id)
            .cloned();
        if let Some(execution) = execution {
            return execution.wait().await;
        }
        self.store
            .scan(id)
            .await
            .and_then(|s| {
                if matches!(s.state, ScanState::Observing | ScanState::Publishing) {
                    Err(Error::Conflict)
                } else {
                    Ok(s)
                }
            })
            .map_err(|e| Failure::record(e, "wait_scan"))
    }

    pub async fn cancel_scan(&self, id: Uuid) -> std::result::Result<Scan, Failure> {
        let execution = {
            let mut admission = self.admission.lock().expect("management admission");
            if let Some(execution) = admission.scans.runs.get(&id) {
                if execution.done.completed().is_none() {
                    execution.cancel.cancel();
                    Some(execution.clone())
                } else {
                    None
                }
            } else {
                None
            }
            .map_or_else(
                || {
                    if admission.closed {
                        return Err(Error::Closed);
                    }
                    admission.scans.admit(id, &self.host)?;
                    let previous_failure = admission
                        .scans
                        .runs
                        .get(&id)
                        .and_then(|execution| execution.done.completed())
                        .and_then(std::result::Result::err);
                    let store = self.store.clone();
                    let ingest = self.ingest.clone();
                    let cancel = CancellationToken::new();
                    cancel.cancel();
                    let done = owned(
                        async move {
                            // Once publication was accepted, withdraw every original
                            // frozen job and join it before marking the scan cancelled.
                            store.cancel_scan_publications(&ingest, id).await?;
                            store.cancel_idle_scan(id).await
                        },
                        "cancel_scan",
                        &self.logging,
                        self.first_failure.clone(),
                    );
                    // A later withdrawal still joins every original job, but
                    // cannot replace the failed execution's first disposition.
                    let done = if let Some(primary) = previous_failure {
                        Owned::observe(
                            async move {
                                match done.await {
                                    Ok(_) => Err(primary),
                                    Err(cleanup) => Err(Failure {
                                        id: primary.id,
                                        cause: Error::Cleanup {
                                            cause: Arc::new(primary.cause),
                                            cleanup: Arc::new(cleanup.cause),
                                        },
                                    }),
                                }
                            },
                            completion_lost,
                        )
                    } else {
                        done
                    };
                    let execution = ScanExecution { done, cancel };
                    admission.scans.runs.insert(id, execution.clone());
                    Ok(execution)
                },
                Ok,
            )
        }
        .map_err(|e| Failure::record(e, "cancel_scan"))?;
        execution.wait().await
    }

    pub async fn get_scan(&self, id: Uuid) -> Result<Scan> {
        self.store.scan(id).await
    }

    /// Read retained publication facts without admission or provider execution.
    /// Job and optional target pages are live reads, not one atomic snapshot.
    pub async fn get_scan_publication(
        &self,
        id: Uuid,
        record_ordinal: u64,
        targets: Option<scan::ScanPublicationTargetPage>,
    ) -> Result<scan::ScanPublication> {
        if let Some(page) = &targets {
            page.validate()?;
        }
        let mut publication = self.store.scan_publication(id, record_ordinal).await?;
        if let (Some(page), Some(weft_ingest::jobs::JobRecord::Full(job))) =
            (targets, &publication.job)
        {
            publication.targets = Some(
                self.ingest
                    .jobs()
                    .targets(&job.request.key, &page.after, u32::from(page.limit))
                    .await?
                    .into_iter()
                    .map(Into::into)
                    .collect(),
            );
        }
        Ok(publication)
    }

    /// Completed detailed rows are retired explicitly, after every owned join.
    pub async fn archive_scan(&self, id: Uuid) -> Result<ScanExecution> {
        let store = self.store.clone();
        let mut admission = self.admission.lock().expect("management admission");
        if admission.closed {
            return Err(Error::Closed);
        }
        admission.scans.admit(id, &self.host)?;
        let execution = ScanExecution {
            done: owned(
                async move { store.archive_scan_details(id).await },
                "archive_scan",
                &self.logging,
                self.first_failure.clone(),
            ),
            cancel: CancellationToken::new(),
        };
        admission.scans.runs.insert(id, execution.clone());
        Ok(execution)
    }

    pub(crate) async fn close_scans(&self) {
        let runs = self
            .admission
            .lock()
            .expect("management admission")
            .scans
            .runs
            .values()
            .cloned()
            .collect::<Vec<_>>();
        for run in runs {
            if let Err(error) = run.wait().await
                && !storage_exhausted(&error.cause)
            {
                let mut first = self.first_failure.lock().expect("management failure");
                if first.is_none() {
                    *first = Some(error);
                }
            }
        }
    }
}

type Plugins = RegisteredPlugins;

async fn observe(
    store: ManagementStore,
    routes: Option<Arc<RouteRuntime>>,
    plugins: Plugins,
    request: PrepareScan,
    control: scan::ScanControl,
) -> Result<Scan> {
    let id = request.command_id;
    match store.scan(id).await {
        Ok(previous) => {
            let expected = trove_integration_protocol::digest(&request)?;
            if previous.request_digest != expected.to_hex() {
                return Err(Error::Conflict);
            }
            return if !matches!(previous.state, ScanState::Observing | ScanState::Publishing) {
                Ok(previous)
            } else {
                Err(Error::Conflict)
            };
        }
        Err(Error::NotFound) => {}
        Err(error) => return Err(error),
    }
    let plugin = plugins
        .lock()
        .await
        .get(&request.execution.binding.provider.provider_id)
        .map(|plugin| plugin.handle.clone())
        .ok_or(Error::NotFound)?;
    let attempt = Attempt::new(Uuid::now_v7().to_string(), 1)?;
    let attach = Client::attach(plugin.clone(), &attempt, Duration::from_secs(30));
    let client = call_owned(attach, &attempt, &control.stop, &control.cancel, None).await?;
    let owner = Uuid::now_v7().to_string();
    store
        .begin_scan(&request, client.descriptor(), &owner)
        .await?;
    let result = observe_steps(&store, routes, &client, &request, &owner, &control).await;
    let cleanup = store
        .release_scan(&id.to_string(), &owner, control.cancel.is_cancelled())
        .await;
    let result = Error::combine(result, cleanup)?;
    if control.cancel.is_cancelled() {
        store.scan(id).await
    } else {
        Ok(result)
    }
}

async fn observe_steps(
    store: &ManagementStore,
    routes: Option<Arc<RouteRuntime>>,
    client: &Client,
    request: &PrepareScan,
    owner: &str,
    control: &scan::ScanControl,
) -> Result<Scan> {
    let scan::ScanControl { call, stop, cancel } = control;
    loop {
        let input = store.scan_step_request(request.command_id, owner).await?;
        let attempt = Attempt::new(Uuid::now_v7().to_string(), 1)?;
        let context = scan::InvocationContext::new(
            store.clone(),
            routes.clone(),
            request.clone(),
            call.clone(),
        );
        let preparing = stop.child_token();
        let prepare = context.prepare(&attempt, &preparing);
        tokio::pin!(prepare);
        let prepared = tokio::select! { biased;
            _ = cancel.cancelled() => { preparing.cancel(); prepare.await },
            bytes = &mut prepare => bytes,
        };
        let result = async {
            let bytes = prepared?;
            let invoke = client.scan_step(&attempt, input.clone(), bytes, Duration::from_secs(30));
            let output = call_owned(invoke, &attempt, stop, cancel, Some(&context)).await?;
            store.accept_scan_step(owner, &input, &output).await
        }
        .await;
        let scan = context.finish(result).await?;
        if scan.state == ScanState::Prepared {
            return Ok(scan);
        }
    }
}

async fn commit(
    store: ManagementStore,
    ingest: Arc<IngestRuntime>,
    routes: Option<Arc<RouteRuntime>>,
    plugins: Plugins,
    id: Uuid,
    control: scan::ScanControl,
) -> Result<Scan> {
    let owner = Uuid::now_v7().to_string();
    let initial = store.begin_scan_publication(id, &owner).await?;
    if initial.state == ScanState::Committed {
        return Ok(initial);
    }
    let result = async {
        let snapshot = scan::load_run(&store.connection, &id.to_string()).await?;
        let request: PrepareScan =
            serde_json::from_slice(&snapshot.request).map_err(|_| Error::Schema)?;
        let plugin = plugins
            .lock()
            .await
            .get(&request.execution.binding.provider.provider_id)
            .map(|plugin| plugin.handle.clone())
            .ok_or(Error::NotFound)?;
        if plugin.manifest().artifact != request.execution.binding.provider.artifact {
            return Err(Error::Conflict);
        }
        scan::publish(&store, &ingest, &plugin, id, &owner, routes, &control).await
    }
    .await;
    let cleanup = store
        .release_scan(&id.to_string(), &owner, control.cancel.is_cancelled())
        .await;
    Error::combine(result, cleanup)
}

async fn call_owned<T>(
    call: impl Future<Output = std::result::Result<T, CallError>>,
    attempt: &Attempt,
    stop: &CancellationToken,
    cancel: &CancellationToken,
    context: Option<&scan::InvocationContext>,
) -> Result<T> {
    let revoked = async {
        match context {
            Some(context) => context.revoked().await,
            None => futures::future::pending().await,
        }
    };
    tokio::pin!(call);
    tokio::select! { biased;
        _ = stop.cancelled() => { attempt.cancel(); Error::combine(call.await.map_err(Error::from), Err(Error::Closed)) },
        _ = cancel.cancelled() => { attempt.cancel(); Error::combine(call.await.map_err(Error::from), Err(Error::Plugin(weft_plugin_host::Error::Cancelled))) },
        _ = revoked => { attempt.cancel(); Error::combine(call.await.map_err(Error::from), Err(Error::Route(weft_route::RouteError::Cancelled))) },
        result = &mut call => result.map_err(Error::from),
    }
}
