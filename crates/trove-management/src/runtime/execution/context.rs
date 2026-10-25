//! Transient ordinary Job context, owned by the existing execution and weft-ingest claim.
use super::*;
use tokio::sync::watch;
use weft_core::routes::{AcquireRoute, RouteEndpoint, RoutePermit, RouteSelection};
use weft_plugin_host::Attempt;

pub(super) struct Preparation {
    store: ManagementStore,
    routes: Option<Arc<RouteRuntime>>,
    plugin_id: String,
    request: Start,
    state: Mutex<State>,
    ready: watch::Sender<Option<CancellationToken>>,
}

#[derive(Default)]
struct State {
    entered: bool,
    permit: Option<RoutePermit>,
    failure: Option<Error>,
}

impl Preparation {
    pub(super) fn new(
        store: ManagementStore,
        routes: Option<Arc<RouteRuntime>>,
        plugin_id: String,
        request: Start,
    ) -> Self {
        Self {
            store,
            routes,
            plugin_id,
            request,
            state: Mutex::default(),
            ready: watch::channel(None).0,
        }
    }

    pub(super) fn callback(self: &Arc<Self>) -> weft_ingest::ContextPreparation {
        let retained = self.clone();
        Arc::new(move |attempt, stopped| {
            let retained = retained.clone();
            async move {
                retained.prepare(&attempt, &stopped).await.map_err(|error| {
                    let code = error.code();
                    retained
                        .state
                        .lock()
                        .expect("job context")
                        .failure
                        .get_or_insert(error);
                    connectrpc::ConnectError::new(code, "job context preparation failed")
                })
            }
            .boxed()
        })
    }

    async fn prepare(&self, attempt: &Attempt, stopped: &CancellationToken) -> Result<Vec<u8>> {
        {
            let mut state = self.state.lock().expect("job context");
            if state.entered {
                return Err(Error::Conflict);
            }
            state.entered = true;
        }
        current(attempt, stopped)?;
        let mut context =
            account_context(&self.store, &self.plugin_id, &self.request, stopped).await?;
        current(attempt, stopped)?;
        let choice = self
            .request
            .route
            .as_option()
            .and_then(|route| route.selection.as_ref())
            .ok_or(Error::Invalid("route required"))?;
        match choice {
            route_choice::Selection::Local(true)
                if self.plugin_id == "weft.local-import" && self.request.anonymous => {}
            route_choice::Selection::Local(_) => {
                return Err(Error::Invalid(
                    "local route requires anonymous local-import",
                ));
            }
            choice => {
                if self.plugin_id == "weft.local-import" {
                    return Err(Error::Invalid("local-import requires local route"));
                }
                let selection = match choice {
                    route_choice::Selection::Direct(true) => RouteSelection::Direct,
                    route_choice::Selection::Node(id) => RouteSelection::Node(id.clone()),
                    route_choice::Selection::Pool(id) => RouteSelection::Pool(id.clone()),
                    _ => return Err(Error::Invalid("route required")),
                };
                let invocation = attempt.invocation();
                let routes = self
                    .routes
                    .as_ref()
                    .ok_or(Error::Invalid("route runtime is not attached"))?;
                // Cancel acquisition without linking an admitted permit to
                // weft-ingest's writer stop: SDK cleanup and weft-ingest completion still need
                // the route until the execution's explicit Release ACK.
                let acquisition_stop = CancellationToken::new();
                let acquiring = routes.acquire(
                    AcquireRoute {
                        plugin_id: self.plugin_id.clone(),
                        request_id: invocation.request_id,
                        attempt: invocation.attempt,
                        selection,
                    },
                    acquisition_stop.clone(),
                );
                tokio::pin!(acquiring);
                let acquired = tokio::select! { biased;
                    _ = stopped.cancelled() => {
                        acquisition_stop.cancel();
                        // Settle the same future, including a permit delivered
                        // concurrently with cancellation. No provider has run.
                        match acquiring.await {
                            Ok(permit) => return Error::combine(
                                Err(Error::Ingest(weft_ingest::Error::Cancelled)),
                                permit.release().await.map_err(Error::from),
                            ),
                            Err(error) => Err(error),
                        }
                    }
                    acquired = &mut acquiring => acquired,
                };
                let permit = acquired.map_err(|error| {
                    if matches!(error, RouteError::Cancelled) && stopped.is_cancelled() {
                        Error::Ingest(weft_ingest::Error::Cancelled)
                    } else {
                        error.into()
                    }
                })?;
                let lease = permit.lease().clone();
                let cancellation = permit.cancellation();
                // Retain before encoding: failure still joins weft-ingest, then awaits
                // explicit Release ACK through this same execution owner.
                self.state.lock().expect("job context").permit = Some(permit);
                self.ready.send_replace(Some(cancellation));
                // These are the current provider contracts. The fixed SDK has
                // no route-context capability; do not probe or retry formats.
                let route = {
                    match lease.endpoint {
                        RouteEndpoint::Direct => serde_json::json!({"kind":"direct"}),
                        RouteEndpoint::Mixed { address } => {
                            serde_json::json!({"kind":"proxy","url":format!("http://{address}")})
                        }
                    }
                };
                context.insert("route".into(), route);
            }
        }
        current(attempt, stopped)?;
        let bytes = serde_json::to_vec(&context).map_err(|_| Error::Invalid("context JSON"))?;
        if bytes.len() > store::MAX_CONTEXT_BYTES {
            return Err(Error::Capacity);
        }
        Ok(bytes)
    }

    pub(super) async fn revoked(&self) {
        let mut ready = self.ready.subscribe();
        loop {
            let token = ready.borrow_and_update().clone();
            if let Some(token) = token {
                token.cancelled().await;
                return;
            }
            if ready.changed().await.is_err() {
                std::future::pending::<()>().await;
            }
        }
    }

    pub(super) fn restore<T>(&self, result: Result<T>) -> Result<T> {
        let cause = self.state.lock().expect("job context").failure.clone();
        match (result, cause) {
            (Err(error), Some(cause)) => Err(restore_cause(error, &cause)),
            (Ok(_), Some(cause)) => Err(cause),
            (result, None) => result,
        }
    }

    pub(super) async fn join(&self, handle: &weft_ingest::RunHandle) -> Result<JobRecord> {
        self.restore(
            handle
                .wait()
                .await
                .map(|snapshot| JobRecord::Full(Box::new(snapshot)))
                .map_err(Error::from),
        )
    }

    pub(super) async fn release(&self) -> Result<()> {
        let permit = self.state.lock().expect("job context").permit.take();
        match permit {
            Some(permit) => permit.release().await.map_err(Error::from),
            None => Ok(()),
        }
    }
}

pub(super) async fn account_context(
    store: &ManagementStore,
    plugin_id: &str,
    request: &Start,
    stopped: &CancellationToken,
) -> Result<serde_json::Map<String, serde_json::Value>> {
    let mut context = if let Some(account) = &request.account_id {
        let credentials = tokio::select! { biased;
            _ = stopped.cancelled() => return Err(Error::Ingest(weft_ingest::Error::Cancelled)),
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
    Ok(context)
}

fn current(attempt: &Attempt, stopped: &CancellationToken) -> Result<()> {
    if stopped.is_cancelled() {
        return Err(Error::Ingest(weft_ingest::Error::Cancelled));
    }
    attempt
        .ensure_current()
        .map_err(|error| Error::Ingest(error.into()))
}

// Restore only the callback envelope, retaining weft-ingest/SQL completion errors on
// their own cleanup branch, as in the existing Capture preparation path.
fn restore_cause(error: Error, cause: &Error) -> Error {
    match error {
        Error::Ingest(weft_ingest::Error::ContextPreparation(_)) => cause.clone(),
        Error::Ingest(weft_ingest::Error::Cleanup {
            cause: primary,
            cleanup,
        }) => Error::Cleanup {
            cause: Arc::new(restore_cause(
                Error::Ingest(primary.as_ref().clone()),
                cause,
            )),
            cleanup: Arc::new(Error::Ingest(cleanup.as_ref().clone())),
        },
        other if interrupted(&other) => cause.clone(),
        other => Error::Cleanup {
            cause: Arc::new(cause.clone()),
            cleanup: Arc::new(other),
        },
    }
}
