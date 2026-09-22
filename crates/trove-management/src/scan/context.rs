//! Invocation-local credentials and a route held through the owning call's join.
use super::*;
use std::sync::{Arc, Mutex};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use weft_core::routes::{AcquireRoute, RouteEndpoint, RoutePermit, RouteRuntime, RouteSelection};
use weft_plugin_host::Attempt;

/// Caller settings and cancellation handles for the original owned scan.
pub(crate) struct ScanControl {
    pub(crate) call: ScanCall,
    pub(crate) stop: CancellationToken,
    pub(crate) cancel: CancellationToken,
}

#[derive(Clone)]
pub(crate) struct InvocationContext {
    store: ManagementStore,
    routes: Option<Arc<RouteRuntime>>,
    request: PrepareScan,
    call: ScanCall,
    state: Arc<Mutex<State>>,
    ready: watch::Sender<Option<CancellationToken>>,
}
#[derive(Default)]
struct State {
    permit: Option<RoutePermit>,
    preparation_error: Option<Error>,
    started: bool,
}
impl InvocationContext {
    pub(crate) fn new(
        store: ManagementStore,
        routes: Option<Arc<RouteRuntime>>,
        request: PrepareScan,
        call: ScanCall,
    ) -> Self {
        Self {
            store,
            routes,
            request,
            call,
            state: Arc::default(),
            ready: watch::channel(None).0,
        }
    }

    pub(crate) fn callback(&self) -> weft_ingest::ContextPreparation {
        let this = self.clone();
        Arc::new(move |attempt, stop| {
            let this = this.clone();
            Box::pin(async move {
                this.prepare(&attempt, &stop).await.map_err(|error| {
                    let code = error.code();
                    this.state.lock().expect("scan context").preparation_error = Some(error);
                    weft_core::ConnectError::new(code, "scan context preparation failed")
                })
            })
        })
    }

    pub(crate) async fn prepare(
        &self,
        attempt: &Attempt,
        stop: &CancellationToken,
    ) -> Result<Vec<u8>> {
        {
            let mut state = self.state.lock().expect("scan context");
            if state.started {
                return Err(Error::Conflict);
            }
            state.started = true;
        }
        let mut context = store::json_context(&self.credentials(stop).await?)?;
        if !self.call.context_json.is_empty() {
            for (key, value) in store::json_context(&self.call.context_json)? {
                if context.insert(key, value).is_some() {
                    return Err(Error::Invalid("call context overrides account context"));
                }
            }
        }
        if context.contains_key("route") {
            return Err(Error::Invalid("route belongs to the invocation"));
        }
        let selection = match self.call.route.selection.as_ref() {
            Some(crate::api::route_choice::Selection::Direct(true)) => RouteSelection::Direct,
            Some(crate::api::route_choice::Selection::Node(id)) => RouteSelection::Node(id.clone()),
            Some(crate::api::route_choice::Selection::Pool(id)) => RouteSelection::Pool(id.clone()),
            _ => return Err(Error::Invalid("scan requires an explicit provider route")),
        };
        let invocation = attempt.invocation();
        let permit = self
            .routes
            .as_ref()
            .ok_or(Error::Invalid("route runtime is not attached"))?
            .acquire(
                AcquireRoute {
                    plugin_id: self.request.execution.binding.provider.provider_id.clone(),
                    request_id: invocation.request_id,
                    attempt: invocation.attempt,
                    selection,
                },
                stop.clone(),
            )
            .await?;
        let route = match permit.lease().endpoint {
            RouteEndpoint::Direct => serde_json::json!({"kind":"direct"}),
            RouteEndpoint::Mixed { address } => {
                serde_json::json!({"kind":"proxy","url":format!("http://{address}")})
            }
        };
        self.ready.send_replace(Some(permit.cancellation()));
        self.state.lock().expect("scan context").permit = Some(permit);
        // Route acquisition may wait. Recheck the same frozen revisions under
        // the metadata lock immediately before the provider obtains any bytes.
        self.credentials(stop).await?;
        attempt.ensure_current()?;
        context.insert("route".into(), route);
        let bytes = serde_json::to_vec(&context).map_err(|_| Error::Invalid("context JSON"))?;
        if bytes.len() > store::MAX_CONTEXT_BYTES {
            return Err(Error::Capacity);
        }
        Ok(bytes)
    }

    async fn credentials(&self, stop: &CancellationToken) -> Result<Vec<u8>> {
        let tx = tokio::select! { biased;
            _ = stop.cancelled() => return Err(Error::Plugin(weft_plugin_host::Error::Cancelled)),
            tx = self.store.begin() => tx?,
        };
        let result = async {
            ManagementStore::lock(&tx).await?;
            if stop.is_cancelled() {
                return Err(Error::Plugin(weft_plugin_host::Error::Cancelled));
            }
            let (_, credentials) = guard_binding(&self.store, &tx, &self.request.execution).await?;
            guard_heads(&tx, &self.request.command_id.to_string()).await?;
            Ok(credentials.payload)
        }
        .await;
        store::finish(tx, result).await
    }

    pub(crate) async fn revoked(&self) {
        let mut ready = self.ready.subscribe();
        loop {
            let token = ready.borrow_and_update().clone();
            if let Some(token) = token {
                token.cancelled().await;
                return;
            }
            if ready.changed().await.is_err() {
                return;
            }
        }
    }

    /// Call only after the original provider/P12 completion has been joined.
    pub(crate) async fn finish<T>(&self, result: Result<T>) -> Result<T> {
        let (permit, primary) = {
            let mut state = self.state.lock().expect("scan context");
            (state.permit.take(), state.preparation_error.take())
        };
        let result = match primary {
            Some(primary) => Error::combine(Err(primary), result.map(|_| ())),
            None => result,
        };
        let cleanup = match permit {
            Some(permit) => permit.release().await.map_err(Error::from),
            None => Ok(()),
        };
        Error::combine(result, cleanup)
    }
}
