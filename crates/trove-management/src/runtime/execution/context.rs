//! Transient ordinary Job context, owned by the existing execution and weft-ingest claim.
use super::*;
use tokio::sync::watch;
use weft_plugin_host::{Attempt, DataCallPolicy};
use weft_route::{AcquireRoute, DetachedRouteLease, RoutePermit, RouteSelection};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum SubscriptionExecution {
    Local,
    Pull,
}

pub(crate) struct Preparation {
    store: ManagementStore,
    routes: Option<Arc<RouteRuntime>>,
    plugin_id: String,
    request: Start,
    subscription: Option<SubscriptionExecution>,
    adopted: bool,
    pub(super) calls: Option<Arc<store::provider_calls::ProviderCalls>>,
    credential_revision: std::sync::OnceLock<u64>,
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
    pub(super) fn subscription_account(&self) -> Option<&str> {
        self.calls.as_ref().and(self.request.account_id.as_deref())
    }

    pub(crate) fn new(
        store: ManagementStore,
        routes: Option<Arc<RouteRuntime>>,
        plugin_id: String,
        request: Start,
        subscription: Option<SubscriptionExecution>,
        adopted: bool,
    ) -> Self {
        Self {
            store,
            routes,
            plugin_id,
            request,
            subscription,
            adopted,
            calls: None,
            credential_revision: Default::default(),
            state: Mutex::default(),
            ready: watch::channel(None).0,
        }
    }

    pub(super) async fn subscription_claim_allowed(&self, binding: &Binding) -> Result<bool> {
        self.store
            .inventory_allows_local_claim(binding, &self.request)
            .await
    }

    pub(super) fn callback(self: &Arc<Self>) -> weft_ingest::ContextPreparation {
        let retained = self.clone();
        Arc::new(move |attempt, stopped| {
            let retained = retained.clone();
            async move {
                retained.prepare(&attempt, &stopped).await.map_err(|error| {
                    let code = if retained.subscription == Some(SubscriptionExecution::Local) {
                        super::super::scheduler::subscription_error_code(&error)
                    } else {
                        error.code()
                    };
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

    pub(crate) async fn prepare(
        &self,
        attempt: &Attempt,
        stopped: &CancellationToken,
    ) -> Result<Vec<u8>> {
        {
            let mut state = self.state.lock().expect("job context");
            if state.entered {
                return Err(Error::Conflict);
            }
            state.entered = true;
        }
        current(attempt, stopped)?;
        attempt.bind_account_ref(self.request.account_id.as_deref())?;
        if let Some(calls) = &self.calls {
            attempt.bind_data_policy(calls.clone())?;
        }
        let (mut context, has_retry_selector) = account_context(
            &self.store,
            &self.plugin_id,
            &self.request,
            stopped,
            self.subscription,
            &self.credential_revision,
        )
        .await?;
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
                if self.adopted {
                    // Reclaim the prior host's persisted route attempt fence for this
                    // exact adopted attempt before acquiring a replacement host route.
                    // The outgoing host is already fenced by the monotonic writer epoch.
                    tokio::select! { biased;
                        _ = stopped.cancelled() => {
                            return Err(Error::Ingest(weft_ingest::Error::Cancelled));
                        }
                        retired = routes.retire_attempt(
                            self.plugin_id.clone(),
                            invocation.request_id.clone(),
                            invocation.attempt,
                        ) => {
                            retired.map_err(|error| {
                                if matches!(error, RouteError::Cancelled) && stopped.is_cancelled()
                                {
                                    Error::Ingest(weft_ingest::Error::Cancelled)
                                } else {
                                    error.into()
                                }
                            })?;
                        }
                    }
                }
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
                let route =
                    serde_json::to_value(&lease).map_err(|_| Error::Invalid("route JSON"))?;
                context.insert("route".into(), route);
            }
        }
        current(attempt, stopped)?;
        if self.subscription.is_some() && has_retry_selector {
            return store::subscriptions::encode_retry_context(context, store::MAX_CONTEXT_BYTES);
        }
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

    pub(crate) async fn release(&self) -> Result<()> {
        let permit = self.state.lock().expect("job context").permit.take();
        let route = match permit {
            Some(permit) => permit.release().await.map_err(Error::from),
            None => Ok(()),
        };
        match &self.calls {
            Some(calls) => Error::combine(route, calls.drain().await),
            None => route,
        }
    }

    /// Detach the active route permit for rolling handoff without revoking or
    /// terminating its proxy engine, and drain provider-call hold writes cleanly.
    pub(crate) async fn detach_for_handoff(
        &self,
    ) -> (Result<Option<DetachedRouteLease>>, Result<()>) {
        let permit = self.state.lock().expect("job context").permit.take();
        let detached = match permit {
            Some(permit) => permit
                .detach_for_handoff()
                .await
                .map(Some)
                .map_err(Error::from),
            None => Ok(None),
        };
        let calls = match &self.calls {
            Some(calls) => match calls.drain().await {
                Err(error) if error.is_fenced() => Ok(()),
                other => other,
            },
            None => Ok(()),
        };
        (detached, calls)
    }

    /// Record any primary provider RPC failure (such as a 429 / Retry-After
    /// returned from a detached file reader) into `ProviderCalls` before
    /// draining so `ProviderHold` updates immediately in memory and SQL.
    pub(super) fn record_provider_failure(&self, error: &Error) {
        let Some(calls) = &self.calls else {
            return;
        };
        if let Some(rpc) = primary_provider_rpc(error) {
            calls.failed(rpc);
        }
    }

    pub(crate) async fn release_and_retire(&self) -> Result<()> {
        let permit = self.state.lock().expect("job context").permit.take();
        match permit {
            Some(permit) => permit.release_and_retire().await.map_err(Error::from),
            None => Ok(()),
        }
    }

    pub(crate) fn routes(&self) -> Option<&Arc<RouteRuntime>> {
        self.routes.as_ref()
    }
}

pub(super) async fn account_context(
    store: &ManagementStore,
    plugin_id: &str,
    request: &Start,
    stopped: &CancellationToken,
    subscription: Option<SubscriptionExecution>,
    revision: &std::sync::OnceLock<u64>,
) -> Result<(serde_json::Map<String, serde_json::Value>, bool)> {
    let local_subscription = subscription == Some(SubscriptionExecution::Local);
    let mut context = if let Some(account) = &request.account_id {
        let credentials = tokio::select! { biased;
            _ = stopped.cancelled() => return Err(Error::Ingest(weft_ingest::Error::Cancelled)),
            credentials = store.attempt_credentials(
                account, plugin_id, local_subscription.then_some(&*request.command_id), revision,
            ) => credentials?,
        };
        store::credential_context(&credentials)?
    } else {
        serde_json::Map::new()
    };
    let mut has_retry_selector = false;
    if !request.context_json.is_empty() {
        let mut selectors = store::json_context(&request.context_json)?;
        if subscription.is_none()
            && (selectors.contains_key(trove_core::library::catalog::SUBSCRIPTION_RUN_CONTEXT_KEY)
                || selectors.contains_key("retry_scan"))
        {
            return Err(Error::Invalid(
                "subscription_run is reserved for scheduled subscriptions",
            ));
        }
        bind_retry_scan(&mut selectors, local_subscription, revision.get().copied());
        has_retry_selector =
            selectors.contains_key("retry_keys") || selectors.contains_key("completed_target_keys");
        for (key, value) in selectors {
            if context.insert(key, value).is_some() {
                return Err(Error::Invalid("call context overrides account context"));
            }
        }
    }
    if request.anonymous && context.contains_key("credentials") {
        return Err(Error::Invalid("anonymous context must omit credentials"));
    }
    Ok((context, has_retry_selector))
}

// Admission freezes the credential revision with the candidate. Only send the
// provider the checkpoint, and only for the matching private view actually used.
fn bind_retry_scan(
    selectors: &mut serde_json::Map<String, serde_json::Value>,
    local: bool,
    actual: Option<u64>,
) {
    let Some(scan) = selectors.remove("retry_scan") else {
        return;
    };
    if local
        && scan.get("credential_revision") == Some(&serde_json::json!(actual))
        && let Some(checkpoint) = scan.get("checkpoint").and_then(|v| v.as_str())
        && !checkpoint.is_empty()
    {
        selectors.insert("retry_scan".into(), checkpoint.into());
    }
}

#[cfg(test)]
#[test]
fn retry_scan_requires_the_exact_local_credential_at_execution() {
    let frozen = serde_json::json!({"retry_keys":["hole"],"retry_scan":{"credential_revision":7,"checkpoint":"YWJj"}});
    for (local, revision, valid) in [
        (true, Some(7), true),
        (true, Some(8), false),
        (true, None, false),
        (false, Some(7), false),
    ] {
        let mut map = frozen.as_object().unwrap().clone();
        bind_retry_scan(&mut map, local, revision);
        assert_eq!(
            map.get("retry_scan").and_then(|v| v.as_str()),
            valid.then_some("YWJj")
        );
        assert_eq!(map["retry_keys"], frozen["retry_keys"]);
    }
}

fn primary_provider_rpc(error: &Error) -> Option<&connectrpc::ConnectError> {
    fn from_host(error: &weft_plugin_host::Error) -> Option<&connectrpc::ConnectError> {
        match error {
            weft_plugin_host::Error::Rpc(rpc) | weft_plugin_host::Error::RemoteTimeout(rpc) => {
                Some(rpc.as_ref())
            }
            weft_plugin_host::Error::CallCleanup { cause, .. }
            | weft_plugin_host::Error::CallObservation { cause, .. } => from_host(cause),
            _ => None,
        }
    }
    fn from_ingest(error: &weft_ingest::Error) -> Option<&connectrpc::ConnectError> {
        if !error.is_provider_failure() {
            return None;
        }
        match error {
            weft_ingest::Error::Provider(host) => from_host(host),
            weft_ingest::Error::Cleanup { cause, .. } => from_ingest(cause),
            _ => None,
        }
    }
    match error {
        Error::Ingest(ingest) => from_ingest(ingest),
        Error::Cleanup { cause, .. } => primary_provider_rpc(cause),
        _ => None,
    }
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

impl Management {
    /// Prepare credentials and route on the assigned Mac. The NAS receives
    /// only public discovery data and the verified file descriptor.
    pub async fn with_subscription_pull_provider<F, Fut>(
        &self,
        request: &weft_ingest::jobs::SubmitJob,
        start: Start,
        number: u64,
        stopped: CancellationToken,
        work: F,
    ) -> std::result::Result<(), (connectrpc::ConnectError, Option<u64>)>
    where
        F: FnOnce(weft_plugin_host::PluginHandle, Attempt, Vec<u8>, CancellationToken) -> Fut,
        Fut: Future<Output = std::result::Result<(), connectrpc::ConnectError>>,
    {
        use super::super::subscription_pull::rpc_error;
        let unprepared = |error| (rpc_error(error), None);
        let plugin = self
            .registry
            .pinned(&request.plugin_id, &request.artifact)
            .await
            .map_err(unprepared)?;
        if plugin.manifest().artifact != request.artifact
            || start.command_id != request.key.command_id
            || start.anonymous == start.account_id.is_some()
            || start.captured_file.is_set()
        {
            return Err(unprepared(Error::Conflict));
        }
        let attempt = Attempt::new(
            request
                .key
                .request_id()
                .map_err(Error::from)
                .map_err(unprepared)?,
            number,
        )
        .map_err(Error::from)
        .map_err(unprepared)?;
        let prep = Preparation::new(
            self.store.clone(),
            self.routes_runtime().cloned(),
            request.plugin_id.clone(),
            start,
            request
                .incremental
                .is_some()
                .then_some(SubscriptionExecution::Pull),
            false,
        );
        let result = async {
            let context = prep
                .prepare(&attempt, &stopped)
                .await
                .map_err(|error| match error {
                    Error::CredentialUnavailable(_) => connectrpc::ConnectError::unauthenticated(
                        "subscription credentials unavailable",
                    ),
                    other => rpc_error(other),
                })?;
            let cancel = stopped.child_token();
            let operation = work(plugin, attempt.clone(), context, cancel.clone());
            tokio::pin!(operation);
            tokio::select! { biased;
                _ = stopped.cancelled() => {},
                _ = prep.revoked() => {},
                _ = self.stop.cancelled() => {},
                result = &mut operation => return result,
            }
            cancel.cancel();
            attempt.cancel();
            let _ = operation.await;
            Err(connectrpc::ConnectError::canceled(
                "subscription provider stopped",
            ))
        }
        .await;
        let released = prep.release().await.map_err(rpc_error);
        result
            .and(released)
            .map_err(|error| (error, prep.credential_revision.get().copied()))
    }
}
