//! One ephemeral Capture, owned by the existing management execution.
use super::{execution, *};
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::watch;
use trove_browser_contract::{Capture, encode_ingest_context, media_id, page_id, unix_ms};
use weft_plugin_host::Attempt;
use weft_route::{AcquireRoute, RouteError, RoutePermit, RouteSelection};

mod writeback;
pub use writeback::CaptureWritebackPage;

// No Debug and no serialized product record: these fields contain upstream
// authorization material, not node Account credentials or durable job input.
pub(super) struct Input {
    capture: Box<Capture>,
    media_id: String,
    selection: RouteSelection,
}

impl Input {
    pub(super) fn take(request: &mut Start) -> Result<Option<Self>> {
        let Some(input) = std::mem::take(&mut request.captured_file).into_option() else {
            return Ok(None);
        };
        if !request.anonymous || request.account_id.is_some() || !request.context_json.is_empty() {
            return Err(Error::Invalid(
                "captured file requires anonymous without other context",
            ));
        }
        let selection = match request.route.as_option().and_then(|r| r.selection.as_ref()) {
            Some(route_choice::Selection::Direct(true)) => RouteSelection::Direct,
            Some(route_choice::Selection::Node(id)) => RouteSelection::Node(id.clone()),
            Some(route_choice::Selection::Pool(id)) => RouteSelection::Pool(id.clone()),
            _ => {
                return Err(Error::Invalid(
                    "captured file requires direct, node or pool",
                ));
            }
        };
        if input.capture_v1_json.len() > store::MAX_CONTEXT_BYTES {
            return Err(Error::Capacity);
        }
        let capture = Capture::parse(&input.capture_v1_json, now()?).map_err(contract_error)?;
        let matches_single_media = capture.media.len() == 1
            && media_id(&capture, &capture.media[0]).map_err(contract_error)? == input.media_id;
        let matches_observed_snapshot = capture.provider != "browser"
            && capture.observed_snapshot.as_ref().is_some_and(|snapshot| {
                let page_match = page_id(&capture)
                    .map(|pid| pid == input.media_id)
                    .unwrap_or(false);
                let work_match = input.media_id == snapshot.work_id
                    || input.media_id == format!("{}:work:{}", capture.provider, snapshot.work_id);
                page_match || work_match
            });
        if !matches_single_media && !matches_observed_snapshot {
            return Err(Error::Invalid(
                "captured file requires one media or observed snapshot identity",
            ));
        }
        Ok(Some(Self {
            capture: Box::new(capture),
            media_id: input.media_id,
            selection,
        }))
    }

    pub(super) async fn check_binding(
        &self,
        store: &ManagementStore,
        binding: &Binding,
    ) -> Result<()> {
        let record = store
            .get(Key {
                kind: "source".into(),
                id: binding.source_id.clone(),
                ..Default::default()
            })
            .await?;
        let Some(record::Value::Source(source)) = record.value else {
            return Err(Error::Schema);
        };
        if !source.enabled {
            return Err(Error::Disabled);
        }
        let request = &binding.request;
        if record.revision != binding.source_revision
            || source.id != binding.source_id
            || source.provider != format!("trove.{}", self.capture.provider)
            || source.provider != request.plugin_id
            || source.execution_node_id != store.node_id
            || source.execution_node_id != request.target_node
            || source.remote_id != self.media_id
            || source.remote_id != request.source
            || source.workspace_id != request.space.workspace_id
            || request.space.app_id != "trove"
            || source.parent_item_id != request.parent_item_id
            || source.entry_name != request.name
            || request.expected_root.is_some()
        {
            return Err(Error::Conflict);
        }
        Ok(())
    }
}

fn now() -> Result<u64> {
    unix_ms().map_err(contract_error)
}

fn contract_error(error: trove_browser_contract::Error) -> Error {
    match error {
        trove_browser_contract::Error::Capacity => Error::Capacity,
        trove_browser_contract::Error::Expired => {
            Error::Ingest(weft_ingest::Error::ContextPreparation(Arc::new(
                connectrpc::ConnectError::unauthenticated("captured file has expired"),
            )))
        }
        _ => Error::Invalid("invalid captured file"),
    }
}

// Concrete preparation state, including the retained permit and first typed
// error. No second execution registry, task, runtime or durable lease.
struct Preparation {
    input: Input,
    store: ManagementStore,
    binding: Binding,
    routes: Arc<RouteRuntime>,
    revoked: watch::Sender<Option<CancellationToken>>,
    permit: Mutex<Option<RoutePermit>>,
    failure: Mutex<Option<Error>>,
    entered: AtomicBool,
}

impl Preparation {
    fn writeback(&self) -> bool {
        cfg!(target_os = "macos")
            && self.store.connection.get_database_backend() == sea_orm::DbBackend::Sqlite
            && self.binding.request.incremental.is_none()
            && self.binding.placement.is_none()
    }

    fn callback(self: &Arc<Self>) -> weft_ingest::ContextPreparation {
        let retained = self.clone();
        Arc::new(move |attempt, stopped| {
            let retained = retained.clone();
            async move {
                let result = if retained.entered.swap(true, Ordering::AcqRel) {
                    Err(Error::Conflict)
                } else {
                    retained.prepare(&attempt, &stopped).await
                };
                result.map_err(|error| {
                    let code = error.code();
                    retained
                        .failure
                        .lock()
                        .expect("capture preparation error")
                        .get_or_insert(error);
                    connectrpc::ConnectError::new(code, "captured file preparation failed")
                })
            }
            .boxed()
        })
    }

    async fn prepare(&self, attempt: &Attempt, stopped: &CancellationToken) -> Result<Vec<u8>> {
        current(attempt, stopped)?;
        let invocation = attempt.invocation();
        // This feature accepts a new single-file attempt, never a replay of an
        // unknown or failed Capture command with replacement short-lived input.
        if invocation.attempt != 1
            || invocation.request_id != self.binding.request.key.request_id()?
        {
            return Err(Error::Conflict);
        }
        let permit = self
            .routes
            .acquire(
                AcquireRoute {
                    plugin_id: self.binding.request.plugin_id.clone(),
                    request_id: invocation.request_id,
                    attempt: invocation.attempt,
                    selection: self.input.selection.clone(),
                },
                stopped.clone(),
            )
            .await
            .map_err(|error| {
                if matches!(error, RouteError::Cancelled) && stopped.is_cancelled() {
                    Error::Ingest(weft_ingest::Error::Cancelled)
                } else {
                    error.into()
                }
            })?;
        let lease = permit.lease().clone();
        let cancellation = permit.cancellation();
        // Store BEFORE Source/clock/encoding checks: even an encoder failure
        // must reach explicit Release ACK, after the original RunHandle joins.
        *self.permit.lock().expect("capture route") = Some(permit);
        self.revoked.send_replace(Some(cancellation));
        self.input.check_binding(&self.store, &self.binding).await?;
        current(attempt, stopped)?;
        let bytes =
            encode_ingest_context(&self.input.capture, &lease, now()?).map_err(contract_error)?;
        if bytes.len() > store::MAX_CONTEXT_BYTES {
            return Err(Error::Capacity);
        }
        // Enroll the validated first attempt before the provider receives any input.
        // A process exit immediately after publication is recoverable from the Job target.
        if self.writeback() {
            self.store.enroll_capture_writeback(&self.binding).await?;
        }
        current(attempt, stopped)?;
        Ok(bytes)
    }

    fn restore<T>(&self, result: Result<T>) -> Result<T> {
        let cause = self
            .failure
            .lock()
            .expect("capture preparation error")
            .clone();
        match (result, cause) {
            (Err(error), Some(cause)) => Err(restore_cause(error, &cause)),
            (Ok(_), Some(cause)) => Err(cause),
            (result, None) => result,
        }
    }
}

fn current(attempt: &Attempt, stopped: &CancellationToken) -> Result<()> {
    if stopped.is_cancelled() {
        return Err(Error::Ingest(weft_ingest::Error::Cancelled));
    }
    attempt
        .ensure_current()
        .map_err(|e| Error::Ingest(weft_ingest::Error::Provider(e)))
}

// Replace the callback's safe transport envelope with its original typed
// cause, preserving real Ingest/SQL cleanup errors on their own branch.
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
        other if execution::interrupted(&other) => cause.clone(),
        other => Error::Cleanup {
            cause: Arc::new(cause.clone()),
            cleanup: Arc::new(other),
        },
    }
}

async fn revocation(receiver: &mut watch::Receiver<Option<CancellationToken>>) {
    loop {
        let token = receiver.borrow().clone();
        if let Some(token) = token {
            token.cancelled().await;
            return;
        }
        if receiver.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stop {
    Cancel,
    Shutdown,
    Revoked,
}

impl Stop {
    fn finish(self, joined: Result<JobRecord>) -> Result<JobRecord> {
        match (self, joined) {
            (Self::Revoked, Err(error)) if !execution::interrupted(&error) => Err(error),
            (Self::Revoked, _) => Err(Error::Route(RouteError::Cancelled)),
            (_, joined) => joined,
        }
    }
}

async fn stopping(
    control: &execution::Control,
    receiver: &mut watch::Receiver<Option<CancellationToken>>,
) -> Stop {
    tokio::select! { biased;
        _ = control.cancel.cancelled() => Stop::Cancel,
        _ = control.shutdown.cancelled() => Stop::Shutdown,
        _ = revocation(receiver) => {
            // Ingest close cancels writer_stop, which also cancels the permit.
            // Recheck after polling revocation: shutdown can arrive between
            // the two polls. Select the original close/join path before issuing
            // any withdrawal; do not relabel an already selected revocation.
            if control.shutdown.is_cancelled() {
                Stop::Shutdown
            } else {
                Stop::Revoked
            }
        }
    }
}

pub(super) async fn execute(
    store: ManagementStore,
    ingest: &IngestRuntime,
    routes: Option<Arc<RouteRuntime>>,
    plugin: PluginHandle,
    binding: &Binding,
    input: Input,
    control: &execution::Control,
) -> Result<Job> {
    Box::pin(execute_inner(
        store, ingest, routes, plugin, binding, input, control,
    ))
    .await
}

async fn execute_inner(
    store: ManagementStore,
    ingest: &IngestRuntime,
    routes: Option<Arc<RouteRuntime>>,
    plugin: PluginHandle,
    binding: &Binding,
    input: Input,
    control: &execution::Control,
) -> Result<Job> {
    if control.cancel.is_cancelled() {
        return execution::withdraw(ingest, binding).await;
    }
    if control.shutdown.is_cancelled() {
        return execution::normalize(
            ingest,
            binding,
            Err(Error::Ingest(weft_ingest::Error::Closed)),
        )
        .await;
    }
    let routes = routes.ok_or(Error::Invalid("route runtime is not attached"))?;
    let (tx, mut rx) = watch::channel(None);
    let retained = Arc::new(Preparation {
        input,
        store,
        binding: binding.clone(),
        routes,
        revoked: tx,
        permit: Mutex::new(None),
        failure: Mutex::new(None),
        entered: AtomicBool::new(false),
    });
    let prepare = retained.callback();
    let running = async {
        // Await admission even if cancel/close arrives during its SQL read.
        let handle = match ingest.start_with_context(&binding.request.key, plugin, prepare).await {
            Ok(handle) => handle,
            Err(error) => return execution::normalize(ingest, binding, Err(error.into())).await,
        };
        let waiting = async {
            tokio::select! { biased;
                reason = stopping(control, &mut rx) => {
                    control.progress.draining();
                    let joined = match reason {
                        Stop::Cancel | Stop::Revoked => cancel_join(ingest, binding, &handle, &retained).await,
                        Stop::Shutdown => {
                            ingest.begin_close();
                            retained.restore(handle.wait().await.map(|s| JobRecord::Full(Box::new(s))).map_err(Error::from))
                        }
                    };
                    reason.finish(joined)
                }
                result = handle.wait() => retained.restore(result.map(|s| JobRecord::Full(Box::new(s))).map_err(Error::from)),
            }
        };
        let outcome = control.progress.observe(handle.progress(), waiting).await;
        execution::normalize(ingest, binding, outcome).await
    }.await;
    let permit = retained.permit.lock().expect("capture route").take();
    let release = match permit {
        Some(permit) => permit.release().await.map_err(Error::from),
        None => Ok(()),
    };
    let result = Error::combine(running, release);
    if retained.writeback() {
        // Freeze the proof before a joined Job can be compacted. The coordinator
        // also reconciles the admission marker after an interrupted publication.
        let frozen = retained
            .store
            .freeze_capture_writeback(&binding.request.key.command_id)
            .await;
        return Error::combine(result, frozen.map(|_| ()));
    }
    result
}

async fn cancel_join(
    ingest: &IngestRuntime,
    binding: &Binding,
    handle: &weft_ingest::RunHandle,
    retained: &Preparation,
) -> Result<JobRecord> {
    let cancelled = ingest
        .cancel_and_wait(&binding.request.key)
        .await
        .map_err(Error::from);
    // cancel_and_wait can itself fail (including concurrent close); always join
    // the original handle as well before permitting route release.
    let joined = handle
        .wait()
        .await
        .map(|s| JobRecord::Full(Box::new(s)))
        .map_err(Error::from);
    let cancelled = retained.restore(cancelled);
    match retained.restore(joined) {
        Err(error) if !execution::interrupted(&error) => {
            Error::combine(Err(error), cancelled.map(|_| ()))
        }
        _ => cancelled,
    }
}

#[cfg(test)]
mod close_contract;
#[cfg(test)]
mod input_contract;
