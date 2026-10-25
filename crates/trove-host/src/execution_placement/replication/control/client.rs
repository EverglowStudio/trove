use super::super::{
    RetentionTarget,
    verify::{CALL, rpc, stop},
};
use super::{Accepted, Finished, MAX_CONTROL_BYTES, RetentionScope, api, failure, wire};
use connectrpc::{ConnectError, client::CallOptions};
use futures::{FutureExt, StreamExt, future::BoxFuture};
use std::future::Future;
use tokio_util::sync::CancellationToken;
use trove_management::{Error, Result, placement::retention::*};
use weft_core::{client::Client, transport::Transport};

/// Borrows an already authorized, non-forwarded connection and explicit E/T/space
/// binding. The outer Management placement execution owns this future. No task
/// is spawned here; dropping a UI observer cannot detach the owner's work.
#[derive(Clone)]
pub struct RemoteRetentionTarget {
    client: Client,
    rpc: api::RetentionControlClient<Transport>,
    scope: RetentionScope,
}
impl RemoteRetentionTarget {
    pub fn new(client: Client, scope: RetentionScope) -> Result<Self> {
        scope.validate().map_err(rpc)?;
        let (transport, config) = client.connection().ok_or(Error::Invalid(
            "retention control requires a remote connection",
        ))?;
        if ["x-weft-remote", "x-weft-pair"]
            .iter()
            .any(|name| config.default_headers().contains_key(*name))
        {
            return Err(rpc(ConnectError::permission_denied(
                "retention control cannot be forwarded",
            )));
        }
        Ok(Self {
            client,
            rpc: api::RetentionControlClient::new(transport, config),
            scope,
        })
    }

    /// A matching typed completion acknowledges only the named original run.
    /// This never starts another Ensure and never substitutes a historical Get.
    pub async fn cancel_and_wait(&self, accepted: &Accepted) -> Result<Finished> {
        accepted.validate().map_err(rpc)?;
        self.scope.request(&accepted.request).map_err(rpc)?;
        let response = bounded(
            self.rpc
                .cancel_and_wait_with_options(accepted.clone().try_into().map_err(rpc)?, options()),
        )
        .await?;
        let finished: Finished = response.into_owned().try_into().map_err(rpc)?;
        if finished.accepted != *accepted {
            return Err(rpc(ConnectError::data_loss("retention cancel identity")));
        }
        Ok(finished)
    }

    async fn wait_metadata(
        &self,
        request: &RetentionRequest,
        deadline: tokio::time::Instant,
        cancel: &CancellationToken,
        shutdown: &CancellationToken,
        lifetime: &weft_core::CancellationToken,
    ) -> Result<()> {
        // metadata synchronization applies metadata independently of processing. Observe its actual
        // target fence before Ensure, within the original control deadline.
        // This read-only stream admits no retention work and owns no task.
        let file = &request.artifact.output;
        let mut changes = self.client.item_watch(file.space().clone());
        let wait = async {
            while let Some(state) = changes.next().await {
                let state = state?;
                if state.key != *file.space() {
                    return Err(ConnectError::data_loss("retention metadata scope"));
                }
                if covers(&state.applied_version, &file.required_applied) {
                    return Ok(());
                }
            }
            Err(ConnectError::unavailable("retention metadata watch ended"))
        };
        tokio::select! { biased;
            _ = cancel.cancelled() => Err(Error::Ingest(weft_ingest::Error::Cancelled)),
            _ = shutdown.cancelled() => Err(Error::Closed),
            _ = lifetime.cancelled() => Err(Error::Closed),
            result = until(deadline, wait) => result,
        }
    }

    async fn receive(
        &self,
        request: RetentionRequest,
        cancel: CancellationToken,
        shutdown: CancellationToken,
    ) -> Result<RetentionRecord> {
        stop(&cancel, &shutdown)?;
        self.scope.request(&request).map_err(rpc)?;
        let lifetime = self.client.lifetime();
        if lifetime.is_cancelled() {
            return Err(Error::Closed);
        }
        let request_wire = request.clone().try_into().map_err(rpc)?;
        let deadline = tokio::time::Instant::now() + CALL;
        self.wait_metadata(&request, deadline, &cancel, &shutdown, &lifetime)
            .await?;
        stop(&cancel, &shutdown)?;
        if lifetime.is_cancelled() {
            return Err(Error::Closed);
        }
        // Retain admission until Accepted or a concrete error/deadline. Before
        // Accepted there is no exact remote identity that a caller may invent.
        let mut stream = until(
            deadline,
            self.rpc.ensure_with_options(request_wire, options()),
        )
        .await
        .map_err(failure::unknown)?;
        let first = until(deadline, stream.message())
            .await
            .map_err(failure::unknown)?
            .ok_or_else(|| {
                failure::unknown(rpc(ConnectError::data_loss("retention missing Accepted")))
            })?;
        let first = first.to_owned_message();
        wire::checked(&first)
            .map_err(rpc)
            .map_err(failure::unknown)?;
        let accepted: Accepted = match first.event {
            Some(api::event::Event::Accepted(v)) => {
                (*v).try_into().map_err(rpc).map_err(failure::unknown)?
            }
            _ => {
                return Err(failure::unknown(rpc(ConnectError::data_loss(
                    "retention event order",
                ))));
            }
        };
        if accepted.request != request {
            return Err(failure::unknown(rpc(ConnectError::data_loss(
                "retention accepted identity",
            ))));
        }
        let wait = async {
            let next = until(deadline, stream.message())
                .await?
                .ok_or_else(|| rpc(ConnectError::data_loss("retention missing Finished")))?;
            let next = next.to_owned_message();
            wire::checked(&next).map_err(rpc)?;
            let finished: Finished = match next.event {
                Some(api::event::Event::Finished(v)) => (*v).try_into().map_err(rpc)?,
                _ => return Err(rpc(ConnectError::data_loss("retention event order"))),
            };
            if finished.accepted != accepted {
                return Err(rpc(ConnectError::data_loss(
                    "retention completion identity",
                )));
            }
            // A Finished frame followed by a failed trailer or extra frame is
            // not a deliverable fresh receipt. EOF alone is never completion.
            if until(deadline, stream.message()).await?.is_some() {
                return Err(rpc(ConnectError::data_loss("extra retention event")));
            }
            Ok(finished)
        };
        tokio::pin!(wait);
        let signal = async {
            tokio::select! {
                _ = cancel.cancelled() => {},
                _ = shutdown.cancelled() => {},
                _ = lifetime.cancelled() => {},
            }
        };
        tokio::select! { biased;
            result = &mut wait => match result {
                Ok(finished) => finished.into_result(),
                Err(primary) => Err(reconcile_loss(primary, self.cancel_and_wait(&accepted).await)),
            },
            _ = signal => {
                // Signal the exact original run and drain both observations.
                // Retain the primary error even if another reply proves joined.
                let (observed, cancelled) = tokio::join!(&mut wait, self.cancel_and_wait(&accepted));
                reconcile_cancel(observed, cancelled)
            },
        }
    }
}
impl RetentionTarget for RemoteRetentionTarget {
    fn node_id(&self) -> &str {
        &self.scope.target_node_id
    }
    fn ensure(
        &self,
        request: RetentionRequest,
        cancel: CancellationToken,
        shutdown: CancellationToken,
    ) -> BoxFuture<'static, Result<RetentionRecord>> {
        let this = self.clone();
        async move { this.receive(request, cancel, shutdown).await }.boxed()
    }
    fn get(&self, key: RetentionKey) -> BoxFuture<'static, Result<RetentionRecord>> {
        let this = self.clone();
        async move {
            this.scope.key(&key, &this.scope.space).map_err(rpc)?;
            if this.client.lifetime().is_cancelled() {
                return Err(Error::Closed);
            }
            let request = api::GetRequest {
                space: Some(this.scope.space.clone().into()).into(),
                key: Some(key.clone().try_into().map_err(rpc)?).into(),
                ..Default::default()
            };
            wire::checked(&request).map_err(rpc)?;
            let response = bounded(this.rpc.get_with_options(request, options())).await?;
            let record: RetentionRecord = response.into_owned().try_into().map_err(rpc)?;
            this.scope.request(&record.request).map_err(rpc)?;
            if record.request.key() != key {
                return Err(Error::Conflict);
            }
            Ok(record)
        }
        .boxed()
    }
}
fn reconcile_loss(primary: Error, cancelled: Result<Finished>) -> Error {
    match cancelled {
        Ok(finished) => match finished.into_result() {
            Ok(_) => primary,
            Err(cleanup) => failure::combine(primary, cleanup),
        },
        Err(cleanup) => failure::unknown(failure::combine(primary, cleanup)),
    }
}
fn reconcile_cancel(
    observed: Result<Finished>,
    cancelled: Result<Finished>,
) -> Result<RetentionRecord> {
    match (observed, cancelled) {
        (Ok(observed), Ok(cancelled)) if observed == cancelled => observed.into_result(),
        (Ok(_), Ok(_)) => Err(failure::unknown(rpc(ConnectError::data_loss(
            "retention cancel completion mismatch",
        )))),
        (Err(primary), cancelled) => Err(reconcile_loss(primary, cancelled)),
        (Ok(observed), Err(cleanup)) => match observed.into_result() {
            Ok(_) => Err(cleanup),
            Err(primary) => Err(failure::combine(primary, cleanup)),
        },
    }
}
fn options() -> CallOptions {
    CallOptions::default()
        .with_timeout(CALL)
        .with_max_message_size(MAX_CONTROL_BYTES)
        .with_element_memory_limit(MAX_CONTROL_BYTES * 4)
}
async fn bounded<T>(
    future: impl Future<Output = std::result::Result<T, ConnectError>>,
) -> Result<T> {
    until(tokio::time::Instant::now() + CALL, future).await
}
async fn until<T>(
    deadline: tokio::time::Instant,
    future: impl Future<Output = std::result::Result<T, ConnectError>>,
) -> Result<T> {
    tokio::time::timeout_at(deadline, future)
        .await
        .map_err(|_| {
            rpc(ConnectError::deadline_exceeded(
                "retention control deadline",
            ))
        })?
        .map_err(failure::transport)
}
