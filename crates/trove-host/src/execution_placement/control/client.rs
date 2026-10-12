use super::{
    Finished, MAX_CONTROL_BYTES, PlacementScope, RunOptions, Snapshot, api, rpc_error, wire,
};
use connectrpc::{ConnectError, client::CallOptions};
use std::{future::Future, time::Duration};
use trove_management::{
    Error, Result,
    placement::{PlacementIntent, PlacementKey, PlacementSnapshot, ProcessingState},
};
use weft_core::{client::Client, transport::Transport};

const CALL: Duration = Duration::from_secs(3600);

/// A borrowed existing UDS/Pair connection. No task or business owner is added.
/// Timeout, drop and transport failure detach observation; cancel is explicit.
#[derive(Clone)]
pub struct PlacementClient {
    client: Client,
    rpc: api::PlacementControlClient<Transport>,
    scope: PlacementScope,
}
impl PlacementClient {
    pub fn new(client: Client, scope: PlacementScope) -> Result<Self> {
        scope.validate().map_err(rpc_error)?;
        let (transport, config) = client
            .connection()
            .ok_or(Error::Invalid("placement control requires a connection"))?;
        if ["x-weft-remote", "x-weft-pair"]
            .iter()
            .any(|name| config.default_headers().contains_key(*name))
        {
            return Err(rpc_error(ConnectError::permission_denied(
                "placement control cannot be forwarded",
            )));
        }
        Ok(Self {
            client,
            rpc: api::PlacementControlClient::new(transport, config),
            scope,
        })
    }
    fn key(&self, key: &PlacementKey) -> Result<api::KeyRequest> {
        if self.client.lifetime().is_cancelled() {
            return Err(Error::Closed);
        }
        self.scope.key(key).map_err(rpc_error)?;
        Ok(api::KeyRequest {
            expected: Some(self.scope.clone().try_into().map_err(rpc_error)?).into(),
            key: Some(key.clone().try_into().map_err(rpc_error)?).into(),
            ..Default::default()
        })
    }
    fn check_snapshot(&self, snapshot: &PlacementSnapshot) -> Result<()> {
        self.scope.key(&snapshot.intent.key).map_err(rpc_error)?;
        let space = match &snapshot.processing {
            ProcessingState::Pending => None,
            ProcessingState::OriginalReady { original } => Some(original.space()),
            ProcessingState::RemuxPrepared { prepared } => Some(prepared.original.space()),
            ProcessingState::Fixed { artifact } => Some(artifact.output.space()),
        };
        if space.is_some_and(|space| space != &self.scope.space) {
            return Err(rpc_error(ConnectError::data_loss(
                "placement response workspace",
            )));
        }
        Ok(())
    }
    pub async fn submit(&self, intent: PlacementIntent) -> Result<PlacementSnapshot> {
        self.key(&intent.key)?;
        let intent = intent.canonical()?;
        let request = api::SubmitRequest {
            expected: Some(self.scope.clone().try_into().map_err(rpc_error)?).into(),
            intent: Some(intent.clone().try_into().map_err(rpc_error)?).into(),
            ..Default::default()
        };
        wire::checked(&request).map_err(rpc_error)?;
        let response = until(deadline(), self.rpc.submit_with_options(request, options())).await?;
        let snapshot: PlacementSnapshot = response.into_owned().try_into().map_err(rpc_error)?;
        if snapshot.intent != intent {
            return Err(rpc_error(ConnectError::data_loss(
                "placement submit identity",
            )));
        }
        self.check_snapshot(&snapshot)?;
        Ok(snapshot)
    }
    pub async fn get(&self, key: &PlacementKey) -> Result<Snapshot> {
        let response = until(
            deadline(),
            self.rpc.get_with_options(self.key(key)?, options()),
        )
        .await?;
        let snapshot: Snapshot = response.into_owned().try_into().map_err(rpc_error)?;
        if snapshot.placement.intent.key != *key {
            return Err(rpc_error(ConnectError::data_loss(
                "placement query identity",
            )));
        }
        self.check_snapshot(&snapshot.placement)?;
        Ok(snapshot)
    }
    pub async fn cancel_and_wait(&self, key: &PlacementKey) -> Result<Finished> {
        let response = until(
            deadline(),
            self.rpc
                .cancel_and_wait_with_options(self.key(key)?, options()),
        )
        .await?;
        let finished: Finished = response.into_owned().try_into().map_err(rpc_error)?;
        if finished.key != *key {
            return Err(rpc_error(ConnectError::data_loss(
                "placement cancel identity",
            )));
        }
        Ok(finished)
    }
    pub async fn run(&self, key: &PlacementKey, run: RunOptions) -> Result<Finished> {
        let request = api::RunRequest {
            placement: Some(self.key(key)?).into(),
            options: Some(run.try_into().map_err(rpc_error)?).into(),
            ..Default::default()
        };
        wire::checked(&request).map_err(rpc_error)?;
        let deadline = deadline();
        let mut stream = until(deadline, self.rpc.run_with_options(request, options())).await?;
        let first = until(deadline, stream.message())
            .await?
            .ok_or_else(|| rpc_error(ConnectError::data_loss("placement missing Accepted")))?
            .to_owned_message();
        wire::checked(&first).map_err(rpc_error)?;
        let accepted: PlacementKey = match first.event {
            Some(api::event::Event::Accepted(v)) => (*v).try_into().map_err(rpc_error)?,
            _ => return Err(rpc_error(ConnectError::data_loss("placement event order"))),
        };
        if accepted != *key {
            return Err(rpc_error(ConnectError::data_loss(
                "placement accepted identity",
            )));
        }
        let next = until(deadline, stream.message())
            .await?
            .ok_or_else(|| rpc_error(ConnectError::data_loss("placement missing Finished")))?
            .to_owned_message();
        wire::checked(&next).map_err(rpc_error)?;
        let finished: Finished = match next.event {
            Some(api::event::Event::Finished(v)) => (*v).try_into().map_err(rpc_error)?,
            _ => return Err(rpc_error(ConnectError::data_loss("placement event order"))),
        };
        if finished.key != accepted {
            return Err(rpc_error(ConnectError::data_loss(
                "placement completion identity",
            )));
        }
        if until(deadline, stream.message()).await?.is_some() {
            return Err(rpc_error(ConnectError::data_loss("extra placement event")));
        }
        Ok(finished)
    }
}
fn deadline() -> tokio::time::Instant {
    tokio::time::Instant::now() + CALL
}
fn options() -> CallOptions {
    CallOptions::default()
        .with_timeout(CALL)
        .with_max_message_size(MAX_CONTROL_BYTES)
        .with_element_memory_limit(MAX_CONTROL_BYTES * 4)
}
async fn until<T>(
    deadline: tokio::time::Instant,
    future: impl Future<Output = std::result::Result<T, ConnectError>>,
) -> Result<T> {
    tokio::time::timeout_at(deadline, future)
        .await
        .map_err(|_| {
            rpc_error(ConnectError::deadline_exceeded(
                "placement observation deadline; query or explicitly cancel the original command",
            ))
        })?
        .map_err(|error| {
            rpc_error(ConnectError::new(
                error.code,
                "placement transport failed; completion unconfirmed",
            ))
        })
}
