use super::{Finished, PlacementScope, api, rejected, rpc_error, wire};
use crate::execution_placement::{
    ExecutionPlacement,
    replication::control::{RetentionScope, failure},
};
use connectrpc::{
    ConnectError, Encodable, RequestContext, Response, ServiceRequest, ServiceResult, ServiceStream,
};
use futures::FutureExt;
use std::sync::Arc;
use trove_management::{
    api as common,
    placement::{PlacementIntent, PlacementKey, PlacementSnapshot},
    rpc::Authorizer,
};

/// No admission or task registry lives here. The original Management owns work.
pub struct PlacementControl {
    placement: Arc<ExecutionPlacement>,
    scope: PlacementScope,
    authorize: Authorizer,
    save_nodes: Vec<String>,
}
impl PlacementControl {
    pub fn new(
        placement: Arc<ExecutionPlacement>,
        scope: PlacementScope,
        authorize: Authorizer,
    ) -> trove_management::Result<Self> {
        scope.validate().map_err(rpc_error)?;
        if scope.execution_node_id != placement.processor.owner.identity() {
            return Err(trove_management::Error::Conflict);
        }
        let targets = placement
            .replication
            .as_ref()
            .ok_or(trove_management::Error::Invalid(
                "placement control requires authorized retention targets",
            ))?
            .release_targets();
        if targets.is_empty() {
            return Err(trove_management::Error::Invalid(
                "placement control requires retention targets",
            ));
        }
        let mut save_nodes = Vec::with_capacity(targets.len());
        for target in targets {
            RetentionScope {
                execution_node_id: scope.execution_node_id.clone(),
                target_node_id: target.node_id().into(),
                space: scope.space.clone(),
            }
            .validate()
            .map_err(rpc_error)?;
            save_nodes.push(target.node_id().to_owned());
        }
        Ok(Self {
            placement,
            scope,
            authorize,
            save_nodes,
        })
    }
    pub fn register(self, router: connectrpc::Router) -> connectrpc::Router {
        super::register(router, Arc::new(self))
    }
    pub fn scope(&self) -> &PlacementScope {
        &self.scope
    }
    fn authorize(&self, context: &RequestContext) -> Result<(), ConnectError> {
        if context.header("x-weft-remote").is_some() || context.header("x-weft-pair").is_some() {
            return Err(ConnectError::permission_denied(
                "placement control cannot be forwarded",
            ));
        }
        (self.authorize)(context)
            .map_err(|e| ConnectError::new(e.code, "placement control not authorized"))
    }
    fn expected(&self, expected: api::Scope) -> Result<(), ConnectError> {
        if PlacementScope::try_from(expected)? != self.scope {
            return Err(ConnectError::permission_denied(
                "placement scope not authorized",
            ));
        }
        Ok(())
    }
    fn key(&self, request: api::KeyRequest) -> Result<PlacementKey, ConnectError> {
        wire::checked(&request)?;
        self.expected(request.expected.into_option().ok_or_else(wire::missing)?)?;
        let key = request
            .key
            .into_option()
            .ok_or_else(wire::missing)?
            .try_into()?;
        self.scope.key(&key)?;
        Ok(key)
    }
    async fn source(&self, intent: &PlacementIntent) -> Result<(), ConnectError> {
        self.scope.key(&intent.key)?;
        let record = self
            .placement
            .management
            .store
            .get(common::Key {
                kind: "source".into(),
                id: intent.source_id.clone(),
                ..Default::default()
            })
            .await
            .map_err(rejected)?;
        let Some(common::record::Value::Source(source)) = record.value else {
            return Err(ConnectError::data_loss("placement source type"));
        };
        // Source workspace/node identities are immutable in Management. Revision
        // and pin/idempotency checks remain in its original binding transaction.
        if source.execution_node_id != self.scope.execution_node_id
            || source.workspace_id != self.scope.space.workspace_id
        {
            return Err(ConnectError::permission_denied(
                "placement source not authorized",
            ));
        }
        Ok(())
    }
    fn saves(&self, intent: &PlacementIntent) -> Result<(), ConnectError> {
        if intent
            .save_node_ids
            .iter()
            .any(|id| !self.save_nodes.contains(id))
        {
            return Err(ConnectError::permission_denied(
                "placement save node not authorized",
            ));
        }
        Ok(())
    }
    async fn snapshot(&self, key: &PlacementKey) -> Result<PlacementSnapshot, ConnectError> {
        let snapshot = self.placement.snapshot(key).await.map_err(rejected)?;
        self.source(&snapshot.intent).await?;
        Ok(snapshot)
    }
}
impl api::PlacementControl for PlacementControl {
    async fn submit<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, api::SubmitRequest>,
    ) -> ServiceResult<impl Encodable<api::PlacementSnapshot> + Send + use<'a>> {
        self.authorize(&context)?;
        let request = request.to_owned_message();
        wire::checked(&request)?;
        self.expected(request.expected.into_option().ok_or_else(wire::missing)?)?;
        let intent: PlacementIntent = request
            .intent
            .into_option()
            .ok_or_else(wire::missing)?
            .try_into()?;
        self.source(&intent).await?;
        self.saves(&intent)?;
        let snapshot = self.placement.submit(intent).await.map_err(rejected)?;
        Ok(Response::new(api::PlacementSnapshot::try_from(snapshot)?))
    }
    async fn run(
        &self,
        context: RequestContext,
        request: ServiceRequest<'_, api::RunRequest>,
    ) -> ServiceResult<ServiceStream<impl Encodable<api::Event> + Send + use<>>> {
        self.authorize(&context)?;
        let request = request.to_owned_message();
        wire::checked(&request)?;
        let key = self.key(request.placement.into_option().ok_or_else(wire::missing)?)?;
        let options: super::RunOptions = request
            .options
            .into_option()
            .ok_or_else(wire::missing)?
            .try_into()?;
        let snapshot = self.snapshot(&key).await?;
        self.saves(&snapshot.intent)?;
        let start = options.start(&key)?;
        // Management accepts and owns the future before the stream is returned.
        // There is intentionally no disconnect guard or cancellation-on-drop.
        let execution = self.placement.run(&key, start).await.map_err(rejected)?;
        Ok(Response::stream(futures::stream::unfold(
            (0_u8, execution, key),
            |(step, execution, key)| async move {
                let event = match step {
                    0 => {
                        let accepted = crate::execution_placement::replication::control::api::PlacementKey::try_from(key.clone());
                        accepted.map(|accepted| api::Event {
                            event: Some(api::event::Event::Accepted(accepted.into())),
                            ..Default::default()
                        })
                    }
                    1 => {
                        let result = finish(key.clone(), execution.wait().await)
                            .and_then(api::Finished::try_from);
                        result.map(|finished| api::Event {
                            event: Some(api::event::Event::Finished(finished.into())),
                            ..Default::default()
                        })
                    }
                    _ => return None,
                }
                .and_then(|event| {
                    wire::checked(&event)?;
                    Ok(event)
                });
                Some((event, (step + 1, execution, key)))
            },
        )))
    }
    async fn get<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, api::KeyRequest>,
    ) -> ServiceResult<impl Encodable<api::Snapshot> + Send + use<'a>> {
        self.authorize(&context)?;
        let key = self.key(request.to_owned_message())?;
        let placement = self.snapshot(&key).await?;
        let job = self
            .placement
            .management
            .job(&key.job.command_id)
            .await
            .map_err(rejected)?;
        // Never turn Get into an unbounded Wait. Capture only the already-ready
        // original Failure matching the Job error ID, even if another Run races.
        let execution_failure = if let Some(id) = &job.error_id {
            match self
                .placement
                .management
                .wait(&key.job.command_id)
                .now_or_never()
            {
                Some(Err(error)) if &error.id == id => Some(failure::project(error)?),
                _ => None,
            }
        } else {
            None
        };
        Ok(Response::new(api::Snapshot::try_from(super::Snapshot {
            placement,
            job,
            execution_failure,
        })?))
    }
    async fn cancel_and_wait<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, api::KeyRequest>,
    ) -> ServiceResult<impl Encodable<api::Finished> + Send + use<'a>> {
        self.authorize(&context)?;
        let key = self.key(request.to_owned_message())?;
        self.snapshot(&key).await?;
        // This is the existing command-scoped cancel/owned join, never a new run.
        let result = self.placement.cancel(&key).await;
        Ok(Response::new(api::Finished::try_from(finish(
            key, result,
        )?)?))
    }
}
fn finish(
    key: PlacementKey,
    result: Result<common::Job, trove_management::Failure>,
) -> Result<Finished, ConnectError> {
    let outcome = match result {
        Ok(job) => Ok(job),
        Err(error) => Err(failure::project(error)?),
    };
    Ok(Finished { key, outcome })
}
