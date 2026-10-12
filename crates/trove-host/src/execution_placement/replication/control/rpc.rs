use super::super::{RetentionAccess, RetentionReceiver, RetentionTarget};
use super::{Accepted, Finished, RetentionScope, api, failure, wire};
use connectrpc::{
    ConnectError, Encodable, RequestContext, Response, ServiceRequest, ServiceResult, ServiceStream,
};
use std::sync::Arc;
use trove_management::{placement::retention::*, rpc::Authorizer};

/// A borrowed Receiver plus mandatory control authorization. Pair/FileService
/// authentication never installs this service or supplies this grant implicitly.
pub struct RetentionControl {
    receiver: RetentionReceiver,
    scope: RetentionScope,
    authorize: Authorizer,
}
impl RetentionControl {
    pub fn new(
        receiver: RetentionReceiver,
        access: RetentionAccess,
        authorize: Authorizer,
    ) -> trove_management::Result<Self> {
        let scope = RetentionScope {
            execution_node_id: access.execution_node_id,
            target_node_id: receiver.node_id().into(),
            space: access.space,
        };
        scope.validate().map_err(super::super::verify::rpc)?;
        Ok(Self {
            receiver,
            scope,
            authorize,
        })
    }
    pub fn register(self, router: connectrpc::Router) -> connectrpc::Router {
        super::register(router, Arc::new(self))
    }
    pub fn scope(&self) -> &RetentionScope {
        &self.scope
    }
    fn authorize(&self, context: &RequestContext) -> Result<(), ConnectError> {
        if context.header("x-weft-remote").is_some() || context.header("x-weft-pair").is_some() {
            return Err(ConnectError::permission_denied(
                "retention control cannot be forwarded",
            ));
        }
        (self.authorize)(context)
            .map_err(|e| ConnectError::new(e.code, "retention control not authorized"))
    }
}
impl api::RetentionControl for RetentionControl {
    async fn ensure(
        &self,
        context: RequestContext,
        request: ServiceRequest<'_, api::RetentionRequest>,
    ) -> ServiceResult<ServiceStream<impl Encodable<api::Event> + Send + use<>>> {
        self.authorize(&context)?;
        let request: RetentionRequest = request.to_owned_message().try_into()?;
        self.scope.request(&request)?;
        // Await pre-admission CAS use, then synchronously admit before returning
        // the stream. It captures this exact completion, never another Ensure/Get.
        let run = self
            .receiver
            .start(request.clone())
            .await
            .map_err(failure::connect)?;
        let accepted = Accepted {
            request,
            run_id: run.id().into(),
        };
        let run = Disconnect(run);
        let accepted_wire: api::Accepted = accepted.clone().try_into()?;
        Ok(Response::stream(futures::stream::unfold(
            (0_u8, run, accepted, accepted_wire),
            |(step, run, accepted, accepted_wire)| async move {
                let event = match step {
                    0 => Ok(api::Event {
                        event: Some(api::event::Event::Accepted(accepted_wire.clone().into())),
                        ..Default::default()
                    }),
                    1 => finished(&run.0, accepted.clone()).await.and_then(|v| {
                        Ok(api::Event {
                            event: Some(api::event::Event::Finished(
                                api::Finished::try_from(v)?.into(),
                            )),
                            ..Default::default()
                        })
                    }),
                    _ => return None,
                };
                let event = event.and_then(|v| {
                    wire::checked(&v)?;
                    Ok(v)
                });
                Some((event, (step + 1, run, accepted, accepted_wire)))
            },
        )))
    }
    async fn cancel_and_wait<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, api::Accepted>,
    ) -> ServiceResult<impl Encodable<api::Finished> + Send + use<'a>> {
        self.authorize(&context)?;
        let accepted: Accepted = request.to_owned_message().try_into()?;
        self.scope.request(&accepted.request)?;
        let run = self
            .receiver
            .accepted_run(&accepted.request, &accepted.run_id)
            .map_err(failure::connect)?;
        run.cancel();
        Ok(Response::new(api::Finished::try_from(
            finished(&run, accepted).await?,
        )?))
    }
    async fn get<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, api::GetRequest>,
    ) -> ServiceResult<impl Encodable<api::RetentionRecord> + Send + use<'a>> {
        self.authorize(&context)?;
        let request = request.to_owned_message();
        wire::checked(&request)?;
        let space = wire::space(request.space.into_option().ok_or_else(wire::missing)?)?;
        let key: RetentionKey = request
            .key
            .into_option()
            .ok_or_else(wire::missing)?
            .try_into()?;
        self.scope.key(&key, &space)?;
        let record = self
            .receiver
            .get_retention(&key)
            .await
            .map_err(failure::connect)?;
        self.scope.request(&record.request)?;
        Ok(Response::new(api::RetentionRecord::try_from(record)?))
    }
}
async fn finished(run: &RetentionRun, accepted: Accepted) -> Result<Finished, ConnectError> {
    let outcome = match run.wait().await {
        Ok(record) => Ok(record),
        Err(error) => Err(failure::project(error)?),
    };
    let value = Finished { accepted, outcome };
    value.validate()?;
    Ok(value)
}
// A lost transport signals the same original run. Management still owns/join it;
// neither this Drop nor an HTTP EOF promises remote cleanup acknowledgement.
struct Disconnect(RetentionRun);
impl Drop for Disconnect {
    fn drop(&mut self) {
        self.0.cancel();
    }
}
