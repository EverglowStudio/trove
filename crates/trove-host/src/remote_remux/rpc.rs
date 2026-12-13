use super::{RemoteRemux, RemoteRemuxRun, failure};
use connectrpc::{
    ConnectError, Encodable, RequestContext, Response, ServiceRequest, ServiceResult, ServiceStream,
};
use std::sync::Arc;
use trove_core::library::remux::{self, RemoteRemuxEvent, RemoteRemuxRequest, api};

struct Rpc(Arc<RemoteRemux>);

pub(super) fn register(
    service: Arc<RemoteRemux>,
    router: connectrpc::Router,
) -> connectrpc::Router {
    remux::register(router, Arc::new(Rpc(service)))
}

pub(super) fn authorize(context: &RequestContext) -> Result<(), ConnectError> {
    if context.header("x-weft-remote").is_some() || context.header("x-weft-pair").is_some() {
        return Err(ConnectError::permission_denied(
            "remote remux cannot be forwarded",
        ));
    }
    Ok(())
}

impl api::RemoteRemux for Rpc {
    async fn probe(
        &self,
        context: RequestContext,
        request: ServiceRequest<'_, api::VideoSourceRequest>,
    ) -> ServiceResult<ServiceStream<impl Encodable<api::RemoteRemuxEvent> + Send + use<>>> {
        authorize(&context)?;
        let request = request.to_owned_message().try_into()?;
        let run = self.0.probe(request).await.map_err(failure::connect)?;
        Ok(Response::stream(events(run)))
    }

    async fn remux(
        &self,
        context: RequestContext,
        request: ServiceRequest<'_, api::RemuxRequest>,
    ) -> ServiceResult<ServiceStream<impl Encodable<api::RemoteRemuxEvent> + Send + use<>>> {
        authorize(&context)?;
        let request = request.to_owned_message().try_into()?;
        let run = self
            .0
            .prepare_new(RemoteRemuxRequest::Remux(request))
            .await
            .map_err(failure::connect)?;
        Ok(Response::stream(events(run)))
    }

    async fn cancel_and_wait<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, api::RemoteRemuxOperation>,
    ) -> ServiceResult<impl Encodable<api::RemoteRemuxFinished> + Send + use<'a>> {
        authorize(&context)?;
        let operation = request.to_owned_message().try_into()?;
        let finished = self.0.cancel_and_wait(operation).await?;
        Ok(Response::new(api::RemoteRemuxFinished::try_from(finished)?))
    }
}

/// Only the transport observer signals cancellation on drop. The owned task,
/// latest terminal and close barrier retain the actual completion independently.
struct Disconnect(RemoteRemuxRun);
impl Drop for Disconnect {
    fn drop(&mut self) {
        self.0.request_cancel();
    }
}

fn events(
    run: RemoteRemuxRun,
) -> impl futures::Stream<Item = Result<api::RemoteRemuxEvent, ConnectError>> + Send {
    futures::stream::unfold((0_u8, Disconnect(run)), |(phase, run)| async move {
        let event = match phase {
            0 => Ok(RemoteRemuxEvent::Accepted(run.0.operation().clone())),
            1 => {
                let finished = run.0.finished().await;
                failure::wire_bound(&finished)
                    .map(|()| RemoteRemuxEvent::Finished(Box::new(finished)))
            }
            _ => return None,
        };
        Some((
            event.and_then(api::RemoteRemuxEvent::try_from),
            (phase + 1, run),
        ))
    })
}

#[cfg(test)]
#[path = "tests/rpc.rs"]
mod tests;
