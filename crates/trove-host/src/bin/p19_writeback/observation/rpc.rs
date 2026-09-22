use super::{Observation, api};
use crate::p19_writeback::CONTROL_BYTES;
use connectrpc::{
    ConnectError, Encodable, RequestContext, Response, ServiceRequest, ServiceResult,
};
use std::sync::Arc;

struct Rpc(Arc<Observation>);

pub(in crate::p19_writeback) fn register(
    observation: Arc<Observation>,
    router: connectrpc::Router,
) -> connectrpc::Router {
    let mut router = api::WritebackObservationExt::register(Arc::new(Rpc(observation)), router);
    for path in [
        "/trove.writeback.v1.WritebackObservation/ReadCurrent",
        "/trove.writeback.v1.WritebackObservation/ReadAcknowledgements",
    ] {
        router = router.with_route_limits(
            path,
            connectrpc::Limits::default()
                .with_max_request_body_size(CONTROL_BYTES)
                .with_max_message_size(CONTROL_BYTES)
                .with_element_memory_limit(CONTROL_BYTES * 2),
        );
    }
    router
}

impl api::WritebackObservation for Rpc {
    async fn read_current<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, api::ReadCurrentRequest>,
    ) -> ServiceResult<impl Encodable<api::CurrentPage> + Send + use<'a>> {
        local(&context)?;
        let page = self
            .0
            .read_current(request.to_owned_message())
            .await
            .map_err(error)?;
        Ok(Response::new(page))
    }

    async fn read_acknowledgements<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, api::ReadAcknowledgementsRequest>,
    ) -> ServiceResult<impl Encodable<api::ReadAcknowledgementsReply> + Send + use<'a>> {
        local(&context)?;
        let page = self
            .0
            .read_acknowledgements(request.to_owned_message())
            .await
            .map_err(error)?;
        Ok(Response::new(page))
    }
}

fn local(context: &RequestContext) -> std::result::Result<(), ConnectError> {
    if context.header("x-weft-remote").is_some() || context.header("x-weft-pair").is_some() {
        return Err(ConnectError::permission_denied(
            "writeback observation is node-local",
        ));
    }
    Ok(())
}

fn error(error: crate::p19_support::Error) -> ConnectError {
    if let crate::p19_support::Error::FileHost(source) = &error
        && matches!(
            source.as_ref(),
            weft_file_host::Error::Closed | weft_file_host::Error::Conflict
        )
    {
        return ConnectError::failed_precondition("writeback observation mount unavailable");
    }
    crate::p19_writeback::rpc::error(error)
}
