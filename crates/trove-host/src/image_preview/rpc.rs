use super::{ImagePreview, PreviewRun, failure};
use connectrpc::{
    ConnectError, Encodable, RequestContext, Response, ServiceRequest, ServiceResult, ServiceStream,
};
use std::sync::Arc;
use trove_core::library::preview::{self, PreviewEvent, api};

struct Rpc(Arc<ImagePreview>);

pub(super) fn register(
    service: Arc<ImagePreview>,
    router: connectrpc::Router,
) -> connectrpc::Router {
    preview::register(router, Arc::new(Rpc(service)))
}

pub(super) fn authorize(context: &RequestContext) -> Result<(), ConnectError> {
    if context.header("x-weft-remote").is_some() || context.header("x-weft-pair").is_some() {
        return Err(ConnectError::permission_denied(
            "image preview cannot be forwarded",
        ));
    }
    Ok(())
}

impl api::ImagePreview for Rpc {
    async fn thumbnail(
        &self,
        context: RequestContext,
        request: ServiceRequest<'_, api::ThumbnailRequest>,
    ) -> ServiceResult<ServiceStream<impl Encodable<api::PreviewEvent> + Send + use<>>> {
        authorize(&context)?;
        let request = request.to_owned_message().try_into()?;
        let run = self.0.thumbnail(request).await.map_err(failure::connect)?;
        Ok(Response::stream(events(run)))
    }

    async fn tile(
        &self,
        context: RequestContext,
        request: ServiceRequest<'_, api::TileRequest>,
    ) -> ServiceResult<ServiceStream<impl Encodable<api::PreviewEvent> + Send + use<>>> {
        authorize(&context)?;
        let request = request.to_owned_message().try_into()?;
        let run = self.0.tile(request).await.map_err(failure::connect)?;
        Ok(Response::stream(events(run)))
    }

    async fn cancel_and_wait<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, api::PreviewOperation>,
    ) -> ServiceResult<impl Encodable<api::PreviewFinished> + Send + use<'a>> {
        authorize(&context)?;
        let operation = request.to_owned_message().try_into()?;
        let finished = self.0.cancel_and_wait(operation).await?;
        Ok(Response::new(api::PreviewFinished::try_from(finished)?))
    }
}

fn events(
    run: PreviewRun,
) -> impl futures::Stream<Item = Result<api::PreviewEvent, ConnectError>> + Send {
    // Both methods retain the same owned slot through Finished and EOF. A dropped
    // stream signals cancellation; only the owned completion proves drainage.
    futures::stream::unfold((0_u8, run), |(phase, run)| async move {
        let event = match phase {
            0 => PreviewEvent::Accepted(run.operation().clone()),
            1 => PreviewEvent::Finished(Box::new(run.finished().await)),
            _ => return None,
        };
        Some((api::PreviewEvent::try_from(event), (phase + 1, run)))
    })
}
