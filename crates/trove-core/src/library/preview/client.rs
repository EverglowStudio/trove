use super::{
    CONTROL_TIMEOUT, MAX_FRAME_BYTES, PreviewEvent, PreviewEvents, PreviewFinished,
    PreviewOperation, PreviewRequest, ThumbnailRequest, TileRequest, api,
};
use connectrpc::client::CallOptions;
use futures::{FutureExt, future::Either};
use std::future::Future;
use weft_core::{ConnectError, client::Client, transport::Transport};

type Deadline = futures::future::Shared<futures::future::BoxFuture<'static, ()>>;

/// Borrows the existing Library Client domain. It neither creates nor closes a connection.
#[derive(Clone)]
pub struct ImagePreviewClient {
    client: Client,
    rpc: api::ImagePreviewClient<Transport>,
}

impl ImagePreviewClient {
    pub fn new(client: Client) -> Result<Self, ConnectError> {
        let (transport, config) = client.connection().ok_or_else(|| {
            ConnectError::unimplemented("direct image preview requires the owning host")
        })?;
        if ["x-weft-remote", "x-weft-pair"]
            .iter()
            .any(|name| config.default_headers().contains_key(*name))
        {
            return Err(ConnectError::unimplemented(
                "image preview does not forward proxy routes",
            ));
        }
        Ok(Self {
            client,
            rpc: api::ImagePreviewClient::new(transport, config),
        })
    }

    /// Retain this future until rejection or a returned stream, even if the UI detaches.
    /// Retain the stream through Accepted, Finished and EOF. Drop is not remote cleanup.
    pub async fn thumbnail(
        &self,
        request: ThumbnailRequest,
    ) -> Result<PreviewEvents, ConnectError> {
        self.start(PreviewRequest::Thumbnail(request)).await
    }

    /// Same owned stream contract as Thumbnail; one current oriented region only.
    pub async fn tile(&self, request: TileRequest) -> Result<PreviewEvents, ConnectError> {
        self.start(PreviewRequest::Tile(request)).await
    }

    async fn start(&self, request: PreviewRequest) -> Result<PreviewEvents, ConnectError> {
        request.validate()?;
        let deadline = weft_core::sleep(CONTROL_TIMEOUT).shared();
        let stream = match &request {
            PreviewRequest::Thumbnail(value) => {
                bounded(
                    &self.client,
                    deadline.clone(),
                    self.rpc
                        .thumbnail_with_options(value.clone().try_into()?, options()),
                )
                .await?
            }
            PreviewRequest::Tile(value) => {
                bounded(
                    &self.client,
                    deadline.clone(),
                    self.rpc
                        .tile_with_options(value.clone().try_into()?, options()),
                )
                .await?
            }
        };
        let client = self.client.clone();
        Ok(Box::pin(futures::stream::try_unfold(
            (stream, client, deadline, request, None, false),
            |(mut stream, client, deadline, request, accepted, done)| async move {
                if done {
                    return Ok(None);
                }
                let next = bounded(&client, deadline.clone(), stream.message())
                    .await?
                    .ok_or_else(|| {
                        ConnectError::data_loss("preview stream ended before Finished")
                    })?;
                let event: PreviewEvent = next
                    .to_owned_message()
                    .try_into()
                    .map_err(|_| ConnectError::data_loss("invalid preview event"))?;
                let (accepted, done) = match (&accepted, &event) {
                    (None, PreviewEvent::Accepted(operation)) if operation.request == request => {
                        (Some(operation.clone()), false)
                    }
                    (Some(operation), PreviewEvent::Finished(finished))
                        if &finished.operation == operation =>
                    {
                        // A third frame or failed trailer cannot follow a deliverable Ready.
                        if bounded(&client, deadline.clone(), stream.message())
                            .await?
                            .is_some()
                        {
                            return Err(ConnectError::data_loss("extra preview event"));
                        }
                        (accepted, true)
                    }
                    _ => return Err(ConnectError::data_loss("preview event order or identity")),
                };
                Ok(Some((
                    event,
                    (stream, client, deadline, request, accepted, done),
                )))
            },
        )))
    }

    /// Only a matching Finished confirms settlement. Failure/deadline does not acknowledge cleanup.
    pub async fn cancel_and_wait(
        &self,
        operation: PreviewOperation,
    ) -> Result<PreviewFinished, ConnectError> {
        operation.validate()?;
        let wire = operation.clone().try_into()?;
        let response = bounded(
            &self.client,
            weft_core::sleep(CONTROL_TIMEOUT).shared(),
            self.rpc.cancel_and_wait_with_options(wire, options()),
        )
        .await?;
        let finished: PreviewFinished = response
            .into_owned()
            .try_into()
            .map_err(|_| ConnectError::data_loss("invalid preview completion"))?;
        if finished.operation != operation {
            return Err(ConnectError::data_loss("preview cancellation identity"));
        }
        Ok(finished)
    }
}

fn options() -> CallOptions {
    CallOptions::default()
        .with_timeout(CONTROL_TIMEOUT)
        .with_max_message_size(MAX_FRAME_BYTES)
        .with_element_memory_limit(MAX_FRAME_BYTES)
}

async fn bounded<T>(
    client: &Client,
    deadline: Deadline,
    future: impl Future<Output = Result<T, ConnectError>>,
) -> Result<T, ConnectError> {
    client
        .run(async {
            match futures::future::select(Box::pin(future), deadline).await {
                Either::Left((Err(error), _))
                    if error.code == weft_core::ErrorCode::DeadlineExceeded =>
                {
                    Err(ConnectError::unavailable(
                        "preview control deadline; remote cleanup is unconfirmed",
                    ))
                }
                Either::Left((result, _)) => result,
                Either::Right(_) => Err(ConnectError::unavailable(
                    "preview control deadline; remote cleanup is unconfirmed",
                )),
            }
        })
        .await
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;
    use futures::future;

    #[tokio::test]
    async fn expired_control_and_closed_client_never_produce_a_terminal() {
        // No transport request is sent; this exercises the real Client::run domain.
        let client = Client::http("http://127.0.0.1:9999").unwrap();
        let error = bounded::<()>(
            &client,
            future::ready(()).boxed().shared(),
            future::pending(),
        )
        .await
        .unwrap_err();
        assert_eq!(error.code, weft_core::ErrorCode::Unavailable);
        let error = bounded::<()>(
            &client,
            future::pending().boxed().shared(),
            future::ready(Err(ConnectError::deadline_exceeded("transport deadline"))),
        )
        .await
        .unwrap_err();
        assert_eq!(error.code, weft_core::ErrorCode::Unavailable);
        assert!(
            !client.close().await,
            "HTTP close is not a remote cleanup ACK"
        );
        let error = bounded(
            &client,
            future::pending().boxed().shared(),
            future::ready(Ok(())),
        )
        .await
        .unwrap_err();
        assert_eq!(error.code, weft_core::ErrorCode::FailedPrecondition);
    }

    #[test]
    fn preview_options_are_explicit_and_bounded() {
        let options = options();
        assert_eq!(options.timeout(), Some(std::time::Duration::from_secs(240)));
        assert_eq!(options.max_message_size(), Some(32 * 1024));
        assert_eq!(options.element_memory_limit(), Some(32 * 1024));
        assert_eq!(super::super::MAX_EVENTS, 2);
    }
}
