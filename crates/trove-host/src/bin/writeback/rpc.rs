use super::{
    CONTROL_BYTES,
    receiver::Receiver,
    types::{Reply, Request},
    wire,
};
use crate::host_support::{Error, Result};
use connectrpc::{
    ConnectError, Encodable, RequestContext, Response, ServiceRequest, ServiceResult,
};
use std::{sync::Arc, time::Duration};
use weft_core::{client::Client, transport::Transport};

struct Rpc(Arc<Receiver>);

/// The caller must install this router behind the existing TLS/Bearer boundary.
pub fn register(receiver: Arc<Receiver>, router: connectrpc::Router) -> connectrpc::Router {
    wire::api::WritebackReceiverExt::register(Arc::new(Rpc(receiver)), router).with_route_limits(
        "/trove.writeback.v1.WritebackReceiver/ReceivePublished",
        connectrpc::Limits::default()
            .with_max_request_body_size(CONTROL_BYTES)
            .with_max_message_size(CONTROL_BYTES)
            .with_element_memory_limit(CONTROL_BYTES * 2),
    )
}

impl wire::api::WritebackReceiver for Rpc {
    async fn receive_published<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, wire::api::ReceivePublishedRequest>,
    ) -> ServiceResult<impl Encodable<wire::api::ReceivePublishedReply> + Send + use<'a>> {
        if context.header("x-weft-remote").is_some() || context.header("x-weft-pair").is_some() {
            return Err(ConnectError::permission_denied(
                "writeback receiver is node-local",
            ));
        }
        let request = wire::native_request(request.to_owned_message()).map_err(error)?;
        let reply = self.0.receive(request).map_err(error)?;
        Ok(Response::new(wire::reply(reply)))
    }
}

/// Never put a remote message, path, credentials or arbitrary request in a response.
pub fn error(error: Error) -> ConnectError {
    match error {
        Error::Connect(source) => ConnectError::new(source.code, "writeback operation failed"),
        Error::Files(source) => match source.as_ref() {
            weft_core::files::FileError::Integrity(_) | weft_core::files::FileError::Invalid(_) => {
                ConnectError::data_loss("writeback content verification failed")
            }
            _ => ConnectError::unavailable("writeback file source unavailable"),
        },
        Error::ManagedFiles(source) => match source.as_ref() {
            weft_core::managed_files::ManagedFileError::File(
                weft_core::files::FileError::Integrity(_) | weft_core::files::FileError::Invalid(_),
            ) => ConnectError::data_loss("writeback content verification failed"),
            _ => ConnectError::unavailable("writeback file operation unavailable"),
        },
        Error::Invalid(_) => ConnectError::invalid_argument("invalid writeback configuration"),
        _ => ConnectError::internal("writeback owned operation failed"),
    }
}

pub struct ReceiverClient {
    client: Client,
    rpc: wire::api::WritebackReceiverClient<Transport>,
}

impl ReceiverClient {
    pub fn new(client: Client) -> Result<Self> {
        let (transport, config) = client.connection().ok_or_else(super::invalid)?;
        Ok(Self {
            client,
            rpc: wire::api::WritebackReceiverClient::new(
                transport,
                config
                    .proto()
                    .with_default_max_message_size(CONTROL_BYTES)
                    .with_default_element_memory_limit(CONTROL_BYTES * 2),
            ),
        })
    }

    pub async fn receive(&self, request: &Request) -> Result<Reply> {
        request.validate()?;
        let lifetime = self.client.lifetime();
        let response = tokio::select! { biased;
            _ = lifetime.cancelled() => return Err(super::cancelled()),
            result = tokio::time::timeout(Duration::from_secs(5), self.rpc.receive_published(wire::request(request))) => {
                result.map_err(|_| ConnectError::deadline_exceeded("writeback control timed out"))??
            },
        };
        wire::native_reply(response.into_owned())
    }
}
