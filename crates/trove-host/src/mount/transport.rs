use crate::{Completion, Error, Result};
use std::{
    net::{Ipv4Addr, SocketAddr},
    sync::Arc,
};
use subtle::ConstantTimeEq;
use weft_mount_bridge::MountService;

// These types deliberately have no Debug implementation: the resource URL and
// header are credentials, never status, diagnostics or public API results.
pub(super) struct Resource {
    pub(super) url: String,
    #[cfg(test)]
    pub(super) address: SocketAddr,
    #[cfg(test)]
    pub(super) token: String,
}

pub(super) struct Listener {
    pub(super) resource: Resource,
    pub(super) done: Completion,
    stop: weft_core::CancellationToken,
}

impl Listener {
    pub(super) async fn start(host: Arc<dyn MountService>, mount_id: &str) -> Result<Self> {
        let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let address: SocketAddr = listener.local_addr()?;
        // Two OS-random v4 UUIDs provide 244 random bits and a URL-safe token.
        let token = format!(
            "{}{}",
            uuid::Uuid::new_v4().simple(),
            uuid::Uuid::new_v4().simple()
        );
        let expected = format!("Bearer {token}");
        let authorize: weft_mount_bridge::rpc::Authorizer = Arc::new(move |context| {
            let supplied = context
                .header("authorization")
                .map(|v| v.as_bytes())
                .unwrap_or_default();
            if bool::from(supplied.ct_eq(expected.as_bytes())) {
                Ok(())
            } else {
                Err(connectrpc::ConnectError::unauthenticated(
                    "mount credential required",
                ))
            }
        });
        let router = weft_mount_bridge::rpc::register(host, authorize, connectrpc::Router::new());
        let service = weft_core::rpc::configured_service(router);
        let stop = weft_core::CancellationToken::new();
        let stopped = stop.clone();
        let task = tokio::spawn(async move {
            weft_core::server::serve_tcp_service(listener, service, stopped)
                .await
                .map_err(Error::from)
        });
        Ok(Self {
            resource: Resource {
                url: format!("weftfs://{address}/?mount={mount_id}&token={token}"),
                #[cfg(test)]
                address,
                #[cfg(test)]
                token,
            },
            done: weft_core::task::Owned::observe(async move { task.await? }, Error::task_lost),
            stop,
        })
    }

    pub(super) async fn close(self) -> Result<()> {
        self.stop.cancel();
        self.done.await
    }
}
