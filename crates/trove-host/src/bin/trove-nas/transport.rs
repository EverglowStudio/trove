use super::{config::execution, layout::Layout, runtime::Completion};
use crate::host_support::{Error, Result};
use std::{net::SocketAddr, path::PathBuf, sync::Arc};
use subtle::ConstantTimeEq;
use tracing::instrument::WithSubscriber;
use trove_management::{api::ManagementServiceExt, rpc::Authorizer};

pub(super) const MANAGEMENT_HEADER: &str = "x-trove-management";

/// An additional node-management capability, independent of Library/Pair access.
pub(super) fn management_authorizer(token: &str, library_token: &str) -> Result<Authorizer> {
    // Reuse the platform's bearer-token grammar without exposing its opaque config.
    weft_core::lan::AccessConfig::new(token).map_err(|_| {
        Error::Invalid("management token must contain 32 to 512 bearer-token characters")
    })?;
    let token = token
        .strip_suffix("\r\n")
        .or_else(|| token.strip_suffix('\n'))
        .unwrap_or(token);
    let library_token = library_token
        .strip_suffix("\r\n")
        .or_else(|| library_token.strip_suffix('\n'))
        .unwrap_or(library_token);
    if bool::from(token.as_bytes().ct_eq(library_token.as_bytes())) {
        return Err(Error::Invalid(
            "management and Library tokens must be distinct",
        ));
    }
    let token = token.as_bytes().to_owned();
    Ok(Arc::new(move |context: &connectrpc::RequestContext| {
        let headers = context.headers();
        let mut values = headers.get_all(MANAGEMENT_HEADER).iter();
        let supplied = values.next();
        if headers.contains_key("x-weft-remote")
            || headers.contains_key("x-weft-pair")
            || values.next().is_some()
            || !supplied.is_some_and(|value| bool::from(value.as_bytes().ct_eq(&token)))
        {
            return Err(connectrpc::ConnectError::permission_denied(
                "NAS management authorization required",
            ));
        }
        Ok(())
    }))
}

#[derive(Clone, serde::Serialize)]
pub struct Endpoints {
    pub management_socket: PathBuf,
    pub platform_socket: PathBuf,
    pub listen: SocketAddr,
}

pub struct Transport {
    pub endpoints: Endpoints,
    pub done: Completion,
}

pub struct Lan {
    pub workspace_id: String,
    pub config: weft_core::lan::LanConfig,
    pub management_authorizer: Option<Authorizer>,
    pub account_private: weft_core::account_private::Authorizer,
    pub receiver: Option<Arc<crate::writeback::receiver::Receiver>>,
    pub retention: Option<trove_host::execution_placement::replication::control::RetentionControl>,
    pub execution: Option<execution::Controls>,
    pub preview: Option<Arc<trove_host::image_preview::ImagePreview>>,
    pub remux: Option<Arc<trove_host::remote_remux::RemoteRemux>>,
}

impl Transport {
    pub async fn start(
        layout: &Layout,
        owner: Arc<weft_core::service::Owner>,
        management: Arc<trove_management::Management>,
        logging: &weft_host_logging::Logging,
        address: SocketAddr,
        lan: Lan,
        stop: tokio_util::sync::CancellationToken,
    ) -> Result<Self> {
        let router = weft_core::rpc::router(weft_core::rpc::Handler::AccountPrivateOwner {
            owner: owner.clone(),
            allow_proxy: false,
            authorizer: lan.account_private,
        });
        let router = match lan.receiver {
            Some(receiver) => receiver.register(router),
            None => weft_core::peer::PeerService::new(
                owner.clone(),
                weft_core::peer::PeerScope {
                    app_id: "trove".into(),
                    workspace_id: lan.workspace_id,
                },
            )
            .map_err(|_| Error::Invalid("invalid NAS peer scope"))?
            .register(router),
        };
        let router = match lan.preview {
            Some(preview) => preview.register(router),
            None => router,
        };
        let router = match lan.remux {
            Some(remux) => remux.register(router),
            None => router,
        };
        let router = match lan.retention {
            Some(retention) => retention.register(router),
            None => router,
        };
        let router = match lan.management_authorizer {
            Some(authorize) => Arc::new(trove_management::rpc::Rpc::new(
                management.clone(),
                authorize,
            ))
            .register(router),
            None => router,
        };
        let local_router = weft_core::rpc::router(weft_core::rpc::Handler::AccountPrivateOwner {
            owner: owner.clone(),
            allow_proxy: true,
            // OS access to the private UDS is the transport gate; the same
            // durable account grant remains mandatory inside Core.
            authorizer: Arc::new(|_| Ok(())),
        });
        let (local_router, router) = execution::register(lan.execution, local_router, router);
        // Bind everything before spawning. A partial bind never leaves a live task.
        let local = layout.bind("management.sock")?;
        let platform = layout.bind("platform.sock")?;
        let listener = tokio::net::TcpListener::bind(address)
            .await
            .map_err(|e| Error::io("bind TLS listener", e))?;
        let endpoints = Endpoints {
            management_socket: layout.root.join("management.sock"),
            platform_socket: layout.root.join("platform.sock"),
            listen: listener
                .local_addr()
                .map_err(|e| Error::io("read TLS listen address", e))?,
        };
        let platform_stop = weft_core::CancellationToken::new();
        let local_task = tokio::spawn(
            trove_management::rpc::serve_local(management, local, stop.clone())
                .with_subscriber(logging.dispatch()),
        );
        let platform_task = tokio::spawn(
            weft_core::server::serve_unix_service(
                platform,
                weft_core::rpc::configured_service(local_router),
                platform_stop.clone(),
            )
            .with_subscriber(logging.dispatch()),
        );
        let lan_task = tokio::spawn(
            weft_core::lan::serve_lan_service(
                listener,
                weft_core::rpc::configured_service(router),
                platform_stop.clone(),
                lan.config,
            )
            .with_subscriber(logging.dispatch()),
        );
        let task = tokio::spawn(async move {
            let local = weft_core::task::Owned::observe(
                async move {
                    local_task
                        .await?
                        .map_err(|e| Error::io("management UDS server", e))
                },
                Error::task_lost,
            );
            let platform = weft_core::task::Owned::observe(
                async move {
                    platform_task
                        .await?
                        .map_err(|e| Error::io("platform UDS server", e))
                },
                Error::task_lost,
            );
            let lan = weft_core::task::Owned::observe(
                async move { lan_task.await?.map_err(|e| Error::io("TLS server", e)) },
                Error::task_lost,
            );
            let first = tokio::select! {
                result = local.clone() => Some(result),
                result = platform.clone() => Some(result),
                result = lan.clone() => Some(result),
                _ = stop.cancelled() => None,
            };
            let result = match first {
                Some(Err(error)) => Err(error),
                Some(Ok(())) if !stop.is_cancelled() => {
                    Err(Error::Invalid("NAS listener stopped unexpectedly"))
                }
                _ => Ok(()),
            };
            stop.cancel();
            platform_stop.cancel();
            // Never drop a losing JoinHandle: every accepted request drains before DB/CAS.
            let (local, platform, lan) = tokio::join!(local, platform, lan);
            Error::combine(result, Error::combine(local, Error::combine(platform, lan)))
        });
        Ok(Self {
            endpoints,
            done: weft_core::task::Owned::observe(async move { task.await? }, Error::task_lost),
        })
    }
}
