#[path = "health.rs"]
mod health;
#[path = "account_pull_issuer.rs"]
pub(super) mod issuer;
use super::{config::execution, layout::Layout, runtime::Completion};
use crate::host_support::{Error, Result};
use futures::{StreamExt, stream::FuturesUnordered};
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
    pub health: SocketAddr,
}

pub struct Transport {
    pub endpoints: Endpoints,
    pub done: Completion,
}

pub struct Lan {
    pub health_listen: SocketAddr,
    pub volume: super::config::volume::Volume,
    pub workspace_id: String,
    pub config: weft_core::lan::LanConfig,
    pub account_pull_issuer: Option<issuer::Endpoint>,
    pub management_authorizer: Option<Authorizer>,
    pub account_private: weft_account_private::Authorizer,
    pub pull: Option<Arc<trove_host::subscription_pull::Receiver>>,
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
        config: &super::config::Config,
        lan: Lan,
        stop: tokio_util::sync::CancellationToken,
    ) -> Result<Self> {
        let platform_stop = weft_core::CancellationToken::new();
        let issuer = match lan.account_pull_issuer {
            Some(issuer) => Some(
                issuer
                    .bind(
                        owner.clone(),
                        management.store.clone(),
                        &lan.workspace_id,
                        platform_stop.clone(),
                    )
                    .await?,
            ),
            None => None,
        };
        let trash_scope =
            trove_management::recently_deleted::TrashScope::library_owner(&lan.workspace_id)?;
        let router = trove_host::platform_router(owner.clone(), false, lan.account_private);
        let router = trove_core::library::catalog::search::SearchService::for_workspace(
            owner.clone(),
            lan.workspace_id.clone(),
        )
        .register(router);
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
        let router = match lan.pull {
            Some(pull) => pull.register(router),
            None => router,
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
            Some(authorize) => Arc::new(
                trove_management::rpc::Rpc::new(management.clone(), authorize)
                    .with_trash_scope(trash_scope),
            )
            .register(router),
            None => router,
        };
        let local_router = trove_host::platform_router(owner.clone(), true, Arc::new(|_| Ok(())));
        let local_router = trove_host::nas_rollout::register_local(
            local_router,
            management.clone(),
            config.plugins_file.clone(),
            stop.clone(),
        );
        let (local_router, router) = execution::register(lan.execution, local_router, router);
        // Bind everything before spawning. A partial bind never leaves a live task.
        let local = layout.bind("management.sock")?;
        let platform = layout.bind("platform.sock")?;
        let listener = tokio::net::TcpListener::bind(config.listen)
            .await
            .map_err(|e| Error::io("bind TLS listener", e))?;
        let health = tokio::net::TcpListener::bind(lan.health_listen)
            .await
            .map_err(|e| Error::io("bind NAS health listener", e))?;
        let endpoints = Endpoints {
            health: health
                .local_addr()
                .map_err(|e| Error::io("read NAS health address", e))?,
            management_socket: layout.root.join("management.sock"),
            platform_socket: layout.root.join("platform.sock"),
            listen: listener
                .local_addr()
                .map_err(|e| Error::io("read TLS listen address", e))?,
        };
        let issuer_task =
            issuer.map(|serve| tokio::spawn(serve.with_subscriber(logging.dispatch())));
        let health_task = tokio::spawn(health::serve(
            health,
            management.clone(),
            layout.root.clone(),
            lan.volume,
            stop.clone(),
        ));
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
            let join = |name, task: tokio::task::JoinHandle<std::io::Result<()>>| async move {
                task.await?.map_err(|e| Error::io(name, e))
            };
            let mut servers = FuturesUnordered::from_iter([
                join("management UDS server", local_task),
                join("platform UDS server", platform_task),
                join("TLS server", lan_task),
                join("NAS health server", health_task),
            ]);
            if let Some(task) = issuer_task {
                servers.push(join("account pull issuer TLS server", task));
            }
            let first = tokio::select! {
                result = servers.next() => result,
                _ = stop.cancelled() => None,
            };
            let mut result = match first {
                Some(Err(error)) => Err(error),
                Some(Ok(())) if !stop.is_cancelled() => {
                    Err(Error::Invalid("NAS listener stopped unexpectedly"))
                }
                _ => Ok(()),
            };
            stop.cancel();
            platform_stop.cancel();
            // Never drop a losing JoinHandle: every accepted request drains before DB/CAS.
            while let Some(closed) = servers.next().await {
                result = Error::combine(result, closed);
            }
            result
        });
        Ok(Self {
            endpoints,
            done: weft_core::task::Owned::observe(async move { task.await? }, Error::task_lost),
        })
    }
}
