#[path = "health.rs"]
pub(super) mod health;
#[path = "account_pull_issuer.rs"]
pub(super) mod issuer;
use super::{config::execution, layout::Layout, runtime::Completion};
use crate::host_support::{Error, Result};
use bytes::Bytes;
use connectrpc::ConnectError;
use futures::{StreamExt, stream::FuturesUnordered};
use http::{HeaderMap, HeaderValue, Method, Request, Response, StatusCode, header};
use http_body_util::Full;
use hyper::{
    body::{Body, Frame, Incoming, SizeHint},
    service::Service as HyperService,
};
use hyper_util::{
    rt::{TokioExecutor, TokioIo},
    server::conn::auto as hyper_auto,
    service::TowerToHyperService,
};
use std::{
    convert::Infallible,
    fs::{self, DirBuilder},
    io,
    net::SocketAddr,
    os::unix::fs::{DirBuilderExt, PermissionsExt},
    path::{Path, PathBuf},
    pin::Pin,
    sync::{
        Arc, OnceLock, RwLock,
        atomic::{AtomicU64, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};
use subtle::ConstantTimeEq;
use tokio::{net::UnixListener, sync::Mutex as AsyncMutex, task::JoinSet};
use tokio_util::sync::CancellationToken;
use tracing::instrument::WithSubscriber;
use trove_host::nas_rollout::HostRolloutController;
use trove_management::{Management, api::ManagementServiceExt, rpc::Authorizer};
use weft_core::{
    file_http::{self, FILE_HTTP_PREFIX, FileHttp, FileHttpBody},
    files::{FileHandler, FileScopeAuthorizer, FileStore},
    items::ItemSpaceKey,
    lan::LanFileAccess,
};

pub(super) const MANAGEMENT_HEADER: &str = "x-trove-management";
const FILE_ALLOWED_HEADERS: &str = "range, if-range, if-none-match, if-match";
const ALLOWED_HEADERS: &str = "authorization, content-type, connect-protocol-version, connect-timeout-ms, connect-accept-encoding, connect-content-encoding, x-weft-account-capability";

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
    #[serde(skip_serializing_if = "Option::is_none")]
    pub backend_http_socket: Option<PathBuf>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub analyzer_platform_socket: Option<PathBuf>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub slot: Option<String>,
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
    pub media_consumer: Arc<OnceLock<CancellationToken>>,
    pub account_private: weft_account_private::Authorizer,
    pub pull: Option<Arc<trove_host::subscription_pull::Receiver>>,
    pub receiver: Option<Arc<crate::writeback::receiver::Receiver>>,
    pub retention: Option<trove_host::execution_placement::replication::control::RetentionControl>,
    pub execution: Option<execution::Controls>,
    pub preview: Option<Arc<trove_host::image_preview::ImagePreview>>,
    pub remux: Option<Arc<trove_host::remote_remux::RemoteRemux>>,
}

/// Shared request attribution and in-flight drain counters for a rolling host slot.
pub(super) struct AttributionState {
    pub(super) instance_id: String,
    pub(super) build_digest: String,
    pub(super) writer_epoch: Arc<AtomicU64>,
    pub(super) inflight_requests: Arc<AtomicU64>,
    pub(super) active_connections: Arc<AtomicU64>,
}

impl AttributionState {
    pub(super) fn apply_headers(&self, headers: &mut HeaderMap) {
        if let Ok(val) = HeaderValue::from_str(&self.instance_id) {
            headers.insert("x-trove-host-instance", val);
        }
        if let Ok(val) = HeaderValue::from_str(&self.build_digest) {
            headers.insert("x-trove-host-build", val);
        }
        let epoch = self.writer_epoch.load(Ordering::Acquire);
        if let Ok(val) = HeaderValue::from_str(&epoch.to_string()) {
            headers.insert("x-trove-writer-epoch", val);
        }
    }

    pub(super) fn inflight_requests(&self) -> u64 {
        self.inflight_requests.load(Ordering::Acquire)
    }

    pub(super) fn active_connections(&self) -> u64 {
        self.active_connections.load(Ordering::Acquire)
    }
}

struct DynamicSocketTask {
    stop: CancellationToken,
    task: tokio::task::JoinHandle<io::Result<()>>,
}

impl DynamicSocketTask {
    async fn stop_and_join(self) {
        self.stop.cancel();
        let _ = self.task.await;
    }
}

/// Mutable handles allowing a rolling host to swap routers and manage active-only
/// `<data_root>/management.sock` across standby -> promote -> demote -> resume.
pub(super) struct RollingTransportHandle {
    root_management_path: PathBuf,
    dispatch: tracing::Dispatch,
    backend_service: Arc<RwLock<weft_core::rpc::Service>>,
    local_service: Arc<RwLock<weft_core::rpc::Service>>,
    issuer_service: Option<Arc<RwLock<weft_core::rpc::Service>>>,
    slot_management: AsyncMutex<Option<DynamicSocketTask>>,
    root_management: AsyncMutex<Option<DynamicSocketTask>>,
}

impl RollingTransportHandle {
    pub(super) fn swap_backend_router(&self, router: connectrpc::Router) {
        *self
            .backend_service
            .write()
            .unwrap_or_else(|e| e.into_inner()) = weft_core::rpc::configured_service(router);
    }

    pub(super) fn swap_local_router(&self, router: connectrpc::Router) {
        *self
            .local_service
            .write()
            .unwrap_or_else(|e| e.into_inner()) = weft_core::rpc::configured_service(router);
    }

    pub(super) fn swap_issuer_router(&self, router: connectrpc::Router) {
        if let Some(slot) = &self.issuer_service {
            *slot.write().unwrap_or_else(|e| e.into_inner()) =
                weft_core::rpc::configured_service(router);
        }
    }

    /// Bind `<data_root>/management.sock` strictly while this slot holds `host.lock`.
    pub(super) async fn bind_root_management(&self, management: Arc<Management>) -> Result<()> {
        let mut guard = self.root_management.lock().await;
        if let Some(existing) = guard.take() {
            existing.stop_and_join().await;
        }
        *guard = Some(spawn_managed_local_socket(
            &self.root_management_path,
            management,
            self.dispatch.clone(),
        )?);
        Ok(())
    }

    /// Unbind `<data_root>/management.sock` before releasing `host.lock`.
    pub(super) async fn unbind_root_management(&self) {
        if let Some(existing) = self.root_management.lock().await.take() {
            existing.stop_and_join().await;
        }
    }

    /// Stop and join both slot-private and root `management.sock` servers during shutdown.
    pub(super) async fn close_management_sockets(&self) {
        if let Some(existing) = self.root_management.lock().await.take() {
            existing.stop_and_join().await;
        }
        if let Some(existing) = self.slot_management.lock().await.take() {
            existing.stop_and_join().await;
        }
    }
}

fn spawn_managed_local_socket(
    path: &Path,
    management: Arc<Management>,
    dispatch: tracing::Dispatch,
) -> Result<DynamicSocketTask> {
    let (bound, listener) = weft_host::BoundSocket::bind(path)
        .map_err(|e| Error::io("bind NAS management socket", e))?;
    let stop = CancellationToken::new();
    let task_stop = stop.clone();
    let task = tokio::spawn(
        async move {
            let _bound = bound;
            trove_management::rpc::serve_local(management, listener, task_stop).await
        }
        .with_subscriber(dispatch),
    );
    Ok(DynamicSocketTask { stop, task })
}

pub(super) struct RollingTransportConfig {
    pub(super) slot: String,
    pub(super) slots_dir: PathBuf,
    pub(super) workspace_id: String,
    pub(super) library_token: Arc<str>,
    pub(super) file_http_signing_key: [u8; 32],
    pub(super) file_store: FileStore,
    pub(super) health_listen: SocketAddr,
    pub(super) volume: super::config::volume::Volume,
    pub(super) plugins_file: Option<PathBuf>,
    pub(super) drain_grace: Duration,
    pub(super) attribution: Arc<AttributionState>,
    pub(super) health_state: Arc<health::RollingHealthState>,
    pub(super) host_controller: Arc<dyn HostRolloutController>,
    pub(super) account_pull_issuer: Option<(connectrpc::Router, Arc<str>)>,
    pub(super) lan_router: connectrpc::Router,
    pub(super) local_router_extra: Option<execution::Controls>,
}

pub(super) enum MediaConsumer {
    Exclusive(Arc<OnceLock<CancellationToken>>),
    Rolling(tokio::sync::watch::Receiver<Option<CancellationToken>>),
}

/// Assemble the authenticated LAN Connect router for both legacy and rolling modes.
#[allow(clippy::too_many_arguments)]
pub(super) fn build_lan_router(
    owner: Arc<weft_core::service::Owner>,
    management: Arc<Management>,
    workspace_id: String,
    account_private: weft_account_private::Authorizer,
    management_authorizer: Option<Authorizer>,
    media_consumer: Option<MediaConsumer>,
    pull: Option<Arc<trove_host::subscription_pull::Receiver>>,
    receiver: Option<Arc<crate::writeback::receiver::Receiver>>,
    retention: Option<trove_host::execution_placement::replication::control::RetentionControl>,
    preview: Option<Arc<trove_host::image_preview::ImagePreview>>,
    remux: Option<Arc<trove_host::remote_remux::RemoteRemux>>,
) -> Result<connectrpc::Router> {
    let trash_scope = trove_management::recently_deleted::TrashScope::library_owner(&workspace_id)?;
    let router = trove_host::platform_router_for_workspace(
        owner.clone(),
        workspace_id.clone(),
        account_private.clone(),
    );
    let router = match receiver {
        Some(receiver) => receiver.register(router),
        None => weft_core::peer::PeerService::new(
            owner,
            weft_core::peer::PeerScope {
                app_id: "trove".into(),
                workspace_id: workspace_id.clone(),
            },
        )
        .map_err(|_| Error::Invalid("invalid NAS peer scope"))?
        .register(router),
    };
    let router = match pull {
        Some(pull) => pull.register(router),
        None => router,
    };
    let router = match preview {
        Some(preview) => preview.register(router),
        None => router,
    };
    let router = match remux {
        Some(remux) => remux.register(router),
        None => router,
    };
    let router = match retention {
        Some(retention) => retention.register(router),
        None => router,
    };
    let router = match management_authorizer {
        Some(authorize) => {
            let rpc = trove_management::rpc::Rpc::new(management, authorize)
                .with_trash_scope(trash_scope)
                .with_workspace_scope(workspace_id);
            let rpc = match media_consumer {
                Some(MediaConsumer::Exclusive(consumer)) => {
                    rpc.with_nas_media_imports(account_private, consumer)
                }
                Some(MediaConsumer::Rolling(consumer)) => {
                    rpc.with_rolling_media_imports(account_private, consumer)
                }
                None => rpc,
            };
            Arc::new(rpc).register(router)
        }
        None => router,
    };
    Ok(router)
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
        let router = build_lan_router(
            owner.clone(),
            management.clone(),
            lan.workspace_id,
            lan.account_private,
            lan.management_authorizer,
            Some(MediaConsumer::Exclusive(lan.media_consumer)),
            lan.pull,
            lan.receiver,
            lan.retention,
            lan.preview,
            lan.remux,
        )?;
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
            backend_http_socket: None,
            analyzer_platform_socket: None,
            slot: None,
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

    /// Start slot-private rolling listeners (`platform.sock`, `management.sock`,
    /// `backend-http.sock`, optional `issuer-http.sock`, and rolling `/healthz`)
    /// without binding the external TLS port or `<data_root>/management.sock`.
    pub(super) async fn start_rolling(
        layout: &Layout,
        owner: Arc<weft_core::service::Owner>,
        management: Arc<RwLock<Arc<Management>>>,
        logging: &weft_host_logging::Logging,
        cfg: RollingTransportConfig,
        stop: CancellationToken,
    ) -> Result<(Self, Arc<RollingTransportHandle>)> {
        let slot_dir = cfg.slots_dir.join(&cfg.slot);
        let ensure_dir = slot_dir.clone();
        tokio::task::spawn_blocking(move || ensure_private_dir(&ensure_dir))
            .await?
            .map_err(|e| Error::io("prepare rolling slot socket directory", e))?;

        let platform_path = slot_dir.join("platform.sock");
        let analyzer_platform_path = slot_dir.join("analyzer-platform.sock");
        let management_path = slot_dir.join("management.sock");
        let backend_http_path = slot_dir.join("backend-http.sock");
        let root_management_path = layout.root.join("management.sock");

        let analyzer_router =
            trove_host::analyzer_platform_router(owner.clone(), cfg.workspace_id.clone());
        let local_router = trove_host::platform_router(owner.clone(), true, Arc::new(|_| Ok(())));
        let local_router = trove_host::nas_rollout::register_local_dynamic(
            local_router,
            management.clone(),
            cfg.plugins_file.clone(),
            stop.clone(),
            Some(cfg.host_controller.clone()),
        );
        let (local_router, lan_router) =
            execution::register(cfg.local_router_extra, local_router, cfg.lan_router);

        let analyzer_service = Arc::new(RwLock::new(weft_core::rpc::configured_service(
            analyzer_router,
        )));
        let local_service = Arc::new(RwLock::new(weft_core::rpc::configured_service(
            local_router,
        )));
        let backend_service = Arc::new(RwLock::new(weft_core::rpc::configured_service(lan_router)));

        // Bind all listeners synchronously before spawning any server tasks.
        let (platform_bound, platform_listener) = weft_host::BoundSocket::bind(&platform_path)
            .map_err(|e| Error::io("bind rolling platform socket", e))?;
        let (analyzer_bound, analyzer_listener) =
            weft_host::BoundSocket::bind(&analyzer_platform_path)
                .map_err(|e| Error::io("bind rolling analyzer platform socket", e))?;
        let (backend_bound, backend_listener) = weft_host::BoundSocket::bind(&backend_http_path)
            .map_err(|e| Error::io("bind rolling backend HTTP socket", e))?;
        let health_listener = tokio::net::TcpListener::bind(cfg.health_listen)
            .await
            .map_err(|e| Error::io("bind NAS health listener", e))?;
        let health_addr = health_listener
            .local_addr()
            .map_err(|e| Error::io("read NAS health address", e))?;

        let (issuer_service, issuer_bound_listener) = match cfg.account_pull_issuer {
            Some((issuer_router, issuer_token)) => {
                let issuer_path = slot_dir.join("issuer-http.sock");
                let (bound, listener) = weft_host::BoundSocket::bind(&issuer_path)
                    .map_err(|e| Error::io("bind rolling issuer HTTP socket", e))?;
                let svc = Arc::new(RwLock::new(weft_core::rpc::configured_service(
                    issuer_router,
                )));
                (
                    Some(svc.clone()),
                    Some((bound, listener, svc, issuer_token)),
                )
            }
            None => (None, None),
        };

        let initial_management = management.read().unwrap_or_else(|e| e.into_inner()).clone();
        let initial_slot_mgmt =
            spawn_managed_local_socket(&management_path, initial_management, logging.dispatch())?;

        let handle = Arc::new(RollingTransportHandle {
            root_management_path,
            dispatch: logging.dispatch(),
            backend_service: backend_service.clone(),
            local_service: local_service.clone(),
            issuer_service,
            slot_management: AsyncMutex::new(Some(initial_slot_mgmt)),
            root_management: AsyncMutex::new(None),
        });

        let backend_files = build_workspace_signed_file_backend(
            cfg.file_store.clone(),
            owner,
            cfg.workspace_id,
            cfg.file_http_signing_key,
        );

        let drain_grace = cfg.drain_grace;
        let platform_stop = stop.clone();
        let platform_task = tokio::spawn(
            async move {
                let _bound = platform_bound;
                serve_dynamic_unix_h2(platform_listener, local_service, platform_stop, drain_grace)
                    .await
            }
            .with_subscriber(logging.dispatch()),
        );

        let analyzer_stop = stop.clone();
        let analyzer_platform_task = tokio::spawn(
            async move {
                let _bound = analyzer_bound;
                serve_dynamic_unix_h2(
                    analyzer_listener,
                    analyzer_service,
                    analyzer_stop,
                    drain_grace,
                )
                .await
            }
            .with_subscriber(logging.dispatch()),
        );

        let backend_stop = stop.clone();
        let backend_attr = cfg.attribution.clone();
        let backend_token = cfg.library_token.clone();
        let backend_task = tokio::spawn(
            async move {
                let _bound = backend_bound;
                serve_authenticated_unix_http(
                    backend_listener,
                    backend_service,
                    backend_token,
                    Some(backend_files),
                    backend_attr,
                    backend_stop,
                    drain_grace,
                )
                .await
            }
            .with_subscriber(logging.dispatch()),
        );

        let issuer_task = issuer_bound_listener.map(|(bound, listener, svc, token)| {
            let issuer_stop = stop.clone();
            let issuer_attr = cfg.attribution.clone();
            tokio::spawn(
                async move {
                    let _bound = bound;
                    serve_authenticated_unix_http(
                        listener,
                        svc,
                        token,
                        None,
                        issuer_attr,
                        issuer_stop,
                        drain_grace,
                    )
                    .await
                }
                .with_subscriber(logging.dispatch()),
            )
        });

        let health_task = tokio::spawn(health::serve_rolling(
            health_listener,
            cfg.health_state,
            layout.root.clone(),
            cfg.volume,
            stop.clone(),
        ));

        let endpoints = Endpoints {
            health: health_addr,
            management_socket: management_path,
            platform_socket: platform_path,
            listen: SocketAddr::from(([0, 0, 0, 0], 0)),
            backend_http_socket: Some(backend_http_path),
            analyzer_platform_socket: Some(analyzer_platform_path),
            slot: Some(cfg.slot),
        };

        let cleanup_handle = handle.clone();
        let task = tokio::spawn(async move {
            let join = |name, task: tokio::task::JoinHandle<io::Result<()>>| async move {
                task.await?.map_err(|e| Error::io(name, e))
            };
            let mut servers = FuturesUnordered::from_iter([
                join("rolling platform UDS server", platform_task),
                join(
                    "rolling analyzer platform UDS server",
                    analyzer_platform_task,
                ),
                join("rolling backend HTTP UDS server", backend_task),
                join("NAS rolling health server", health_task),
            ]);
            if let Some(task) = issuer_task {
                servers.push(join("rolling issuer HTTP UDS server", task));
            }
            let first = tokio::select! {
                result = servers.next() => result,
                _ = stop.cancelled() => None,
            };
            let mut result = match first {
                Some(Err(error)) => Err(error),
                Some(Ok(())) if !stop.is_cancelled() => {
                    Err(Error::Invalid("NAS rolling listener stopped unexpectedly"))
                }
                _ => Ok(()),
            };
            stop.cancel();
            cleanup_handle.close_management_sockets().await;
            while let Some(closed) = servers.next().await {
                result = Error::combine(result, closed);
            }
            result
        });

        Ok((
            Self {
                endpoints,
                done: weft_core::task::Owned::observe(async move { task.await? }, Error::task_lost),
            },
            handle,
        ))
    }
}

fn ensure_private_dir(path: &Path) -> io::Result<()> {
    match fs::symlink_metadata(path) {
        Ok(_) => weft_host::private_directory(path),
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            if let Some(parent) = path.parent()
                && !parent.as_os_str().is_empty()
                && !parent.exists()
            {
                DirBuilder::new()
                    .recursive(true)
                    .mode(0o700)
                    .create(parent)?;
            }
            match DirBuilder::new().mode(0o700).create(path) {
                Ok(()) => {}
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
                Err(error) => return Err(error),
            }
            fs::set_permissions(path, fs::Permissions::from_mode(0o700))?;
            weft_host::private_directory(path)
        }
        Err(error) => Err(error),
    }
}

async fn serve_dynamic_unix_h2(
    listener: UnixListener,
    service: Arc<RwLock<weft_core::rpc::Service>>,
    stop: CancellationToken,
    grace: Duration,
) -> io::Result<()> {
    let mut connections = JoinSet::new();
    let result = loop {
        tokio::select! {
            biased;
            _ = stop.cancelled() => break Ok(()),
            Some(_) = connections.join_next() => {},
            accepted = listener.accept() => {
                let (stream, _) = match accepted { Ok(v) => v, Err(e) => break Err(e) };
                let service = service.clone();
                let cancelled = stop.clone();
                connections.spawn(async move {
                    let hyper_svc = hyper::service::service_fn(move |req: Request<Incoming>| {
                        let current = service.read().unwrap_or_else(|e| e.into_inner()).clone();
                        let hyper_inner = TowerToHyperService::new(current);
                        async move { hyper_inner.call(req).await }
                    });
                    let builder = hyper::server::conn::http2::Builder::new(TokioExecutor::new());
                    let conn = builder.serve_connection(TokioIo::new(stream), hyper_svc);
                    tokio::pin!(conn);
                    tokio::select! {
                        _ = &mut conn => {},
                        _ = cancelled.cancelled() => {
                            conn.as_mut().graceful_shutdown();
                            let _ = conn.await;
                        }
                    }
                });
            }
        }
    };
    drop(listener);
    stop.cancel();
    drain_join_set(&mut connections, grace).await;
    result
}

struct CounterGuard(Arc<AtomicU64>);
impl Drop for CounterGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

struct TrackedFileHttpBody {
    inner: FileHttpBody,
    progress: Arc<AtomicU64>,
    _guard: CounterGuard,
}

impl Body for TrackedFileHttpBody {
    type Data = Bytes;
    type Error = weft_core::files::FileError;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<std::result::Result<Frame<Self::Data>, Self::Error>>> {
        let poll = Pin::new(&mut self.inner).poll_frame(cx);
        if let Poll::Ready(Some(Ok(ref frame))) = poll
            && let Some(data) = frame.data_ref()
            && !data.is_empty()
        {
            self.progress.fetch_add(data.len() as u64, Ordering::AcqRel);
        }
        poll
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

#[derive(serde::Serialize)]
struct BoundWorkspaceTicketScope {
    app_id: String,
    workspace_id: String,
    space_epoch: String,
    lineage: Vec<(String, u64)>,
}

fn valid_space_component(value: &str) -> bool {
    !value.is_empty() && value.len() <= 128 && !value.contains('\0')
}

fn is_valid_file_hash(hash: &str) -> bool {
    hash.len() == 64
        && hash
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// Construct workspace-scoped signed `FileHandler` + `FileHttp` for the rolling backend socket.
///
/// Uses `LanFileAccess::for_workspace_with_signing_key` for `FileHttp` ticket verification and
/// `handler_with_http_scoped_authorized` for `FileService` RPCs, binding the identical canonical
/// workspace authorization witness into every issued ticket.
fn build_workspace_signed_file_backend(
    store: FileStore,
    owner: Arc<weft_core::service::Owner>,
    workspace_id: String,
    signing_key: [u8; 32],
) -> (FileHandler, FileHttp) {
    let access = LanFileAccess::for_workspace_with_signing_key(
        store.clone(),
        owner.clone(),
        "trove",
        workspace_id.clone(),
        signing_key,
    );
    let file_http = access.file_http();
    let space = ItemSpaceKey {
        app_id: "trove".into(),
        workspace_id,
    };
    let valid_space =
        valid_space_component(&space.app_id) && valid_space_component(&space.workspace_id);
    let authorize: FileScopeAuthorizer = Arc::new(move |_ctx, hash| {
        let owner = owner.clone();
        let space = space.clone();
        let hash = hash.to_owned();
        Box::pin(async move {
            if !valid_space {
                return Err(ConnectError::permission_denied(
                    "item space is not authorized for this endpoint",
                ));
            }
            if !is_valid_file_hash(&hash) {
                return Err(ConnectError::invalid_argument(
                    "hash must be 64 lowercase hexadecimal characters",
                ));
            }
            let Some(auth) = owner.authorize_ready_file_hash(space.clone(), hash).await? else {
                return Err(ConnectError::permission_denied(
                    "blob is not bound to an authorized ready file item",
                ));
            };
            let encoded = serde_json::to_string(&BoundWorkspaceTicketScope {
                app_id: space.app_id.clone(),
                workspace_id: space.workspace_id.clone(),
                space_epoch: auth.space_epoch,
                lineage: auth.lineage,
            })
            .map_err(|_| ConnectError::internal("failed to encode ticket scope"))?;
            Ok(Some(encoded))
        })
    });
    let file_handler =
        weft_core::files::handler_with_http_scoped_authorized(store, file_http.clone(), authorize);
    (file_handler, file_http)
}

async fn serve_authenticated_unix_http(
    listener: UnixListener,
    service: Arc<RwLock<weft_core::rpc::Service>>,
    token: Arc<str>,
    files: Option<(FileHandler, FileHttp)>,
    attribution: Arc<AttributionState>,
    stop: CancellationToken,
    grace: Duration,
) -> io::Result<()> {
    let stream_progress = Arc::new(AtomicU64::new(0));
    let mut connections = JoinSet::new();
    let result = loop {
        tokio::select! {
            biased;
            _ = stop.cancelled() => break Ok(()),
            Some(_) = connections.join_next() => {},
            accepted = listener.accept() => {
                let (stream, _) = match accepted { Ok(v) => v, Err(e) => break Err(e) };
                let service = service.clone();
                let token = token.clone();
                let files = files.clone();
                let attribution = attribution.clone();
                let progress = stream_progress.clone();
                let cancelled = stop.clone();
                connections.spawn(async move {
                    attribution.active_connections.fetch_add(1, Ordering::AcqRel);
                    let _conn_guard = CounterGuard(attribution.active_connections.clone());
                    let hyper_svc = hyper::service::service_fn(move |request: Request<Incoming>| {
                        let service = service.clone();
                        let token = token.clone();
                        let files = files.clone();
                        let attribution = attribution.clone();
                        let progress = progress.clone();
                        async move {
                            Ok::<_, Infallible>(
                                handle_authenticated_backend_request(
                                    request,
                                    service,
                                    &token,
                                    files.as_ref(),
                                    attribution,
                                    progress,
                                )
                                .await,
                            )
                        }
                    });
                    let builder = hyper_auto::Builder::new(TokioExecutor::new());
                    let conn = builder.serve_connection(TokioIo::new(stream), hyper_svc);
                    tokio::pin!(conn);
                    tokio::select! {
                        _ = &mut conn => {},
                        _ = cancelled.cancelled() => {
                            conn.as_mut().graceful_shutdown();
                            let _ = conn.await;
                        }
                    }
                });
            }
        }
    };
    drop(listener);
    stop.cancel();
    drain_join_set_with_activity(
        &mut connections,
        grace,
        &attribution.inflight_requests,
        &stream_progress,
        || {
            if let Some((handler, http)) = &files {
                handler.begin_close();
                http.begin_close();
            }
        },
    )
    .await;
    if let Some((handler, http)) = &files {
        handler.drain().await;
        http.drain().await;
    }
    result
}

async fn drain_join_set(connections: &mut JoinSet<()>, grace: Duration) {
    if tokio::time::timeout(grace, async {
        while connections.join_next().await.is_some() {}
    })
    .await
    .is_err()
    {
        connections.abort_all();
        while connections.join_next().await.is_some() {}
    }
}

async fn drain_join_set_with_activity(
    connections: &mut JoinSet<()>,
    grace: Duration,
    inflight_requests: &AtomicU64,
    stream_progress: &AtomicU64,
    on_force_close: impl FnOnce(),
) {
    let mut last_progress = stream_progress.load(Ordering::Acquire);
    loop {
        if tokio::time::timeout(grace, async {
            while connections.join_next().await.is_some() {}
        })
        .await
        .is_ok()
        {
            return;
        }
        let now_progress = stream_progress.load(Ordering::Acquire);
        if inflight_requests.load(Ordering::Acquire) > 0 && now_progress != last_progress {
            // Active FileHttp or streaming RPC responses are still delivering bytes; extend
            // graceful drain so long media streams complete without forced truncation.
            last_progress = now_progress;
            continue;
        }
        on_force_close();
        connections.abort_all();
        while connections.join_next().await.is_some() {}
        return;
    }
}

async fn handle_authenticated_backend_request(
    request: Request<Incoming>,
    service: Arc<RwLock<weft_core::rpc::Service>>,
    token: &str,
    files: Option<&(FileHandler, FileHttp)>,
    attribution: Arc<AttributionState>,
    stream_progress: Arc<AtomicU64>,
) -> Response<TrackedFileHttpBody> {
    attribution.inflight_requests.fetch_add(1, Ordering::AcqRel);
    let inflight_guard = CounterGuard(attribution.inflight_requests.clone());

    let file_route = request.uri().path().starts_with(FILE_HTTP_PREFIX);
    let mut response = if file_route {
        if has_proxy_header(request.headers()) {
            json_error_response(
                StatusCode::FORBIDDEN,
                br#"{"code":"permission_denied","message":"remote routing requires a local endpoint"}"#,
            )
            .map(file_http::connect_body)
        } else if request.method() == Method::OPTIONS && valid_file_preflight(&request) {
            empty_connect_response(StatusCode::NO_CONTENT).map(file_http::connect_body)
        } else {
            match files {
                Some((_, http)) => http.handle(request).await,
                None => json_error_response(
                    StatusCode::NOT_FOUND,
                    br#"{"code":"unimplemented","message":"file service is not enabled"}"#,
                )
                .map(file_http::connect_body),
            }
        }
    } else {
        let connect_resp = if request.method() == Method::OPTIONS && valid_preflight(&request) {
            empty_connect_response(StatusCode::NO_CONTENT)
        } else if !authorized(request.headers(), token) {
            let mut resp = json_error_response(
                StatusCode::UNAUTHORIZED,
                br#"{"code":"unauthenticated","message":"LAN authorization required"}"#,
            );
            resp.headers_mut()
                .insert(header::WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
            resp
        } else if has_proxy_header(request.headers()) {
            json_error_response(
                StatusCode::FORBIDDEN,
                br#"{"code":"permission_denied","message":"remote routing requires a local endpoint"}"#,
            )
        } else if request
            .uri()
            .path()
            .rsplit('/')
            .next()
            .is_some_and(|method| method.eq_ignore_ascii_case("PrivateClientSetConfig"))
        {
            json_error_response(
                StatusCode::FORBIDDEN,
                br#"{"code":"permission_denied","message":"client configuration requires a local endpoint"}"#,
            )
        } else if request
            .uri()
            .path()
            .starts_with("/weft.files.v1.FileService/")
        {
            match files {
                Some((handler, _)) => {
                    let file_svc = TowerToHyperService::new(
                        weft_core::files::service_from_handler(handler.clone()),
                    );
                    match file_svc.call(request).await {
                        Ok(resp) => resp,
                        Err(infallible) => match infallible {},
                    }
                }
                None => json_error_response(
                    StatusCode::NOT_FOUND,
                    br#"{"code":"unimplemented","message":"file service is not enabled"}"#,
                ),
            }
        } else {
            let current = service.read().unwrap_or_else(|e| e.into_inner()).clone();
            let hyper_svc = TowerToHyperService::new(current);
            match hyper_svc.call(request).await {
                Ok(resp) => resp,
                Err(infallible) => match infallible {},
            }
        };
        connect_resp.map(file_http::connect_body)
    };

    let headers = response.headers_mut();
    headers.insert("access-control-allow-origin", HeaderValue::from_static("*"));
    headers.insert(
        "access-control-allow-methods",
        HeaderValue::from_static(if file_route {
            "GET, HEAD, OPTIONS"
        } else {
            "POST, OPTIONS"
        }),
    );
    headers.insert(
        "access-control-allow-headers",
        HeaderValue::from_static(if file_route {
            FILE_ALLOWED_HEADERS
        } else {
            ALLOWED_HEADERS
        }),
    );
    headers.insert(
        "access-control-expose-headers",
        HeaderValue::from_static(if file_route {
            "etag, content-range, content-length, accept-ranges, x-trove-host-instance, x-trove-host-build, x-trove-writer-epoch"
        } else {
            "x-weft-owner, connect-content-encoding, connect-accept-encoding, x-trove-host-instance, x-trove-host-build, x-trove-writer-epoch"
        }),
    );
    attribution.apply_headers(headers);

    let (parts, body) = response.into_parts();
    Response::from_parts(
        parts,
        TrackedFileHttpBody {
            inner: body,
            progress: stream_progress,
            _guard: inflight_guard,
        },
    )
}

fn has_proxy_header(headers: &HeaderMap) -> bool {
    headers.contains_key("x-weft-remote") || headers.contains_key("x-weft-pair")
}

fn authorized(headers: &HeaderMap, token: &str) -> bool {
    let mut values = headers.get_all(header::AUTHORIZATION).iter();
    let Some(value) = values.next() else {
        return false;
    };
    if values.next().is_some() {
        return false;
    }
    let Ok(value) = value.to_str() else {
        return false;
    };
    let Some((scheme, supplied)) = value.split_once(' ') else {
        return false;
    };
    scheme.eq_ignore_ascii_case("Bearer") && bool::from(supplied.as_bytes().ct_eq(token.as_bytes()))
}

fn valid_file_preflight(request: &Request<Incoming>) -> bool {
    !has_proxy_header(request.headers())
        && request.headers().contains_key(header::ORIGIN)
        && request
            .headers()
            .get("access-control-request-method")
            .is_some_and(|method| method == "GET" || method == "HEAD")
        && request
            .headers()
            .get("access-control-request-headers")
            .is_none_or(|value| {
                value.to_str().ok().is_some_and(|value| {
                    value.split(',').map(str::trim).all(|name| {
                        FILE_ALLOWED_HEADERS
                            .split(", ")
                            .any(|allowed| name.eq_ignore_ascii_case(allowed))
                    })
                })
            })
}

fn valid_preflight(request: &Request<Incoming>) -> bool {
    request.headers().contains_key(header::ORIGIN)
        && !has_proxy_header(request.headers())
        && request
            .headers()
            .get("access-control-request-method")
            .is_some_and(|value| value == "POST")
        && request
            .headers()
            .get("access-control-request-headers")
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| {
                let names: Vec<_> = value.split(',').map(str::trim).collect();
                names
                    .iter()
                    .any(|name| name.eq_ignore_ascii_case("authorization"))
                    && names.iter().all(|name| {
                        ALLOWED_HEADERS
                            .split(", ")
                            .any(|allowed| name.eq_ignore_ascii_case(allowed))
                    })
            })
}

fn empty_connect_response(status: StatusCode) -> Response<connectrpc::ConnectRpcBody> {
    let mut response = Response::new(connectrpc::ConnectRpcBody::Full(Full::new(Bytes::new())));
    *response.status_mut() = status;
    response
}

fn json_error_response(
    status: StatusCode,
    body: &'static [u8],
) -> Response<connectrpc::ConnectRpcBody> {
    let mut response = Response::new(connectrpc::ConnectRpcBody::Full(Full::new(
        Bytes::from_static(body),
    )));
    *response.status_mut() = status;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    response
}

#[cfg(test)]
nas_unit_tests! {
    use super::*;
    use http_body_util::BodyExt as _;

    #[tokio::test]
    async fn rolling_backend_http_attaches_attribution_headers_and_tracks_inflight_requests() {
        let dir = tempfile::tempdir_in("/tmp").unwrap();
        let sock = dir.path().join("backend-http.sock");
        let (bound, listener) = weft_host::BoundSocket::bind(&sock).unwrap();

        let attribution = Arc::new(AttributionState {
            instance_id: "inst-blue-42".into(),
            build_digest: "sha256:build42".into(),
            writer_epoch: Arc::new(AtomicU64::new(3)),
            inflight_requests: Arc::new(AtomicU64::new(0)),
            active_connections: Arc::new(AtomicU64::new(0)),
        });
        let service = Arc::new(RwLock::new(weft_core::rpc::configured_service(
            connectrpc::Router::new(),
        )));
        let token: Arc<str> = "a".repeat(48).into();
        let stop = CancellationToken::new();

        let server = tokio::spawn({
            let service = service.clone();
            let token = token.clone();
            let attribution = attribution.clone();
            let stop = stop.clone();
            async move {
                let _bound = bound;
                serve_authenticated_unix_http(
                    listener,
                    service,
                    token,
                    None,
                    attribution,
                    stop,
                    Duration::from_secs(5),
                )
                .await
            }
        });

        let stream = tokio::net::UnixStream::connect(&sock).await.unwrap();
        let (mut sender, conn) =
            hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(stream))
                .await
                .unwrap();
        let conn_task = tokio::spawn(async move {
            let _ = conn.await;
        });

        // 1) Unauthenticated request still gets 401 + attribution headers at epoch 3.
        let req1 = Request::builder()
            .method(Method::POST)
            .uri("http://localhost/unknown")
            .body(Full::new(Bytes::new()))
            .unwrap();
        let resp1 = sender.send_request(req1).await.unwrap();
        assert_eq!(resp1.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(
            resp1.headers().get("x-trove-host-instance").unwrap(),
            "inst-blue-42"
        );
        assert_eq!(
            resp1.headers().get("x-trove-host-build").unwrap(),
            "sha256:build42"
        );
        assert_eq!(resp1.headers().get("x-trove-writer-epoch").unwrap(), "3");
        let _ = resp1.into_body().collect().await.unwrap();

        // 2) After atomic epoch bump to 4, subsequent request reflects epoch 4.
        attribution.writer_epoch.store(4, Ordering::Release);
        let req2 = Request::builder()
            .method(Method::POST)
            .uri("http://localhost/unknown")
            .header(header::AUTHORIZATION, format!("Bearer {token}"))
            .body(Full::new(Bytes::new()))
            .unwrap();
        let resp2 = sender.send_request(req2).await.unwrap();
        assert_eq!(resp2.headers().get("x-trove-writer-epoch").unwrap(), "4");
        assert_eq!(
            resp2.headers().get("x-trove-host-instance").unwrap(),
            "inst-blue-42"
        );
        let _ = resp2.into_body().collect().await.unwrap();

        drop(sender);
        let _ = conn_task.await;
        stop.cancel();
        server.await.unwrap().unwrap();
        assert_eq!(attribution.inflight_requests(), 0);
        assert_eq!(attribution.active_connections(), 0);
    }

    #[tokio::test]
    async fn rolling_file_http_stream_keeps_inflight_elevated_through_demotion_and_delivers_exact_bytes()
     {
        use weft_core::{
            items::{ApplyItems, ItemContentKind, ItemFile, ItemMutation},
            service::Owner,
        };

        let dir = tempfile::tempdir_in("/tmp").unwrap();
        let cas_dir = dir.path().join("cas");
        let store = FileStore::open(&cas_dir).unwrap();

        // Write a 1 MiB deterministic payload so streaming spans multiple 64 KiB chunks and
        // deterministically pauses on HTTP/2 flow control until the client drains frames.
        let payload: Vec<u8> = (0..(1024 * 1024))
            .map(|i: usize| ((i.wrapping_mul(31).wrapping_add(7)) & 0xff) as u8)
            .collect();
        let src = dir.path().join("media.bin");
        fs::write(&src, &payload).unwrap();
        let manifest = store.import_file(&src).unwrap();

        let other_src = dir.path().join("other.bin");
        fs::write(&other_src, b"cross-workspace-secret").unwrap();
        let other_manifest = store.import_file(&other_src).unwrap();

        let db_url = format!(
            "sqlite://{}?mode=rwc",
            dir.path().join("owner.sqlite").display()
        );
        let owner = Owner::open(&db_url).await.unwrap();
        owner.attach_files(store.clone()).unwrap();

        let bind_ready = |space: ItemSpaceKey, cmd: &str, hash: String, size: u64| {
            let owner = owner.clone();
            let cmd = cmd.to_owned();
            async move {
                let created = owner
                    .item_apply(ApplyItems {
                        space: space.clone(),
                        command_id: cmd,
                        expected_version: None,
                        mutations: vec![ItemMutation::Create {
                            temp_id: "f".into(),
                            kind: ItemContentKind::File,
                            types: Vec::new(),
                            title: "blob".into(),
                            properties: Default::default(),
                            file: Some(ItemFile {
                                hash,
                                size,
                                media_type: "application/octet-stream".into(),
                            }),
                        }],
                    })
                    .await
                    .unwrap()
                    .created_items;
                owner
                    .item_mark_local_ready(space, created["f"].clone())
                    .await
                    .unwrap();
            }
        };
        bind_ready(
            ItemSpaceKey {
                app_id: "trove".into(),
                workspace_id: "ws-stream".into(),
            },
            "bind-stream",
            manifest.hash.clone(),
            manifest.size,
        )
        .await;
        bind_ready(
            ItemSpaceKey {
                app_id: "trove".into(),
                workspace_id: "ws-other".into(),
            },
            "bind-other",
            other_manifest.hash.clone(),
            other_manifest.size,
        )
        .await;

        let signing_key = [0x42u8; 32];
        let (file_handler, file_http) = build_workspace_signed_file_backend(
            store.clone(),
            owner.clone(),
            "ws-stream".into(),
            signing_key,
        );

        let sock = dir.path().join("backend-http.sock");
        let (bound, listener) = weft_host::BoundSocket::bind(&sock).unwrap();
        let attribution = Arc::new(AttributionState {
            instance_id: "inst-blue-stream".into(),
            build_digest: "sha256:stream".into(),
            writer_epoch: Arc::new(AtomicU64::new(5)),
            inflight_requests: Arc::new(AtomicU64::new(0)),
            active_connections: Arc::new(AtomicU64::new(0)),
        });
        let service = Arc::new(RwLock::new(weft_core::rpc::configured_service(
            connectrpc::Router::new(),
        )));
        let token: Arc<str> = "b".repeat(48).into();
        let stop = CancellationToken::new();

        let server = tokio::spawn({
            let service = service.clone();
            let token = token.clone();
            let file_handler = file_handler.clone();
            let file_http = file_http.clone();
            let attribution = attribution.clone();
            let stop = stop.clone();
            async move {
                let _bound = bound;
                serve_authenticated_unix_http(
                    listener,
                    service,
                    token,
                    Some((file_handler, file_http)),
                    attribution,
                    stop,
                    Duration::from_secs(5),
                )
                .await
            }
        });

        let stream = tokio::net::UnixStream::connect(&sock).await.unwrap();
        let mut h2_builder = hyper::client::conn::http2::Builder::new(TokioExecutor::new());
        h2_builder
            .initial_stream_window_size(Some(65_535u32))
            .initial_connection_window_size(Some(65_535u32));
        let (mut sender, conn) = h2_builder.handshake(TokioIo::new(stream)).await.unwrap();
        let conn_task = tokio::spawn(async move {
            let _ = conn.await;
        });

        // Unauthorized cross-workspace blob must be denied fail-closed on FileService::OpenRead.
        let denied_req = Request::builder()
            .method(Method::POST)
            .uri("http://localhost/weft.files.v1.FileService/OpenRead")
            .header(header::AUTHORIZATION, format!("Bearer {token}"))
            .header(header::CONTENT_TYPE, "application/json")
            .header("connect-protocol-version", "1")
            .body(Full::new(Bytes::from(
                serde_json::json!({ "hash": other_manifest.hash, "ttlSeconds": 60 }).to_string(),
            )))
            .unwrap();
        let denied_resp = sender.send_request(denied_req).await.unwrap();
        assert_eq!(denied_resp.status(), StatusCode::FORBIDDEN);
        let _ = denied_resp.into_body().collect().await.unwrap();

        // Authorized workspace blob succeeds on FileService::OpenRead and returns a scoped signed ticket.
        let open_req = Request::builder()
            .method(Method::POST)
            .uri("http://localhost/weft.files.v1.FileService/OpenRead")
            .header(header::AUTHORIZATION, format!("Bearer {token}"))
            .header(header::CONTENT_TYPE, "application/json")
            .header("connect-protocol-version", "1")
            .body(Full::new(Bytes::from(
                serde_json::json!({ "hash": manifest.hash, "ttlSeconds": 60 }).to_string(),
            )))
            .unwrap();
        let open_resp = sender.send_request(open_req).await.unwrap();
        assert_eq!(open_resp.status(), StatusCode::OK);
        let open_body = open_resp.into_body().collect().await.unwrap().to_bytes();
        let open_json: serde_json::Value = serde_json::from_slice(&open_body).unwrap();
        let ticket_path = open_json["path"].as_str().unwrap().to_owned();

        let req = Request::builder()
            .method(Method::GET)
            .uri(format!("http://localhost{ticket_path}"))
            .body(Full::new(Bytes::new()))
            .unwrap();
        let mut resp = sender.send_request(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        // Read only the first frame; HTTP/2 flow control pauses the remaining ~960 KiB.
        let mut received = Vec::with_capacity(payload.len());
        let first = resp
            .body_mut()
            .frame()
            .await
            .unwrap()
            .unwrap()
            .into_data()
            .unwrap();
        received.extend_from_slice(&first);
        assert!(received.len() < payload.len());
        assert_eq!(
            attribution.inflight_requests(),
            1,
            "inflight_requests must remain elevated while FileHttp response body is streaming"
        );
        assert_eq!(attribution.active_connections(), 1);

        // Simulate host demotion: CAS becomes strictly read-only, while active reads survive.
        store.set_writer_fence(weft_core::files::FileWriterFence::ReadOnly);

        while received.len() < 512 * 1024 {
            let chunk = resp
                .body_mut()
                .frame()
                .await
                .unwrap()
                .unwrap()
                .into_data()
                .unwrap();
            received.extend_from_slice(&chunk);
        }
        assert_eq!(
            attribution.inflight_requests(),
            1,
            "inflight_requests must stay elevated mid-stream after demotion"
        );
        assert_eq!(attribution.active_connections(), 1);

        // Trigger graceful shutdown while stream is still mid-flight: must NOT abort stream.
        stop.cancel();

        while let Some(frame) = resp.body_mut().frame().await {
            let frame = frame.unwrap();
            if let Some(data) = frame.data_ref() {
                received.extend_from_slice(data);
            }
        }
        assert_eq!(received.len(), payload.len());
        assert_eq!(received, payload);

        drop(resp);
        drop(sender);
        let _ = conn_task.await;
        server.await.unwrap().unwrap();
        assert_eq!(attribution.inflight_requests(), 0);
        assert_eq!(attribution.active_connections(), 0);
        assert_eq!(
            file_http.available_readers(),
            weft_core::file_http::MAX_HTTP_READERS
        );
        owner.close().await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn drain_join_set_with_activity_survives_long_progressing_stream_and_aborts_stalled() {
        let inflight = Arc::new(AtomicU64::new(0));
        let progress = Arc::new(AtomicU64::new(0));
        let (chunk_tx, mut chunk_rx) = tokio::sync::mpsc::channel::<u64>(4);
        let completed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let force_closed = Arc::new(std::sync::atomic::AtomicBool::new(false));

        let mut connections = JoinSet::new();
        {
            let inflight = inflight.clone();
            let progress = progress.clone();
            let completed = completed.clone();
            connections.spawn(async move {
                inflight.fetch_add(1, Ordering::AcqRel);
                let _guard = CounterGuard(inflight);
                while let Some(bytes) = chunk_rx.recv().await {
                    progress.fetch_add(bytes, Ordering::AcqRel);
                }
                completed.store(true, Ordering::Release);
            });
        }
        tokio::task::yield_now().await;
        assert_eq!(inflight.load(Ordering::Acquire), 1);

        let drain_task = tokio::spawn({
            let inflight = inflight.clone();
            let progress = progress.clone();
            let force_closed = force_closed.clone();
            async move {
                drain_join_set_with_activity(
                    &mut connections,
                    Duration::from_secs(30),
                    &inflight,
                    &progress,
                    || force_closed.store(true, Ordering::Release),
                )
                .await;
            }
        });

        // Stream chunks spaced 20s apart spanning > 60s total (> 2x grace of 30s).
        for _ in 0..4 {
            tokio::time::advance(Duration::from_secs(20)).await;
            tokio::task::yield_now().await;
            assert!(!drain_task.is_finished());
            chunk_tx.send(65_536).await.unwrap();
            tokio::task::yield_now().await;
        }
        drop(chunk_tx);
        drain_task.await.unwrap();
        assert!(completed.load(Ordering::Acquire));
        assert!(!force_closed.load(Ordering::Acquire));
        assert_eq!(inflight.load(Ordering::Acquire), 0);

        // Stalled stream (inflight = 1, zero byte progress for a full grace interval) IS aborted.
        let mut stalled_connections = JoinSet::new();
        let stalled_done = Arc::new(std::sync::atomic::AtomicBool::new(false));
        {
            let inflight = inflight.clone();
            let stalled_done = stalled_done.clone();
            stalled_connections.spawn(async move {
                inflight.fetch_add(1, Ordering::AcqRel);
                let _guard = CounterGuard(inflight);
                std::future::pending::<()>().await;
                stalled_done.store(true, Ordering::Release);
            });
        }
        tokio::task::yield_now().await;
        assert_eq!(inflight.load(Ordering::Acquire), 1);

        let stall_drain = tokio::spawn({
            let inflight = inflight.clone();
            let progress = progress.clone();
            let force_closed = force_closed.clone();
            async move {
                drain_join_set_with_activity(
                    &mut stalled_connections,
                    Duration::from_secs(30),
                    &inflight,
                    &progress,
                    || force_closed.store(true, Ordering::Release),
                )
                .await;
            }
        });
        tokio::time::advance(Duration::from_secs(31)).await;
        stall_drain.await.unwrap();
        assert!(!stalled_done.load(Ordering::Acquire));
        assert!(force_closed.load(Ordering::Acquire));
        assert_eq!(inflight.load(Ordering::Acquire), 0);
    }
}
