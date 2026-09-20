//! The typed service plugs into the host's existing authenticated Connect router.
//! The private Unix helper admits local callers only and owns no product workers.
use crate::{Error, Failure, Management, Result, api::*};
use connectrpc::{
    ConnectError, Encodable, RequestContext, Response, ServiceRequest, ServiceResult,
};
use std::{future::Future, path::Path, sync::Arc};
use tokio_util::sync::CancellationToken;
use tracing::instrument::WithSubscriber;

pub const MAX_CONTROL_BYTES: usize = 1024 * 1024;
/// P18 supplies its existing authenticated management authorization boundary.
/// This callback is mandatory when adding the service to a remote router.
pub type Authorizer =
    Arc<dyn Fn(&RequestContext) -> std::result::Result<(), ConnectError> + Send + Sync>;
pub struct Rpc {
    management: Arc<Management>,
    authorize: Authorizer,
}
impl Rpc {
    pub fn new(management: Arc<Management>, authorize: Authorizer) -> Self {
        Self {
            management,
            authorize,
        }
    }
    async fn finish<T>(
        &self,
        operation: &'static str,
        future: impl Future<Output = Result<T>>,
    ) -> ServiceResult<T> {
        async move {
            future
                .await
                .map(Response::new)
                .map_err(|e| Failure::record(e, operation).connect_error())
        }
        .with_subscriber(self.management.dispatch())
        .await
    }
}
macro_rules! unary {
    ($method:ident, $request:ty, $response:ty, $body:expr) => {
        async fn $method<'a>(
            &'a self,
            context: RequestContext,
            request: ServiceRequest<'_, $request>,
        ) -> ServiceResult<impl Encodable<$response> + Send + use<'a>> {
            (self.authorize)(&context)?;
            self.finish(
                stringify!($method),
                ($body)(self.management.clone(), request.to_owned_message()),
            )
            .await
        }
    };
}
impl ManagementService for Rpc {
    unary!(
        lookup_remote,
        RemoteKey,
        Record,
        |m: Arc<Management>, r| async move { m.store.lookup_remote(r).await }
    );
    unary!(
        mutate,
        Mutation,
        Receipt,
        |m: Arc<Management>, r| async move { m.store.mutate(r).await }
    );
    unary!(get, Key, Record, |m: Arc<Management>, r| async move {
        m.store.get(r).await
    });
    unary!(list, Page, Records, |m: Arc<Management>, r| async move {
        m.store.list(r).await
    });
    unary!(
        read_changes,
        ChangesRequest,
        Changes,
        |m: Arc<Management>, r| async move { m.store.changes(r).await }
    );
    unary!(
        put_credential,
        CredentialWrite,
        CredentialStatus,
        |m: Arc<Management>, r: CredentialWrite| async move {
            m.store
                .put_credential(&r.account_id, r.context_json)
                .await?;
            Ok(CredentialStatus {
                present: true,
                ..Default::default()
            })
        }
    );
    unary!(
        delete_credential,
        AccountKey,
        CredentialStatus,
        |m: Arc<Management>, r: AccountKey| async move {
            m.store.delete_credential(&r.account_id).await?;
            Ok(CredentialStatus::default())
        }
    );
    unary!(
        credential_state,
        AccountKey,
        CredentialStatus,
        |m: Arc<Management>, r: AccountKey| async move {
            Ok(CredentialStatus {
                present: m.store.has_credential(&r.account_id).await?,
                ..Default::default()
            })
        }
    );
    unary!(
        submit_job,
        Submit,
        Job,
        |m: Arc<Management>, r| async move { m.submit(r).await }
    );
    async fn start_job<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, Start>,
    ) -> ServiceResult<impl Encodable<Job> + Send + use<'a>> {
        (self.authorize)(&context)?;
        let execution = self
            .finish(
                "start_job",
                self.management.start(request.to_owned_message()),
            )
            .await?
            .body;
        execution
            .wait()
            .await
            .map(Response::new)
            .map_err(|e| e.connect_error())
    }
    async fn wait_job<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, JobKey>,
    ) -> ServiceResult<impl Encodable<Job> + Send + use<'a>> {
        (self.authorize)(&context)?;
        self.management
            .wait(&request.to_owned_message().command_id)
            .with_subscriber(self.management.dispatch())
            .await
            .map(Response::new)
            .map_err(|e| e.connect_error())
    }
    async fn cancel_job<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, JobKey>,
    ) -> ServiceResult<impl Encodable<Job> + Send + use<'a>> {
        (self.authorize)(&context)?;
        self.management
            .cancel(&request.to_owned_message().command_id)
            .with_subscriber(self.management.dispatch())
            .await
            .map(Response::new)
            .map_err(|e| e.connect_error())
    }
    unary!(
        get_job,
        JobKey,
        Job,
        |m: Arc<Management>, r: JobKey| async move { m.job(&r.command_id).await }
    );
    unary!(
        list_jobs,
        JobPage,
        Jobs,
        |m: Arc<Management>, r| async move { m.jobs(r).await }
    );
    unary!(
        list_mappings,
        MappingPage,
        Mappings,
        |m: Arc<Management>, r| async move { m.mappings(r).await }
    );
    unary!(
        resolve_local_source,
        ResolveLocal,
        Receipt,
        |m: Arc<Management>, r| async move { m.resolve_local_source(r).await }
    );
    unary!(
        register_plugin,
        PluginRegistration,
        Plugin,
        |m: Arc<Management>, r: PluginRegistration| async move {
            if !Path::new(&r.executable).is_absolute() {
                return Err(Error::Invalid("absolute executable path required"));
            }
            m.register(weft_plugin_host::Registration::executable(
                r.plugin_id,
                r.artifact,
                r.executable,
            ))
            .await
        }
    );
    unary!(
        remove_plugin,
        PluginKey,
        Empty,
        |m: Arc<Management>, r: PluginKey| async move {
            m.remove_plugin(&r.plugin_id).await?;
            Ok(Empty::default())
        }
    );
    unary!(
        list_plugins,
        Empty,
        Plugins,
        |m: Arc<Management>, _: Empty| async move { Ok(m.plugins().await) }
    );
    unary!(
        list_routes,
        Empty,
        RouteList,
        |m: Arc<Management>, _: Empty| async move { m.routes().await }
    );
    unary!(
        enable_route,
        RouteEnable,
        Empty,
        |m: Arc<Management>, r| async move {
            m.enable_route(r).await?;
            Ok(Empty::default())
        }
    );
    unary!(
        put_route_pool,
        RoutePool,
        Empty,
        |m: Arc<Management>, r| async move {
            m.put_route_pool(r).await?;
            Ok(Empty::default())
        }
    );
    unary!(
        import_routes,
        RouteImport,
        Empty,
        |m: Arc<Management>, r| async move {
            m.import_routes(r).await?;
            Ok(Empty::default())
        }
    );
    unary!(
        set_log_filter,
        LogFilter,
        LogStatus,
        |m: Arc<Management>, r| async move { m.set_log_filter(r) }
    );
    unary!(
        get_log_status,
        Empty,
        LogStatus,
        |m: Arc<Management>, _: Empty| async move { Ok(m.log_status()) }
    );
}

pub type UnixClient = ManagementServiceClient<connectrpc::client::SharedHttp2Connection>;
pub async fn connect(path: impl AsRef<Path>) -> std::result::Result<UnixClient, ConnectError> {
    let uri = "http://trove.management"
        .parse()
        .expect("constant authority");
    let connection =
        connectrpc::client::Http2Connection::connect_unix(path.as_ref().to_path_buf(), uri).await?;
    Ok(ManagementServiceClient::new(
        connection.shared(16),
        connectrpc::client::ClientConfig::new(
            "http://trove.management"
                .parse()
                .expect("constant authority"),
        )
        .with_default_max_message_size(MAX_CONTROL_BYTES * 2)
        .with_default_element_memory_limit(MAX_CONTROL_BYTES * 4),
    ))
}

/// Serve a caller-owned listener in a private directory. P18 must join this
/// transport and `Management::close` before closing shared services or logging.
pub async fn serve_local(
    management: Arc<Management>,
    listener: tokio::net::UnixListener,
    stop: CancellationToken,
) -> std::io::Result<()> {
    use hyper_util::{
        rt::{TokioExecutor, TokioIo},
        service::TowerToHyperService,
    };
    let rpc = Rpc::new(
        management,
        Arc::new(|context| {
            if context.header("x-weft-remote").is_some() || context.header("x-weft-pair").is_some()
            {
                Err(ConnectError::permission_denied("local management endpoint"))
            } else {
                Ok(())
            }
        }),
    );
    let service =
        connectrpc::ConnectRpcService::new(Arc::new(rpc).register(connectrpc::Router::new()))
            .with_limits(
                connectrpc::Limits::default()
                    .with_max_request_body_size(MAX_CONTROL_BYTES)
                    .with_max_message_size(MAX_CONTROL_BYTES * 2)
                    .with_element_memory_limit(MAX_CONTROL_BYTES * 4),
            );
    let mut connections = tokio::task::JoinSet::new();
    let result = loop {
        tokio::select! {
            biased;
            _ = stop.cancelled() => break Ok(()),
            Some(_) = connections.join_next() => {},
            accepted = listener.accept(), if connections.len() < 8 => {
                let (stream, _) = match accepted { Ok(v) => v, Err(e) => break Err(e) };
                let service = service.clone(); let stop = stop.clone();
                connections.spawn(async move {
                    let mut builder = hyper::server::conn::http2::Builder::new(TokioExecutor::new());
                    builder.max_concurrent_streams(16);
                    let connection = builder.serve_connection(TokioIo::new(stream), TowerToHyperService::new(service));
                    tokio::pin!(connection);
                    tokio::select! { _ = &mut connection => {}, _ = stop.cancelled() => {} }
                });
            }
        }
    };
    connections.abort_all();
    while connections.join_next().await.is_some() {}
    result
}
