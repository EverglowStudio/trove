//! Two host-lifetime operations on the existing Connect/HTTP2 Unix transport.
//! Management and the platform keep their original business services and sockets.
use super::{Action, JSON_LIMIT, Request, hex};
use crate::{Completion, Error, Result, TroveHost};
use connectrpc::{ConnectError, RequestContext, Response, ServiceResult};
use futures::FutureExt;
use std::{
    fs,
    os::unix::fs::{FileTypeExt, MetadataExt},
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};
use trove_management::api::{Empty, EmptyView};

const SERVICE: &str = "trove.host.v1.ProductRuntime";
const HEALTH: &str = "/trove.host.v1.ProductRuntime/Health";
const DRAIN: &str = "/trove.host.v1.ProductRuntime/Drain";

pub(super) struct Control {
    state: Arc<State>,
    server: Completion,
    socket: Socket,
}
struct State {
    host: Arc<TroveHost>,
    identity: Request,
    node_id: String,
    stop: weft_core::CancellationToken,
    finished: weft_core::CancellationToken,
    close: Mutex<Option<Completion>>,
}
struct Socket {
    path: PathBuf,
    device: u64,
    inode: u64,
}
impl Socket {
    fn bind(path: PathBuf) -> Result<(Self, tokio::net::UnixListener)> {
        match fs::symlink_metadata(&path) {
            Ok(metadata) if metadata.file_type().is_socket() => fs::remove_file(&path)?,
            Ok(_) => return Err(Error::Invalid("control target is not a socket")),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        let listener = tokio::net::UnixListener::bind(&path)?;
        let metadata = fs::symlink_metadata(&path)?;
        Ok((
            Self {
                path,
                device: metadata.dev(),
                inode: metadata.ino(),
            },
            listener,
        ))
    }
    fn remove(&self) -> Result<()> {
        let metadata = fs::symlink_metadata(&self.path)?;
        if !metadata.file_type().is_socket()
            || (metadata.dev(), metadata.ino()) != (self.device, self.inode)
        {
            return Err(Error::Invalid("control socket identity changed"));
        }
        fs::remove_file(&self.path)?;
        Ok(())
    }
}
impl Control {
    pub(super) async fn start(host: Arc<TroveHost>, identity: Request) -> Result<Self> {
        let node_id = host
            .files()
            .platform()
            .identity()
            .await
            .map_err(|_| Error::Invalid("platform identity unavailable"))?;
        let (socket, listener) = Socket::bind(identity.socket().to_path_buf())?;
        let state = Arc::new(State {
            host,
            identity,
            node_id,
            stop: weft_core::CancellationToken::new(),
            finished: weft_core::CancellationToken::new(),
            close: Mutex::new(None),
        });
        let mut router = connectrpc::Router::new();
        for (method, action, path) in [
            ("Health", Action::Health, HEALTH),
            ("Drain", Action::Drain, DRAIN),
        ] {
            let state = state.clone();
            router = router
                .route(
                    SERVICE,
                    method,
                    connectrpc::handler_fn(move |context: RequestContext, _: Empty| {
                        let state = state.clone();
                        async move { state.handle(context, action).await }
                    }),
                )
                .with_route_limits(
                    path,
                    connectrpc::Limits::default()
                        .with_max_request_body_size(JSON_LIMIT)
                        .with_max_message_size(JSON_LIMIT)
                        .with_element_memory_limit(JSON_LIMIT),
                );
        }
        let service = weft_core::rpc::configured_service(router);
        let owner = state.clone();
        let task = tokio::spawn(async move {
            let result =
                weft_core::server::serve_unix_service(listener, service, owner.stop.clone())
                    .await
                    .map_err(Error::from);
            // The shared server cancels its token even on accept failure. Only
            // an already-started owned close explains a normal listener stop.
            if owner.close.lock().expect("product close").is_none() {
                let cause = result
                    .clone()
                    .and(Err(Error::Invalid("control listener stopped")));
                let _ = owner.start_close(cause).await;
            }
            result
        });
        Ok(Self {
            state,
            server: async move { task.await? }.boxed().shared(),
            socket,
        })
    }
    pub(super) async fn stopped(&self) {
        self.state.finished.cancelled().await;
    }
    pub(super) async fn close(&self, cause: Result<()>) {
        let _ = self.state.start_close(cause).await;
    }
    pub(super) async fn finish(self) -> Result<()> {
        let result = self.state.start_close(Ok(())).await;
        let result = Error::combine(result, self.server.await);
        Error::combine(result, self.socket.remove())
    }
}
impl State {
    fn start_close(&self, cause: Result<()>) -> Completion {
        let mut close = self.close.lock().expect("product close");
        if let Some(done) = &*close {
            return done.clone();
        }
        let host = self.host.clone();
        let stop = self.stop.clone();
        let finished = self.finished.clone();
        // Neither an RPC deadline nor a disconnected/aborted caller owns this
        // task. Keep control transport available until the real close finishes.
        let task = tokio::spawn(async move {
            let result = Error::combine(cause, host.close().await);
            stop.cancel();
            finished.cancel();
            result
        });
        let done = async move { task.await? }.boxed().shared();
        *close = Some(done.clone());
        done
    }

    async fn health(&self) -> Result<()> {
        if self.close.lock().expect("product close").is_some() || self.host.files().is_closing() {
            return Err(Error::Invalid("product host is closing"));
        }
        if let Some(result) = self.host.wait_stopped().now_or_never() {
            return result.and(Err(Error::Invalid("product host stopped")));
        }
        if self
            .host
            .files()
            .platform()
            .identity()
            .await
            .map_err(|_| Error::Invalid("platform health query failed"))?
            != self.node_id
        {
            return Err(Error::Invalid("platform identity changed"));
        }
        if self.close.lock().expect("product close").is_some() {
            return Err(Error::Invalid("product host is closing"));
        }
        Ok(())
    }

    async fn handle(&self, context: RequestContext, action: Action) -> ServiceResult<Empty> {
        if context.header("x-weft-remote").is_some() || context.header("x-weft-pair").is_some() {
            return Err(ConnectError::permission_denied(
                "local host control required",
            ));
        }
        let request_id = context
            .header("x-trove-request-id")
            .and_then(|v| v.to_str().ok())
            .filter(|v| hex(v, 32))
            .ok_or_else(|| ConnectError::invalid_argument("request identity"))?;
        let mut identity = self.identity.clone();
        identity.action = action;
        identity.request_id = request_id.to_owned();
        identity.writer_lock_fd = None;
        identity.source_lock_fds.clear();
        for (key, value) in identity.identity() {
            let key = format!("x-trove-{key}");
            if context.header(&key).and_then(|v| v.to_str().ok()) != Some(encoded(value).as_str()) {
                return Err(ConnectError::failed_precondition(
                    "host control identity mismatch",
                ));
            }
        }
        if action == Action::Drain {
            self.start_close(Ok(()))
                .await
                .map_err(|_| ConnectError::failed_precondition("host close failed"))?;
        } else if let Err(error) = self.health().await {
            drop(self.start_close(Err(error)));
            return Err(ConnectError::failed_precondition("host health failed"));
        }
        let mut response = Response::new(Empty::default());
        for (key, value) in identity.identity() {
            response = response
                .try_with_header(format!("x-trove-{key}"), encoded(value))
                .map_err(|_| ConnectError::internal("response identity encoding"))?;
        }
        Ok(response)
    }
}

fn encoded(value: &str) -> String {
    url::form_urlencoded::byte_serialize(value.as_bytes()).collect()
}

pub(super) async fn call(request: &Request) -> Result<()> {
    use connectrpc::client::{CallOptions, ClientConfig, Http2Connection, call_unary};
    let uri = "http://trove.host".parse().expect("constant authority");
    let connection = Http2Connection::connect_unix(request.socket().to_path_buf(), uri)
        .await?
        .shared(1);
    let config = ClientConfig::new("http://trove.host".parse().expect("constant authority"))
        .with_default_max_message_size(JSON_LIMIT)
        .with_default_element_memory_limit(JSON_LIMIT);
    // This only bounds the observation. The server's owned close is independent.
    let mut options = CallOptions::default().with_timeout(Duration::from_secs(60));
    for (key, value) in request.identity() {
        options = options.try_with_header(format!("x-trove-{key}"), encoded(value))?;
    }
    let path = if request.action == Action::Health {
        HEALTH
    } else {
        DRAIN
    };
    let response = call_unary::<_, _, EmptyView<'static>>(
        &connection,
        &config,
        connectrpc::Spec::client(path, connectrpc::StreamType::Unary),
        Empty::default(),
        options,
    )
    .await?;
    for (key, value) in request.identity() {
        let key = format!("x-trove-{key}");
        if response.headers().get(&key).and_then(|v| v.to_str().ok())
            != Some(encoded(value).as_str())
        {
            return Err(Error::Invalid("host response identity mismatch"));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn actual_closed_pool_failure_is_retained_and_never_acknowledges_drain() {
        let temporary = tempfile::tempdir_in("/tmp").unwrap();
        let root = temporary.path().canonicalize().unwrap();
        let host = TroveHost::initialize(crate::Config {
            files: weft_file_host::Config {
                data_root: root.join("library"),
                log_filter: "info".into(),
                ingest: weft_ingest::Config {
                    lease_ms: 3_000,
                    call_timeout: Duration::from_secs(30),
                    max_staging_bytes: 1024 * 1024,
                },
            },
            routes: None,
        })
        .await
        .unwrap();
        host.listen().unwrap();
        let mut request = Request {
            protocol: super::super::PROTOCOL.into(),
            action: Action::Run,
            request_id: "1".repeat(32),
            instance_id: "2".repeat(32),
            session_id: "3".repeat(32),
            artifact: "a".repeat(64),
            instance_root: root.to_str().unwrap().into(),
            generation: "c".repeat(32),
            generation_sha256: "d".repeat(64),
            data_root: root.join("data").to_str().unwrap().into(),
            target: format!("unix:{}", root.join("s").display()),
            format: super::super::FORMAT.into(),
            writer_lock_fd: None,
            source_lock_fds: Vec::new(),
        };
        let control = Control::start(host.clone(), request.clone()).await.unwrap();
        // Actual SQLx pool closure affects both the health SELECT and background
        // work. No production fault flag, synthetic close result or injected RPC ACK.
        host.files()
            .platform()
            .connection()
            .close_by_ref()
            .await
            .unwrap();
        request.action = Action::Health;
        assert!(call(&request).await.is_err());
        let state = control.state.clone();
        let error = state.start_close(Ok(())).await.unwrap_err();
        fn primary(error: &Error) -> &Error {
            match error {
                Error::Cleanup { cause, .. } => primary(cause),
                error => error,
            }
        }
        fn assert_automatic_pool_closed(error: &Error) {
            let Error::Automatic(
                trove_management::browser_credentials::AutomaticError::Management(
                    trove_management::Error::Database(database),
                ),
            ) = primary(error)
            else {
                panic!("expected retained automatic pool-closed failure");
            };
            assert_eq!(
                database.category(),
                weft_storage::DatabaseCategory::PoolClosed
            );
        }
        // Health can observe the identity SELECT or the automatic worker first.
        // A failed worker must also retain its typed failure in the host close.
        match primary(&error) {
            Error::Invalid("platform health query failed") => {}
            first => {
                assert_automatic_pool_closed(first);
                let Error::Cleanup { cleanup, .. } = &error else {
                    panic!("background failure lost its close failure");
                };
                assert_automatic_pool_closed(cleanup);
            }
        }
        fn assert_retained(first: &Error, repeated: &Error) {
            match (first, repeated) {
                (
                    Error::Cleanup { cause, cleanup },
                    Error::Cleanup {
                        cause: repeated_cause,
                        cleanup: repeated_cleanup,
                    },
                ) => {
                    assert!(Arc::ptr_eq(cause, repeated_cause));
                    assert!(Arc::ptr_eq(cleanup, repeated_cleanup));
                }
                (Error::Invalid(first), Error::Invalid(repeated)) => assert_eq!(first, repeated),
                _ => panic!("typed close result changed"),
            }
        }
        request.action = Action::Drain;
        assert!(call(&request).await.is_err());
        assert_retained(&error, &state.start_close(Ok(())).await.unwrap_err());
        assert_retained(&error, &control.finish().await.unwrap_err());
        let _ = host.close().await;
    }
}
