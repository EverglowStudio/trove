//! A real Host/Management/weft-ingest/RetentionReceiver behind the actual Connect router.
//! Gates delay original work or inject typed errors; they never fabricate receipts.
use crate::placement_support::{WAIT, config};
use futures::{FutureExt, future::BoxFuture};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use tokio_util::sync::CancellationToken;
use trove_host::{
    TroveHost,
    execution_placement::{
        ExecutionPlacement,
        control::{self, PlacementClient, PlacementControl, PlacementScope, api},
        replication::{RetentionAccess, RetentionReceiver, RetentionTarget},
    },
};
use trove_management::{
    Error, Result,
    placement::{PlacementKey, retention::*},
};
use weft_core::{ConnectError, client::Client, transport::Transport};

#[derive(Default)]
pub struct Gate {
    pub hold: AtomicBool,
    pub fail: AtomicBool,
    pub entered: CancellationToken,
    pub release: CancellationToken,
}
struct GatedTarget {
    inner: RetentionReceiver,
    gate: Arc<Gate>,
}
impl RetentionTarget for GatedTarget {
    fn node_id(&self) -> &str {
        self.inner.node_id()
    }
    fn ensure(
        &self,
        request: RetentionRequest,
        cancel: CancellationToken,
        shutdown: CancellationToken,
    ) -> BoxFuture<'static, Result<RetentionRecord>> {
        let inner = self.inner.clone();
        let gate = self.gate.clone();
        async move {
            gate.entered.cancel();
            if gate.hold.load(Ordering::SeqCst) {
                tokio::select! {
                    _ = gate.release.cancelled() => {},
                    _ = cancel.cancelled() => return Err(Error::Ingest(weft_ingest::Error::Cancelled)),
                    _ = shutdown.cancelled() => return Err(Error::Closed),
                }
            }
            let record = inner.ensure(request, cancel, shutdown).await?;
            if gate.fail.load(Ordering::SeqCst) {
                return Err(Error::Cleanup {
                    cause: Arc::new(Error::Plugin(weft_plugin_host::Error::Rpc(Arc::new(ConnectError::unauthenticated("synthetic private primary"))))),
                    cleanup: Arc::new(Error::Ingest(weft_ingest::Error::Cleanup {
                        cause: Arc::new(weft_ingest::Error::Provider(weft_plugin_host::Error::Timeout)),
                        cleanup: Arc::new(weft_ingest::Error::Closed),
                    })),
                });
            }
            Ok(record)
        }.boxed()
    }
    fn get(&self, key: RetentionKey) -> BoxFuture<'static, Result<RetentionRecord>> {
        self.inner.get(key)
    }
}

pub struct Server {
    pub client: Client,
    pub control: PlacementClient,
    pub scope: PlacementScope,
    pub gate: Arc<Gate>,
    pub allow: Arc<AtomicBool>,
    pub placement: Arc<ExecutionPlacement>,
    stop: weft_core::CancellationToken,
    task: tokio::task::JoinHandle<std::io::Result<()>>,
}
impl Server {
    pub async fn start(host: &Arc<TroveHost>, socket: &std::path::Path) -> Self {
        let gate = Arc::new(Gate::default());
        let allow = Arc::new(AtomicBool::new(true));
        let scope = PlacementScope {
            execution_node_id: host.files().owner().identity().into(),
            space: weft_storage::items::ItemSpaceKey {
                app_id: "trove".into(),
                workspace_id: "p25".into(),
            },
        };
        let target = RetentionReceiver::new(
            host.management(),
            host.files().owner(),
            RetentionAccess {
                execution_node_id: scope.execution_node_id.clone(),
                space: scope.space.clone(),
                reverse_pairing_id: None,
            },
        )
        .unwrap();
        let placement = Arc::new(
            host.execution_placement()
                .unwrap()
                .with_retention_targets(vec![Arc::new(GatedTarget {
                    inner: target,
                    gate: gate.clone(),
                })])
                .unwrap(),
        );
        let permission = allow.clone();
        let service = PlacementControl::new(
            placement.clone(),
            scope.clone(),
            Arc::new(move |_| {
                if permission.load(Ordering::SeqCst) {
                    Ok(())
                } else {
                    Err(ConnectError::permission_denied("explicit control denied"))
                }
            }),
        )
        .unwrap();
        let stop = weft_core::CancellationToken::new();
        let listener = tokio::net::UnixListener::bind(socket).unwrap();
        let task = tokio::spawn(weft_core::server::serve_unix_service(
            listener,
            weft_core::rpc::configured_service(service.register(connectrpc::Router::new())),
            stop.clone(),
        ));
        let client = Client::unix(socket.to_str().unwrap()).unwrap();
        let control = PlacementClient::new(client.clone(), scope.clone()).unwrap();
        Self {
            client,
            control,
            scope,
            gate,
            allow,
            placement,
            stop,
            task,
        }
    }
    pub fn raw(&self) -> api::PlacementControlClient<Transport> {
        raw(&self.client)
    }
    pub fn key(&self, key: &PlacementKey) -> api::KeyRequest {
        api::KeyRequest {
            expected: Some(self.scope.clone().try_into().unwrap()).into(),
            key: Some(key.clone().try_into().unwrap()).into(),
            ..Default::default()
        }
    }
    pub async fn close(self) {
        assert!(
            !self.client.close().await,
            "transport close is not remote business join"
        );
        self.stop.cancel();
        tokio::time::timeout(WAIT, self.task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
}
pub fn raw(client: &Client) -> api::PlacementControlClient<Transport> {
    let (transport, config) = client.connection().unwrap();
    api::PlacementControlClient::new(
        transport,
        config
            .with_default_max_message_size(control::MAX_CONTROL_BYTES)
            .with_default_element_memory_limit(control::MAX_CONTROL_BYTES * 4),
    )
}
pub fn run_options() -> control::RunOptions {
    control::RunOptions {
        identity: control::ExecutionIdentity::Anonymous,
        route: trove_management::api::RouteChoice {
            selection: Some(trove_management::api::route_choice::Selection::Direct(true)),
            ..Default::default()
        },
    }
}
pub fn call() -> connectrpc::client::CallOptions {
    connectrpc::client::CallOptions::default()
        .with_timeout(WAIT)
        .with_max_message_size(control::MAX_CONTROL_BYTES)
        .with_element_memory_limit(control::MAX_CONTROL_BYTES * 4)
}
pub async fn reopened(root: &std::path::Path) -> Arc<TroveHost> {
    TroveHost::open(config(&root.join("host"))).await.unwrap()
}

pub async fn cli(args: &[String]) -> Vec<u8> {
    use std::process::Stdio;
    use tokio::io::AsyncReadExt;
    let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_trove-placement"))
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let stdout = child.stdout.take().unwrap();
    let stderr = child.stderr.take().unwrap();
    // Both readers must reach EOF. Exhausting this bound is a contract failure,
    // never a reason to accept a partial typed response or leaked subprocess.
    const OUTPUT: u64 = 8 * 1024 * 1024;
    let out = tokio::spawn(async move {
        let mut bytes = Vec::new();
        stdout
            .take(OUTPUT + 1)
            .read_to_end(&mut bytes)
            .await
            .unwrap();
        bytes
    });
    let err = tokio::spawn(async move {
        let mut bytes = Vec::new();
        stderr
            .take(OUTPUT + 1)
            .read_to_end(&mut bytes)
            .await
            .unwrap();
        bytes
    });
    let (status, timed_out) = match tokio::time::timeout(WAIT, child.wait()).await {
        Ok(status) => (status.unwrap(), false),
        Err(_) => {
            child.start_kill().unwrap();
            (child.wait().await.unwrap(), true)
        }
    };
    let out = out.await.unwrap();
    let err = err.await.unwrap();
    assert!(
        !timed_out,
        "CLI deadline after actual process wait and both pipe readers"
    );
    assert!(out.len() as u64 <= OUTPUT && err.len() as u64 <= OUTPUT);
    assert!(status.success(), "placement CLI failed: {status}");
    out
}
