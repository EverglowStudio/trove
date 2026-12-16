//! Synthetic providers; Management, Host/SDK, claims, routes, CAS and joins are real.
use super::support::{self, Harness};
use std::{
    collections::BTreeMap,
    future::Future,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixStream,
    sync::Semaphore,
};
use trove_management::{Execution, api};
use weft_plugin_host::{Endpoint, Executable, Registration};
use weft_plugin_sdk::*;
use weft_route::{RouteEndpoint, RouteLease};

pub const PROVIDER: &str = "trove.session";
pub const TARGET: &str = "file:8827891";
pub const SECRET: &str = "0123456789abcdef";
pub const CONTENT: &[u8] = b"ordinary Account Job with an invocation-bound RouteLease";

pub async fn bounded<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(10), future)
        .await
        .expect("account Job contract deadline")
}

pub fn credentials() -> serde_json::Value {
    serde_json::json!({
        "browser": {"version":1,"capture": {
            "version":1,"capture_id":"52b3f29e-a4e5-4c8d-853a-c08d9a95260d",
            "provider":"session","captured_at_ms":1,"expires_at_ms":2,
            "page":{"url":"https://www.session.example/","title":"Synthetic account",
                "headers":{"origin":"https://www.session.example","values":[
                    {"name":"authorization","value":"Bearer synthetic-account-job-token"}
                ]}},
            "media":[]
        }},
        "secret":SECRET
    })
}

pub async fn account(h: &Harness, payload: serde_json::Value) -> String {
    let account_id = support::id();
    h.management
        .store
        .mutate(api::Mutation {
            command_id: support::id(),
            record: Some(api::Record {
                value: Some(api::record::Value::Account(
                    api::Account {
                        id: account_id.clone(),
                        provider: PROVIDER.into(),
                        remote_id: "synthetic-account".into(),
                        label: "Account Job contract".into(),
                        enabled: true,
                        ..Default::default()
                    }
                    .into(),
                )),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .await
        .unwrap();
    h.management
        .store
        .put_credential(
            &account_id,
            0,
            serde_json::to_vec(&payload).unwrap(),
            &support::id(),
        )
        .await
        .unwrap();
    account_id
}

pub async fn submit(h: &Harness, provider: &str, target: &str) -> String {
    let source = api::Source {
        id: support::id(),
        workspace_id: "account-job-contract".into(),
        provider: provider.into(),
        remote_id: target.into(),
        label: "Ordinary file".into(),
        entry_name: "ordinary.bin".into(),
        enabled: true,
        execution_node_id: h.platform.identity().await.unwrap(),
        ..Default::default()
    };
    h.management
        .store
        .mutate(support::mutation(source.clone()))
        .await
        .unwrap();
    let command = support::id();
    h.management
        .submit(api::Submit {
            start: Some(false),
            command_id: command.clone(),
            source_id: source.id,
            artifact: "v1".into(),
            max_file_bytes: 1024,
            ..Default::default()
        })
        .await
        .unwrap();
    command
}

pub fn start(command: &str, account: &str) -> api::Start {
    api::Start {
        account_id: Some(account.into()),
        anonymous: false,
        ..support::start(command)
    }
}

pub fn key(command: &str) -> weft_ingest::JobKey {
    weft_ingest::JobKey {
        namespace: "trove".into(),
        command_id: command.into(),
    }
}

pub async fn register(h: &Harness, plugin: &str, entrypoint: &str, mode: &str) {
    let mut executable = Executable::new(std::env::current_exe().unwrap());
    executable.args = vec![
        "--exact".into(),
        entrypoint.into(),
        "--ignored".into(),
        "--nocapture".into(),
    ];
    executable.env.insert(
        "TROVE_FIXTURE_EVENTS".into(),
        h.root.path().join("events.sock").into_os_string(),
    );
    executable
        .env
        .insert("TROVE_ACCOUNT_JOB_MODE".into(), mode.into());
    let handle = h
        .host
        .register(Registration {
            plugin_id: plugin.into(),
            artifact: "v1".into(),
            endpoint: Endpoint::Executable(executable),
            startup_timeout: Duration::from_secs(10),
            shutdown_timeout: Duration::from_secs(3),
        })
        .await
        .unwrap();
    h.management.attach_plugin(handle, None).await.unwrap();
}

#[derive(serde::Serialize, serde::Deserialize)]
pub struct Observation {
    pub method: String,
    pub invocation: Invocation,
    pub route: RouteLease,
    pub target: String,
}

pub async fn observe(
    h: &Harness,
    command: &str,
    method: &str,
    attempt: u64,
) -> (Observation, UnixStream) {
    bounded(async {
        let (mut stream, _) = h.events.accept().await.unwrap();
        let length = stream.read_u32().await.unwrap() as usize;
        assert!((1..=4096).contains(&length));
        let mut bytes = vec![0; length];
        stream.read_exact(&mut bytes).await.unwrap();
        assert!(
            !bytes
                .windows(SECRET.len())
                .any(|window| window == SECRET.as_bytes())
        );
        let observed: Observation = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(observed.method, method);
        assert_eq!(observed.target, TARGET);
        assert_eq!(
            observed.invocation.request_id,
            key(command).request_id().unwrap()
        );
        assert_eq!(observed.invocation.attempt, attempt);
        assert_ne!(observed.invocation.lease_id, 0);
        assert_eq!(
            observed.invocation.instance_id,
            h.management
                .plugins()
                .await
                .plugins
                .iter()
                .find(|p| p.plugin_id == PROVIDER)
                .unwrap()
                .instance_id
        );
        observed.route.validate().unwrap();
        assert_eq!(observed.route.plugin_id, PROVIDER);
        assert_eq!(observed.route.request_id, observed.invocation.request_id);
        assert_eq!(observed.route.attempt, observed.invocation.attempt);
        assert_eq!(observed.route.endpoint, RouteEndpoint::Direct);
        assert_eq!(
            observed.route.engine_generation,
            h.routes.status().borrow().generation
        );
        (observed, stream)
    })
    .await
}

pub async fn retained_after_actor_sweep(h: &Harness, lease_id: &str) {
    // Watch replies precede the actor's cancellation sweep. The next Watch
    // cannot run until that sweep finishes, so a stale status cannot pass.
    for _ in 0..2 {
        let token = bounded(h.routes.watch_lease(lease_id.into()))
            .await
            .unwrap();
        assert!(!token.is_cancelled(), "route revoked before original join");
    }
    support::route_counts(h, 1, 0).await;
}

pub struct CompletionGate {
    reached: Arc<Semaphore>,
    released: CancellationToken,
    fail: bool,
}
impl CompletionGate {
    pub fn new(fail: bool) -> Self {
        Self {
            reached: Arc::new(Semaphore::new(0)),
            released: CancellationToken::new(),
            fail,
        }
    }
    pub fn observer(&self) -> weft_ingest::CompletionObserver {
        let (reached, released, fail) = (self.reached.clone(), self.released.clone(), self.fail);
        Arc::new(move || {
            let (reached, released) = (reached.clone(), released.clone());
            Box::pin(async move {
                reached.add_permits(1);
                released.cancelled().await;
                if fail {
                    Err(ConnectError::internal(
                        "synthetic ingest completion failure",
                    ))
                } else {
                    Ok(())
                }
            })
        })
    }
    pub async fn wait(&self, execution: &Execution) {
        bounded(async {
            tokio::select! {
                permit = self.reached.acquire() => permit.unwrap().forget(),
                result = execution.wait() => panic!("Job ended before completion drain: {result:?}"),
            }
        }).await
    }
    pub async fn without_observer(&self) {
        bounded(self.reached.acquire()).await.unwrap().forget();
    }
    pub fn release(&self) {
        self.released.cancel();
    }
}

struct HeldCall {
    invocation: Invocation,
    socket: UnixStream,
}

pub struct AccountProvider {
    calls: Mutex<BTreeMap<u64, HeldCall>>,
}
impl AccountProvider {
    pub fn new() -> Self {
        Self {
            calls: Mutex::default(),
        }
    }

    async fn context(&self, call: &Call, bytes: &[u8], target: &str, method: &str) -> UnixStream {
        let mut context: serde_json::Value = serde_json::from_slice(bytes).unwrap();
        let route: RouteLease =
            serde_json::from_value(context.as_object_mut().unwrap().remove("route").unwrap())
                .unwrap();
        route.validate().unwrap();
        assert_eq!(route.plugin_id, PROVIDER);
        assert_eq!(route.request_id, call.invocation.request_id);
        assert_eq!(route.attempt, call.invocation.attempt);
        assert_eq!(
            context,
            credentials(),
            "the ordinary stored Account material must reach the provider intact"
        );
        assert_eq!(target, TARGET);
        let observation = serde_json::to_vec(&Observation {
            method: method.into(),
            invocation: call.invocation.clone(),
            route,
            target: target.into(),
        })
        .unwrap();
        let mut stream = UnixStream::connect(std::env::var_os("TROVE_FIXTURE_EVENTS").unwrap())
            .await
            .unwrap();
        stream.write_u32(observation.len() as u32).await.unwrap();
        stream.write_all(&observation).await.unwrap();
        stream
    }
}
impl Plugin for AccountProvider {
    fn manifest(&self) -> Manifest {
        Manifest {
            protocol_version: PROTOCOL_VERSION,
            plugin_id: PROVIDER.into(),
            artifact: "v1".into(),
            capabilities: vec!["discover".into(), "read".into()],
            ..Default::default()
        }
    }
    async fn discover_stream(
        &self,
        call: Call,
        request: DiscoverRequest,
    ) -> Result<DiscoveryStream, ConnectError> {
        assert_eq!(request.invocation.as_option(), Some(&call.invocation));
        assert!(request.describe_only);
        let _socket = self
            .context(&call, &request.context, &request.target, "resolve")
            .await;
        Ok(Box::pin(futures::stream::iter([Ok(DiscoveryFrame {
            invocation: Some(call.invocation).into(),
            sequence: 1,
            r#final: true,
            entry: Some(target(&request.target, CONTENT.len())).into(),
            ..Default::default()
        })])))
    }
    async fn read(&self, call: Call, request: ReadRequest) -> Result<PluginStream, ConnectError> {
        assert_eq!(request.invocation.as_option(), Some(&call.invocation));
        let mut socket = self
            .context(&call, &request.context, &request.target.id, "read")
            .await;
        let mode = std::env::var("TROVE_ACCOUNT_JOB_MODE").unwrap();
        if mode == "probe" {
            // The parent holds the SQLite writer while it probes this live SDK call.
            assert_eq!(socket.read_u8().await.unwrap(), b'?');
            assert!(!call.cancelled.is_cancelled());
            socket.write_u8(b'r').await.unwrap();
        }
        if matches!(mode.as_str(), "blocked" | "probe") {
            assert!(
                self.calls
                    .lock()
                    .unwrap()
                    .insert(
                        call.invocation.lease_id,
                        HeldCall {
                            invocation: call.invocation.clone(),
                            socket
                        }
                    )
                    .is_none()
            );
            call.cancelled.cancelled().await;
            return Err(ConnectError::canceled("synthetic read cancelled"));
        }
        Ok(frames(call, CONTENT.to_vec()))
    }
    async fn finish_call(&self, call: Call) -> Result<(), ConnectError> {
        let held = self.calls.lock().unwrap().remove(&call.invocation.lease_id);
        if let Some(mut held) = held {
            assert_eq!(held.invocation, call.invocation);
            assert!(call.cancelled.is_cancelled());
            held.socket.write_all(b"c").await.unwrap();
            assert_eq!(held.socket.read_u8().await.unwrap(), b'd');
            held.socket.shutdown().await.unwrap();
        }
        Ok(())
    }
}

fn target(id: &str, length: usize) -> Target {
    Target {
        id: id.into(),
        display_name: "ordinary.bin".into(),
        version: "v1".into(),
        size: Some(length as u64),
        ..Default::default()
    }
}
fn frames(call: Call, bytes: Vec<u8>) -> PluginStream {
    Box::pin(async_stream::try_stream! {
        let length = bytes.len() as u64;
        yield ReadFrame { invocation: Some(call.invocation.clone()).into(), sequence: 1, offset: 0, data: bytes, ..Default::default() };
        yield ReadFrame { invocation: Some(call.invocation).into(), sequence: 2, offset: length, complete: true, ..Default::default() };
    })
}

/// Checks the Local product dispatch with a real file and the exact root-only
/// context. The production local-import binary is not part of this fixture.
pub struct LocalProvider;
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct LocalContext {
    root: std::path::PathBuf,
}
async fn local_file(context: &[u8], target: &str) -> Vec<u8> {
    let context: LocalContext = serde_json::from_slice(context).unwrap();
    assert!(context.root.is_absolute());
    assert_eq!(target, "fixture.bin");
    tokio::fs::read(context.root.join(target)).await.unwrap()
}
impl Plugin for LocalProvider {
    fn manifest(&self) -> Manifest {
        Manifest {
            protocol_version: PROTOCOL_VERSION,
            plugin_id: "weft.local-import".into(),
            artifact: "v1".into(),
            capabilities: vec!["discover".into(), "read".into()],
            ..Default::default()
        }
    }
    async fn discover_stream(
        &self,
        call: Call,
        request: DiscoverRequest,
    ) -> Result<DiscoveryStream, ConnectError> {
        let bytes = local_file(&request.context, &request.target).await;
        let local_meta = trove_core::library::catalog::projection::LocalTargetMetadata::new(
            trove_core::library::catalog::identity::LocalMemberIdentity::new_v7(
                trove_core::library::catalog::identity::LocalPromotionEvidence::default(),
            )
            .unwrap(),
        )
        .unwrap()
        .to_bytes()
        .unwrap();
        let mut entry = target(&request.target, bytes.len());
        entry.public_metadata = local_meta;
        Ok(Box::pin(futures::stream::iter([Ok(DiscoveryFrame {
            invocation: Some(call.invocation).into(),
            sequence: 1,
            r#final: true,
            entry: Some(entry).into(),
            ..Default::default()
        })])))
    }
    async fn read(&self, call: Call, request: ReadRequest) -> Result<PluginStream, ConnectError> {
        Ok(frames(
            call,
            local_file(&request.context, &request.target.id).await,
        ))
    }
}

pub fn serve(plugin: impl Plugin) {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let listener =
                tokio::net::UnixListener::bind(std::env::var_os("WEFT_PLUGIN_SOCKET").unwrap())
                    .unwrap();
            Server::new(plugin)
                .unwrap()
                .serve(listener, CancellationToken::new())
                .await
                .unwrap();
        });
}

pub struct TypedProvider;
fn current_route(bytes: &[u8], call: &Call) {
    let context: serde_json::Value = serde_json::from_slice(bytes).unwrap();
    let route: weft_route::RouteLease = serde_json::from_value(context["route"].clone()).unwrap();
    route.validate().unwrap();
    assert_eq!(route.plugin_id, "management-fixture");
    assert_eq!(route.request_id, call.invocation.request_id);
    assert_eq!(route.attempt, call.invocation.attempt);
    assert_eq!(route.endpoint, weft_route::RouteEndpoint::Direct);
}
impl Plugin for TypedProvider {
    fn manifest(&self) -> Manifest {
        support::Fixture.manifest()
    }
    async fn discover_stream(
        &self,
        call: Call,
        request: DiscoverRequest,
    ) -> Result<DiscoveryStream, ConnectError> {
        current_route(&request.context, &call);
        support::Fixture.discover_stream(call, request).await
    }
    async fn read(&self, call: Call, request: ReadRequest) -> Result<PluginStream, ConnectError> {
        current_route(&request.context, &call);
        support::Fixture.read(call, request).await
    }
}
