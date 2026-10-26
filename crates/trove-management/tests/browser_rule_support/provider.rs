//! Real SDK/UDS registration for browser rules; no provider-specific fixture enum.
#![allow(dead_code)]
use serde_json::Value;
use std::{
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{net::UnixListener, task::JoinHandle};
use tokio_util::sync::CancellationToken;
use trove_browser_contract::rules::Declaration;
use trove_management::Management;
use weft_plugin_host::{Endpoint, Host, Registration};
use weft_plugin_sdk::{
    Call, ConnectError, DiscoverRequest, DiscoverResponse, Manifest, PROTOCOL_VERSION, Plugin,
    PluginStream, ReadFrame, ReadRequest, ResolveRequest, ResolveResponse, Server, Target,
};

pub const CONTENT: &[u8] = b"declarative Account credential consumed by original P12";

struct Provider {
    id: String,
    artifact: String,
    contexts: Arc<Mutex<Vec<Value>>>,
}
impl Provider {
    fn context(&self, bytes: &[u8], call: &Call) -> Value {
        let context: Value = serde_json::from_slice(bytes).unwrap();
        let route: weft_core::routes::RouteLease =
            serde_json::from_value(context["route"].clone()).unwrap();
        route.validate().unwrap();
        assert_eq!(route.plugin_id, self.id);
        assert_eq!(route.request_id, call.invocation.request_id);
        assert_eq!(route.attempt, call.invocation.attempt);
        context
    }
}
impl Plugin for Provider {
    fn manifest(&self) -> Manifest {
        Manifest {
            plugin_id: self.id.clone(),
            artifact: self.artifact.clone(),
            protocol_version: PROTOCOL_VERSION,
            capabilities: vec!["resolve".into(), "discover".into(), "read".into()],
            ..Default::default()
        }
    }
    async fn resolve(
        &self,
        call: Call,
        request: ResolveRequest,
    ) -> Result<ResolveResponse, ConnectError> {
        self.contexts
            .lock()
            .unwrap()
            .push(self.context(&request.context, &call));
        Ok(ResolveResponse {
            invocation: Some(call.invocation).into(),
            target: Some(Target {
                id: request.target,
                display_name: "Account context fixture".into(),
                version: "v1".into(),
                size: Some(CONTENT.len() as u64),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
    }
    async fn discover(
        &self,
        call: Call,
        _: DiscoverRequest,
    ) -> Result<DiscoverResponse, ConnectError> {
        Ok(DiscoverResponse {
            invocation: Some(call.invocation).into(),
            ..Default::default()
        })
    }
    async fn read(&self, call: Call, request: ReadRequest) -> Result<PluginStream, ConnectError> {
        self.context(&request.context, &call);
        assert_eq!(request.target.version, "v1");
        Ok(Box::pin(async_stream::try_stream! {
            yield ReadFrame {
                invocation: Some(call.invocation.clone()).into(), sequence: 1,
                offset: 0, data: CONTENT.to_vec(), ..Default::default()
            };
            yield ReadFrame {
                invocation: Some(call.invocation).into(), sequence: 2,
                offset: CONTENT.len() as u64, complete: true, ..Default::default()
            };
        }))
    }
}

pub struct Registered {
    stop: CancellationToken,
    join: JoinHandle<std::io::Result<()>>,
    path: PathBuf,
    pub contexts: Arc<Mutex<Vec<Value>>>,
}
impl Registered {
    pub async fn start(
        management: &Management,
        root: &Path,
        provider: &str,
        artifact: &str,
        declaration: Option<Declaration>,
    ) -> Self {
        Self::start_inner(management, None, root, provider, artifact, declaration).await
    }

    pub async fn attach(
        management: &Management,
        host: &Host,
        root: &Path,
        provider: &str,
        artifact: &str,
        declaration: Option<Declaration>,
    ) -> Self {
        Self::start_inner(
            management,
            Some(host),
            root,
            provider,
            artifact,
            declaration,
        )
        .await
    }

    async fn start_inner(
        management: &Management,
        host: Option<&Host>,
        root: &Path,
        provider: &str,
        artifact: &str,
        declaration: Option<Declaration>,
    ) -> Self {
        let path = root.join(format!("{}.sock", uuid::Uuid::new_v4().simple()));
        let listener = UnixListener::bind(&path).unwrap();
        let contexts = Arc::new(Mutex::new(Vec::new()));
        let server = Server::new(Provider {
            id: provider.into(),
            artifact: artifact.into(),
            contexts: contexts.clone(),
        })
        .unwrap();
        let stop = CancellationToken::new();
        let join = tokio::spawn(server.serve(listener, stop.clone()));
        let registration = Registration {
            plugin_id: provider.into(),
            artifact: artifact.into(),
            endpoint: Endpoint::DevelopmentSocket(path.clone()),
            startup_timeout: Duration::from_secs(5),
            shutdown_timeout: Duration::from_secs(2),
        };
        if let Some(host) = host {
            let plugin = host.register(registration).await.unwrap();
            management.attach_plugin(plugin, declaration).await.unwrap();
        } else {
            management
                .register(registration, declaration)
                .await
                .unwrap();
        }
        Self {
            stop,
            join,
            path,
            contexts,
        }
    }
    pub async fn close(self) {
        self.stop.cancel();
        tokio::time::timeout(Duration::from_secs(5), self.join)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        std::fs::remove_file(self.path).unwrap();
    }
}
