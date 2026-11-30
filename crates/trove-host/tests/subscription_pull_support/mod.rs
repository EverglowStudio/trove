use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::net::{TcpListener, UnixListener};
use trove_management::Management;
use weft_core::{
    client::Client,
    lan::LanConfig,
    peer::{PeerScope, PeerService},
    service::Owner,
};
use weft_plugin_host::{Endpoint, Registration};
use weft_plugin_sdk::*;
#[cfg(target_os = "macos")]
mod ack_proxy;
#[cfg(target_os = "macos")]
pub use ack_proxy::{AckProxy, Event};
mod lost_ack;
mod nodes;
pub use lost_ack::interrupt_delivery;
pub use nodes::Nodes;
#[cfg(target_os = "macos")]
mod daemon;
#[cfg(target_os = "macos")]
pub use daemon::{Daemon, run_provider};

pub const SCOPE: &str = "pull-fixture";
pub const PROVIDER: &str = "subscription-fixture";
pub const LIBRARY: &str = "test-library-0123456789abcdef0123456789abcdef";
pub const WORKER: &str = "test-worker-0123456789abcdef0123456789abcdef";
pub const MAC_FILES: &str = "test-mac-staging-0123456789abcdef0123456789abcdef";
pub const WAIT: Duration = Duration::from_secs(45);

pub struct Tls {
    cert: String,
    key: String,
    token: &'static str,
}
impl Tls {
    pub fn new(token: &'static str) -> Self {
        let rcgen::CertifiedKey { cert, signing_key } =
            rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        Self {
            cert: cert.pem(),
            key: signing_key.serialize_pem(),
            token,
        }
    }
    pub fn config(&self) -> LanConfig {
        LanConfig::from_pem(self.cert.as_bytes(), self.key.as_bytes(), self.token).unwrap()
    }
    pub async fn pair(&self, local: &Arc<Owner>, port: u16) {
        use weft_core::proto::weft::items::v1::{ItemSpaceKey, PairRequest};
        local
            .item_pair(PairRequest {
                scope: Some(ItemSpaceKey {
                    app_id: "trove".into(),
                    workspace_id: SCOPE.into(),
                    ..Default::default()
                })
                .into(),
                pairing_id: "nas".into(),
                base_url: format!("https://localhost:{port}"),
                trusted_cert_pem: self.cert.clone(),
                bearer_token: self.token.into(),
                enabled: true,
                ..Default::default()
            })
            .await
            .unwrap();
    }
    pub fn client(&self, port: u16) -> Client {
        Client::peer(&format!("https://localhost:{port}"), &self.cert, self.token).unwrap()
    }
}
pub async fn listen() -> TcpListener {
    TcpListener::bind("127.0.0.1:0").await.unwrap()
}
pub fn router(owner: &Arc<Owner>) -> connectrpc::Router {
    PeerService::new(
        owner.clone(),
        PeerScope {
            app_id: "trove".into(),
            workspace_id: SCOPE.into(),
        },
    )
    .unwrap()
    .register(weft_core::rpc::router(weft_core::rpc::Handler::Owner {
        owner: owner.clone(),
        allow_proxy: false,
    }))
}

pub fn entry(id: &str, bytes: u64) -> Target {
    let directory = !id.contains('/') || id.ends_with("/album");
    Target {
        id: id.into(),
        display_name: id.rsplit('/').next().unwrap().into(),
        version: "v1".into(),
        directory,
        size: (!directory).then_some(bytes),
        public_metadata: if directory || id.starts_with("root/") {
            Vec::new()
        } else if id.starts_with("malformed/") {
            b"{}".to_vec()
        } else {
            serde_json::to_vec(&serde_json::json!({
            "author":{"external_id":{"namespace":"author","value":"fixture"}},
            "work":{"external_id":{"namespace":"work","value":id},"title":id},
            "media":{"external_id":{"namespace":"file","value":id},"name":id.rsplit('/').next().unwrap(),"kind":"file"}
        })).unwrap()
        },
        ..Default::default()
    }
}
pub fn source(target: &Target) -> weft_ingest::jobs::SourceTarget {
    weft_ingest::jobs::SourceTarget {
        id: target.id.clone(),
        name: target.display_name.clone(),
        version: target.version.clone(),
        directory: target.directory,
        size: target.size,
        public_metadata: target.public_metadata.clone(),
    }
}

struct Provider {
    file: PathBuf,
    execute: bool,
    first_read: Option<(PathBuf, std::sync::OnceLock<()>)>,
}
impl Plugin for Provider {
    fn manifest(&self) -> Manifest {
        Manifest {
            protocol_version: PROTOCOL_VERSION,
            plugin_id: PROVIDER.into(),
            artifact: "fixture-v1".into(),
            incremental_discovery: true,
            capabilities: vec!["discover".into(), "read".into()],
            ..Default::default()
        }
    }
    async fn discover_stream(
        &self,
        call: Call,
        r: DiscoverRequest,
    ) -> Result<DiscoveryStream, ConnectError> {
        assert!(self.execute, "NAS ran a Mac-assigned subscription");
        let ctx: serde_json::Value = serde_json::from_slice(&r.context).unwrap();
        let route: weft_route::RouteLease = serde_json::from_value(ctx["route"].clone()).unwrap();
        assert_eq!(route.request_id, call.invocation.request_id);
        assert_eq!(route.attempt, call.invocation.attempt);
        let len = tokio::fs::metadata(&self.file).await.unwrap().len();
        let listing = !r.describe_only;
        if listing && !r.target.ends_with("/album") {
            assert!(r.incremental.is_set());
        }
        let children = match (listing, r.target.as_str()) {
            (true, "root") => ["root/one.bin", "root/two.bin"]
                .map(|id| entry(id, len))
                .to_vec(),
            (true, "malformed") => vec![entry("malformed/file.bin", len)],
            (true, root @ ("partial" | "revoked")) => ["a", "b", "c"]
                .map(|child| entry(&format!("{root}/{child}"), len))
                .to_vec(),
            (true, "automatic") => [
                "automatic/part.bin",
                "automatic/alternate.bin",
                "automatic/album",
            ]
            .map(|id| entry(id, len))
            .to_vec(),
            (true, "oversize" | "retry") => vec![entry(&format!("{}/part.bin", r.target), len)],
            (true, "automatic/album") => vec![entry("automatic/part.bin", len)],
            _ => vec![],
        };
        let checkpoints = if listing && matches!(r.target.as_str(), "partial" | "revoked") {
            children
                .iter()
                .enumerate()
                .map(|(i, child)| TargetCheckpoint {
                    target_id: child.id.clone(),
                    position: i as u64 + 1,
                    checkpoint: vec![0xff, i as u8],
                    ..Default::default()
                })
                .collect()
        } else {
            vec![]
        };
        Ok(Box::pin(futures::stream::iter([Ok(DiscoveryFrame {
            invocation: Some(call.invocation).into(),
            sequence: 1,
            entry: Some(entry(&r.target, len)).into(),
            targets: children,
            checkpoints,
            r#final: true,
            candidate_checkpoint: if listing && r.incremental.is_set() {
                b"finished".to_vec()
            } else {
                vec![]
            },
            ..Default::default()
        })])))
    }
    async fn read(&self, call: Call, r: ReadRequest) -> Result<PluginStream, ConnectError> {
        assert!(self.execute);
        if r.target.id == "partial/b" {
            return Err(ConnectError::data_loss("corrupt source body"));
        }
        if r.target.id == "revoked/b" {
            assert!(call.account_ref().is_some());
            let context: serde_json::Value = serde_json::from_slice(&r.context).unwrap();
            assert_eq!(context["credentials"]["status"], "valid");
            return Err(target_permission_denied("post access revoked"));
        }
        if let Some((socket, first)) = &self.first_read
            && first.set(()).is_ok()
        {
            use tokio::io::AsyncReadExt;
            let mut gate = tokio::net::UnixStream::connect(socket).await.unwrap();
            assert_eq!(gate.read_u8().await.unwrap(), 1);
        }
        let context: serde_json::Value = serde_json::from_slice(&r.context).unwrap();
        if context["credentials"]["status"]
            .as_str()
            .is_some_and(|s| s.starts_with("expired"))
        {
            return Err(ConnectError::unauthenticated("fixture credential expired"));
        }
        let bytes = tokio::fs::read(&self.file).await.unwrap();
        assert_eq!(r.offset, 0);
        assert_eq!(r.length, Some(bytes.len() as u64));
        let mut frames = vec![];
        for (i, chunk) in bytes.chunks(16384).enumerate() {
            let offset = i * 16384;
            frames.push(Ok(ReadFrame {
                invocation: Some(call.invocation.clone()).into(),
                sequence: (i + 1) as u64,
                offset: offset as u64,
                data: chunk.to_vec(),
                ..Default::default()
            }));
        }
        frames.push(Ok(ReadFrame {
            invocation: Some(call.invocation).into(),
            sequence: (frames.len() + 1) as u64,
            offset: bytes.len() as u64,
            complete: true,
            ..Default::default()
        }));
        Ok(Box::pin(futures::stream::iter(frames)))
    }
}
pub async fn register(
    manager: &Management,
    socket: PathBuf,
    file: &Path,
    execute: bool,
    first_read: Option<PathBuf>,
) -> (
    CancellationToken,
    tokio::task::JoinHandle<std::io::Result<()>>,
) {
    let endpoint = UnixListener::bind(&socket).unwrap();
    let stop = CancellationToken::new();
    let server = Server::new(Provider {
        file: file.to_owned(),
        execute,
        first_read: first_read.map(|socket| (socket, Default::default())),
    })
    .unwrap();
    let task = tokio::spawn(server.serve(endpoint, stop.clone()));
    manager
        .register(
            Registration {
                plugin_id: PROVIDER.into(),
                artifact: "fixture-v1".into(),
                endpoint: Endpoint::DevelopmentSocket(socket),
                startup_timeout: WAIT,
                shutdown_timeout: WAIT,
            },
            None,
        )
        .await
        .unwrap();
    (stop, task)
}
