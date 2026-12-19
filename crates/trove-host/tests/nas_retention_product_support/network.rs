use super::*;
use futures::{FutureExt, StreamExt, future::BoxFuture};
use inputs::{Bootstrap, TargetInput, require};
use serde::Serialize;
use std::{
    net::{IpAddr, SocketAddr},
    sync::atomic::{AtomicUsize, Ordering},
    time::Instant,
};
use tokio_util::sync::CancellationToken;
use trove_host::execution_placement::replication::control::{
    RemoteRetentionTarget, RetentionScope,
};
use weft_core::{
    items::{GetItem, LocalFileStatus},
    peer::PeerScope,
    proto::weft::items::v1 as wire,
};

pub(super) const PAIR: &str = "p25-product-nas";
pub(super) const REVERSE: &str = "p25-product-execution";

fn scope() -> PeerScope {
    PeerScope {
        app_id: "trove".into(),
        workspace_id: "p25".into(),
    }
}

#[derive(Clone, PartialEq, Eq, Serialize)]
pub(super) struct PeerFact {
    pub app_id: String,
    pub workspace_id: String,
    pub node_id: String,
    pub service_generation: String,
}
impl From<weft_core::proto::weft::peers::v1::PeerIdentity> for PeerFact {
    fn from(value: weft_core::proto::weft::peers::v1::PeerIdentity) -> Self {
        Self {
            app_id: value.app_id,
            workspace_id: value.workspace_id,
            node_id: value.node_id,
            service_generation: value.service_generation,
        }
    }
}

fn routed(ip: IpAddr) -> bool {
    let ip = match ip {
        IpAddr::V6(v) => v.to_ipv4_mapped().map(IpAddr::V4).unwrap_or(ip),
        _ => ip,
    };
    !ip.is_loopback() && !ip.is_unspecified() && !ip.is_multicast()
}
fn origin(text: &str) -> TestResult<()> {
    let url = url::Url::parse(text).map_err(|_| Check("invalid explicit HTTPS origin"))?;
    let ip = match url.host() {
        Some(url::Host::Ipv4(ip)) => IpAddr::V4(ip),
        Some(url::Host::Ipv6(ip)) => IpAddr::V6(ip),
        _ => return Err(Box::new(Check("literal routed IP endpoint required"))),
    };
    require(
        url.scheme() == "https"
            && routed(ip)
            && url.username().is_empty()
            && url.password().is_none()
            && url.query().is_none()
            && url.fragment().is_none()
            && url.path() == "/"
            && url.port_or_known_default().is_some_and(|p| p != 0),
        "explicit non-loopback HTTPS origin required",
    )
}
fn token(reference: &inputs::FileRef) -> TestResult<String> {
    let text = reference.text(514)?;
    // Exactly the original Pair reader's single optional line ending.
    Ok(text
        .strip_suffix("\r\n")
        .or_else(|| text.strip_suffix('\n'))
        .unwrap_or(&text)
        .to_owned())
}

pub(super) struct Server {
    pub url: String,
    pub listen: SocketAddr,
    pub peer: PeerFact,
    pub stop: weft_core::CancellationToken,
    pub task: tokio::task::JoinHandle<std::io::Result<()>>,
}
impl Server {
    pub async fn start(host: &Arc<TroveHost>, input: &Bootstrap) -> TestResult<Self> {
        require(
            routed(input.e_advertise_ip),
            "explicit routable E address required",
        )?;
        require(
            input.e_bind_ip.is_unspecified() || routed(input.e_bind_ip),
            "loopback E listener refused",
        )?;
        let certificate = input.e_certificate_ref.text(64 * 1024)?;
        let key = input.e_private_key_ref.text(64 * 1024)?;
        let bearer = token(&input.e_token_ref)?;
        let config =
            weft_core::lan::LanConfig::from_pem(certificate.as_bytes(), key.as_bytes(), &bearer)?;
        let peer_scope = scope();
        let config = host.files().with_lan_files(
            config,
            peer_scope.app_id.clone(),
            peer_scope.workspace_id.clone(),
        )?;
        let owner = host.files().owner();
        let router = weft_core::rpc::router(weft_core::rpc::Handler::for_workspace(
            owner.clone(),
            false,
            peer_scope.app_id.clone(),
            peer_scope.workspace_id.clone(),
        ));
        let peer = weft_core::peer::PeerService::new(owner, peer_scope)?;
        let identity = PeerFact::from(peer.identity());
        let router = peer.register(router);
        let listener = tokio::net::TcpListener::bind(SocketAddr::new(input.e_bind_ip, 0)).await?;
        let listen = listener.local_addr()?;
        let url = format!(
            "https://{}",
            SocketAddr::new(input.e_advertise_ip, listen.port())
        );
        origin(&url)?;
        let stop = weft_core::CancellationToken::new();
        let task = tokio::spawn(weft_core::lan::serve_lan_service(
            listener,
            weft_core::rpc::configured_service(router),
            stop.clone(),
            config,
        ));
        // No fallible step/await between spawn and returning the owned handle.
        Ok(Self {
            url,
            listen,
            peer: identity,
            stop,
            task,
        })
    }
}

pub(super) struct Connected {
    pub input: TargetInput,
    pub peer: PeerFact,
    pub client: Client,
    pub target: Arc<RemoteRetentionTarget>,
}

impl Fixture {
    pub(super) async fn connect_target(&mut self, input: TargetInput) -> TestResult<Connected> {
        let init: inputs::NasInit = input.nas_init_ref.json()?;
        let run: inputs::NasRun = input.nas_run_ref.json()?;
        require(
            init.initialized && !init.node_id.is_empty(),
            "actual initialized NAS identity required",
        )?;
        require(
            run.listen.port() != 0
                && run.management_socket.is_absolute()
                && run.platform_socket.is_absolute()
                && !run.writeback_enabled
                && !run.image_preview_enabled
                && !run.remote_remux_enabled,
            "target-only NAS Run receipt required",
        )?;
        origin(&input.endpoint.base_url)?;
        let certificate = input.endpoint.trusted_cert_ref.text(64 * 1024)?;
        let bearer = token(&input.endpoint.token_ref)?;
        let probe = Client::peer(&input.endpoint.base_url, &certificate, &bearer)?;
        // Own every partially established client before the first fallible await.
        self.clients.push(probe.clone());
        let peer = PeerFact::from(bounded("nas_peer", probe.peer_identity(scope())).await?);
        let owner = self.nodes[0].host.files().owner();
        require(
            peer.app_id == "trove"
                && peer.workspace_id == "p25"
                && peer.node_id == init.node_id
                && peer.node_id != owner.identity()
                && !peer.service_generation.is_empty(),
            "Init and actual NAS Peer identity/scope must agree",
        )?;
        let retention_scope = RetentionScope {
            execution_node_id: owner.identity().into(),
            target_node_id: peer.node_id.clone(),
            space: weft_core::items::ItemSpaceKey {
                app_id: "trove".into(),
                workspace_id: "p25".into(),
            },
        };
        retention_scope.validate()?;
        bounded(
            "e_pair",
            owner.item_pair(wire::PairRequest {
                scope: Some(wire::ItemSpaceKey {
                    app_id: "trove".into(),
                    workspace_id: "p25".into(),
                    ..Default::default()
                })
                .into(),
                pairing_id: PAIR.into(),
                base_url: input.endpoint.base_url.clone(),
                trusted_cert_pem: certificate,
                bearer_token: bearer,
                enabled: true,
                ssh_loopback: false,
                ..Default::default()
            }),
        )
        .await?;
        let client = bounded(
            "e_pair_client",
            Client::direct(owner).via_pair("trove", "p25", PAIR),
        )
        .await?;
        self.clients.push(client.clone());
        let paired =
            PeerFact::from(bounded("paired_nas_peer", client.peer_identity(scope())).await?);
        require(peer == paired, "Pair reached a different NAS incarnation")?;
        let target = Arc::new(RemoteRetentionTarget::new(client.clone(), retention_scope)?);
        self.routes
            .push(Arc::new(Meter::new(target.clone(), "NAS")));
        Ok(Connected {
            input,
            peer,
            client,
            target,
        })
    }
}

impl Connected {
    pub async fn wait_metadata(&self, artifact: &FixedArtifact) -> TestResult<()> {
        let mut changes = self.client.item_watch(artifact.output.space().clone());
        // An observer stream, not an admitted operation. No Ensure retry/polling.
        tokio::time::timeout(b::WAIT, async {
            while let Some(state) = changes.next().await {
                let state = state?;
                if covers(&state.applied_version, &artifact.output.required_applied) {
                    return Ok::<_, BoxError>(());
                }
            }
            Err(Box::new(Check(
                "NAS metadata watch ended before the publication fence",
            )) as BoxError)
        })
        .await??;
        Ok(())
    }
    pub async fn retention(
        &self,
        snapshot: &PlacementSnapshot,
        epoch: &str,
    ) -> TestResult<RetentionRecord> {
        assert_eq!(snapshot.saves.len(), 1);
        let save = &snapshot.saves[0];
        assert_eq!(save.node_id, self.peer.node_id);
        assert_eq!(save.state, SaveState::Retained);
        assert!(save.first_error.is_none());
        let record = bounded(
            "nas_get",
            self.target.get(RetentionKey {
                placement: snapshot.intent.key.clone(),
                target_node_id: self.peer.node_id.clone(),
            }),
        )
        .await?;
        assert_eq!(record.phase, RetentionPhase::Retained);
        assert!(record.first_error.is_none());
        assert_eq!(record.request.artifact, *snapshot.artifact().unwrap());
        assert_eq!(record.request.save_node_ids, snapshot.intent.save_node_ids);
        assert_eq!(record.request.target_node_id, self.peer.node_id);
        assert_eq!(record.request.space_epoch, epoch);
        let receipt = record.current_receipt()?;
        receipt.validate(&record.request)?;
        assert_eq!(save.receipt.as_ref(), Some(receipt));
        assert_eq!(
            save.request_digest.as_deref(),
            Some(record.request_digest.as_str())
        );
        // Observe the original remote Item API, never a local surrogate Owner.
        for file in [
            &record.request.artifact.original,
            &record.request.artifact.output,
        ] {
            let item = bounded(
                "nas_item",
                self.client.item_get(GetItem {
                    space: file.space().clone(),
                    item_id: file.item_id.clone(),
                }),
            )
            .await?;
            assert!(item.summary.alive);
            assert_eq!(item.summary.file.as_ref(), Some(&file.file));
        }
        let output = &record.request.artifact.output;
        let local = bounded(
            "nas_file_state",
            self.client.item_file_state(GetItem {
                space: output.space().clone(),
                item_id: output.item_id.clone(),
            }),
        )
        .await?;
        assert_eq!(local.status, LocalFileStatus::Ready);
        assert!(!local.selected);
        Ok(record)
    }
    pub async fn full_read(&self, file: &PublishedFile) -> TestResult<()> {
        let expected = weft_core::files::Manifest {
            hash: file.file.hash.clone(),
            size: file.file.size,
        };
        let remote = weft_core::files::fixed_file_remote(self.client.clone(), expected.clone())?;
        let (result, late) =
            lifecycle::drain("pair_read", checks::full_remote(remote, &expected)).await;
        if late {
            return Err(Box::new(lifecycle::Deadline {
                stage: "pair_read",
                outcome: result.err(),
            }));
        }
        result
    }
}

// This is only an observation adapter around the real Receiver/Connect target.
// Both cancellation tokens and all results pass through unchanged.
pub(super) struct Meter {
    inner: Arc<dyn RetentionTarget>,
    role: &'static str,
    ensures: Arc<AtomicUsize>,
    gets: AtomicUsize,
}
impl Meter {
    pub fn new(inner: Arc<dyn RetentionTarget>, role: &'static str) -> Self {
        Self {
            inner,
            role,
            ensures: Arc::new(AtomicUsize::new(0)),
            gets: AtomicUsize::new(0),
        }
    }
    pub fn counts(&self) -> (usize, usize) {
        (
            self.ensures.load(Ordering::SeqCst),
            self.gets.load(Ordering::SeqCst),
        )
    }
}
impl RetentionTarget for Meter {
    fn node_id(&self) -> &str {
        self.inner.node_id()
    }
    fn ensure(
        &self,
        request: RetentionRequest,
        cancel: CancellationToken,
        shutdown: CancellationToken,
    ) -> BoxFuture<'static, trove_management::Result<RetentionRecord>> {
        let inner = self.inner.clone();
        let count = self.ensures.clone();
        let role = self.role;
        async move {
            let attempt = count.fetch_add(1, Ordering::SeqCst) + 1;
            let began = Instant::now();
            let result = inner.ensure(request, cancel, shutdown).await;
            eprintln!(
                "composed phase=ensure role={role} attempt={attempt} elapsed_ms={} ok={}",
                began.elapsed().as_millis(),
                result.is_ok()
            );
            result
        }
        .boxed()
    }
    fn get(
        &self,
        key: RetentionKey,
    ) -> BoxFuture<'static, trove_management::Result<RetentionRecord>> {
        self.gets.fetch_add(1, Ordering::SeqCst);
        self.inner.get(key)
    }
}
