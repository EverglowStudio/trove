use super::*;
use futures::{FutureExt, future::BoxFuture};
use std::{
    sync::atomic::{AtomicUsize, Ordering},
    time::Instant,
};
use tokio_util::sync::CancellationToken;
use trove_host::execution_placement::replication::{
    RetentionAccess, RetentionReceiver,
    control::{RemoteRetentionTarget, RetentionControl, RetentionScope},
};
use weft_core::{client::Client, proto::weft::items::v1 as wire, service::Owner};

// Same synthetic credential and production TLS/Bearer fixture pattern as C.
const TOKEN: &str = "p25-retention-synthetic-contract-0123456789abcdef";
const REVERSE: &str = "execution";
const PAIRS: [&str; 3] = ["unused-local", "composed-target-1", "composed-target-2"];

pub(super) struct Server {
    pub url: String,
    pub cert: String,
    pub stop: weft_core::CancellationToken,
    pub task: tokio::task::JoinHandle<std::io::Result<()>>,
}

impl Server {
    async fn start(host: &Arc<TroveHost>, control: Option<RetentionControl>) -> TestResult<Self> {
        let rcgen::CertifiedKey { cert, signing_key } =
            rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()])?;
        let cert = cert.pem();
        let config = weft_core::lan::LanConfig::from_pem(
            cert.as_bytes(),
            signing_key.serialize_pem().as_bytes(),
            TOKEN,
        )?;
        let config = host.files().with_lan_files(config, "trove", "p25")?;
        let owner = host.files().owner();
        let router = weft_core::rpc::router(weft_core::rpc::Handler::for_workspace(
            owner.clone(),
            false,
            "trove",
            "p25",
        ));
        let router = weft_core::peer::PeerService::new(
            owner,
            weft_core::peer::PeerScope {
                app_id: "trove".into(),
                workspace_id: "p25".into(),
            },
        )?
        .register(router);
        let router = match control {
            Some(control) => control.register(router),
            None => router,
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("https://{}", listener.local_addr()?);
        let stop = weft_core::CancellationToken::new();
        let task = tokio::spawn(weft_core::lan::serve_lan_service(
            listener,
            weft_core::rpc::configured_service(router),
            stop.clone(),
            config,
        ));
        // No fallible step or await between spawn and returning its owned handle.
        Ok(Self {
            url,
            cert,
            stop,
            task,
        })
    }

    async fn pair(&self, owner: &Arc<Owner>, id: &'static str) -> TestResult<()> {
        owner
            .item_pair(wire::PairRequest {
                scope: Some(wire::ItemSpaceKey {
                    app_id: "trove".into(),
                    workspace_id: "p25".into(),
                    ..Default::default()
                })
                .into(),
                pairing_id: id.into(),
                base_url: self.url.clone(),
                trusted_cert_pem: self.cert.clone(),
                bearer_token: TOKEN.into(),
                enabled: true,
                ..Default::default()
            })
            .await?;
        Ok(())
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
    fn new(inner: Arc<dyn RetentionTarget>, role: &'static str) -> Self {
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

async fn wait_metadata(owner: &Arc<Owner>, request: &RetentionRequest) -> TestResult<()> {
    let mut changes = owner.changes();
    // This is a read-only subscription wait, not an admitted business future.
    tokio::time::timeout(b::WAIT, async {
        loop {
            changes.borrow_and_update().clone()?;
            if let Ok(state) = owner
                .item_state(request.artifact.output.space().clone())
                .await
                && covers(
                    &state.applied_version,
                    &request.artifact.output.required_applied,
                )
            {
                return Ok::<_, BoxError>(());
            }
            changes.changed().await?;
        }
    })
    .await??;
    Ok(())
}

impl Fixture {
    pub(super) async fn connect(&mut self, fixed: &PlacementSnapshot) -> TestResult<()> {
        assert!(self.routes.is_empty());
        let artifact = fixed.artifact().unwrap();
        let e_owner = self.nodes[0].host.files().owner();
        let epoch = e_owner
            .item_state(artifact.output.space().clone())
            .await?
            .epoch;
        if self.nodes.len() > 1 {
            let server = Server::start(&self.nodes[0].host, None).await?;
            self.servers.push(server);
        }
        for (i, node) in self.nodes.iter().enumerate() {
            if !fixed.intent.save_node_ids.contains(&node.id) {
                continue;
            }
            let access = RetentionAccess {
                execution_node_id: e_owner.identity().into(),
                space: artifact.output.space().clone(),
                reverse_pairing_id: (i != 0).then(|| REVERSE.into()),
            };
            let receiver = RetentionReceiver::new(
                node.host.management(),
                node.host.files().owner(),
                access.clone(),
            )?;
            let inner: Arc<dyn RetentionTarget> = if i == 0 {
                Arc::new(receiver)
            } else {
                self.servers[0]
                    .pair(&node.host.files().owner(), REVERSE)
                    .await?;
                wait_metadata(
                    &node.host.files().owner(),
                    &RetentionRequest {
                        artifact: artifact.clone(),
                        save_node_ids: fixed.intent.save_node_ids.clone(),
                        target_node_id: node.id.clone(),
                        space_epoch: epoch.clone(),
                    },
                )
                .await?;
                // Authenticated loopback-only fixture policy, on the same original
                // Owner and FileStore as its PeerService and FileService.
                let control = RetentionControl::new(receiver, access, Arc::new(|_| Ok(())))?;
                let scope: RetentionScope = control.scope().clone();
                let server = Server::start(&node.host, Some(control)).await?;
                self.servers.push(server);
                self.servers
                    .last()
                    .unwrap()
                    .pair(&e_owner, PAIRS[i])
                    .await?;
                let client = Client::direct(e_owner.clone())
                    .via_pair("trove", "p25", PAIRS[i])
                    .await?;
                self.clients.push(client.clone());
                Arc::new(RemoteRetentionTarget::new(client, scope)?)
            };
            self.routes.push(Arc::new(Meter::new(inner, node.role)));
        }
        assert_eq!(self.routes.len(), fixed.intent.save_node_ids.len());
        Ok(())
    }

    pub(super) async fn remote_read(&mut self, i: usize, file: &PublishedFile) -> TestResult<()> {
        let client = Client::direct(self.nodes[0].host.files().owner())
            .via_pair("trove", "p25", PAIRS[i])
            .await?;
        self.clients.push(client.clone());
        let expected = weft_core::files::Manifest {
            hash: file.file.hash.clone(),
            size: file.file.size,
        };
        let remote = weft_core::files::fixed_file_remote(client, expected.clone())?;
        let (result, late) =
            lifecycle::drain("pair_read", checks::full_remote(remote, &expected)).await;
        if late {
            return Err(Box::new(lifecycle::Deadline {
                stage: "pair_read",
                outcome: result.err(),
            }));
        }
        result?;
        Ok(())
    }
}
