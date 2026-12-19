//! Real fixed B publication, two independent SQLite/CAS owners and authenticated TLS.
pub mod gate;
mod tls;
use crate::placement_support::{self as b, Harness, WAIT, id};
use futures::{FutureExt, future::BoxFuture};
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use tokio_util::sync::CancellationToken;
use trove_host::{TroveHost, execution_placement::replication::*};
use trove_management::{
    ManagementStore, Result,
    placement::{retention::*, *},
};
use weft_core::{
    items::GetItem,
    peer::{PeerScope, PeerService},
    proto::weft::items::v1 as wire,
};

pub const TOKEN: &str = "p25-retention-synthetic-contract-0123456789abcdef";
pub fn content() -> Vec<u8> {
    (0..weft_core::files::CHUNK_SIZE * 2 + 73)
        .map(|i| (i % 251) as u8)
        .collect()
}

pub struct Lan {
    pub url: String,
    pub cert: String,
    pub gate: Option<Arc<gate::GateFiles>>,
    stop: weft_core::CancellationToken,
    task: tokio::task::JoinHandle<std::io::Result<()>>,
}
impl Lan {
    pub async fn start(host: &Arc<TroveHost>, gated: bool) -> Self {
        let rcgen::CertifiedKey { cert, signing_key } =
            rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).unwrap();
        let tls = gated.then(|| tls::acceptor(&cert, &signing_key));
        let cert = cert.pem();
        let config = weft_core::lan::LanConfig::from_pem(
            cert.as_bytes(),
            signing_key.serialize_pem().as_bytes(),
            TOKEN,
        )
        .unwrap();
        let configured = host
            .files()
            .with_lan_files(config.clone(), "trove", "p25")
            .unwrap();
        let router = weft_core::rpc::router(weft_core::rpc::Handler::for_workspace(
            host.files().owner(),
            false,
            "trove",
            "p25",
        ));
        let router = PeerService::new(
            host.files().owner(),
            PeerScope {
                app_id: "trove".into(),
                workspace_id: "p25".into(),
            },
        )
        .unwrap()
        .register(router);
        let gate = gated.then(|| Arc::new(gate::GateFiles::new(configured.file_store().unwrap())));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("https://{}", listener.local_addr().unwrap());
        let stop = weft_core::CancellationToken::new();
        let task = match &gate {
            Some(gate) => {
                // Production LAN owns FileService dispatch. Serve this test-only
                // gate through its own authenticated TLS transport instead.
                let router = weft_core::proto::weft::files::v1::FileServiceExt::register(
                    gate.clone(),
                    router,
                );
                tokio::spawn(tls::serve(
                    listener,
                    weft_core::rpc::configured_service(router),
                    stop.clone(),
                    tls.expect("gated fixture TLS"),
                ))
            }
            None => tokio::spawn(weft_core::lan::serve_lan_service(
                listener,
                weft_core::rpc::configured_service(router),
                stop.clone(),
                configured,
            )),
        };
        Self {
            url,
            cert,
            gate,
            stop,
            task,
        }
    }
    pub async fn pair(&self, owner: &Arc<weft_core::service::Owner>, token: &str) {
        owner
            .item_pair(wire::PairRequest {
                scope: Some(wire::ItemSpaceKey {
                    app_id: "trove".into(),
                    workspace_id: "p25".into(),
                    ..Default::default()
                })
                .into(),
                pairing_id: "execution".into(),
                base_url: self.url.clone(),
                trusted_cert_pem: self.cert.clone(),
                bearer_token: token.into(),
                enabled: true,
                ..Default::default()
            })
            .await
            .unwrap();
    }
    pub async fn close(self) {
        if let Some(gate) = &self.gate {
            gate.release.cancel();
        }
        self.stop.cancel();
        tokio::time::timeout(WAIT, self.task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
}

pub struct Fixture {
    pub e: Harness,
    pub root: tempfile::TempDir,
    pub target: Arc<TroveHost>,
    pub lan: Lan,
    pub request: RetentionRequest,
    pub processing_calls: Arc<AtomicUsize>,
}
impl Fixture {
    pub async fn new(gated: bool, pair: bool) -> Self {
        let e = Harness::open(&content()).await;
        let root = tempfile::tempdir_in("/tmp").unwrap();
        let target = TroveHost::initialize(b::config(&root.path().join("target")))
            .await
            .unwrap();
        let mut intent = e.intent("fixed", Processing::Original).await;
        intent
            .save_node_ids
            .push(target.files().owner().identity().into());
        intent.save_node_ids.sort();
        let control = e.host.execution_placement().unwrap();
        control.submit(intent.clone()).await.unwrap();
        control
            .run(&intent.key, b::start(&intent.key))
            .await
            .unwrap()
            .wait()
            .await
            .unwrap();
        let artifact = control
            .snapshot(&intent.key)
            .await
            .unwrap()
            .artifact()
            .unwrap()
            .clone();
        let request = RetentionRequest {
            space_epoch: e
                .host
                .files()
                .owner()
                .item_state(artifact.output.space().clone())
                .await
                .unwrap()
                .epoch,
            artifact,
            save_node_ids: intent.save_node_ids,
            target_node_id: target.files().owner().identity().into(),
        };
        let lan = Lan::start(&e.host, gated).await;
        if pair {
            lan.pair(&target.files().owner(), TOKEN).await;
            wait_metadata(&target.files().owner(), &request).await;
        }
        Self {
            e,
            root,
            target,
            lan,
            request,
            processing_calls: Arc::new(AtomicUsize::new(0)),
        }
    }
    pub fn receiver(&self) -> RetentionReceiver {
        RetentionReceiver::new(
            self.target.management(),
            self.target.files().owner(),
            self.access(),
        )
        .unwrap()
    }
    pub fn access(&self) -> RetentionAccess {
        RetentionAccess {
            execution_node_id: self.request.artifact.key.execution_node_id.clone(),
            space: self.request.artifact.output.space().clone(),
            reverse_pairing_id: Some("execution".into()),
        }
    }
    pub fn local(&self) -> RetentionReceiver {
        RetentionReceiver::new(
            self.e.host.management(),
            self.e.host.files().owner(),
            RetentionAccess {
                reverse_pairing_id: None,
                ..self.access()
            },
        )
        .unwrap()
    }
    pub async fn replicate(&self, remote: Arc<dyn RetentionTarget>) -> trove_management::Execution {
        let processor = Replication::new(
            self.e.host.files().owner(),
            Arc::new(NeverProcess(self.processing_calls.clone())),
            vec![Arc::new(self.local()), remote],
        )
        .unwrap();
        let file_use = self
            .e
            .host
            .files()
            .owner()
            .files()
            .unwrap()
            .acquire_use()
            .await
            .unwrap();
        self.e
            .host
            .management()
            .start_placement(
                &self.request.artifact.key,
                b::start(&self.request.artifact.key),
                (Arc::new(processor), file_use),
            )
            .await
            .unwrap()
    }
    pub async fn verify_bytes(&self) {
        let output = &self.request.artifact.output;
        let item = self
            .target
            .files()
            .owner()
            .item_get(GetItem {
                space: output.space().clone(),
                item_id: output.item_id.clone(),
            })
            .await
            .unwrap();
        assert_eq!(item.summary.file, Some(output.file.clone()));
        assert_eq!(
            std::fs::read(
                self.target
                    .files()
                    .files()
                    .ready_path(&output.file.hash)
                    .await
                    .unwrap()
            )
            .unwrap(),
            content()
        );
        let state = self
            .target
            .files()
            .owner()
            .item_file_state(output.space().clone(), output.item_id.clone())
            .await
            .unwrap();
        assert_eq!(state.status, weft_core::items::LocalFileStatus::Ready);
        assert!(!state.selected);
    }
    pub async fn close(self, e_failed: bool, t_failed: bool) {
        assert_eq!(self.target.close().await.is_err(), t_failed);
        self.lan.close().await;
        assert_eq!(self.e.host.close().await.is_err(), e_failed);
    }
}

pub async fn wait_metadata(owner: &Arc<weft_core::service::Owner>, request: &RetentionRequest) {
    tokio::time::timeout(WAIT, async {
        loop {
            if let Ok(state) = owner
                .item_state(request.artifact.output.space().clone())
                .await
                && covers(
                    &state.applied_version,
                    &request.artifact.output.required_applied,
                )
            {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}
pub struct NeverProcess(pub Arc<AtomicUsize>);
impl PlacementProcessor for NeverProcess {
    fn process(
        &self,
        _: ManagementStore,
        _: PlacementSnapshot,
        _: CancellationToken,
        _: CancellationToken,
    ) -> BoxFuture<'static, Result<()>> {
        self.0.fetch_add(1, Ordering::SeqCst);
        async { panic!("fixed retention retry must not run provider or remux") }.boxed()
    }
}
pub struct LostReply {
    pub receiver: RetentionReceiver,
    pub once: Arc<AtomicBool>,
}
impl RetentionTarget for LostReply {
    fn node_id(&self) -> &str {
        self.receiver.node_id()
    }
    fn ensure(
        &self,
        request: RetentionRequest,
        cancel: CancellationToken,
        shutdown: CancellationToken,
    ) -> BoxFuture<'static, Result<RetentionRecord>> {
        let receiver = self.receiver.clone();
        let once = self.once.clone();
        async move {
            let record = receiver.ensure(request, cancel, shutdown).await?;
            if once.swap(false, Ordering::SeqCst) {
                return Err(trove_management::Error::Plugin(
                    weft_plugin_host::Error::Rpc(Arc::new(weft_core::ConnectError::unavailable(
                        "synthetic reply loss after real retention commit",
                    ))),
                ));
            }
            Ok(record)
        }
        .boxed()
    }
    fn get(&self, key: RetentionKey) -> BoxFuture<'static, Result<RetentionRecord>> {
        self.receiver.get(key)
    }
}

pub fn changed(mut request: RetentionRequest) -> RetentionRequest {
    request.save_node_ids.push(format!("third-{}", id()));
    request.save_node_ids.sort();
    request
}
