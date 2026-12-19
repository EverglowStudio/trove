//! Only real Receiver/Run/Connect work. Faults hold/drop actual replies; they
//! never manufacture a receipt, CAS object, SQL row or successful network result.
use crate::{
    placement_support::WAIT,
    retention_support::{Fixture, TOKEN},
};
use buffa::Message;
use connectrpc::{
    CodecFormat, ConnectError, Encodable, RequestContext, ServiceRequest, ServiceResult,
    ServiceStream,
};
use futures::StreamExt;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use trove_host::execution_placement::replication::control::{
    self, RemoteRetentionTarget, RetentionControl, RetentionScope, api,
};
use weft_core::{client::Client, proto::weft::items::v1 as items, transport::Transport};

#[derive(Default)]
pub struct Faults {
    pub hold_finished: AtomicBool,
    pub release: tokio_util::sync::CancellationToken,
    pub entered: tokio_util::sync::CancellationToken,
    pub lose_finished: AtomicBool,
    pub lose_accepted: AtomicBool,
    pub lose_cancel: AtomicBool,
}
struct FaultService {
    inner: RetentionControl,
    faults: Arc<Faults>,
}
impl api::RetentionControl for FaultService {
    async fn ensure(
        &self,
        context: RequestContext,
        request: ServiceRequest<'_, api::RetentionRequest>,
    ) -> ServiceResult<ServiceStream<impl Encodable<api::Event> + Send + use<>>> {
        let response = self.inner.ensure(context, request).await?;
        let faults = self.faults.clone();
        Ok(response.map_body(move |body| Box::pin(futures::stream::unfold(
            (body, 0_u8, faults), |(mut body, step, faults)| async move {
                if step == 1 && faults.hold_finished.load(Ordering::SeqCst) {
                    faults.entered.cancel();
                    faults.release.cancelled().await;
                }
                let next = body.next().await?;
                let next = next.and_then(|v| {
                    api::Event::decode_from_slice(&v.encode(CodecFormat::Proto)?).map_err(|_| ConnectError::data_loss("fixture decode"))
                });
                if step == 0 && faults.lose_accepted.swap(false, Ordering::SeqCst) {
                    // Consume actual Finished/EOF, then lose the initial reply.
                    // This is a committed-but-unacknowledged real Receiver run.
                    body.next().await.unwrap().unwrap();
                    assert!(body.next().await.is_none());
                    return Some((Err(ConnectError::unavailable("synthetic accepted reply loss")), (body, 2, faults)));
                }
                if step == 1 && faults.lose_finished.swap(false, Ordering::SeqCst) {
                    assert!(matches!(&next, Ok(v) if matches!(&v.event, Some(api::event::Event::Finished(_)))));
                    return Some((Err(ConnectError::unavailable("synthetic finished reply loss")), (body, 2, faults)));
                }
                Some((next, (body, step + 1, faults)))
            }
        )) as ServiceStream<api::Event>))
    }
    async fn cancel_and_wait<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, api::Accepted>,
    ) -> ServiceResult<impl Encodable<api::Finished> + Send + use<'a>> {
        let response = self.inner.cancel_and_wait(context, request).await?;
        if self.faults.lose_cancel.swap(false, Ordering::SeqCst) {
            return Err(ConnectError::unavailable("synthetic cancel reply loss"));
        }
        Ok(response)
    }
    async fn get<'a>(
        &'a self,
        context: RequestContext,
        request: ServiceRequest<'_, api::GetRequest>,
    ) -> ServiceResult<impl Encodable<api::RetentionRecord> + Send + use<'a>> {
        self.inner.get(context, request).await
    }
}

pub struct Server {
    pub client: Client,
    pub faults: Arc<Faults>,
    pub allow: Arc<AtomicBool>,
    pub scope: RetentionScope,
    pub tls: Option<(String, String)>,
    stop: weft_core::CancellationToken,
    task: tokio::task::JoinHandle<std::io::Result<()>>,
}
impl Server {
    fn service(f: &Fixture, faults: Arc<Faults>, allow: Arc<AtomicBool>) -> FaultService {
        FaultService {
            inner: RetentionControl::new(
                f.receiver(),
                f.access(),
                Arc::new(move |_| {
                    if allow.load(Ordering::SeqCst) {
                        Ok(())
                    } else {
                        Err(ConnectError::permission_denied(
                            "explicit synthetic control policy denied",
                        ))
                    }
                }),
            )
            .unwrap(),
            faults,
        }
    }
    pub async fn start(f: &Fixture, tls: bool) -> Self {
        let faults = Arc::new(Faults::default());
        let allow = Arc::new(AtomicBool::new(true));
        let service = Self::service(f, faults.clone(), allow.clone());
        let scope = service.inner.scope().clone();
        let router = weft_core::rpc::router(weft_core::rpc::Handler::for_workspace(
            f.target.files().owner(),
            false,
            "trove",
            "p25",
        ));
        let router = weft_core::peer::PeerService::new(
            f.target.files().owner(),
            weft_core::peer::PeerScope {
                app_id: "trove".into(),
                workspace_id: "p25".into(),
            },
        )
        .unwrap()
        .register(router);
        let router = control::register(router, Arc::new(service));
        let stop = weft_core::CancellationToken::new();
        let (client, task, tls) = if tls {
            let rcgen::CertifiedKey { cert, signing_key } =
                rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).unwrap();
            let cert = cert.pem();
            let config = weft_core::lan::LanConfig::from_pem(
                cert.as_bytes(),
                signing_key.serialize_pem().as_bytes(),
                TOKEN,
            )
            .unwrap();
            let config = f
                .target
                .files()
                .with_lan_files(config, "trove", "p25")
                .unwrap();
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("https://{}", listener.local_addr().unwrap());
            let task = tokio::spawn(weft_core::lan::serve_lan_service(
                listener,
                weft_core::rpc::configured_service(router),
                stop.clone(),
                config,
            ));
            // Original persistent Pair resolution on E. Neither wire nor adapter
            // accepts a locator, certificate, token or station credential.
            f.e.host
                .files()
                .owner()
                .item_pair(items::PairRequest {
                    scope: Some(items::ItemSpaceKey {
                        app_id: "trove".into(),
                        workspace_id: "p25".into(),
                        ..Default::default()
                    })
                    .into(),
                    pairing_id: "retention-control".into(),
                    base_url: url.clone(),
                    trusted_cert_pem: cert.clone(),
                    bearer_token: TOKEN.into(),
                    enabled: true,
                    ..Default::default()
                })
                .await
                .unwrap();
            let client = Client::direct(f.e.host.files().owner())
                .via_pair("trove", "p25", "retention-control")
                .await
                .unwrap();
            (client, task, Some((url, cert)))
        } else {
            let path = f.root.path().join("retention-control.sock");
            let listener = tokio::net::UnixListener::bind(&path).unwrap();
            let task = tokio::spawn(weft_core::server::serve_unix_service(
                listener,
                weft_core::rpc::configured_service(router),
                stop.clone(),
            ));
            (Client::unix(path.to_str().unwrap()).unwrap(), task, None)
        };
        Self {
            client,
            faults,
            allow,
            scope,
            tls,
            stop,
            task,
        }
    }
    pub fn target(&self) -> RemoteRetentionTarget {
        RemoteRetentionTarget::new(self.client.clone(), self.scope.clone()).unwrap()
    }
    pub fn raw(&self) -> api::RetentionControlClient<Transport> {
        raw(&self.client)
    }
    /// Destroy only this actual control transport while its Receiver is active.
    pub async fn disconnect(self) {
        self.faults.release.cancel();
        self.stop.cancel();
        tokio::time::timeout(WAIT, self.task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(!self.client.close().await);
    }
    pub async fn close(self) {
        self.faults.release.cancel();
        assert!(
            !self.client.close().await,
            "transport close is never a remote business join ACK"
        );
        self.stop.cancel();
        tokio::time::timeout(WAIT, self.task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
}
pub fn raw(client: &Client) -> api::RetentionControlClient<Transport> {
    let (transport, config) = client.connection().unwrap();
    api::RetentionControlClient::new(
        transport,
        config
            .with_default_max_message_size(control::MAX_CONTROL_BYTES)
            .with_default_element_memory_limit(control::MAX_CONTROL_BYTES * 4),
    )
}
pub fn options() -> connectrpc::client::CallOptions {
    connectrpc::client::CallOptions::default()
        .with_timeout(WAIT)
        .with_max_message_size(control::MAX_CONTROL_BYTES)
        .with_element_memory_limit(control::MAX_CONTROL_BYTES * 4)
}
pub fn tokens() -> (
    tokio_util::sync::CancellationToken,
    tokio_util::sync::CancellationToken,
) {
    (
        tokio_util::sync::CancellationToken::new(),
        tokio_util::sync::CancellationToken::new(),
    )
}
