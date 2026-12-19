use super::{TOKEN, WAIT};
use bytes::Bytes;
use http::{Request, Response, StatusCode, header};
use http_body_util::{BodyExt, Full};
use hyper::{body::Incoming, service::service_fn};
use hyper_util::rt::{TokioExecutor, TokioIo};
use std::{
    convert::Infallible,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};
use tokio::{
    net::TcpListener,
    task::{JoinHandle, JoinSet},
};
use tower::ServiceExt;
use weft_core::{
    CancellationToken,
    file_http::{FILE_HTTP_PREFIX, FileHttp, FileHttpBody, connect_body},
    files::{self, FileStore},
    lan::LanConfig,
    rpc,
};

#[derive(Default)]
pub struct Gate {
    pub entered: CancellationToken,
    pub release: CancellationToken,
    pub cancelled: CancellationToken,
    pub settled: CancellationToken,
}

impl Gate {
    pub async fn entered(&self) {
        tokio::time::timeout(WAIT, self.entered.cancelled())
            .await
            .unwrap();
    }
    pub async fn cancelled(&self) {
        tokio::time::timeout(WAIT, self.cancelled.cancelled())
            .await
            .unwrap();
    }
}

pub struct Probe {
    pub tickets: AtomicUsize,
    pub active_controls: AtomicUsize,
    pub range_hashes: Mutex<Vec<String>>,
    pub ranges: Mutex<Vec<(u64, u64)>>,
    pub statuses: Mutex<Vec<u16>>,
    pub control_gate: Mutex<Option<(&'static str, Arc<Gate>)>>,
    store: FileStore,
    http: Mutex<FileHttp>,
}

impl Probe {
    pub fn pause(&self, method: &'static str) -> Arc<Gate> {
        let gate = Arc::new(Gate::default());
        *self.control_gate.lock().unwrap() = Some((method, gate.clone()));
        gate
    }
}

pub struct Server {
    pub origin: String,
    pub probe: Arc<Probe>,
    stop: CancellationToken,
    task: JoinHandle<()>,
}

impl Server {
    pub async fn start(host: &Arc<trove_host::TroveHost>, router: connectrpc::Router) -> Self {
        let certificate = rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).unwrap();
        let lan = LanConfig::from_pem(
            certificate.cert.pem().as_bytes(),
            certificate.signing_key.serialize_pem().as_bytes(),
            TOKEN,
        )
        .unwrap();
        let store = host
            .files()
            .with_lan_files(lan, "trove", super::WORKSPACE)
            .unwrap()
            .file_store()
            .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let probe = Arc::new(Probe {
            tickets: AtomicUsize::new(0),
            active_controls: AtomicUsize::new(0),
            range_hashes: Mutex::new(Vec::new()),
            ranges: Mutex::new(Vec::new()),
            statuses: Mutex::new(Vec::new()),
            control_gate: Mutex::new(None),
            http: Mutex::new(FileHttp::new(store.clone())),
            store,
        });
        let stop = CancellationToken::new();
        let shutdown = stop.clone();
        let state = probe.clone();
        let items = rpc::configured_service(router);
        let task = tokio::spawn(async move {
            let mut connections = JoinSet::new();
            loop {
                tokio::select! { biased;
                    _ = shutdown.cancelled() => break,
                    Some(result) = connections.join_next(), if !connections.is_empty() => { result.unwrap(); },
                    socket = listener.accept() => {
                        let (socket, _) = socket.unwrap();
                        let (probe, items, stop) = (state.clone(), items.clone(), shutdown.clone());
                        connections.spawn(async move {
                            let service = service_fn(move |request: Request<Incoming>| {
                                let (probe, items) = (probe.clone(), items.clone());
                                async move {
                                    if request.uri().path().starts_with(FILE_HTTP_PREFIX) {
                                        // Production files use only cap; Connect credentials must not leak into byte I/O.
                                        assert!(!request.headers().contains_key(header::AUTHORIZATION));
                                        assert!(!request.headers().contains_key("x-weft-pair"));
                                        assert!(!request.headers().contains_key("x-weft-remote"));
                                        return Ok::<_, Infallible>(range_response(&probe, request).await);
                                    }
                                    let authorization = format!("Bearer {TOKEN}");
                                    if request.headers().get(header::AUTHORIZATION).and_then(|v| v.to_str().ok()) != Some(authorization.as_str()) {
                                        return Ok(empty(StatusCode::UNAUTHORIZED));
                                    }
                                    let path = request.uri().path().to_owned();
                                    let gate = probe.control_gate.lock().unwrap().clone()
                                        .filter(|(method, _)| path.ends_with(method)).map(|(_, gate)| gate);
                                    let _active = Active(&probe.active_controls);
                                    probe.active_controls.fetch_add(1, Ordering::AcqRel);
                                    if let Some(gate) = &gate {
                                        gate.entered.cancel();
                                        gate.release.cancelled().await;
                                    }
                                    let result = if path.starts_with("/weft.files.v1.FileService/") {
                                        if path.ends_with("/OpenRead") { probe.tickets.fetch_add(1, Ordering::AcqRel); }
                                        let http = probe.http.lock().unwrap().clone();
                                        files::service_with_http(probe.store.clone(), http).oneshot(request).await.unwrap().map(connect_body)
                                    } else { items.oneshot(request).await.unwrap().map(connect_body) };
                                    if let Some(gate) = gate { gate.settled.cancel(); }
                                    Ok(result)
                                }
                            });
                            let builder = hyper_util::server::conn::auto::Builder::new(TokioExecutor::new());
                            let connection = builder.serve_connection(TokioIo::new(socket), service);
                            tokio::pin!(connection);
                            tokio::select! { _ = &mut connection => {}, _ = stop.cancelled() => {} }
                        });
                    }
                }
            }
            while let Some(result) = connections.join_next().await {
                result.unwrap();
            }
        });
        Self {
            origin,
            probe,
            stop,
            task,
        }
    }

    pub async fn close(self) {
        self.stop.cancel();
        tokio::time::timeout(WAIT, self.task)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(self.probe.active_controls.load(Ordering::Acquire), 0);
    }
}

struct Active<'a>(&'a AtomicUsize);
impl Drop for Active<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

fn empty(status: StatusCode) -> Response<FileHttpBody> {
    let mut response = Response::new(
        Full::new(Bytes::new())
            .map_err(|never| match never {})
            .boxed_unsync(),
    );
    *response.status_mut() = status;
    response
}

async fn range_response(probe: &Probe, request: Request<Incoming>) -> Response<FileHttpBody> {
    let range = request.headers()[header::RANGE]
        .to_str()
        .unwrap()
        .strip_prefix("bytes=")
        .unwrap();
    let (start, end) = range.split_once('-').unwrap();
    let (start, end): (u64, u64) = (start.parse().unwrap(), end.parse().unwrap());
    assert!(end >= start && end - start < weft_media::READ_BLOCK_BYTES as u64);
    let hash = request
        .uri()
        .path()
        .strip_prefix(FILE_HTTP_PREFIX)
        .unwrap()
        .to_owned();
    assert_eq!(request.headers()[header::IF_MATCH], format!("\"{hash}\""));
    probe.range_hashes.lock().unwrap().push(hash);
    probe.ranges.lock().unwrap().push((start, end));
    let http = probe.http.lock().unwrap().clone();
    let response = http.handle(request).await;
    probe
        .statuses
        .lock()
        .unwrap()
        .push(response.status().as_u16());
    response
}
