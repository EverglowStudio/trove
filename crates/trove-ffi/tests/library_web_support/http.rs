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
        atomic::{AtomicBool, AtomicUsize, Ordering},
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
    rpc::{self, Handler},
    service::Owner,
};

#[derive(Clone, Copy, Debug)]
pub enum Fault {
    Status(u16),
    Etag,
    Range,
    Length,
    MissingLength,
    Encoding,
    Disconnect,
}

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
    pub denied_controls: AtomicBool,
    pub range_hashes: Mutex<Vec<String>>,
    pub ranges: Mutex<Vec<(u64, u64)>>,
    pub statuses: Mutex<Vec<u16>>,
    pub fault: Mutex<Option<Fault>>,
    pub control_gate: Mutex<Option<(&'static str, Arc<Gate>)>>,
    store: FileStore,
    http: Mutex<FileHttp>,
}

impl Probe {
    pub fn revoke_tickets(&self) {
        // A real listener registry restart invalidates existing capabilities.
        *self.http.lock().unwrap() = FileHttp::new(self.store.clone());
    }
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
    pub async fn start(owner: Arc<Owner>, store: FileStore) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let probe = Arc::new(Probe {
            tickets: AtomicUsize::new(0),
            active_controls: AtomicUsize::new(0),
            denied_controls: AtomicBool::new(false),
            range_hashes: Mutex::new(Vec::new()),
            ranges: Mutex::new(Vec::new()),
            statuses: Mutex::new(Vec::new()),
            fault: Mutex::new(None),
            control_gate: Mutex::new(None),
            http: Mutex::new(FileHttp::new(store.clone())),
            store,
        });
        let stop = CancellationToken::new();
        let shutdown = stop.clone();
        let state = probe.clone();
        let items = rpc::service(Handler::for_workspace(
            owner,
            false,
            "trove",
            super::WORKSPACE,
        ));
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
                                        if probe.denied_controls.load(Ordering::Acquire) { empty(StatusCode::FORBIDDEN) }
                                        else {
                                            let http = probe.http.lock().unwrap().clone();
                                            files::service_with_http(probe.store.clone(), http).oneshot(request).await.unwrap().map(connect_body)
                                        }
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
    let mut response = http.handle(request).await;
    let fault = *probe.fault.lock().unwrap();
    match fault {
        Some(Fault::Status(code)) => *response.status_mut() = StatusCode::from_u16(code).unwrap(),
        Some(Fault::Etag) => {
            response
                .headers_mut()
                .insert(header::ETAG, "W/\"wrong\"".parse().unwrap());
        }
        Some(Fault::Range) => {
            response
                .headers_mut()
                .insert(header::CONTENT_RANGE, "bytes 0-1/2".parse().unwrap());
        }
        Some(Fault::Length) => {
            response.headers_mut().insert(
                header::CONTENT_LENGTH,
                (end - start).to_string().parse().unwrap(),
            );
        }
        Some(Fault::MissingLength) => {
            response.headers_mut().remove(header::CONTENT_LENGTH);
        }
        Some(Fault::Encoding) => {
            response
                .headers_mut()
                .insert(header::CONTENT_ENCODING, "gzip".parse().unwrap());
        }
        _ => {}
    }
    probe
        .statuses
        .lock()
        .unwrap()
        .push(response.status().as_u16());
    if matches!(fault, Some(Fault::Length)) {
        // Keep the faulty declared length well framed so the client receives
        // the headers and rejects their mismatch with the requested interval.
        let (parts, body) = response.into_parts();
        let mut bytes = body.collect().await.unwrap().to_bytes();
        bytes.truncate((end - start) as usize);
        response = Response::from_parts(
            parts,
            Full::new(bytes)
                .map_err(|never| match never {})
                .boxed_unsync(),
        );
    }
    if matches!(fault, Some(Fault::MissingLength | Fault::Disconnect)) {
        // Unknown size keeps Hyper from re-inserting Content-Length. The error
        // mode really terminates a streamed TCP body after its first data byte.
        response = response.map(|body| {
            http_body_util::StreamBody::new(futures::stream::unfold(
                (body, false),
                move |(mut body, sent)| async move {
                    if sent && matches!(fault, Some(Fault::Disconnect)) {
                        return Some((
                            Err(weft_core::files::FileError::Invalid(
                                "contract body disconnected",
                            )),
                            (body, true),
                        ));
                    }
                    let frame = body.frame().await?;
                    let frame = frame.map(|frame| match frame.into_data() {
                        Ok(data) if matches!(fault, Some(Fault::Disconnect)) => {
                            http_body::Frame::data(data.slice(..1))
                        }
                        Ok(data) => http_body::Frame::data(data),
                        Err(frame) => frame,
                    });
                    Some((frame, (body, true)))
                },
            ))
            .boxed_unsync()
        });
    }
    response
}
