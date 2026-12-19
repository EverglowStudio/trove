//! One bounded forwarding boundary around the real authenticated Owner service.
//! Counts are polled HTTP entity bytes, excluding headers/TCP/TLS framing.
use super::{Result, check};
use bytes::Bytes;
use connectrpc::client::{ClientTransport, HttpClient};
use http_body_util::{BodyExt, Limited, combinators::UnsyncBoxBody};
use hyper::body::{Body, Frame, Incoming, SizeHint};
use hyper_util::rt::{TokioExecutor, TokioIo};
use serde_json::{Value, json};
use std::{
    io,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    task::{Context, Poll},
};
use tokio::{
    net::TcpListener,
    task::{JoinHandle, JoinSet},
};
use weft_core::{
    CancellationToken,
    items::{MAX_ITEM_BODY_PROTO_MESSAGE, MAX_ITEM_MESSAGE},
    lan::{self, AccessConfig},
    service::Owner,
};

const CLASSES: [&str; 9] = [
    "state",
    "page",
    "manifest",
    "fragment",
    "receive",
    "body_header",
    "body_payload",
    "watch",
    "other",
];

pub fn class(path: &str) -> usize {
    match path.rsplit('/').next().unwrap_or("") {
        "State" => 0,
        "Page" => 1,
        "Manifest" => 2,
        "Fragment" => 3,
        "ReceiveManifest" | "ReceiveFragment" => 4,
        "BodyState" | "BodyStates" | "BodyChanges" => 5,
        "BodyGet" | "BodyPage" | "BodyImportMany" | "BodyWatch" => 6,
        "Watch" | "WatchPeer" => 7,
        _ => 8,
    }
}

#[derive(Default)]
struct Counts {
    calls: AtomicU64,
    inflight: AtomicU64,
    peak_inflight: AtomicU64,
    complete: AtomicU64,
    failed: AtomicU64,
    cancelled: AtomicU64,
    request_bytes: AtomicU64,
    response_bytes: AtomicU64,
    max_request: AtomicU64,
}

pub struct Metrics {
    classes: [Counts; 9],
    pub remaining_fragments: AtomicU64,
    pub blocked: AtomicU64,
    pub dropped_ack: AtomicU64,
    pub drop_ack: AtomicBool,
    connection_errors: AtomicU64,
}

impl Metrics {
    pub fn new(gate: bool) -> Arc<Self> {
        Arc::new(Self {
            classes: std::array::from_fn(|_| Counts::default()),
            remaining_fragments: AtomicU64::new(if gate { 1 } else { u64::MAX }),
            blocked: AtomicU64::new(0),
            dropped_ack: AtomicU64::new(0),
            drop_ack: AtomicBool::new(gate),
            connection_errors: AtomicU64::new(0),
        })
    }
    pub fn payload_calls(&self) -> u64 {
        self.classes[6].calls.load(Ordering::SeqCst)
    }
    pub fn header_calls(&self) -> u64 {
        self.classes[5].calls.load(Ordering::SeqCst)
    }
    pub fn inflight(&self) -> u64 {
        self.classes
            .iter()
            .map(|c| c.inflight.load(Ordering::SeqCst))
            .sum()
    }
    pub fn snapshot(&self) -> Value {
        let read = |n: &AtomicU64| n.load(Ordering::SeqCst);
        let classes: Vec<_> = self.classes.iter().zip(CLASSES).map(|(c, name)| json!({
            "class":name, "calls":read(&c.calls), "inflight":read(&c.inflight),
            "peak_inflight":read(&c.peak_inflight), "complete":read(&c.complete),
            "failed":read(&c.failed), "cancelled":read(&c.cancelled),
            "request_bytes":read(&c.request_bytes), "response_bytes":read(&c.response_bytes),
            "max_request_bytes":read(&c.max_request),
        })).collect();
        json!({"classes":classes,"blocked_fragments":read(&self.blocked),
            "dropped_ack":read(&self.dropped_ack), "connection_errors":read(&self.connection_errors),
            "boundary":"Cumulative polled HTTP entity bytes at this proxy. Phase differences include live streams. complete is transport EOF, not durable/application ACK. No headers, credentials, payload samples, TCP/TLS bytes or inferred retransmission count."})
    }
}

pub struct Exchange {
    metrics: Arc<Metrics>,
    class: usize,
    finished: AtomicBool,
    request_bytes: AtomicU64,
}

impl Exchange {
    pub fn new(metrics: Arc<Metrics>, class: usize) -> Arc<Self> {
        let c = &metrics.classes[class];
        c.calls.fetch_add(1, Ordering::SeqCst);
        let active = c.inflight.fetch_add(1, Ordering::SeqCst) + 1;
        c.peak_inflight.fetch_max(active, Ordering::SeqCst);
        Arc::new(Self {
            metrics,
            class,
            finished: AtomicBool::new(false),
            request_bytes: AtomicU64::new(0),
        })
    }
    fn finish(&self, disposition: usize) {
        if !self.finished.swap(true, Ordering::SeqCst) {
            let c = &self.metrics.classes[self.class];
            [&c.complete, &c.failed, &c.cancelled][disposition].fetch_add(1, Ordering::SeqCst);
            c.inflight.fetch_sub(1, Ordering::SeqCst);
        }
    }
    fn bytes(&self, response: bool, n: u64) {
        let c = &self.metrics.classes[self.class];
        if response {
            c.response_bytes.fetch_add(n, Ordering::SeqCst);
        } else {
            c.request_bytes.fetch_add(n, Ordering::SeqCst);
            let total = self.request_bytes.fetch_add(n, Ordering::SeqCst) + n;
            c.max_request.fetch_max(total, Ordering::SeqCst);
        }
    }
}

impl Drop for Exchange {
    fn drop(&mut self) {
        self.finish(2);
    }
}

pub struct Observed<B> {
    inner: Pin<Box<B>>,
    exchange: Arc<Exchange>,
    response: bool,
    terminal: bool,
    failed_status: bool,
}

impl<B: Body<Data = Bytes>> Observed<B> {
    pub fn new(
        body: B,
        exchange: Arc<Exchange>,
        response: bool,
        terminal: bool,
        failed_status: bool,
    ) -> Self {
        if terminal && body.is_end_stream() {
            exchange.finish(usize::from(failed_status));
        }
        Self {
            inner: Box::pin(body),
            exchange,
            response,
            terminal,
            failed_status,
        }
    }
}

impl<B: Body<Data = Bytes>> Body for Observed<B> {
    type Data = Bytes;
    type Error = B::Error;
    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<std::result::Result<Frame<Bytes>, Self::Error>>> {
        let this = self.get_mut();
        match this.inner.as_mut().poll_frame(cx) {
            Poll::Ready(Some(Ok(frame))) => {
                if let Some(data) = frame.data_ref() {
                    this.exchange.bytes(this.response, data.len() as u64);
                }
                if this.terminal && this.inner.is_end_stream() {
                    this.exchange.finish(usize::from(this.failed_status));
                }
                Poll::Ready(Some(Ok(frame)))
            }
            Poll::Ready(Some(Err(error))) => {
                this.exchange.finish(1);
                Poll::Ready(Some(Err(error)))
            }
            Poll::Ready(None) => {
                if this.terminal {
                    this.exchange.finish(usize::from(this.failed_status));
                }
                Poll::Ready(None)
            }
            Poll::Pending => Poll::Pending,
        }
    }
    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }
    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

type Response = http::Response<UnsyncBoxBody<Bytes, io::Error>>;

async fn forward(
    request: http::Request<Incoming>,
    upstream: String,
    metrics: Arc<Metrics>,
    transport: HttpClient,
) -> io::Result<Response> {
    let index = class(request.uri().path());
    let fragment = request.uri().path().ends_with("/Fragment");
    let receive_manifest = request.uri().path().ends_with("/ReceiveManifest");
    let limit = if request
        .uri()
        .path()
        .rsplit('/')
        .next()
        .is_some_and(|p| p.starts_with("Body"))
    {
        MAX_ITEM_BODY_PROTO_MESSAGE
    } else {
        MAX_ITEM_MESSAGE
    };
    let exchange = Exchange::new(metrics.clone(), index);
    let (mut parts, incoming) = request.into_parts();
    let body = Observed::new(
        Limited::new(incoming, limit),
        exchange.clone(),
        false,
        false,
        false,
    );
    if fragment
        && metrics
            .remaining_fragments
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |v| {
                if v == u64::MAX {
                    Some(v)
                } else {
                    v.checked_sub(1)
                }
            })
            .is_err()
    {
        let mut body = Box::pin(body);
        while let Some(frame) = body.frame().await {
            frame.map_err(io::Error::other)?;
        }
        metrics.blocked.fetch_add(1, Ordering::SeqCst);
        exchange.finish(1);
        return Err(io::Error::other("Library scale finite fragment gate"));
    }
    parts.uri = format!(
        "{upstream}{}",
        parts
            .uri
            .path_and_query()
            .ok_or_else(|| io::Error::other("HTTP path"))?
    )
    .parse()
    .map_err(io::Error::other)?;
    parts.headers.insert(
        http::header::HOST,
        parts
            .uri
            .authority()
            .ok_or_else(|| io::Error::other("HTTP authority"))?
            .as_str()
            .parse()
            .map_err(io::Error::other)?,
    );
    let request_body = body
        .map_err(|_| connectrpc::ConnectError::unavailable("Library scale request body"))
        .boxed();
    let response = match transport
        .send(http::Request::from_parts(parts, request_body))
        .await
    {
        Ok(response) => response,
        Err(_) => {
            exchange.finish(1);
            return Err(io::Error::other("Library scale upstream transport"));
        }
    };
    let failed_status = !response.status().is_success();
    let drop_ack =
        !failed_status && receive_manifest && metrics.drop_ack.swap(false, Ordering::SeqCst);
    let response =
        response.map(|body| Observed::new(body, exchange.clone(), true, !drop_ack, failed_status));
    if drop_ack {
        let mut body = Box::pin(response.into_body());
        // Real server response is consumed frame by frame after its SQL operation.
        while let Some(frame) = body.frame().await {
            frame.map_err(io::Error::other)?;
        }
        metrics.dropped_ack.fetch_add(1, Ordering::SeqCst);
        exchange.finish(1);
        return Err(io::Error::other(
            "Library scale withholds one real post-commit response",
        ));
    }
    Ok(response.map(|body| body.map_err(io::Error::other).boxed_unsync()))
}

pub struct Service {
    pub url: String,
    pub metrics: Arc<Metrics>,
    stop: CancellationToken,
    origin: JoinHandle<io::Result<()>>,
    proxy: JoinHandle<io::Result<()>>,
}

impl Service {
    pub async fn open(owner: Arc<Owner>, token: &str, gate: bool) -> Result<Self> {
        let access = AccessConfig::new(token)?;
        let origin_listener = TcpListener::bind("127.0.0.1:0").await?;
        let proxy_listener = TcpListener::bind("127.0.0.1:0").await?;
        let upstream = format!("http://{}", origin_listener.local_addr()?);
        let url = format!("http://{}", proxy_listener.local_addr()?);
        let stop = CancellationToken::new();
        let expected_space = super::evidence::space();
        let authorize: weft_core::rpc::ItemSpaceAuthorizer = Arc::new(move |_ctx, space| {
            if *space == expected_space {
                Ok(())
            } else {
                Err(connectrpc::ConnectError::permission_denied(
                    "item space is not authorized for this endpoint",
                ))
            }
        });
        let origin = tokio::spawn(lan::serve_ssh_loopback(
            origin_listener,
            owner,
            authorize,
            stop.clone(),
            access,
        ));
        let metrics = Metrics::new(gate);
        let stats = metrics.clone();
        let cancelled = stop.clone();
        let proxy = tokio::spawn(async move {
            let mut connections = JoinSet::new();
            let transport = HttpClient::plaintext();
            let mut first_error = None;
            loop {
                tokio::select! { biased;
                    _ = cancelled.cancelled() => break,
                    Some(done) = connections.join_next() => {
                        if done.is_err() { first_error.get_or_insert_with(|| io::Error::other("proxy connection task failed")); }
                    },
                    accepted = proxy_listener.accept(), if connections.len() < 16 => {
                        let (socket, _) = match accepted {
                            Ok(value) => value,
                            Err(error) => { first_error.get_or_insert(error); break; },
                        };
                        let upstream = upstream.clone();
                        let metrics = stats.clone();
                        let transport = transport.clone();
                        let cancelled = cancelled.clone();
                        connections.spawn(async move {
                            let count = metrics.clone();
                            let service = hyper::service::service_fn(move |request| forward(request, upstream.clone(), metrics.clone(), transport.clone()));
                            let builder = hyper_util::server::conn::auto::Builder::new(TokioExecutor::new());
                            let connection = builder.serve_connection(TokioIo::new(socket), service);
                            let mut connection = Box::pin(connection);
                            let result = tokio::select! {
                                result = &mut connection => result,
                                _ = cancelled.cancelled() => {
                                    connection.as_mut().graceful_shutdown();
                                    connection.await
                                },
                            };
                            if result.is_err() { count.connection_errors.fetch_add(1, Ordering::SeqCst); }
                        });
                    },
                }
            }
            cancelled.cancel();
            while let Some(result) = connections.join_next().await {
                if result.is_err() {
                    first_error.get_or_insert_with(|| io::Error::other("proxy join failed"));
                }
            }
            first_error.map_or(Ok(()), Err)
        });
        Ok(Self {
            url,
            metrics,
            stop,
            origin,
            proxy,
        })
    }

    pub async fn close(self) -> Vec<String> {
        self.stop.cancel();
        let (origin, proxy) = tokio::join!(self.origin, self.proxy);
        let mut errors = Vec::new();
        for (name, joined) in [("origin", origin), ("proxy", proxy)] {
            match joined {
                Ok(Ok(())) => {}
                Ok(Err(e)) => errors.push(format!("{name}: {e}")),
                Err(e) => errors.push(format!("{name} join: {e}")),
            }
        }
        if let Err(e) = check(
            self.metrics.inflight() == 0,
            "HTTP exchanges remain after owned joins",
        ) {
            errors.push(e.to_string());
        }
        errors
    }
}
