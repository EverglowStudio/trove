use bytes::Bytes;
use http::{Request, Response, StatusCode};
use http_body_util::Full;
use hyper::{body::Incoming, server::conn::http1, service::service_fn};
use hyper_util::rt::TokioIo;
use sha2::{Digest, Sha256};
use std::{
    convert::Infallible,
    io::Read,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    task::JoinHandle,
};
use tokio_util::sync::CancellationToken;
use trove_browser_contract::*;
use trove_host::{TroveHost, browser_capture};
use trove_management::api::*;

pub const CONTENT: &[u8] = b"real browser provider bytes through the original Host and ingest";
const ORIGIN: &str = "chrome-extension://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

pub fn config(root: &Path) -> trove_host::Config {
    trove_host::Config {
        files: weft_file_host::Config {
            data_root: root.into(),
            log_filter: "warn".into(),
            ingest: weft_ingest::Config {
                provider_capacity: Default::default(),
                lease_ms: 3_000,
                call_timeout: Duration::from_secs(30),
                max_staging_bytes: 16 * 1024 * 1024,
            },
        },
        routes: None,
    }
}

pub async fn open(root: &Path) -> Arc<TroveHost> {
    let binary =
        std::env::var_os("TROVE_BROWSER_BIN").expect("central real browser executable required");
    let mut file = std::fs::File::open(&binary).unwrap();
    let mut hash = Sha256::new();
    let mut buffer = [0; 64 * 1024];
    loop {
        let n = file.read(&mut buffer).unwrap();
        if n == 0 {
            break;
        }
        hash.update(&buffer[..n]);
    }
    assert_eq!(
        format!("{:x}", hash.finalize()),
        std::env::var("TROVE_BROWSER_SHA256").unwrap()
    );
    let host = TroveHost::initialize(config(root)).await.unwrap();
    host.management()
        .register(
            weft_plugin_host::Registration::executable(
                "trove.browser",
                std::env::var("TROVE_BROWSER_ARTIFACT").unwrap(),
                binary,
            ),
            None,
        )
        .await
        .unwrap();
    host.management()
        .enable_route(RouteEnable {
            node_id: "direct".into(),
            enabled: true,
            ..Default::default()
        })
        .await
        .unwrap();
    host
}

pub fn capture_config() -> browser_capture::Config {
    browser_capture::Config {
        destination: browser_capture::Destination {
            workspace_id: "capture-product".into(),
            parent_item_id: None,
            route: RouteChoice {
                selection: Some(route_choice::Selection::Direct(true)),
                ..Default::default()
            },
            max_file_bytes: 1024 * 1024,
        },
        extension_origin: ORIGIN.into(),
        listen: "127.0.0.1:0".parse().unwrap(),
    }
}

pub fn capture(origin: &str) -> Capture {
    let now = unix_ms().unwrap();
    Capture {
        version: 1,
        capture_id: uuid::Uuid::now_v7().to_string(),
        provider: "browser".into(),
        captured_at_ms: now,
        expires_at_ms: now + MAX_LIFETIME_MS,
        page: CapturedPage {
            url: format!("{origin}/page"),
            title: "Capture fixture".into(),
            source_key: None,
            headers: None,
        },
        media: vec![CapturedMedia {
            url: format!("{origin}/file"),
            display_name: "capture.bin".into(),
            source_key: None,
            headers: ScopedHeaders {
                origin: origin.into(),
                values: vec![],
            },
        }],
        page_metadata: None,
        selected_asset_ids: Vec::new(),
        observed_snapshot: None,
    }
}

pub async fn post(connection: &browser_capture::Connection, capture: &Capture) -> (u16, Vec<u8>) {
    let url = url::Url::parse(&connection.endpoint).unwrap();
    let mut socket = TcpStream::connect((url.host_str().unwrap(), url.port().unwrap()))
        .await
        .unwrap();
    let body = capture.encode(unix_ms().unwrap()).unwrap();
    socket.write_all(format!("POST {} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\nContent-Type: application/json\r\nAuthorization: Bearer {}\r\nOrigin: {ORIGIN}\r\nContent-Length: {}\r\n\r\n", url.path(), connection.capture_token, body.len()).as_bytes()).await.unwrap();
    socket.write_all(&body).await.unwrap();
    let mut response = Vec::new();
    tokio::time::timeout(
        Duration::from_secs(5),
        socket.take(64 * 1024).read_to_end(&mut response),
    )
    .await
    .unwrap()
    .unwrap();
    let split = response
        .windows(4)
        .position(|bytes| bytes == b"\r\n\r\n")
        .unwrap();
    let headers = std::str::from_utf8(&response[..split]).unwrap();
    (
        headers.split_whitespace().nth(1).unwrap().parse().unwrap(),
        response[split + 4..].to_vec(),
    )
}

pub struct Peer {
    pub origin: String,
    pub read_started: CancellationToken,
    gets: Arc<AtomicUsize>,
    stop: CancellationToken,
    done: JoinHandle<()>,
}
impl Peer {
    pub async fn open(block: bool) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let stop = CancellationToken::new();
        let read_started = CancellationToken::new();
        let gets = Arc::new(AtomicUsize::new(0));
        let done = tokio::spawn({
            let stop = stop.clone();
            let read_started = read_started.clone();
            let gets = gets.clone();
            async move {
                let mut connections = tokio::task::JoinSet::new();
                loop {
                    tokio::select! { biased;
                        _ = stop.cancelled() => break,
                        Some(result) = connections.join_next() => { result.unwrap(); },
                        accepted = listener.accept() => {
                            let (socket, _) = accepted.unwrap();
                            let stop = stop.clone(); let read_started = read_started.clone(); let gets = gets.clone();
                            connections.spawn(async move {
                                let service = service_fn(move |request: Request<Incoming>| {
                                    let read_started = read_started.clone(); let gets = gets.clone();
                                    async move {
                                        let mut response = Response::builder().header("etag", "\"capture-v1\"").header("accept-ranges", "bytes").header("content-type", "application/octet-stream");
                                        if request.method() == http::Method::HEAD {
                                            return Ok::<_, Infallible>(response.header("content-length", CONTENT.len()).body(Full::new(Bytes::new())).unwrap());
                                        }
                                        gets.fetch_add(1, Ordering::Relaxed);
                                        read_started.cancel();
                                        if block { futures::future::pending::<()>().await; }
                                        let (begin, end) = if let Some(range) = request.headers().get("range") {
                                            let range = range.to_str().unwrap().strip_prefix("bytes=").unwrap();
                                            let (begin, end) = range.split_once('-').unwrap();
                                            let begin: usize = begin.parse().unwrap();
                                            let end = if end.is_empty() { CONTENT.len() - 1 } else { end.parse().unwrap() };
                                            response = response.status(StatusCode::PARTIAL_CONTENT).header("content-range", format!("bytes {begin}-{end}/{}", CONTENT.len()));
                                            (begin, end)
                                        } else { (0, CONTENT.len() - 1) };
                                        Ok(response.header("content-length", end - begin + 1).body(Full::new(Bytes::copy_from_slice(&CONTENT[begin..=end]))).unwrap())
                                    }
                                });
                                let connection = http1::Builder::new().serve_connection(TokioIo::new(socket), service);
                                tokio::select! { _ = stop.cancelled() => {}, _ = connection => {} }
                            });
                        }
                    }
                }
                while let Some(result) = connections.join_next().await {
                    result.unwrap();
                }
            }
        });
        Self {
            origin,
            read_started,
            gets,
            stop,
            done,
        }
    }
    pub fn gets(&self) -> usize {
        self.gets.load(Ordering::Relaxed)
    }
    pub async fn close(self) {
        self.stop.cancel();
        self.done.await.unwrap();
    }
}
