use std::{
    collections::VecDeque,
    net::SocketAddr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    task::JoinHandle,
};
use trove_browser_contract::{
    Capture, CapturedHeader, CapturedMedia, CapturedPage, ScopedHeaders, unix_ms,
};
use trove_plugin_browser::BrowserContext;
use weft_route_client::{RouteEndpoint, RouteLease};

pub const ETAG: &str = "\"fixture-v1\"";

pub fn lease(endpoint: RouteEndpoint, attempt: u64) -> RouteLease {
    let direct = endpoint == RouteEndpoint::Direct;
    RouteLease {
        plugin_id: "trove.browser".into(),
        request_id: "browser-fixture".into(),
        attempt,
        lease_id: format!("route-lease-{attempt}"),
        node_id: if direct { "direct" } else { "proxy-fixture" }.into(),
        node_revision: if direct { "direct-v1" } else { "fixture-v1" }.into(),
        engine_generation: 1,
        endpoint,
    }
}

pub fn context(url: &str, endpoint: RouteEndpoint) -> BrowserContext {
    let now = unix_ms().unwrap();
    let origin = url::Url::parse(url).unwrap().origin().ascii_serialization();
    BrowserContext {
        version: 1,
        route: lease(endpoint, 1),
        capture: Capture {
            version: 1,
            capture_id: "capture-fixture".into(),
            provider: "browser".into(),
            captured_at_ms: now,
            expires_at_ms: now + 300_000,
            page: CapturedPage {
                url: format!("{origin}/page?id=7"),
                title: "Fixture".into(),
                source_key: None,
                headers: None,
            },
            media: vec![CapturedMedia {
                url: url.into(),
                display_name: "Synthetic file".into(),
                source_key: None,
                headers: ScopedHeaders {
                    origin,
                    values: vec![
                        CapturedHeader {
                            name: "cookie".into(),
                            value: "session=synthetic-only".into(),
                        },
                        CapturedHeader {
                            name: "authorization".into(),
                            value: "Bearer synthetic-only".into(),
                        },
                        CapturedHeader {
                            name: "x-site-auth".into(),
                            value: "synthetic-only".into(),
                        },
                    ],
                },
            }],
        },
    }
}

pub struct Reply {
    pub wire: Vec<u8>,
    pub stalled: Option<Arc<AtomicBool>>,
}

impl Reply {
    pub fn raw(wire: impl Into<Vec<u8>>) -> Self {
        Self {
            wire: wire.into(),
            stalled: None,
        }
    }
    pub fn head(size: u64) -> Self {
        Self::raw(format!(
            "HTTP/1.1 200 OK\r\nETag: {ETAG}\r\nContent-Length: {size}\r\nConnection: close\r\n\r\n"
        ))
    }
    pub fn range(start: u64, size: u64, bytes: &[u8]) -> Self {
        let mut wire = format!("HTTP/1.1 206 Partial Content\r\nETag: {ETAG}\r\nContent-Length: {}\r\nContent-Range: bytes {start}-{}/{size}\r\nConnection: close\r\n\r\n", bytes.len(), start + bytes.len() as u64 - 1).into_bytes();
        wire.extend_from_slice(bytes);
        Self::raw(wire)
    }
    pub fn redirect(location: &str) -> Self {
        Self::raw(format!(
            "HTTP/1.1 302 Found\r\nLocation: {location}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        ))
    }
}

pub struct Fixture {
    pub address: SocketAddr,
    pub requests: Arc<Mutex<Vec<String>>>,
    replies: Arc<Mutex<VecDeque<Reply>>>,
    task: JoinHandle<()>,
}

impl Fixture {
    pub async fn start(replies: Vec<Reply>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let replies = Arc::new(Mutex::new(VecDeque::from(replies)));
        let observed = requests.clone();
        let script = replies.clone();
        let task = tokio::spawn(async move {
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut request = Vec::new();
                loop {
                    let byte = socket.read_u8().await.unwrap();
                    request.push(byte);
                    assert!(request.len() <= 16 * 1024);
                    if request.ends_with(b"\r\n\r\n") {
                        break;
                    }
                }
                observed
                    .lock()
                    .unwrap()
                    .push(String::from_utf8(request).unwrap());
                let reply = script
                    .lock()
                    .unwrap()
                    .pop_front()
                    .expect("fixture script exhausted");
                socket.write_all(&reply.wire).await.unwrap();
                if let Some(dropped) = reply.stalled {
                    let mut byte = [0];
                    let _ = socket.read(&mut byte).await;
                    dropped.store(true, Ordering::Release);
                }
                let _ = socket.shutdown().await;
            }
        });
        Self {
            address,
            requests,
            replies,
            task,
        }
    }
    pub fn url(&self) -> String {
        format!("http://{}/file", self.address)
    }
    pub fn drained(&self) {
        assert!(self.replies.lock().unwrap().is_empty());
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.task.abort();
    }
}
