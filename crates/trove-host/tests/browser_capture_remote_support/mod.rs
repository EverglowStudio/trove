//! Real releasable HTTP media and the original NAS/Management owners. No SQL mock.
use bytes::Bytes;
use http::{Request, Response, StatusCode};
use http_body_util::{BodyExt, Full, StreamBody};
use hyper::{
    body::{Frame, Incoming},
    server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::TokioIo;
use sha2::{Digest, Sha256};
use std::{
    convert::Infallible,
    io::Read,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{net::TcpListener, task::JoinHandle};
use tokio_util::sync::CancellationToken;
use trove_host::browser_capture::{self, BrowserCapture, RemoteConfig, Snapshot};
use trove_management::api::*;
use weft_core::client::Client;

pub use crate::browser_capture_support::{CONTENT, capture, post};
pub const WAIT: Duration = Duration::from_secs(90);

pub fn config(parent: Option<String>) -> browser_capture::Config {
    let mut config = crate::browser_capture_support::capture_config();
    config.destination.workspace_id = crate::auth_support::WORKSPACE.into();
    config.destination.parent_item_id = parent;
    config
}

pub async fn session(client: &Client, parent: Option<String>) -> Arc<BrowserCapture> {
    let capture = BrowserCapture::remote(
        client,
        RemoteConfig::new(config(parent), crate::auth_support::MANAGEMENT_TOKEN).unwrap(),
    );
    tokio::time::timeout(WAIT, capture.connection())
        .await
        .unwrap()
        .unwrap();
    capture
}

pub async fn observe(capture: &BrowserCapture, predicate: impl Fn(&Snapshot) -> bool) -> Snapshot {
    let mut states = capture.states();
    tokio::time::timeout(WAIT, async {
        loop {
            let value = states.borrow_and_update().clone();
            if predicate(&value) {
                return value;
            }
            states.changed().await.unwrap();
        }
    })
    .await
    .expect("remote capture observation deadline")
}

pub async fn register(nas: &crate::runtime::NasHost) {
    let binary = std::env::var_os("TROVE_BROWSER_BIN")
        .expect("central production browser executable required");
    let mut file = std::fs::File::open(&binary).unwrap();
    let mut digest = Sha256::new();
    let mut buffer = [0; 65536];
    loop {
        let n = file.read(&mut buffer).unwrap();
        if n == 0 {
            break;
        }
        digest.update(&buffer[..n]);
    }
    assert_eq!(
        format!("{:x}", digest.finalize()),
        std::env::var("TROVE_BROWSER_SHA256").unwrap()
    );
    nas.management()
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
    nas.management()
        .enable_route(RouteEnable {
            node_id: "direct".into(),
            enabled: true,
            ..Default::default()
        })
        .await
        .unwrap();
}

pub struct Media {
    pub origin: String,
    pub entered: CancellationToken,
    pub release: CancellationToken,
    pub gets: Arc<AtomicUsize>,
    stop: CancellationToken,
    done: JoinHandle<()>,
}
impl Media {
    pub async fn open(block: bool) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let entered = CancellationToken::new();
        let release = CancellationToken::new();
        if !block {
            release.cancel();
        }
        let stop = CancellationToken::new();
        let gets = Arc::new(AtomicUsize::new(0));
        let done = tokio::spawn({
            let (entered, release, stop, gets) =
                (entered.clone(), release.clone(), stop.clone(), gets.clone());
            async move {
                let mut connections = tokio::task::JoinSet::new();
                loop {
                    tokio::select! { biased;
                        _ = stop.cancelled() => break,
                        Some(result) = connections.join_next() => { result.unwrap(); },
                        accepted = listener.accept() => {
                            let (socket, _) = accepted.unwrap();
                            let (entered, release, stop, gets) = (entered.clone(), release.clone(), stop.clone(), gets.clone());
                            connections.spawn(async move {
                                let service = service_fn(move |request: Request<Incoming>| {
                                    let (entered, release, gets) = (entered.clone(), release.clone(), gets.clone());
                                    async move {
                                        let mut response = Response::builder().header("etag", "\"remote-capture-v1\"")
                                            .header("accept-ranges", "bytes").header("content-type", "application/octet-stream");
                                        if request.method() == http::Method::HEAD {
                                            return Ok::<_, Infallible>(response.header("content-length", CONTENT.len())
                                                .body(Full::new(Bytes::new()).boxed_unsync()).unwrap());
                                        }
                                        gets.fetch_add(1, Ordering::SeqCst);
                                        entered.cancel();
                                        let (begin, end) = if let Some(range) = request.headers().get("range") {
                                            let (begin, end) = range.to_str().unwrap().strip_prefix("bytes=").unwrap().split_once('-').unwrap();
                                            let begin: usize = begin.parse().unwrap();
                                            let end = if end.is_empty() { CONTENT.len()-1 } else { end.parse().unwrap() };
                                            response = response.status(StatusCode::PARTIAL_CONTENT)
                                                .header("content-range", format!("bytes {begin}-{end}/{}", CONTENT.len()));
                                            (begin, end)
                                        } else { (0, CONTENT.len()-1) };
                                        Ok(response.header("content-length", end-begin+1)
                                            .body(media_body(Bytes::copy_from_slice(&CONTENT[begin..=end]), release)).unwrap())
                                    }
                                });
                                let connection = http1::Builder::new().serve_connection(TokioIo::new(socket), service);
                                tokio::select! { _ = stop.cancelled() => {}, result = connection => { let _ = result; } }
                            });
                        },
                    }
                }
                while let Some(result) = connections.join_next().await {
                    result.unwrap();
                }
            }
        });
        Self {
            origin,
            entered,
            release,
            gets,
            stop,
            done,
        }
    }
    pub async fn close(self) {
        self.stop.cancel();
        self.done.await.unwrap();
    }
}

// Deliver a real slow body with progress inside the provider's 30-second read
// timeout. This isolates the Start RPC deadline from an unrelated HTTP failure.
fn media_body(
    bytes: Bytes,
    release: CancellationToken,
) -> http_body_util::combinators::UnsyncBoxBody<Bytes, Infallible> {
    let frames = futures::stream::unfold(
        (bytes, release, 0),
        |(bytes, release, position)| async move {
            if position == bytes.len() {
                return None;
            }
            let end = tokio::select! { biased;
                _ = release.cancelled() => bytes.len(),
                _ = tokio::time::sleep(Duration::from_secs(10)) => position + 1,
            };
            Some((
                Ok::<_, Infallible>(Frame::data(bytes.slice(position..end))),
                (bytes, release, end),
            ))
        },
    );
    StreamBody::new(frames).boxed_unsync()
}
