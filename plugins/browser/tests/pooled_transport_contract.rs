//! Real keep-alive peers exercise the explicitly scoped transport pool.
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{Semaphore, oneshot},
    task::{JoinHandle, JoinSet},
};
use trove_browser_contract::{
    Capture, CapturedHeader, CapturedMedia, CapturedPage, ScopedHeaders, unix_ms,
};
use trove_plugin_browser::{BrowserContext, transport::BrowserHttp};
use weft_plugin_sdk::{Call, CancellationToken, ErrorCode, Invocation, ProgressReporter};
use weft_route_client::{RouteEndpoint, RouteLease};
use wreq::Method;

const WAIT: Duration = Duration::from_secs(5);

#[derive(Clone)]
enum Reply {
    Body,
    Gated(Arc<Semaphore>),
    Redirect(String),
    HoldHeaders,
    HoldBody,
    Truncated,
    Unauthorized,
}

struct Peer {
    origin: String,
    requests: Arc<Mutex<Vec<(usize, String)>>>,
    entered: Arc<Semaphore>,
    closed: Arc<Semaphore>,
    stop: oneshot::Sender<()>,
    task: JoinHandle<usize>,
}

async fn request(socket: &mut TcpStream) -> Option<String> {
    let mut bytes = Vec::new();
    loop {
        let mut byte = [0];
        let count = match socket.read(&mut byte).await {
            Ok(count) => count,
            Err(error)
                if bytes.is_empty()
                    && matches!(
                        error.kind(),
                        std::io::ErrorKind::ConnectionReset | std::io::ErrorKind::ConnectionAborted
                    ) =>
            {
                return None;
            }
            Err(error) => panic!("peer read failed: {error}"),
        };
        if count == 0 {
            assert!(bytes.is_empty(), "partial request at peer EOF");
            return None;
        }
        bytes.push(byte[0]);
        assert!(bytes.len() <= 16 * 1024);
        if bytes.ends_with(b"\r\n\r\n") {
            return Some(String::from_utf8(bytes).unwrap());
        }
    }
}

impl Peer {
    async fn open(replies: BTreeMap<String, Reply>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let requests = Arc::new(Mutex::new(Vec::new()));
        let observed = requests.clone();
        let entered = Arc::new(Semaphore::new(0));
        let events = entered.clone();
        let closed = Arc::new(Semaphore::new(0));
        let closures = closed.clone();
        let (stop, mut stopped) = oneshot::channel();
        let replies = Arc::new(replies);
        let task = tokio::spawn(async move {
            let mut connections = JoinSet::new();
            let mut accepted = 0;
            loop {
                tokio::select! {
                    _ = &mut stopped => break,
                    next = listener.accept() => {
                        let (mut socket, _) = next.unwrap();
                        let id = accepted;
                        accepted += 1;
                        let observed = observed.clone();
                        let events = events.clone();
                        let closures = closures.clone();
                        let replies = replies.clone();
                        connections.spawn(async move {
                            async {
                            while let Some(raw) = request(&mut socket).await {
                                let path = raw.split_whitespace().nth(1).unwrap().to_owned();
                                observed.lock().unwrap().push((id, raw));
                                let reply = replies.get(&path).cloned().unwrap_or(Reply::Body);
                                match reply {
                                    Reply::Gated(gate) => {
                                        events.add_permits(1);
                                        gate.acquire().await.unwrap().forget();
                                        socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\ndata").await.unwrap();
                                        continue;
                                    }
                                    Reply::HoldHeaders => {
                                        events.add_permits(1);
                                        assert!(request(&mut socket).await.is_none());
                                        return;
                                    }
                                    Reply::HoldBody => {
                                        socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\na").await.unwrap();
                                        events.add_permits(1);
                                        assert!(request(&mut socket).await.is_none());
                                        return;
                                    }
                                    Reply::Truncated => {
                                        socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\nConnection: close\r\n\r\nab").await.unwrap();
                                        socket.shutdown().await.unwrap();
                                        assert!(request(&mut socket).await.is_none());
                                        return;
                                    }
                                    Reply::Redirect(url) => {
                                        socket.write_all(format!("HTTP/1.1 302 Found\r\nLocation: {url}\r\nContent-Length: 0\r\n\r\n").as_bytes()).await.unwrap();
                                    }
                                    Reply::Unauthorized => {
                                        socket.write_all(b"HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\n\r\n").await.unwrap();
                                    }
                                    Reply::Body => {
                                        socket.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\ndata").await.unwrap();
                                    }
                                }
                                events.add_permits(1);
                            }
                            }.await;
                            closures.add_permits(1);
                        });
                    }
                }
            }
            while let Some(result) = connections.join_next().await {
                result.unwrap();
            }
            accepted
        });
        Self {
            origin,
            requests,
            entered,
            closed,
            stop,
            task,
        }
    }

    async fn entered(&self) {
        tokio::time::timeout(WAIT, self.entered.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();
    }

    async fn close(self) -> usize {
        self.stop.send(()).unwrap();
        tokio::time::timeout(WAIT, self.task)
            .await
            .expect("all clients must release their sockets")
            .unwrap()
    }

    async fn closed(&self) {
        tokio::time::timeout(WAIT, self.closed.acquire())
            .await
            .expect("expected peer connection closure")
            .unwrap()
            .forget();
    }
}

fn invocation(origin: &str, path: &str, lifetime_ms: u64) -> (Call, BrowserContext) {
    let invocation = Invocation {
        instance_id: "pool-contract".into(),
        request_id: "pool-call".into(),
        attempt: 1,
        lease_id: 7,
        ..Default::default()
    };
    let call = Call {
        progress: ProgressReporter::new(invocation.clone()).unwrap(),
        invocation,
        cancelled: CancellationToken::new(),
    };
    let now = unix_ms().unwrap();
    let context = BrowserContext {
        version: 1,
        route: RouteLease {
            plugin_id: "trove.browser".into(),
            request_id: "pool-call".into(),
            attempt: 1,
            lease_id: "pool-route".into(),
            node_id: "direct".into(),
            node_revision: "direct-v1".into(),
            engine_generation: 1,
            endpoint: RouteEndpoint::Direct,
        },
        capture: Capture {
            version: 1,
            capture_id: "pool-capture".into(),
            provider: "browser".into(),
            captured_at_ms: now,
            expires_at_ms: now + lifetime_ms,
            page: CapturedPage {
                url: format!("{origin}/page"),
                title: "Fixture".into(),
                source_key: None,
                headers: None,
            },
            media: vec![CapturedMedia {
                url: format!("{origin}{path}"),
                display_name: "Fixture".into(),
                source_key: None,
                headers: ScopedHeaders {
                    origin: origin.into(),
                    values: vec![CapturedHeader {
                        name: "x-site-auth".into(),
                        value: "synthetic-only".into(),
                    }],
                },
            }],
        },
    };
    (call, context)
}

async fn get(http: &BrowserHttp, context: &BrowserContext) -> Vec<u8> {
    let mut response = http
        .send(&context.capture.media[0], Method::GET, None)
        .await
        .unwrap();
    assert_eq!(response.status().as_u16(), 200);
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await.unwrap() {
        bytes.extend_from_slice(&chunk);
    }
    bytes
}

#[tokio::test]
async fn keep_alive_reuses_one_call_and_new_calls_use_new_connections_then_close() {
    let peer = Peer::open(BTreeMap::new()).await;
    let (call, context) = invocation(&peer.origin, "/file", 300_000);
    let http = BrowserHttp::new_pooled(&context, &call, "browser").unwrap();
    for _ in 0..3 {
        assert_eq!(get(&http, &context).await, b"data");
    }
    let mut next = BrowserContext {
        version: context.version,
        capture: context.capture.clone(),
        route: context.route.clone(),
    };
    next.capture.capture_id = "new-capture".into();
    next.route.lease_id = "new-route".into();
    next.route.request_id = "new-call".into();
    next.route.attempt = 2;
    let mut second_call = call.clone();
    second_call.invocation.request_id = next.route.request_id.clone();
    second_call.invocation.attempt = next.route.attempt;
    second_call.cancelled = CancellationToken::new();
    second_call.progress = ProgressReporter::new(second_call.invocation.clone()).unwrap();
    let second = BrowserHttp::new_pooled(&next, &second_call, "browser").unwrap();
    assert_eq!(get(&second, &next).await, b"data");
    let ids: Vec<_> = peer.requests.lock().unwrap().iter().map(|r| r.0).collect();
    assert_eq!(ids, [0, 0, 0, 1]);
    http.close().await.unwrap();
    second.close().await.unwrap();
    drop((http, second));
    assert_eq!(peer.close().await, 2);
}

#[tokio::test]
async fn pooled_idle_per_host_and_key_capacity_evict_real_connections() {
    let gate = Arc::new(Semaphore::new(0));
    let peer = Peer::open(BTreeMap::from([(
        "/gated".into(),
        Reply::Gated(gate.clone()),
    )]))
    .await;
    let (call, context) = invocation(&peer.origin, "/gated", 300_000);
    let http = BrowserHttp::new_pooled(&context, &call, "browser").unwrap();
    let requests = async {
        let (a, b, c) = tokio::join!(
            get(&http, &context),
            get(&http, &context),
            get(&http, &context)
        );
        assert_eq!(
            [a, b, c],
            [b"data".to_vec(), b"data".to_vec(), b"data".to_vec()]
        );
    };
    let release = async {
        for _ in 0..3 {
            peer.entered().await;
        }
        gate.add_permits(3);
    };
    tokio::join!(requests, release);
    peer.closed().await;
    http.close().await.unwrap();
    drop(http);
    assert_eq!(peer.close().await, 3);

    let mut peers = Vec::new();
    for _ in 0..9 {
        peers.push(Peer::open(BTreeMap::new()).await);
    }
    let (call, mut context) = invocation(&peers[0].origin, "/file", 300_000);
    context.capture.media = peers
        .iter()
        .map(|peer| {
            let mut media = context.capture.media[0].clone();
            media.url = format!("{}/file", peer.origin);
            media.headers.origin = peer.origin.clone();
            media
        })
        .collect();
    let http = BrowserHttp::new_pooled(&context, &call, "browser").unwrap();
    for media in &context.capture.media {
        let mut response = http.send(media, Method::GET, None).await.unwrap();
        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await.unwrap() {
            bytes.extend_from_slice(&chunk);
        }
        assert_eq!(bytes, b"data");
    }
    peers[0].closed().await;
    http.close().await.unwrap();
    drop(http);
    for peer in peers {
        assert_eq!(peer.close().await, 1);
    }
}

#[tokio::test]
async fn default_constructor_does_not_retain_idle_connections() {
    let peer = Peer::open(BTreeMap::new()).await;
    let (call, context) = invocation(&peer.origin, "/file", 300_000);
    let http = BrowserHttp::new(&context, &call, "browser").unwrap();
    for _ in 0..2 {
        assert_eq!(get(&http, &context).await, b"data");
    }
    drop(http);
    assert_eq!(peer.close().await, 2);
}

#[tokio::test]
async fn pooled_redirect_strips_auth_and_partial_body_never_retries() {
    let destination = Peer::open(BTreeMap::new()).await;
    let peer = Peer::open(BTreeMap::from([
        (
            "/redirect".into(),
            Reply::Redirect(format!("{}/file", destination.origin)),
        ),
        ("/broken".into(), Reply::Truncated),
    ]))
    .await;
    let (call, mut context) = invocation(&peer.origin, "/redirect", 300_000);
    let http = BrowserHttp::new_pooled(&context, &call, "browser").unwrap();
    assert_eq!(get(&http, &context).await, b"data");
    assert!(
        peer.requests.lock().unwrap()[0]
            .1
            .to_lowercase()
            .contains("x-site-auth: synthetic-only")
    );
    assert!(
        !destination.requests.lock().unwrap()[0]
            .1
            .to_lowercase()
            .contains("x-site-auth:")
    );
    context.capture.media[0].url = format!("{}/broken", peer.origin);
    let mut response = http
        .send(&context.capture.media[0], Method::GET, None)
        .await
        .unwrap();
    let mut bytes = Vec::new();
    let error = loop {
        match response.chunk().await {
            Ok(Some(chunk)) => bytes.extend_from_slice(&chunk),
            Ok(None) => panic!("truncated response succeeded"),
            Err(error) => break error,
        }
    };
    assert_eq!(error.code, ErrorCode::Unavailable);
    assert!(bytes.len() <= 2);
    assert_eq!(
        peer.requests
            .lock()
            .unwrap()
            .iter()
            .filter(|r| r.1.starts_with("GET /broken "))
            .count(),
        1
    );
    http.close().await.unwrap();
    drop((response, http));
    peer.close().await;
    destination.close().await;
}

#[tokio::test]
async fn pooled_capture_expiry_cancels_headers_and_body_without_http_401() {
    for body in [false, true] {
        let peer = Peer::open(BTreeMap::from([(
            "/held".into(),
            if body {
                Reply::HoldBody
            } else {
                Reply::HoldHeaders
            },
        )]))
        .await;
        let (call, context) = invocation(&peer.origin, "/held", 1_000);
        let http = BrowserHttp::new_pooled(&context, &call, "browser").unwrap();
        let send = http.send(&context.capture.media[0], Method::GET, None);
        let error = if body {
            let mut response = send.await.unwrap();
            peer.entered().await;
            let error = loop {
                match response.chunk().await {
                    Ok(Some(_)) => (),
                    Ok(None) => panic!("stalled response succeeded"),
                    Err(error) => break error,
                }
            };
            peer.closed().await;
            assert_eq!(
                response.chunk().await.unwrap_err().code,
                ErrorCode::FailedPrecondition
            );
            error
        } else {
            let (result, ()) = tokio::join!(send, peer.entered());
            result.err().expect("expired request succeeded")
        };
        assert_eq!(error.code, ErrorCode::Unauthenticated);
        assert_eq!(
            error.message.as_deref(),
            Some("browser capture expired; recapture explicitly")
        );
        assert!(
            http.send(&context.capture.media[0], Method::GET, None)
                .await
                .is_err()
        );
        http.close().await.unwrap();
        drop(http);
        assert_eq!(peer.close().await, 1);
    }
    let peer = Peer::open(BTreeMap::from([("/auth".into(), Reply::Unauthorized)])).await;
    let (call, context) = invocation(&peer.origin, "/auth", 300_000);
    let http = BrowserHttp::new_pooled(&context, &call, "browser").unwrap();
    let mut response = http
        .send(&context.capture.media[0], Method::GET, None)
        .await
        .unwrap();
    assert_eq!(response.status().as_u16(), 401);
    assert!(response.chunk().await.unwrap().is_none());
    http.check().unwrap();
    http.close().await.unwrap();
    drop((response, http));
    assert_eq!(peer.close().await, 1);
}

#[tokio::test]
async fn cancellation_releases_a_live_pooled_body_before_peer_join() {
    let peer = Peer::open(BTreeMap::from([("/held".into(), Reply::HoldBody)])).await;
    let (call, context) = invocation(&peer.origin, "/held", 300_000);
    let http = BrowserHttp::new_pooled(&context, &call, "browser").unwrap();
    let mut response = http
        .send(&context.capture.media[0], Method::GET, None)
        .await
        .unwrap();
    peer.entered().await;
    assert_eq!(response.chunk().await.unwrap().unwrap().as_ref(), b"a");
    call.cancelled.cancel();
    assert_eq!(
        response.chunk().await.unwrap_err().code,
        ErrorCode::Canceled
    );
    peer.closed().await;
    assert!(
        http.send(&context.capture.media[0], Method::GET, None)
            .await
            .is_err()
    );
    assert_eq!(
        response.chunk().await.unwrap_err().code,
        ErrorCode::FailedPrecondition
    );
    http.close().await.unwrap();
    drop((response, http));
    assert_eq!(peer.close().await, 1);
}
