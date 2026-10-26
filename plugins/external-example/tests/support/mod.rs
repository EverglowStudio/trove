use std::{
    collections::HashMap,
    io,
    net::SocketAddr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use reqwest::Url;
use serde_json::{Value, json};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    task::{JoinHandle, JoinSet},
};
use weft_plugin_sdk::{CancellationToken, MAX_CHUNK_BYTES};

pub const TIMEOUT: Duration = Duration::from_secs(10);
pub const MEDIA_SIZE: u64 = 12 * MAX_CHUNK_BYTES as u64 + 37;
pub const HUGE_SIZE: u64 = (5_u64 << 30) + 31;
pub const ETAG: &str = "\"fixture-v1\"";

#[derive(Clone, Default)]
pub enum Fault {
    #[default]
    None,
    Status(u16),
    Redirect(String),
    DuplicatePage,
    OversizedPage,
    RepeatedCursor,
    OversizedJson,
    WrongIdentity,
    WeakVersion,
    IgnoreRange,
    WrongRange,
    MissingEtag,
    ChangedVersion,
    ChangedAfterFirst,
    ShortBody,
    TruncatedBody,
    ExcessBody,
    Encoded,
    Stall,
}

#[derive(Clone, Debug)]
pub struct Request {
    pub method: String,
    pub uri: String,
    pub path: String,
    pub query: HashMap<String, String>,
    pub headers: HashMap<String, String>,
}

#[derive(Default)]
struct State {
    fault: Mutex<Fault>,
    requests: Mutex<Vec<Request>>,
    stalled: AtomicUsize,
    disconnected: AtomicUsize,
}

pub struct Fixture {
    pub address: SocketAddr,
    state: Arc<State>,
    stop: CancellationToken,
    worker: Option<JoinHandle<()>>,
}

impl Fixture {
    pub async fn start() -> Self {
        Self::listen(None).await
    }

    pub async fn proxy(upstream: SocketAddr) -> Self {
        Self::listen(Some(upstream)).await
    }

    async fn listen(upstream: Option<SocketAddr>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let state = Arc::new(State::default());
        let stop = CancellationToken::new();
        let task_state = state.clone();
        let task_stop = stop.clone();
        let worker = tokio::spawn(async move {
            let mut connections = JoinSet::new();
            loop {
                tokio::select! {
                    _ = task_stop.cancelled() => break,
                    accepted = listener.accept() => {
                        let (socket, _) = accepted.unwrap();
                        let state = task_state.clone();
                        connections.spawn(async move {
                            // A provider cancel may close a socket in any write/read.
                            let _ = handle(socket, state, upstream).await;
                        });
                    },
                    joined = connections.join_next(), if !connections.is_empty() => {
                        joined.unwrap().unwrap();
                    },
                }
            }
            connections.abort_all();
            while let Some(joined) = connections.join_next().await {
                if let Err(error) = joined {
                    assert!(error.is_cancelled());
                }
            }
        });
        Self {
            address,
            state,
            stop,
            worker: Some(worker),
        }
    }

    pub fn base(&self) -> String {
        format!("http://{}/", self.address)
    }

    pub fn context(&self) -> Vec<u8> {
        self.routed_context(crate::route_fixture::direct("example.http-directory"))
    }

    pub fn routed_context(&self, route: Value) -> Vec<u8> {
        serde_json::to_vec(&json!({
            "version": 1, "base_url": self.base(), "route": route,
            "bearer_token": "synthetic-test-token"
        }))
        .unwrap()
    }

    pub fn fault(&self, fault: Fault) {
        *self.state.fault.lock().unwrap() = fault;
    }

    pub fn requests(&self) -> Vec<Request> {
        self.state.requests.lock().unwrap().clone()
    }

    pub fn content_requests(&self) -> usize {
        self.requests()
            .iter()
            .filter(|request| request.path.ends_with("/content"))
            .count()
    }

    pub fn disconnected(&self) -> usize {
        self.state.disconnected.load(Ordering::SeqCst)
    }

    pub fn stalled(&self) -> usize {
        self.state.stalled.load(Ordering::SeqCst)
    }

    pub async fn close(mut self) {
        self.stop.cancel();
        self.worker.take().unwrap().await.unwrap();
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

pub async fn eventually(mut predicate: impl FnMut() -> bool) {
    tokio::time::timeout(TIMEOUT, async {
        while !predicate() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("fixture condition must become observable");
}

pub fn expected_bytes(offset: u64, length: usize) -> Vec<u8> {
    (0..length)
        .map(|index| ((offset + index as u64) % 251) as u8)
        .collect()
}

fn entry(id: &str, fault: &Fault) -> Value {
    let directory = matches!(id, "root" | "folder");
    let size = match id {
        "media" => MEDIA_SIZE,
        "huge" => HUGE_SIZE,
        "empty" => 0,
        _ => 17,
    };
    json!({
        "id": if matches!(fault, Fault::WrongIdentity) { "wrong" } else { id },
        "name": format!("Title {id}"),
        "version": match fault {
            Fault::ChangedVersion => "\"fixture-v2\"",
            Fault::WeakVersion => "W/\"fixture-v1\"",
            _ => ETAG,
        },
        "size": if directory { None } else { Some(size) },
        "directory": directory,
    })
}

async fn handle(
    mut socket: TcpStream,
    state: Arc<State>,
    upstream: Option<SocketAddr>,
) -> io::Result<()> {
    let (request, raw) = request(&mut socket).await?;
    state.requests.lock().unwrap().push(request.clone());
    if let Some(upstream) = upstream {
        let mut remote = TcpStream::connect(upstream).await?;
        remote.write_all(&raw).await?;
        tokio::io::copy_bidirectional(&mut socket, &mut remote).await?;
        return Ok(());
    }
    let fault = state.fault.lock().unwrap().clone();
    match &fault {
        Fault::Status(status) => {
            return response(&mut socket, *status, &[], b"synthetic failure").await;
        }
        Fault::Redirect(location) => {
            return response(&mut socket, 302, &[("Location", location.clone())], b"").await;
        }
        Fault::OversizedJson => {
            return response(&mut socket, 200, &[], &b" ".repeat(256 * 1024 + 1)).await;
        }
        _ => {}
    }
    if request.path == "/directories/root/entries" || request.path == "/directories/folder/entries"
    {
        let limit: usize = request.query.get("limit").unwrap().parse().unwrap();
        let start = request
            .query
            .get("cursor")
            .map(|value| {
                value
                    .strip_prefix("page:")
                    .unwrap()
                    .parse::<usize>()
                    .unwrap()
            })
            .unwrap_or(0);
        let ids: Vec<_> = if request.path.contains("/folder/") {
            Vec::new()
        } else {
            [
                "media".into(),
                "empty".into(),
                "folder".into(),
                "huge".into(),
            ]
            .into_iter()
            .chain((0..126).map(|index| format!("entry-{index:03}")))
            .collect()
        };
        let end = (start + limit).min(ids.len());
        let mut entries: Vec<_> = ids[start..end].iter().map(|id| entry(id, &fault)).collect();
        if matches!(fault, Fault::DuplicatePage) {
            entries = vec![entry("media", &fault), entry("media", &fault)];
        }
        if matches!(fault, Fault::OversizedPage) {
            entries = (0..=limit)
                .map(|index| entry(&format!("extra-{index}"), &fault))
                .collect();
        }
        let next = if matches!(fault, Fault::RepeatedCursor) {
            request
                .query
                .get("cursor")
                .cloned()
                .or_else(|| Some("page:0".into()))
        } else if end < ids.len() {
            Some(format!("page:{end}"))
        } else {
            None
        };
        return response(
            &mut socket,
            200,
            &[],
            &serde_json::to_vec(&json!({"entries": entries, "next_cursor": next})).unwrap(),
        )
        .await;
    }
    if let Some(id) = request.path.strip_prefix("/entries/") {
        if let Some(id) = id.strip_suffix("/content") {
            let range = request
                .headers
                .get("range")
                .unwrap()
                .strip_prefix("bytes=")
                .unwrap();
            let (start, end) = range.split_once('-').unwrap();
            let start: u64 = start.parse().unwrap();
            let end: u64 = end.parse().unwrap();
            let length = (end - start + 1) as usize;
            assert!(
                length <= MAX_CHUNK_BYTES,
                "provider must bound every upstream Range"
            );
            let size = if id == "huge" { HUGE_SIZE } else { MEDIA_SIZE };
            assert!(end < size);
            let count = state
                .requests
                .lock()
                .unwrap()
                .iter()
                .filter(|request| request.path.ends_with("/content"))
                .count();
            if matches!(fault, Fault::ChangedAfterFirst) && count > 1 {
                return response(&mut socket, 412, &[], b"").await;
            }
            let mut headers = vec![("Content-Range", format!("bytes {start}-{end}/{size}"))];
            if !matches!(fault, Fault::MissingEtag) {
                headers.push((
                    "ETag",
                    if matches!(fault, Fault::ChangedVersion) {
                        "\"fixture-v2\""
                    } else {
                        ETAG
                    }
                    .into(),
                ));
            }
            if matches!(fault, Fault::WrongRange) {
                headers[0].1 = format!("bytes {start}-{end}/{}", size + 1);
            }
            if matches!(fault, Fault::Encoded) {
                headers.push(("Content-Encoding", "gzip".into()));
            }
            let status = if matches!(fault, Fault::IgnoreRange) {
                200
            } else {
                206
            };
            if matches!(fault, Fault::Stall) {
                head(&mut socket, status, &headers, Some(length)).await?;
                state.stalled.fetch_add(1, Ordering::SeqCst);
                let mut byte = [0];
                let _ = socket.read(&mut byte).await;
                state.disconnected.fetch_add(1, Ordering::SeqCst);
                return Ok(());
            }
            if matches!(fault, Fault::TruncatedBody) {
                head(&mut socket, status, &headers, Some(length)).await?;
                socket.write_all(&expected_bytes(start, length / 2)).await?;
                return socket.shutdown().await;
            }
            if matches!(fault, Fault::ShortBody | Fault::ExcessBody) {
                let actual = if matches!(fault, Fault::ShortBody) {
                    length / 2
                } else {
                    length + 1
                };
                head(&mut socket, status, &headers, None).await?;
                socket
                    .write_all(format!("{actual:x}\r\n").as_bytes())
                    .await?;
                socket.write_all(&expected_bytes(start, actual)).await?;
                socket.write_all(b"\r\n0\r\n\r\n").await?;
                return socket.shutdown().await;
            }
            return response(
                &mut socket,
                status,
                &headers,
                &expected_bytes(start, length),
            )
            .await;
        }
        if id == "missing" {
            return response(&mut socket, 404, &[], b"").await;
        }
        return response(
            &mut socket,
            200,
            &[],
            &serde_json::to_vec(&entry(id, &fault)).unwrap(),
        )
        .await;
    }
    response(&mut socket, 404, &[], b"").await
}

async fn request(socket: &mut TcpStream) -> io::Result<(Request, Vec<u8>)> {
    let mut raw = Vec::new();
    loop {
        let mut chunk = [0; 1024];
        let length = socket.read(&mut chunk).await?;
        if length == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        raw.extend_from_slice(&chunk[..length]);
        if raw.len() > 16 * 1024 {
            return Err(io::ErrorKind::InvalidData.into());
        }
        if raw.ends_with(b"\r\n\r\n") {
            break;
        }
    }
    let text = std::str::from_utf8(&raw).unwrap();
    let mut lines = text.split("\r\n");
    let mut first = lines.next().unwrap().split_whitespace();
    let method = first.next().unwrap().to_string();
    let uri = first.next().unwrap().to_string();
    let url = if uri.starts_with("http://") {
        Url::parse(&uri)
    } else {
        Url::parse(&format!("http://fixture{uri}"))
    }
    .unwrap();
    let headers = lines
        .filter_map(|line| line.split_once(':'))
        .map(|(key, value)| (key.to_ascii_lowercase(), value.trim().to_string()))
        .collect();
    Ok((
        Request {
            method,
            uri,
            path: url.path().into(),
            query: url
                .query_pairs()
                .map(|(key, value)| (key.into_owned(), value.into_owned()))
                .collect(),
            headers,
        },
        raw,
    ))
}

async fn head(
    socket: &mut TcpStream,
    status: u16,
    headers: &[(&str, String)],
    length: Option<usize>,
) -> io::Result<()> {
    let mut head = format!("HTTP/1.1 {status} Fixture\r\nConnection: close\r\n");
    for (name, value) in headers {
        head.push_str(&format!("{name}: {value}\r\n"));
    }
    match length {
        Some(length) => head.push_str(&format!("Content-Length: {length}\r\n")),
        None => head.push_str("Transfer-Encoding: chunked\r\n"),
    }
    head.push_str("\r\n");
    socket.write_all(head.as_bytes()).await
}

async fn response(
    socket: &mut TcpStream,
    status: u16,
    headers: &[(&str, String)],
    bytes: &[u8],
) -> io::Result<()> {
    head(socket, status, headers, Some(bytes.len())).await?;
    socket.write_all(bytes).await?;
    socket.shutdown().await
}
