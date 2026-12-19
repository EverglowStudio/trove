//! Real local HTTP/1.1 source server with deterministic streaming payload generation,
//! explicit watch-based pacing gates (zero sleep races), and exact TCP/HTTP/offset logging.

use sha2::{Digest as _, Sha256};
use std::{
    collections::BTreeMap,
    net::SocketAddr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    sync::watch,
};
use tokio_util::sync::CancellationToken;

const BLOCK_BYTES: usize = 64 * 1024;

#[derive(Clone, Debug)]
pub struct ConnectionRecord {
    pub conn_id: u64,
    pub requests: usize,
}

#[derive(Clone, Debug)]
pub struct RequestRecord {
    pub conn_id: u64,
    pub method: String,
    pub path: String,
    pub range_header: Option<String>,
    pub first_offset: u64,
    pub last_offset_exclusive: u64,
    pub bytes_served: u64,
    pub completed: bool,
    pub sha256: Option<String>,
    pub blake3: Option<String>,
}

#[derive(Default, Debug)]
pub struct SourceLog {
    pub connections: Vec<ConnectionRecord>,
    pub requests: Vec<RequestRecord>,
}

impl SourceLog {
    pub fn requests_for_path(&self, path: &str) -> Vec<RequestRecord> {
        self.requests
            .iter()
            .filter(|r| r.path == path)
            .cloned()
            .collect()
    }
}

/// Deterministic pacing handle for a single configured HTTP stream route.
#[derive(Clone)]
pub struct RouteGate {
    total_bytes: u64,
    allow_tx: watch::Sender<u64>,
    sent_tx: watch::Sender<u64>,
    done_tx: watch::Sender<bool>,
}

impl RouteGate {
    pub fn new(total_bytes: u64, initial_allowed: u64) -> Self {
        let (allow_tx, _) = watch::channel(initial_allowed.min(total_bytes));
        let (sent_tx, _) = watch::channel(0u64);
        let (done_tx, _) = watch::channel(false);
        Self {
            total_bytes,
            allow_tx,
            sent_tx,
            done_tx,
        }
    }

    pub fn allow_up_to(&self, bytes: u64) {
        let clamped = bytes.min(self.total_bytes);
        self.allow_tx.send_if_modified(|cur| {
            if clamped > *cur {
                *cur = clamped;
                true
            } else {
                false
            }
        });
    }

    pub fn release_all(&self) {
        self.allow_up_to(self.total_bytes);
    }

    pub fn sent_bytes(&self) -> u64 {
        *self.sent_tx.borrow()
    }

    pub async fn wait_sent_at_least(&self, min_bytes: u64) {
        let mut rx = self.sent_tx.subscribe();
        rx.wait_for(|&v| v >= min_bytes)
            .await
            .expect("http source sent_tx closed");
    }

    pub async fn wait_completed(&self) {
        let mut rx = self.done_tx.subscribe();
        rx.wait_for(|&done| done)
            .await
            .expect("http source done_tx closed");
    }
}

#[derive(Clone)]
struct StreamRoute {
    seed: u64,
    total_bytes: u64,
    gate: RouteGate,
}

/// Local HTTP/1.1 source server tracking every TCP connection, request, and byte offset.
pub struct LocalHttpSource {
    addr: SocketAddr,
    routes: Arc<Mutex<BTreeMap<String, StreamRoute>>>,
    log: Arc<Mutex<SourceLog>>,
    stop: CancellationToken,
    task: Option<tokio::task::JoinHandle<()>>,
}

impl LocalHttpSource {
    pub async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind local HTTP source");
        let addr = listener.local_addr().expect("local HTTP source addr");
        let routes = Arc::new(Mutex::new(BTreeMap::<String, StreamRoute>::new()));
        let log = Arc::new(Mutex::new(SourceLog::default()));
        let stop = CancellationToken::new();

        let task_routes = routes.clone();
        let task_log = log.clone();
        let task_stop = stop.clone();
        let next_conn_id = Arc::new(AtomicU64::new(1));

        let task = tokio::spawn(async move {
            let mut conns = tokio::task::JoinSet::new();
            loop {
                tokio::select! {
                    biased;
                    _ = task_stop.cancelled() => break,
                    Some(_) = conns.join_next() => {},
                    accepted = listener.accept() => {
                        let Ok((stream, _)) = accepted else { break };
                        let _ = stream.set_nodelay(true);
                        let conn_id = next_conn_id.fetch_add(1, Ordering::AcqRel);
                        {
                            let mut guard = task_log.lock().unwrap();
                            guard.connections.push(ConnectionRecord {
                                conn_id,
                                requests: 0,
                            });
                        }
                        let routes = task_routes.clone();
                        let log = task_log.clone();
                        let stop = task_stop.clone();
                        conns.spawn(async move {
                            handle_connection(conn_id, stream, routes, log, stop).await;
                        });
                    }
                }
            }
            conns.abort_all();
            while conns.join_next().await.is_some() {}
        });

        Self {
            addr,
            routes,
            log,
            stop,
            task: Some(task),
        }
    }

    pub fn base_url(&self) -> String {
        format!("http://{}", self.addr)
    }

    pub fn add_stream(
        &self,
        path: impl Into<String>,
        seed: u64,
        total_bytes: u64,
        initial_allowed: u64,
    ) -> RouteGate {
        let gate = RouteGate::new(total_bytes, initial_allowed);
        let mut routes = self.routes.lock().unwrap();
        routes.insert(
            path.into(),
            StreamRoute {
                seed,
                total_bytes,
                gate: gate.clone(),
            },
        );
        gate
    }

    pub fn log_snapshot(&self) -> SourceLog {
        let guard = self.log.lock().unwrap();
        SourceLog {
            connections: guard.connections.clone(),
            requests: guard.requests.clone(),
        }
    }

    pub async fn stop(mut self) {
        self.stop.cancel();
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
    }
}

impl Drop for LocalHttpSource {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

/// Deterministic fast byte pattern generator: fills `buf` starting at `offset`.
pub fn fill_deterministic_bytes(seed: u64, offset: u64, buf: &mut [u8]) {
    let mut pos = 0usize;
    let mut cur_offset = offset;

    // Handle leading unaligned bytes if offset is not 8-byte aligned.
    let rem = (cur_offset % 8) as usize;
    if rem != 0 {
        let word = mix64(seed ^ (cur_offset & !7));
        let bytes = word.to_le_bytes();
        let take = (8 - rem).min(buf.len());
        buf[..take].copy_from_slice(&bytes[rem..rem + take]);
        pos += take;
        cur_offset += take as u64;
    }

    // Fast 8-byte aligned core loop (~10+ GiB/s on Apple Silicon).
    while pos + 8 <= buf.len() {
        let word = mix64(seed ^ cur_offset);
        buf[pos..pos + 8].copy_from_slice(&word.to_le_bytes());
        pos += 8;
        cur_offset += 8;
    }

    // Trailing unaligned bytes.
    if pos < buf.len() {
        let word = mix64(seed ^ cur_offset);
        let bytes = word.to_le_bytes();
        let tail = buf.len() - pos;
        buf[pos..].copy_from_slice(&bytes[..tail]);
    }
}

#[inline(always)]
fn mix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

async fn handle_connection(
    conn_id: u64,
    stream: TcpStream,
    routes: Arc<Mutex<BTreeMap<String, StreamRoute>>>,
    log: Arc<Mutex<SourceLog>>,
    stop: CancellationToken,
) {
    let (read_half, mut write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);

    let mut request_line = String::new();
    let read_res = tokio::select! {
        biased;
        _ = stop.cancelled() => return,
        res = reader.read_line(&mut request_line) => res,
    };
    let Ok(n) = read_res else { return };
    if n == 0 {
        return;
    }
    let mut parts = request_line.trim().split_whitespace();
    let method = parts.next().unwrap_or("").to_owned();
    let path = parts.next().unwrap_or("").to_owned();

    let mut range_header: Option<String> = None;
    loop {
        let mut line = String::new();
        let Ok(n) = reader.read_line(&mut line).await else {
            return;
        };
        if n == 0 || line == "\r\n" || line == "\n" {
            break;
        }
        if let Some((k, v)) = line.split_once(':')
            && k.trim().eq_ignore_ascii_case("range")
        {
            range_header = Some(v.trim().to_owned());
        }
    }

    let route = {
        let guard = routes.lock().unwrap();
        guard.get(&path).cloned()
    };

    let Some(route) = route else {
        let _ = write_half
            .write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            .await;
        return;
    };

    let (start_offset, end_exclusive, status_line) = match range_header.as_deref() {
        Some(hdr) => {
            if let Some((s, e)) = parse_byte_range(hdr, route.total_bytes) {
                (s, e, "HTTP/1.1 206 Partial Content")
            } else {
                let _ = write_half
                    .write_all(
                        b"HTTP/1.1 416 Range Not Satisfiable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    )
                    .await;
                return;
            }
        }
        None => (0, route.total_bytes, "HTTP/1.1 200 OK"),
    };

    let req_idx = {
        let mut guard = log.lock().unwrap();
        if let Some(c) = guard.connections.iter_mut().find(|c| c.conn_id == conn_id) {
            c.requests += 1;
        }
        let idx = guard.requests.len();
        guard.requests.push(RequestRecord {
            conn_id,
            method,
            path: path.clone(),
            range_header: range_header.clone(),
            first_offset: start_offset,
            last_offset_exclusive: start_offset,
            bytes_served: 0,
            completed: false,
            sha256: None,
            blake3: None,
        });
        idx
    };

    let content_len = end_exclusive - start_offset;
    let headers = if range_header.is_some() {
        format!(
            "{status_line}\r\nContent-Length: {content_len}\r\nContent-Range: bytes {start_offset}-{}/{}\r\nAccept-Ranges: bytes\r\nConnection: close\r\n\r\n",
            end_exclusive.saturating_sub(1),
            route.total_bytes
        )
    } else {
        format!(
            "{status_line}\r\nContent-Length: {content_len}\r\nAccept-Ranges: bytes\r\nConnection: close\r\n\r\n"
        )
    };
    if write_half.write_all(headers.as_bytes()).await.is_err() {
        return;
    }

    let mut allow_rx = route.gate.allow_tx.subscribe();
    let mut buf = vec![0u8; BLOCK_BYTES];
    let mut offset = start_offset;
    let mut served = 0u64;
    let mut sha256 = Sha256::new();
    let mut blake3_hasher = blake3::Hasher::new();

    while offset < end_exclusive {
        let allowed_now = loop {
            let cur = *allow_rx.borrow_and_update();
            if cur > offset {
                break cur.min(end_exclusive);
            }
            tokio::select! {
                biased;
                _ = stop.cancelled() => return,
                changed = allow_rx.changed() => {
                    if changed.is_err() {
                        return;
                    }
                }
            }
        };

        let chunk_len = ((allowed_now - offset) as usize).min(BLOCK_BYTES);
        fill_deterministic_bytes(route.seed, offset, &mut buf[..chunk_len]);
        let write_res = tokio::select! {
            biased;
            _ = stop.cancelled() => return,
            res = write_half.write_all(&buf[..chunk_len]) => res,
        };
        if write_res.is_err() {
            return;
        }
        sha256.update(&buf[..chunk_len]);
        blake3_hasher.update(&buf[..chunk_len]);
        offset += chunk_len as u64;
        served += chunk_len as u64;

        let _ = route.gate.sent_tx.send(offset);
        {
            let mut guard = log.lock().unwrap();
            if let Some(rec) = guard.requests.get_mut(req_idx) {
                rec.bytes_served = served;
                rec.last_offset_exclusive = offset;
            }
        }
    }

    let _ = write_half.shutdown().await;
    let sha_hex = hex_lower(&sha256.finalize());
    let b3_hex = blake3_hasher.finalize().to_hex().to_string();
    {
        let mut guard = log.lock().unwrap();
        if let Some(rec) = guard.requests.get_mut(req_idx) {
            rec.completed = true;
            rec.sha256 = Some(sha_hex);
            rec.blake3 = Some(b3_hex);
        }
    }
    let _ = route.gate.done_tx.send(true);
}

fn parse_byte_range(hdr: &str, total: u64) -> Option<(u64, u64)> {
    let spec = hdr.strip_prefix("bytes=")?;
    let (start_s, end_s) = spec.split_once('-')?;
    let start: u64 = start_s.parse().ok()?;
    if start >= total {
        return None;
    }
    let end_exclusive = if end_s.is_empty() {
        total
    } else {
        let end_inclusive: u64 = end_s.parse().ok()?;
        if end_inclusive < start {
            return None;
        }
        (end_inclusive + 1).min(total)
    };
    Some((start, end_exclusive))
}

pub fn hex_lower(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}
