//! Only the upstream HTTP peer is synthetic. The browser executable, Host,
//! Management, durable claim, Route runtime, weft-ingest, CAS and Item are real.
use super::support::{self, Harness};
use sha2::{Digest, Sha256};
use std::{
    io::Read,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::Semaphore,
    task::{JoinHandle, JoinSet},
};
use trove_browser_contract::*;
use trove_management::{Execution, api::*};
use weft_plugin_host::Registration;
use weft_plugin_sdk::CancellationToken;

pub const TIMEOUT: Duration = Duration::from_secs(20);
pub const CONTENT: &[u8] =
    b"one generic browser file through actual claim, provider, P12, CAS and Item";
pub const SECRET: &str = "synthetic-session-marker-no-real-credential";

pub async fn register(h: &Harness) -> String {
    let executable =
        PathBuf::from(std::env::var_os("TROVE_BROWSER_BIN").expect("central browser ELF required"));
    assert!(executable.is_absolute() && executable.is_file());
    let mut file = std::fs::File::open(&executable).unwrap();
    let mut hash = Sha256::new();
    let mut bytes = [0; 64 * 1024];
    loop {
        let n = file.read(&mut bytes).unwrap();
        if n == 0 {
            break;
        }
        hash.update(&bytes[..n]);
    }
    assert_eq!(
        format!("{:x}", hash.finalize()),
        std::env::var("TROVE_BROWSER_SHA256").expect("central ELF hash required")
    );
    let artifact = std::env::var("TROVE_BROWSER_ARTIFACT")
        .expect("actual compiled manifest artifact required");
    let plugin = h
        .host
        .register(Registration::executable(
            "trove.browser",
            &artifact,
            executable,
        ))
        .await
        .unwrap();
    h.management.attach_plugin(plugin, None).await.unwrap();
    artifact
}

pub fn capture(origin: &str) -> Capture {
    let now = unix_ms().unwrap();
    Capture {
        version: 1,
        capture_id: support::id(),
        provider: "browser".into(),
        captured_at_ms: now,
        expires_at_ms: now + 300_000,
        page: CapturedPage {
            url: format!("{origin}/page"),
            title: "Synthetic page".into(),
            source_key: None,
            headers: None,
        },
        media: vec![CapturedMedia {
            url: format!("{origin}/media"),
            display_name: "captured.bin".into(),
            source_key: None,
            headers: ScopedHeaders {
                origin: origin.into(),
                values: vec![CapturedHeader {
                    name: "cookie".into(),
                    value: SECRET.into(),
                }],
            },
        }],
        page_metadata: None,
        selected_asset_ids: Vec::new(),
        observed_snapshot: None,
    }
}

pub fn start(command_id: &str, capture: &Capture) -> Start {
    let mut start = support::start(command_id);
    start.captured_file = Some(CapturedFileInput {
        capture_v1_json: capture.encode(unix_ms().unwrap()).unwrap(),
        media_id: media_id(capture, &capture.media[0]).unwrap(),
        ..Default::default()
    })
    .into();
    start
}

pub async fn submit(h: &Harness, capture: &Capture, artifact: &str) -> (Source, String) {
    let source = Source {
        id: support::id(),
        workspace_id: "capture-contract".into(),
        provider: format!("trove.{}", capture.provider),
        remote_id: media_id(capture, &capture.media[0]).unwrap(),
        label: "Capture".into(),
        entry_name: "captured.bin".into(),
        execution_node_id: h.platform.identity().await.unwrap(),
        enabled: true,
        ..Default::default()
    };
    h.management
        .store
        .mutate(support::mutation(source.clone()))
        .await
        .unwrap();
    let command_id = support::id();
    h.management
        .submit(Submit {
            start: Some(false),
            command_id: command_id.clone(),
            source_id: source.id.clone(),
            artifact: artifact.into(),
            max_file_bytes: CONTENT.len() as u64,
            ..Default::default()
        })
        .await
        .unwrap();
    (source, command_id)
}

pub async fn finish(h: Harness, peer: Peer) -> Option<String> {
    let close = h.management.close().await.err().map(|e| e.id);
    let exit = h.host.remove("trove.browser").await.unwrap();
    assert!(!exit.forced);
    assert!(exit.status.unwrap().success());
    peer.close().await;
    assert_eq!(h.finish().await, close);
    close
}

pub struct Gate {
    reached: Arc<Semaphore>,
    released: CancellationToken,
    fail: bool,
}
impl Gate {
    pub fn new(fail: bool) -> Self {
        Self {
            reached: Arc::new(Semaphore::new(0)),
            released: CancellationToken::new(),
            fail,
        }
    }
    pub fn observer(&self) -> weft_ingest::CompletionObserver {
        let (reached, released, fail) = (self.reached.clone(), self.released.clone(), self.fail);
        Arc::new(move || {
            let (reached, released) = (reached.clone(), released.clone());
            Box::pin(async move {
                reached.add_permits(1);
                released.cancelled().await;
                if fail {
                    Err(weft_plugin_sdk::ConnectError::internal(
                        "synthetic completion failure",
                    ))
                } else {
                    Ok(())
                }
            })
        })
    }
    pub async fn wait(&self, execution: &Execution) {
        tokio::time::timeout(TIMEOUT, async {
            tokio::select! {
                permit = self.reached.acquire() => permit.unwrap().forget(),
                result = execution.wait() => panic!("execution ended before actual completion drain: {result:?}"),
            }
        }).await.unwrap();
    }
    pub async fn without_observer(&self) {
        tokio::time::timeout(TIMEOUT, self.reached.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();
    }
    pub fn release(&self) {
        self.released.cancel();
    }
}

pub struct Peer {
    pub origin: String,
    requests: Arc<AtomicUsize>,
    started: Arc<Semaphore>,
    ended: Arc<Semaphore>,
    stop: CancellationToken,
    worker: JoinHandle<()>,
}
impl Peer {
    pub async fn open(blocked: bool) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let requests = Arc::new(AtomicUsize::new(0));
        let started = Arc::new(Semaphore::new(0));
        let ended = Arc::new(Semaphore::new(0));
        let stop = CancellationToken::new();
        let (r, s, e, stopped) = (
            requests.clone(),
            started.clone(),
            ended.clone(),
            stop.clone(),
        );
        let worker = tokio::spawn(async move {
            let mut calls = JoinSet::new();
            loop {
                tokio::select! {
                    _ = stopped.cancelled() => break,
                    accepted = listener.accept() => {
                        let (socket, address) = accepted.unwrap();
                        assert!(address.ip().is_loopback());
                        assert!(r.fetch_add(1, Ordering::AcqRel) < 16, "bounded single-media HTTP work");
                        calls.spawn(serve(socket, blocked, s.clone(), e.clone()));
                    }
                    joined = calls.join_next(), if !calls.is_empty() => { joined.unwrap().unwrap(); }
                }
            }
            while let Some(joined) = calls.join_next().await {
                joined.unwrap();
            }
        });
        Self {
            origin,
            requests,
            started,
            ended,
            stop,
            worker,
        }
    }
    pub fn count(&self) -> usize {
        self.requests.load(Ordering::Acquire)
    }
    pub async fn reading(&self) {
        tokio::time::timeout(TIMEOUT, self.started.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();
    }
    pub async fn eof(&self) {
        tokio::time::timeout(TIMEOUT, self.ended.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();
    }
    pub async fn close(self) {
        self.stop.cancel();
        self.worker.await.unwrap();
    }
}

async fn serve(
    mut socket: TcpStream,
    blocked: bool,
    started: Arc<Semaphore>,
    ended: Arc<Semaphore>,
) {
    let mut request = Vec::new();
    while !request.ends_with(b"\r\n\r\n") {
        let mut byte = [0];
        assert_eq!(socket.read(&mut byte).await.unwrap(), 1);
        request.push(byte[0]);
        assert!(request.len() <= 8192);
    }
    let request = String::from_utf8(request).unwrap().to_ascii_lowercase();
    assert!(request.contains(&format!("cookie: {SECRET}\r\n")));
    let size = CONTENT.len();
    let response = if request.starts_with("head /media http/1.1\r\n") {
        format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {size}\r\nETag: \"capture-v1\"\r\nContent-Type: application/octet-stream\r\nConnection: close\r\n\r\n"
        )
    } else {
        assert!(request.starts_with("get /media http/1.1\r\n"));
        assert!(request.contains(&format!("range: bytes=0-{}\r\n", size - 1)));
        assert!(request.contains("if-match: \"capture-v1\"\r\n"));
        started.add_permits(1);
        if blocked {
            let mut byte = [0];
            assert_eq!(
                socket.read(&mut byte).await.unwrap(),
                0,
                "provider cancellation must close the actual HTTP body"
            );
            ended.add_permits(1);
            return;
        }
        format!(
            "HTTP/1.1 206 Partial Content\r\nContent-Length: {size}\r\nContent-Range: bytes 0-{}/{size}\r\nETag: \"capture-v1\"\r\nConnection: close\r\n\r\n{}",
            size - 1,
            std::str::from_utf8(CONTENT).unwrap()
        )
    };
    socket.write_all(response.as_bytes()).await.unwrap();
    socket.shutdown().await.unwrap();
}
