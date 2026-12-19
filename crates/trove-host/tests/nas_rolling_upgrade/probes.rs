//! Continuous concurrent client probes hitting `Ingress` TLS (`FileHttp` Range reads using
//! a Host-A-issued capability ticket), `Ingress` `platform.sock` (Catalog reads), and
//! `Ingress` `management.sock` (Management `routes` queries) across all rolling transitions.

use bytes::Bytes;
use http::{Request, StatusCode};
use http_body_util::{BodyExt as _, Full};
use hyper_util::rt::{TokioExecutor, TokioIo};
use std::{
    collections::BTreeSet,
    net::SocketAddr,
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::{
    net::TcpStream,
    sync::watch,
    task::JoinHandle,
};
use tokio_rustls::{
    TlsConnector,
    rustls::{
        self,
        pki_types::{CertificateDer, ServerName, pem::PemObject},
    },
};
use tokio_util::sync::CancellationToken;
use trove_management::{api, rpc};
use weft_core::{
    client::Client,
    files::FileClient,
    items::{GetItem, ItemSpaceKey},
};

const PROBE_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Clone, Debug, serde::Serialize)]
pub struct ProbeReport {
    pub total_samples: u64,
    pub range_samples: u64,
    pub catalog_samples: u64,
    pub management_samples: u64,
    pub failures: u64,
    pub timeouts: u64,
    pub range_mismatches: u64,
    pub max_success_gap_ms: u64,
    pub p95_latency_ms: u64,
    pub max_ttfb_ms: u64,
    pub observed_instances: BTreeSet<String>,
    pub observed_builds: BTreeSet<String>,
    pub observed_epochs: BTreeSet<u64>,
    pub first_failure: Option<String>,
}

struct SharedMetrics {
    range_samples: u64,
    catalog_samples: u64,
    management_samples: u64,
    failures: u64,
    timeouts: u64,
    range_mismatches: u64,
    last_success: Option<Instant>,
    max_success_gap_ms: u64,
    latencies_ms: Vec<u64>,
    max_ttfb_ms: u64,
    observed_instances: BTreeSet<String>,
    observed_builds: BTreeSet<String>,
    observed_epochs: BTreeSet<u64>,
    first_failure: Option<String>,
}

impl SharedMetrics {
    fn new() -> Self {
        Self {
            range_samples: 0,
            catalog_samples: 0,
            management_samples: 0,
            failures: 0,
            timeouts: 0,
            range_mismatches: 0,
            last_success: None,
            max_success_gap_ms: 0,
            latencies_ms: Vec::with_capacity(4096),
            max_ttfb_ms: 0,
            observed_instances: BTreeSet::new(),
            observed_builds: BTreeSet::new(),
            observed_epochs: BTreeSet::new(),
            first_failure: None,
        }
    }

    fn record_success(&mut self, now: Instant, latency_ms: u64) {
        if let Some(prev) = self.last_success {
            let gap = now.saturating_duration_since(prev).as_millis() as u64;
            if gap > self.max_success_gap_ms {
                self.max_success_gap_ms = gap;
            }
        }
        self.last_success = Some(now);
        self.latencies_ms.push(latency_ms);
    }

    fn record_failure(&mut self, timeout: bool, detail: String) {
        self.failures += 1;
        if timeout {
            self.timeouts += 1;
        }
        if self.first_failure.is_none() {
            self.first_failure = Some(detail);
        }
    }

    fn snapshot(&self) -> ProbeReport {
        let mut sorted = self.latencies_ms.clone();
        sorted.sort_unstable();
        let p95 = if sorted.is_empty() {
            0
        } else {
            let idx = ((sorted.len() - 1) * 95) / 100;
            sorted[idx]
        };
        ProbeReport {
            total_samples: self.range_samples + self.catalog_samples + self.management_samples,
            range_samples: self.range_samples,
            catalog_samples: self.catalog_samples,
            management_samples: self.management_samples,
            failures: self.failures,
            timeouts: self.timeouts,
            range_mismatches: self.range_mismatches,
            max_success_gap_ms: self.max_success_gap_ms,
            p95_latency_ms: p95,
            max_ttfb_ms: self.max_ttfb_ms,
            observed_instances: self.observed_instances.clone(),
            observed_builds: self.observed_builds.clone(),
            observed_epochs: self.observed_epochs.clone(),
            first_failure: self.first_failure.clone(),
        }
    }
}

pub struct ProbeConfig {
    pub ingress_listen: SocketAddr,
    pub tls_cert_pem: Vec<u8>,
    pub tls_cert_string: String,
    pub library_token: String,
    pub ticket_path: String,
    pub media_bytes: Arc<Vec<u8>>,
    pub media_hash: String,
    pub media_item_id: String,
    pub ingress_platform_sock: PathBuf,
    pub ingress_management_sock: PathBuf,
    pub space: ItemSpaceKey,
}

pub struct ProbeHarness {
    metrics: Arc<Mutex<SharedMetrics>>,
    stop: CancellationToken,
    fresh_tls: Arc<AtomicBool>,
    pause_uds: Arc<watch::Sender<bool>>,
    range_count_tx: watch::Sender<u64>,
    epoch_tx: watch::Sender<u64>,
    tasks: Vec<JoinHandle<()>>,
}

impl ProbeHarness {
    pub async fn start(cfg: ProbeConfig) -> Self {
        let metrics = Arc::new(Mutex::new(SharedMetrics::new()));
        let stop = CancellationToken::new();
        let ticket_path = Arc::new(std::sync::RwLock::new(cfg.ticket_path));
        let fresh_tls = Arc::new(AtomicBool::new(false));
        let (pause_uds_tx, pause_uds_rx) = watch::channel(false);
        let pause_uds = Arc::new(pause_uds_tx);
        let (range_count_tx, _) = watch::channel(0u64);
        let (epoch_tx, _) = watch::channel(0u64);

        let connector = build_tls_connector(&cfg.tls_cert_pem);

        let range_task = tokio::spawn(run_range_probe_loop(
            cfg.ingress_listen,
            connector,
            ticket_path.clone(),
            cfg.media_bytes,
            metrics.clone(),
            fresh_tls.clone(),
            range_count_tx.clone(),
            epoch_tx.clone(),
            stop.clone(),
        ));

        // FileHttp capability tickets enforce a hard 300s max TTL. Normal runs finish in ~60s
        // using only the Host-A-issued ticket; on long unoptimized debug 2 GiB runs (> 220s),
        // renew before expiry after Host A's ticket has already survived A -> B cutover.
        let refresh_task = tokio::spawn(run_ticket_refresh_loop(
            cfg.ingress_listen,
            cfg.tls_cert_string,
            cfg.library_token,
            cfg.media_hash.clone(),
            ticket_path,
            stop.clone(),
        ));

        let catalog_task = tokio::spawn(run_catalog_probe_loop(
            cfg.ingress_platform_sock,
            cfg.space,
            cfg.media_item_id,
            cfg.media_hash,
            metrics.clone(),
            pause_uds_rx.clone(),
            stop.clone(),
        ));

        let mgmt_task = tokio::spawn(run_management_probe_loop(
            cfg.ingress_management_sock,
            metrics.clone(),
            pause_uds_rx,
            stop.clone(),
        ));

        Self {
            metrics,
            stop,
            fresh_tls,
            pause_uds,
            range_count_tx,
            epoch_tx,
            tasks: vec![range_task, refresh_task, catalog_task, mgmt_task],
        }
    }

    /// Switch TLS range probes to fresh per-request TLS H2 connections so old `Ingress`
    /// drains to 0 connections immediately after `SCM_RIGHTS` handoff while probes continue
    /// nonstop against the exact same external TLS port.
    pub fn set_fresh_tls_mode(&self, enabled: bool) {
        self.fresh_tls.store(enabled, Ordering::Release);
    }

    /// Pause/resume persistent UDS probes cleanly around `SCM_RIGHTS` ingress handoff so
    /// `old_ingress` drains its UDS clients to 0 without waiting for `drain_grace`.
    pub fn set_pause_uds(&self, paused: bool) {
        let _ = self.pause_uds.send(paused);
    }

    pub fn range_samples(&self) -> u64 {
        *self.range_count_tx.borrow()
    }

    /// Deterministically wait until at least `target` Range probes have succeeded.
    pub async fn wait_range_samples(&self, target: u64) {
        let mut rx = self.range_count_tx.subscribe();
        tokio::time::timeout(Duration::from_secs(30), rx.wait_for(|&n| n >= target))
            .await
            .expect("timed out waiting for range probe samples")
            .expect("range probe channel closed");
    }

    /// Deterministically wait until Range probes observe `expected_epoch` from the active host.
    pub async fn wait_observed_epoch(&self, expected_epoch: u64) {
        let mut rx = self.epoch_tx.subscribe();
        tokio::time::timeout(
            Duration::from_secs(30),
            rx.wait_for(|&ep| ep == expected_epoch),
        )
        .await
        .expect("timed out waiting for observed writer epoch in range probes")
        .expect("epoch channel closed");
    }

    pub async fn stop(mut self) -> ProbeReport {
        self.stop.cancel();
        let _ = self.pause_uds.send(false);
        for task in self.tasks.drain(..) {
            let _ = task.await;
        }
        self.metrics.lock().unwrap().snapshot()
    }
}

impl Drop for ProbeHarness {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

fn build_tls_connector(ca_pem: &[u8]) -> TlsConnector {
    let mut roots = rustls::RootCertStore::empty();
    let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(ca_pem)
        .collect::<Result<Vec<_>, _>>()
        .expect("parse TLS CA cert PEM");
    for cert in certs {
        roots.add(cert).expect("add TLS CA cert");
    }
    #[allow(deprecated)]
    let provider = rustls::crypto::ring::default_provider();
    let mut cfg = rustls::ClientConfig::builder_with_provider(Arc::new(provider))
        .with_safe_default_protocol_versions()
        .expect("TLS versions")
        .with_root_certificates(roots)
        .with_no_client_auth();
    cfg.alpn_protocols = vec![b"h2".to_vec()];
    TlsConnector::from(Arc::new(cfg))
}

async fn run_ticket_refresh_loop(
    ingress_listen: SocketAddr,
    tls_cert_string: String,
    library_token: String,
    media_hash: String,
    ticket_path: Arc<std::sync::RwLock<String>>,
    stop: CancellationToken,
) {
    let tls_url = format!("https://{ingress_listen}");
    loop {
        tokio::select! {
            biased;
            _ = stop.cancelled() => break,
            _ = tokio::time::sleep(Duration::from_secs(220)) => {}
        }
        if let Ok(client) = Client::peer(&tls_url, &tls_cert_string, &library_token) {
            if let Some((transport, cfg)) = client.connection() {
                let files = FileClient::new(transport, cfg);
                if let Ok(refreshed) = files.open_read(&media_hash, 300).await {
                    *ticket_path.write().unwrap() = refreshed.path;
                }
            }
            client.close().await;
        }
    }
}

async fn connect_tls_h2(
    addr: SocketAddr,
    connector: &TlsConnector,
) -> Result<hyper::client::conn::http2::SendRequest<Full<Bytes>>, String> {
    let tcp = TcpStream::connect(addr)
        .await
        .map_err(|e| format!("tcp connect: {e}"))?;
    let _ = tcp.set_nodelay(true);
    let tls = connector
        .connect(
            ServerName::try_from("localhost").expect("localhost SNI"),
            tcp,
        )
        .await
        .map_err(|e| format!("tls handshake: {e}"))?;
    let (mut sender, conn) =
        hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(tls))
            .await
            .map_err(|e| format!("h2 handshake: {e}"))?;
    tokio::spawn(async move {
        let _ = conn.await;
    });
    sender
        .ready()
        .await
        .map_err(|e| format!("h2 ready: {e}"))?;
    Ok(sender)
}

pub async fn tls_get_status(addr: SocketAddr, tls_cert_pem: &[u8], path: &str) -> StatusCode {
    let connector = build_tls_connector(tls_cert_pem);
    let mut sender = connect_tls_h2(addr, &connector)
        .await
        .expect("connect TLS h2 for probe");
    let req = Request::builder()
        .method("GET")
        .uri(format!("https://localhost{path}"))
        .body(Full::new(Bytes::new()))
        .expect("build GET request");
    let resp = sender
        .send_request(req)
        .await
        .expect("send TLS GET request");
    resp.status()
}

#[allow(clippy::too_many_arguments)]
async fn run_range_probe_loop(
    addr: SocketAddr,
    connector: TlsConnector,
    ticket_path: Arc<std::sync::RwLock<String>>,
    media_bytes: Arc<Vec<u8>>,
    metrics: Arc<Mutex<SharedMetrics>>,
    fresh_tls: Arc<AtomicBool>,
    range_count_tx: watch::Sender<u64>,
    epoch_tx: watch::Sender<u64>,
    stop: CancellationToken,
) {
    let mut persistent: Option<hyper::client::conn::http2::SendRequest<Full<Bytes>>> = None;
    let total_len = media_bytes.len();
    let mut step = 0usize;
    let mut ticker = tokio::time::interval(Duration::from_millis(25));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    while !stop.is_cancelled() {
        tokio::select! {
            biased;
            _ = stop.cancelled() => break,
            _ = ticker.tick() => {}
        }
        step = step.wrapping_add(1);
        let span = 4096usize.min(total_len);
        let max_start = total_len.saturating_sub(span);
        let start = if max_start == 0 {
            0
        } else {
            (step.wrapping_mul(7919)) % max_start
        };
        let end = start + span - 1;
        let current_ticket = ticket_path.read().unwrap().clone();
        let uri = format!("https://localhost{current_ticket}");
        let req = Request::builder()
            .method("GET")
            .uri(uri)
            .header("range", format!("bytes={start}-{end}"))
            .body(Full::new(Bytes::new()))
            .expect("build range request");

        let use_fresh = fresh_tls.load(Ordering::Acquire);
        if use_fresh {
            persistent = None;
        }

        let started = Instant::now();
        let outcome = tokio::time::timeout(PROBE_TIMEOUT, async {
            let mut sender = if use_fresh {
                connect_tls_h2(addr, &connector).await?
            } else {
                let need_new = match persistent.as_mut() {
                    Some(existing) if !existing.is_closed() => existing.ready().await.is_err(),
                    _ => true,
                };
                if need_new {
                    persistent = Some(connect_tls_h2(addr, &connector).await?);
                }
                persistent.as_ref().expect("persistent h2 sender").clone()
            };
            sender
                .ready()
                .await
                .map_err(|e| format!("h2 sender ready: {e}"))?;
            let resp = sender
                .send_request(req)
                .await
                .map_err(|e| format!("h2 range send: {e}"))?;
            let ttfb_ms = started.elapsed().as_millis() as u64;
            let status = resp.status();
            let instance = resp
                .headers()
                .get("x-trove-host-instance")
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned);
            let build = resp
                .headers()
                .get("x-trove-host-build")
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned);
            let epoch = resp
                .headers()
                .get("x-trove-writer-epoch")
                .and_then(|v| v.to_str().ok())
                .and_then(|s| s.parse::<u64>().ok());
            let content_range = resp
                .headers()
                .get("content-range")
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned);
            let body = resp
                .into_body()
                .collect()
                .await
                .map_err(|e| format!("range body collect: {e}"))?
                .to_bytes();
            Ok::<_, String>((status, content_range, body, instance, build, epoch, ttfb_ms))
        })
        .await;

        let now = Instant::now();
        let latency_ms = started.elapsed().as_millis() as u64;
        match outcome {
            Ok(Ok((status, content_range, body, instance, build, epoch, ttfb_ms))) => {
                let expected_cr = format!("bytes {start}-{end}/{total_len}");
                let bytes_match = status == StatusCode::PARTIAL_CONTENT
                    && content_range.as_deref() == Some(expected_cr.as_str())
                    && body.as_ref() == &media_bytes[start..=end];
                let mut guard = metrics.lock().unwrap();
                if bytes_match {
                    guard.range_samples += 1;
                    guard.record_success(now, latency_ms);
                    if ttfb_ms > guard.max_ttfb_ms {
                        guard.max_ttfb_ms = ttfb_ms;
                    }
                    if let Some(id) = instance {
                        guard.observed_instances.insert(id);
                    }
                    if let Some(b) = build {
                        guard.observed_builds.insert(b);
                    }
                    if let Some(ep) = epoch {
                        guard.observed_epochs.insert(ep);
                        let _ = epoch_tx.send(ep);
                    }
                    let count = guard.range_samples;
                    drop(guard);
                    let _ = range_count_tx.send(count);
                } else {
                    guard.range_mismatches += 1;
                    guard.record_failure(
                        false,
                        format!(
                            "range mismatch status={status} cr={content_range:?} expected={expected_cr} len={}",
                            body.len()
                        ),
                    );
                }
            }
            Ok(Err(err)) => {
                if !stop.is_cancelled() {
                    persistent = None;
                    metrics
                        .lock()
                        .unwrap()
                        .record_failure(false, format!("range probe error: {err}"));
                }
            }
            Err(_) => {
                if !stop.is_cancelled() {
                    persistent = None;
                    metrics
                        .lock()
                        .unwrap()
                        .record_failure(true, "range probe timeout".into());
                }
            }
        }
    }
}

async fn run_catalog_probe_loop(
    platform_sock: PathBuf,
    space: ItemSpaceKey,
    item_id: String,
    expected_hash: String,
    metrics: Arc<Mutex<SharedMetrics>>,
    mut pause_uds: watch::Receiver<bool>,
    stop: CancellationToken,
) {
    let mut client: Option<Client> = None;
    let mut ticker = tokio::time::interval(Duration::from_millis(30));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    while !stop.is_cancelled() {
        if *pause_uds.borrow_and_update() {
            if let Some(c) = client.take() {
                c.close().await;
            }
            tokio::select! {
                biased;
                _ = stop.cancelled() => break,
                changed = pause_uds.changed() => {
                    if changed.is_err() {
                        break;
                    }
                    continue;
                }
            }
        }
        tokio::select! {
            biased;
            _ = stop.cancelled() => break,
            changed = pause_uds.changed() => {
                if changed.is_err() {
                    break;
                }
                continue;
            }
            _ = ticker.tick() => {}
        }
        if client.is_none() {
            match Client::unix(platform_sock.to_str().expect("utf8 platform sock")) {
                Ok(c) => client = Some(c),
                Err(e) => {
                    metrics
                        .lock()
                        .unwrap()
                        .record_failure(false, format!("catalog client open: {e}"));
                    continue;
                }
            }
        }
        let started = Instant::now();
        let req = GetItem {
            space: space.clone(),
            item_id: item_id.clone(),
        };
        let res = tokio::time::timeout(
            PROBE_TIMEOUT,
            client.as_ref().expect("catalog client").item_get(req),
        )
        .await;
        let now = Instant::now();
        let latency_ms = started.elapsed().as_millis() as u64;
        match res {
            Ok(Ok(item)) => {
                let ok = item
                    .summary
                    .file
                    .as_ref()
                    .is_some_and(|f| f.hash == expected_hash);
                let mut guard = metrics.lock().unwrap();
                if ok {
                    guard.catalog_samples += 1;
                    guard.record_success(now, latency_ms);
                } else {
                    guard.record_failure(false, "catalog item file hash mismatch".into());
                }
            }
            Ok(Err(err)) => {
                if !stop.is_cancelled() && !*pause_uds.borrow() {
                    metrics
                        .lock()
                        .unwrap()
                        .record_failure(false, format!("catalog probe error: {err}"));
                }
            }
            Err(_) => {
                if !stop.is_cancelled() && !*pause_uds.borrow() {
                    metrics
                        .lock()
                        .unwrap()
                        .record_failure(true, "catalog probe timeout".into());
                }
            }
        }
    }
    if let Some(c) = client.take() {
        c.close().await;
    }
}

async fn run_management_probe_loop(
    management_sock: PathBuf,
    metrics: Arc<Mutex<SharedMetrics>>,
    mut pause_uds: watch::Receiver<bool>,
    stop: CancellationToken,
) {
    let mut client: Option<rpc::UnixClient> = None;
    let mut ticker = tokio::time::interval(Duration::from_millis(35));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    while !stop.is_cancelled() {
        if *pause_uds.borrow_and_update() {
            client = None;
            tokio::select! {
                biased;
                _ = stop.cancelled() => break,
                changed = pause_uds.changed() => {
                    if changed.is_err() {
                        break;
                    }
                    continue;
                }
            }
        }
        tokio::select! {
            biased;
            _ = stop.cancelled() => break,
            changed = pause_uds.changed() => {
                if changed.is_err() {
                    break;
                }
                continue;
            }
            _ = ticker.tick() => {}
        }
        if client.is_none() {
            match rpc::connect(&management_sock).await {
                Ok(c) => client = Some(c),
                Err(e) => {
                    if !stop.is_cancelled() && !*pause_uds.borrow() {
                        metrics
                            .lock()
                            .unwrap()
                            .record_failure(false, format!("management connect: {e}"));
                    }
                    continue;
                }
            }
        }
        let started = Instant::now();
        let res = tokio::time::timeout(
            PROBE_TIMEOUT,
            client
                .as_ref()
                .expect("management client")
                .list_plugins(api::Empty::default()),
        )
        .await;
        let now = Instant::now();
        let latency_ms = started.elapsed().as_millis() as u64;
        match res {
            Ok(Ok(_)) => {
                let mut guard = metrics.lock().unwrap();
                guard.management_samples += 1;
                guard.record_success(now, latency_ms);
            }
            Ok(Err(err)) => {
                if !stop.is_cancelled() && !*pause_uds.borrow() {
                    client = None;
                    metrics
                        .lock()
                        .unwrap()
                        .record_failure(false, format!("management probe error: {err}"));
                }
            }
            Err(_) => {
                if !stop.is_cancelled() && !*pause_uds.borrow() {
                    client = None;
                    metrics
                        .lock()
                        .unwrap()
                        .record_failure(true, "management probe timeout".into());
                }
            }
        }
    }
}
