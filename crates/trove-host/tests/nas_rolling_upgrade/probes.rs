//! Continuous concurrent client probes hitting `Ingress` TLS (`FileHttp` Range reads using
//! a Host-A-issued capability ticket), `Ingress` `platform.sock` (Catalog reads),
//! `Ingress` `management.sock` (Management `list_plugins` queries), and `Ingress` TLS
//! Peer Sync (`PeerService::identify` + `ItemService::item_state`) across ALL rolling
//! host transitions AND `Ingress` `SCM_RIGHTS` hot self-replacement without EVER pausing.

use bytes::Bytes;
use connectrpc::client::{ClientConfig, Http2Connection};
use http::{Request, StatusCode};
use http_body_util::{BodyExt as _, Full};
use hyper_util::rt::{TokioExecutor, TokioIo};
use std::{
    collections::BTreeSet,
    net::SocketAddr,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::{
    net::TcpStream,
    sync::{Notify, watch},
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
    peer::PeerScope,
};

const PROBE_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Clone, Debug, serde::Serialize)]
pub struct InterfaceProbeReport {
    pub samples: u64,
    pub failures: u64,
    pub timeouts: u64,
    pub max_gap_ms: u64,
    pub p95_latency_ms: u64,
    pub max_ttfb_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub first_failure: Option<String>,
}

#[derive(Clone, Debug, serde::Serialize)]
pub struct RangeProbeReport {
    pub samples: u64,
    pub failures: u64,
    pub timeouts: u64,
    pub mismatches: u64,
    pub max_gap_ms: u64,
    pub p95_latency_ms: u64,
    pub max_ttfb_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub first_failure: Option<String>,
}

#[derive(Clone, Debug, serde::Serialize)]
pub struct PeerSyncProbeReport {
    pub samples: u64,
    pub failures: u64,
    pub timeouts: u64,
    pub max_gap_ms: u64,
    pub p95_latency_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub first_failure: Option<String>,
}

#[derive(Clone, Debug, serde::Serialize)]
pub struct InterfacesReport {
    pub catalog_uds: InterfaceProbeReport,
    pub management_uds: InterfaceProbeReport,
    pub tls_range: RangeProbeReport,
    pub peer_sync: PeerSyncProbeReport,
}

#[derive(Clone, Debug, serde::Serialize)]
pub struct ProbeReport {
    pub total_samples: u64,
    pub range_samples: u64,
    pub catalog_samples: u64,
    pub management_samples: u64,
    pub peer_sync_samples: u64,
    pub failures: u64,
    pub timeouts: u64,
    pub range_mismatches: u64,
    pub max_success_gap_ms: u64,
    pub p95_latency_ms: u64,
    pub max_ttfb_ms: u64,
    pub observed_instances: BTreeSet<String>,
    pub observed_builds: BTreeSet<String>,
    pub observed_epochs: BTreeSet<u64>,
    pub interfaces: InterfacesReport,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub first_failure: Option<String>,
}

struct InterfaceSeries {
    samples: u64,
    failures: u64,
    timeouts: u64,
    mismatches: u64,
    last_success: Option<Instant>,
    max_gap_ms: u64,
    latencies_ms: Vec<u64>,
    max_ttfb_ms: u64,
    first_failure: Option<String>,
    in_flight_started_at: Option<Instant>,
}

impl InterfaceSeries {
    fn new() -> Self {
        Self {
            samples: 0,
            failures: 0,
            timeouts: 0,
            mismatches: 0,
            last_success: None,
            max_gap_ms: 0,
            latencies_ms: Vec::with_capacity(2048),
            max_ttfb_ms: 0,
            first_failure: None,
            in_flight_started_at: None,
        }
    }

    fn record_success(&mut self, now: Instant, latency_ms: u64, ttfb_ms: u64) {
        self.samples += 1;
        if let Some(prev) = self.last_success {
            let gap = now.saturating_duration_since(prev).as_millis() as u64;
            if gap > self.max_gap_ms {
                self.max_gap_ms = gap;
            }
        }
        self.last_success = Some(now);
        self.latencies_ms.push(latency_ms);
        if ttfb_ms > self.max_ttfb_ms {
            self.max_ttfb_ms = ttfb_ms;
        }
    }

    fn record_failure(&mut self, timeout: bool, mismatch: bool, detail: String) {
        self.failures += 1;
        if timeout {
            self.timeouts += 1;
        }
        if mismatch {
            self.mismatches += 1;
        }
        if self.first_failure.is_none() {
            self.first_failure = Some(detail);
        }
    }

    fn p95_latency_ms(&self) -> u64 {
        percentile_95(&self.latencies_ms)
    }

    fn to_interface_report(&self) -> InterfaceProbeReport {
        InterfaceProbeReport {
            samples: self.samples,
            failures: self.failures,
            timeouts: self.timeouts,
            max_gap_ms: self.max_gap_ms,
            p95_latency_ms: self.p95_latency_ms(),
            max_ttfb_ms: self.max_ttfb_ms,
            first_failure: self.first_failure.clone(),
        }
    }

    fn to_range_report(&self) -> RangeProbeReport {
        RangeProbeReport {
            samples: self.samples,
            failures: self.failures,
            timeouts: self.timeouts,
            mismatches: self.mismatches,
            max_gap_ms: self.max_gap_ms,
            p95_latency_ms: self.p95_latency_ms(),
            max_ttfb_ms: self.max_ttfb_ms,
            first_failure: self.first_failure.clone(),
        }
    }

    fn to_peer_sync_report(&self) -> PeerSyncProbeReport {
        PeerSyncProbeReport {
            samples: self.samples,
            failures: self.failures,
            timeouts: self.timeouts,
            max_gap_ms: self.max_gap_ms,
            p95_latency_ms: self.p95_latency_ms(),
            first_failure: self.first_failure.clone(),
        }
    }
}

fn percentile_95(values: &[u64]) -> u64 {
    if values.is_empty() {
        return 0;
    }
    let mut sorted = values.to_vec();
    sorted.sort_unstable();
    let idx = ((sorted.len() - 1) * 95) / 100;
    sorted[idx]
}

struct SharedMetrics {
    catalog_uds: InterfaceSeries,
    management_uds: InterfaceSeries,
    tls_range: InterfaceSeries,
    peer_sync: InterfaceSeries,
    observed_instances: BTreeSet<String>,
    observed_builds: BTreeSet<String>,
    observed_epochs: BTreeSet<u64>,
}

impl SharedMetrics {
    fn new() -> Self {
        Self {
            catalog_uds: InterfaceSeries::new(),
            management_uds: InterfaceSeries::new(),
            tls_range: InterfaceSeries::new(),
            peer_sync: InterfaceSeries::new(),
            observed_instances: BTreeSet::new(),
            observed_builds: BTreeSet::new(),
            observed_epochs: BTreeSet::new(),
        }
    }

    fn snapshot(&self) -> ProbeReport {
        let catalog_rep = self.catalog_uds.to_interface_report();
        let mgmt_rep = self.management_uds.to_interface_report();
        let range_rep = self.tls_range.to_range_report();
        let peer_rep = self.peer_sync.to_peer_sync_report();

        let total_samples =
            catalog_rep.samples + mgmt_rep.samples + range_rep.samples + peer_rep.samples;
        let failures =
            catalog_rep.failures + mgmt_rep.failures + range_rep.failures + peer_rep.failures;
        let timeouts =
            catalog_rep.timeouts + mgmt_rep.timeouts + range_rep.timeouts + peer_rep.timeouts;
        let max_success_gap_ms = [
            catalog_rep.max_gap_ms,
            mgmt_rep.max_gap_ms,
            range_rep.max_gap_ms,
            peer_rep.max_gap_ms,
        ]
        .into_iter()
        .max()
        .unwrap_or(0);
        let max_ttfb_ms = [
            catalog_rep.max_ttfb_ms,
            mgmt_rep.max_ttfb_ms,
            range_rep.max_ttfb_ms,
        ]
        .into_iter()
        .max()
        .unwrap_or(0);
        let p95_latency_ms = [
            catalog_rep.p95_latency_ms,
            mgmt_rep.p95_latency_ms,
            range_rep.p95_latency_ms,
            peer_rep.p95_latency_ms,
        ]
        .into_iter()
        .max()
        .unwrap_or(0);
        let first_failure = catalog_rep
            .first_failure
            .clone()
            .or_else(|| mgmt_rep.first_failure.clone())
            .or_else(|| range_rep.first_failure.clone())
            .or_else(|| peer_rep.first_failure.clone());

        ProbeReport {
            total_samples,
            range_samples: range_rep.samples,
            catalog_samples: catalog_rep.samples,
            management_samples: mgmt_rep.samples,
            peer_sync_samples: peer_rep.samples,
            failures,
            timeouts,
            range_mismatches: range_rep.mismatches,
            max_success_gap_ms,
            p95_latency_ms,
            max_ttfb_ms,
            observed_instances: self.observed_instances.clone(),
            observed_builds: self.observed_builds.clone(),
            observed_epochs: self.observed_epochs.clone(),
            interfaces: InterfacesReport {
                catalog_uds: catalog_rep,
                management_uds: mgmt_rep,
                tls_range: range_rep,
                peer_sync: peer_rep,
            },
            first_failure,
        }
    }
}

pub struct ProbeConfig {
    pub ingress_listen: SocketAddr,
    pub tls_cert_pem: Vec<u8>,
    pub tls_cert_string: String,
    pub library_token: String,
    pub expected_node_id: String,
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
    uds_activity: Arc<Notify>,
    stop: CancellationToken,
    range_count_tx: watch::Sender<u64>,
    catalog_count_tx: watch::Sender<u64>,
    management_count_tx: watch::Sender<u64>,
    peer_sync_count_tx: watch::Sender<u64>,
    epoch_tx: watch::Sender<u64>,
    tasks: Vec<JoinHandle<()>>,
}

impl ProbeHarness {
    pub async fn start(cfg: ProbeConfig) -> Self {
        let metrics = Arc::new(Mutex::new(SharedMetrics::new()));
        let uds_activity = Arc::new(Notify::new());
        let stop = CancellationToken::new();
        let ticket_path = Arc::new(std::sync::RwLock::new(cfg.ticket_path));
        let (range_count_tx, _) = watch::channel(0u64);
        let (catalog_count_tx, _) = watch::channel(0u64);
        let (management_count_tx, _) = watch::channel(0u64);
        let (peer_sync_count_tx, _) = watch::channel(0u64);
        let (epoch_tx, _) = watch::channel(0u64);

        let connector = build_tls_connector(&cfg.tls_cert_pem);

        let range_task = tokio::spawn(run_range_probe_loop(
            cfg.ingress_listen,
            connector,
            ticket_path.clone(),
            cfg.media_bytes,
            metrics.clone(),
            range_count_tx.clone(),
            epoch_tx.clone(),
            stop.clone(),
        ));

        // FileHttp capability tickets enforce a hard 300s max TTL. Normal runs finish in ~60s
        // using only the Host-A-issued ticket; on long unoptimized debug 2 GiB runs (> 220s),
        // renew before expiry after Host A's ticket has already survived A -> B cutover.
        let refresh_task = tokio::spawn(run_ticket_refresh_loop(
            cfg.ingress_listen,
            cfg.tls_cert_string.clone(),
            cfg.library_token.clone(),
            cfg.media_hash.clone(),
            ticket_path,
            stop.clone(),
        ));

        let catalog_task = tokio::spawn(run_catalog_probe_loop(
            cfg.ingress_platform_sock,
            cfg.space.clone(),
            cfg.media_item_id,
            cfg.media_hash,
            metrics.clone(),
            uds_activity.clone(),
            catalog_count_tx.clone(),
            stop.clone(),
        ));

        let mgmt_task = tokio::spawn(run_management_probe_loop(
            cfg.ingress_management_sock,
            metrics.clone(),
            uds_activity.clone(),
            management_count_tx.clone(),
            stop.clone(),
        ));

        let peer_sync_task = tokio::spawn(run_peer_sync_probe_loop(
            cfg.ingress_listen,
            cfg.tls_cert_string,
            cfg.library_token,
            cfg.expected_node_id,
            cfg.space,
            metrics.clone(),
            peer_sync_count_tx.clone(),
            stop.clone(),
        ));

        Self {
            metrics,
            uds_activity,
            stop,
            range_count_tx,
            catalog_count_tx,
            management_count_tx,
            peer_sync_count_tx,
            epoch_tx,
            tasks: vec![
                range_task,
                refresh_task,
                catalog_task,
                mgmt_task,
                peer_sync_task,
            ],
        }
    }

    pub fn range_samples(&self) -> u64 {
        *self.range_count_tx.borrow()
    }

    pub fn catalog_samples(&self) -> u64 {
        *self.catalog_count_tx.borrow()
    }

    pub fn management_samples(&self) -> u64 {
        *self.management_count_tx.borrow()
    }

    pub fn peer_sync_samples(&self) -> u64 {
        *self.peer_sync_count_tx.borrow()
    }

    /// Deterministically wait until at least `target` Range probes have succeeded.
    pub async fn wait_range_samples(&self, target: u64) {
        wait_counter(&self.range_count_tx, target, "range").await;
    }

    /// Deterministically wait until at least `target` Catalog UDS probes have succeeded.
    pub async fn wait_catalog_samples(&self, target: u64) {
        wait_counter(&self.catalog_count_tx, target, "catalog_uds").await;
    }

    /// Deterministically wait until at least `target` Management UDS probes have succeeded.
    pub async fn wait_management_samples(&self, target: u64) {
        wait_counter(&self.management_count_tx, target, "management_uds").await;
    }

    /// Deterministically wait until at least `target` Peer Sync TLS probes have succeeded.
    pub async fn wait_peer_sync_samples(&self, target: u64) {
        wait_counter(&self.peer_sync_count_tx, target, "peer_sync").await;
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

    /// Wait (bounded by `max_wait`) for any UDS probe request that started strictly before
    /// `hold_engaged_at` to finish on the outgoing backend without ever pausing the probes.
    ///
    /// Any request started at or after `hold_engaged_at` is guaranteed to be held safely in
    /// `Ingress` (never reaching the doomed host). A pre-hold request that raced into Ingress
    /// right after `set_hold` is likewise parked in Ingress and bounded cleanly by `max_wait`.
    pub async fn wait_pre_hold_uds_settled(&self, hold_engaged_at: Instant, max_wait: Duration) {
        let _ = tokio::time::timeout(max_wait, async {
            loop {
                let notified = self.uds_activity.notified();
                let pre_hold_active = {
                    let guard = self.metrics.lock().unwrap();
                    let cat_pre = guard
                        .catalog_uds
                        .in_flight_started_at
                        .is_some_and(|t| t < hold_engaged_at);
                    let mgmt_pre = guard
                        .management_uds
                        .in_flight_started_at
                        .is_some_and(|t| t < hold_engaged_at);
                    cat_pre || mgmt_pre
                };
                if !pre_hold_active {
                    return;
                }
                notified.await;
            }
        })
        .await;
    }

    pub async fn stop(mut self) -> ProbeReport {
        self.stop.cancel();
        for task in self.tasks.drain(..) {
            let _ = task.await;
        }
        self.metrics.lock().unwrap().snapshot()
    }
}

async fn wait_counter(tx: &watch::Sender<u64>, target: u64, label: &str) {
    let mut rx = tx.subscribe();
    tokio::time::timeout(Duration::from_secs(30), rx.wait_for(|&n| n >= target))
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for {label} probe samples >= {target}"))
        .unwrap_or_else(|_| panic!("{label} probe channel closed"));
}

impl Drop for ProbeHarness {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

pub fn build_tls_connector(ca_pem: &[u8]) -> TlsConnector {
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

pub async fn connect_tls_h2(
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
    sender.ready().await.map_err(|e| format!("h2 ready: {e}"))?;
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
        let range_val = format!("bytes={start}-{end}");

        let started = Instant::now();
        let outcome = tokio::time::timeout(PROBE_TIMEOUT, async {
            let mut reused = true;
            let need_new = match persistent.as_mut() {
                Some(existing) if !existing.is_closed() => existing.ready().await.is_err(),
                _ => true,
            };
            if need_new {
                reused = false;
                persistent = Some(connect_tls_h2(addr, &connector).await?);
            }
            let make_req = || {
                Request::builder()
                    .method("GET")
                    .uri(&uri)
                    .header("range", &range_val)
                    .body(Full::new(Bytes::new()))
                    .expect("build range request")
            };
            let mut sender = persistent.as_ref().expect("persistent h2 sender").clone();
            let resp = match sender.send_request(make_req()).await {
                Ok(resp) => resp,
                // RFC 9113 GOAWAY on a reused connection means the outgoing ingress closed the
                // idle stream cleanly before processing; dial ingress-next on a fresh socket.
                Err(err) if reused && (err.is_closed() || err.is_canceled()) => {
                    let mut fresh = connect_tls_h2(addr, &connector).await?;
                    persistent = Some(fresh.clone());
                    fresh
                        .ready()
                        .await
                        .map_err(|e| format!("h2 fresh ready: {e}"))?;
                    fresh
                        .send_request(make_req())
                        .await
                        .map_err(|e| format!("h2 range send after goaway: {e}"))?
                }
                Err(err) => return Err(format!("h2 range send: {err}")),
            };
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
                    guard.tls_range.record_success(now, latency_ms, ttfb_ms);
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
                    let count = guard.tls_range.samples;
                    drop(guard);
                    let _ = range_count_tx.send(count);
                } else {
                    guard.tls_range.record_failure(
                        false,
                        true,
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
                    metrics.lock().unwrap().tls_range.record_failure(
                        false,
                        false,
                        format!("range probe error: {err}"),
                    );
                }
            }
            Err(_) => {
                if !stop.is_cancelled() {
                    persistent = None;
                    metrics.lock().unwrap().tls_range.record_failure(
                        true,
                        false,
                        "range probe timeout".into(),
                    );
                }
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_catalog_probe_loop(
    platform_sock: PathBuf,
    space: ItemSpaceKey,
    item_id: String,
    expected_hash: String,
    metrics: Arc<Mutex<SharedMetrics>>,
    uds_activity: Arc<Notify>,
    catalog_count_tx: watch::Sender<u64>,
    stop: CancellationToken,
) {
    let mut client: Option<Client> = None;
    let mut ticker = tokio::time::interval(Duration::from_millis(30));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    while !stop.is_cancelled() {
        tokio::select! {
            biased;
            _ = stop.cancelled() => break,
            _ = ticker.tick() => {}
        }
        if client.is_none() {
            match Client::unix(platform_sock.to_str().expect("utf8 platform sock")) {
                Ok(c) => client = Some(c),
                Err(e) => {
                    metrics.lock().unwrap().catalog_uds.record_failure(
                        false,
                        false,
                        format!("catalog client open: {e}"),
                    );
                    continue;
                }
            }
        }
        let started = Instant::now();
        metrics.lock().unwrap().catalog_uds.in_flight_started_at = Some(started);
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
        metrics.lock().unwrap().catalog_uds.in_flight_started_at = None;
        uds_activity.notify_waiters();
        match res {
            Ok(Ok(item)) => {
                let ok = item
                    .summary
                    .file
                    .as_ref()
                    .is_some_and(|f| f.hash == expected_hash);
                let mut guard = metrics.lock().unwrap();
                if ok {
                    guard
                        .catalog_uds
                        .record_success(now, latency_ms, latency_ms);
                    let count = guard.catalog_uds.samples;
                    drop(guard);
                    let _ = catalog_count_tx.send(count);
                } else {
                    guard.catalog_uds.record_failure(
                        false,
                        false,
                        "catalog item file hash mismatch".into(),
                    );
                }
            }
            Ok(Err(err)) => {
                if !stop.is_cancelled() {
                    if let Some(old) = client.take() {
                        old.close().await;
                    }
                    metrics.lock().unwrap().catalog_uds.record_failure(
                        false,
                        false,
                        format!("catalog probe error: {err}"),
                    );
                }
            }
            Err(_) => {
                if !stop.is_cancelled() {
                    if let Some(old) = client.take() {
                        old.close().await;
                    }
                    metrics.lock().unwrap().catalog_uds.record_failure(
                        true,
                        false,
                        "catalog probe timeout".into(),
                    );
                }
            }
        }
    }
    if let Some(c) = client.take() {
        c.close().await;
    }
}

fn build_lazy_management_client(management_sock: &PathBuf) -> rpc::UnixClient {
    let uri: http::Uri = "http://trove.management"
        .parse()
        .expect("constant authority");
    let connection = Http2Connection::lazy_unix(management_sock, uri.clone()).shared(16);
    api::ManagementServiceClient::new(
        connection,
        ClientConfig::new(uri)
            .with_default_max_message_size(rpc::MAX_CONTROL_BYTES * 2)
            .with_default_element_memory_limit(rpc::MAX_CONTROL_BYTES * 4),
    )
}

async fn run_management_probe_loop(
    management_sock: PathBuf,
    metrics: Arc<Mutex<SharedMetrics>>,
    uds_activity: Arc<Notify>,
    management_count_tx: watch::Sender<u64>,
    stop: CancellationToken,
) {
    let mut client: Option<rpc::UnixClient> = None;
    let mut ticker = tokio::time::interval(Duration::from_millis(35));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    while !stop.is_cancelled() {
        tokio::select! {
            biased;
            _ = stop.cancelled() => break,
            _ = ticker.tick() => {}
        }
        if client.is_none() {
            client = Some(build_lazy_management_client(&management_sock));
        }
        let started = Instant::now();
        metrics.lock().unwrap().management_uds.in_flight_started_at = Some(started);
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
        metrics.lock().unwrap().management_uds.in_flight_started_at = None;
        uds_activity.notify_waiters();
        match res {
            Ok(Ok(_)) => {
                let mut guard = metrics.lock().unwrap();
                guard
                    .management_uds
                    .record_success(now, latency_ms, latency_ms);
                let count = guard.management_uds.samples;
                drop(guard);
                let _ = management_count_tx.send(count);
            }
            Ok(Err(err)) => {
                if !stop.is_cancelled() {
                    client = None;
                    metrics.lock().unwrap().management_uds.record_failure(
                        false,
                        false,
                        format!("management probe error: {err}"),
                    );
                }
            }
            Err(_) => {
                if !stop.is_cancelled() {
                    client = None;
                    metrics.lock().unwrap().management_uds.record_failure(
                        true,
                        false,
                        "management probe timeout".into(),
                    );
                }
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_peer_sync_probe_loop(
    ingress_listen: SocketAddr,
    tls_cert_string: String,
    library_token: String,
    expected_node_id: String,
    space: ItemSpaceKey,
    metrics: Arc<Mutex<SharedMetrics>>,
    peer_sync_count_tx: watch::Sender<u64>,
    stop: CancellationToken,
) {
    let tls_url = format!("https://{ingress_listen}");
    let scope = PeerScope {
        app_id: space.app_id.clone(),
        workspace_id: space.workspace_id.clone(),
    };
    let mut client: Option<Client> = None;
    let mut last_version: u64 = 0;
    let mut step = 0u64;
    let mut ticker = tokio::time::interval(Duration::from_millis(40));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    while !stop.is_cancelled() {
        tokio::select! {
            biased;
            _ = stop.cancelled() => break,
            _ = ticker.tick() => {}
        }
        if client.is_none() {
            match Client::peer(&tls_url, &tls_cert_string, &library_token) {
                Ok(c) => client = Some(c),
                Err(e) => {
                    metrics.lock().unwrap().peer_sync.record_failure(
                        false,
                        false,
                        format!("peer sync client open: {e}"),
                    );
                    continue;
                }
            }
        }
        step = step.wrapping_add(1);
        let started = Instant::now();
        let outcome = tokio::time::timeout(PROBE_TIMEOUT, async {
            let c = client.as_ref().expect("peer sync client");
            if step % 2 == 1 {
                let ident = c
                    .peer_identity(scope.clone())
                    .await
                    .map_err(|e| format!("peer_identity: {e}"))?;
                if ident.node_id != expected_node_id {
                    return Err(format!(
                        "peer node_id mismatch: got {} expected {}",
                        ident.node_id, expected_node_id
                    ));
                }
            } else {
                let st = c
                    .item_state(space.clone())
                    .await
                    .map_err(|e| format!("item_state: {e}"))?;
                if st.head < last_version {
                    return Err(format!(
                        "peer item_state head regressed: {} < {last_version}",
                        st.head
                    ));
                }
                last_version = st.head;
            }
            Ok::<(), String>(())
        })
        .await;
        let now = Instant::now();
        let latency_ms = started.elapsed().as_millis() as u64;
        match outcome {
            Ok(Ok(())) => {
                let mut guard = metrics.lock().unwrap();
                guard.peer_sync.record_success(now, latency_ms, latency_ms);
                let count = guard.peer_sync.samples;
                drop(guard);
                let _ = peer_sync_count_tx.send(count);
            }
            Ok(Err(err)) => {
                if !stop.is_cancelled() {
                    if let Some(old) = client.take() {
                        old.close().await;
                    }
                    metrics.lock().unwrap().peer_sync.record_failure(
                        false,
                        false,
                        format!("peer_sync probe error: {err}"),
                    );
                }
            }
            Err(_) => {
                if !stop.is_cancelled() {
                    if let Some(old) = client.take() {
                        old.close().await;
                    }
                    metrics.lock().unwrap().peer_sync.record_failure(
                        true,
                        false,
                        "peer_sync probe timeout".into(),
                    );
                }
            }
        }
    }
    if let Some(c) = client.take() {
        c.close().await;
    }
}
