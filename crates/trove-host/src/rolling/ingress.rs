//! Stable L7 HTTP/2 + HTTP/1.1 TLS reverse proxy, client UDS forwarders, and
//! `SCM_RIGHTS` live-socket handoff for zero-drop host cutover and ingress self-replacement.

use super::common::{
    ManagedUnixSocket, ensure_private_dir, now_ms, read_frame, regular_or_missing,
    validate_safe_id, write_frame, write_json_atomic,
};
use bytes::{Buf, Bytes};
use http::{HeaderMap, HeaderValue, Request, Response, StatusCode, Uri, Version, header};
use http_body_util::Full;
use hyper::body::{Body, Frame, Incoming, SizeHint};
use hyper_util::{
    rt::{TokioExecutor, TokioIo},
    server::conn::auto as hyper_auto,
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, HashMap},
    convert::Infallible,
    fs, io,
    net::SocketAddr,
    os::unix::{
        io::{AsFd, BorrowedFd, OwnedFd},
        net::UnixStream as StdUnixStream,
    },
    path::{Path, PathBuf},
    pin::Pin,
    sync::{
        Arc, RwLock,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};
use tokio::{
    net::{TcpListener, TcpStream, UnixListener, UnixStream},
    sync::{Mutex as AsyncMutex, oneshot, watch},
};
use tokio_rustls::{
    TlsAcceptor, TlsConnector,
    rustls::{
        self,
        pki_types::{CertificateDer, PrivateKeyDer, ServerName, pem::PemObject},
    },
};
use tokio_util::sync::CancellationToken;

const TLS_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
const HANDOFF_MAX_PAYLOAD: usize = 256 * 1024;
const HANDOFF_MAX_FDS: usize = 8;
const HANDOFF_IO_TIMEOUT: Duration = Duration::from_secs(5);
const MAX_HOLD_MS: u64 = 180_000;
const HOLD_EXPIRED_FENCED_MESSAGE: &str = "cutover hold expired before switch; backend fenced";
const DEFAULT_CONTROL_SOCKET_NAME: &str = "ingress-control.sock";
const DEFAULT_HANDOFF_SOCKET_NAME: &str = "ingress-handoff.sock";
const DEFAULT_HANDOFF_CONTROL_SOCKET_NAME: &str = "ingress-handoff-control.sock";
const INSTANCE_CONTROL_SOCKET_PREFIX: &str = "ingress-instance-";
const STATE_FILE_NAME: &str = "ingress-state.json";
const COMMITTED_SLOT_FILE_NAME: &str = "committed-slot.json";

/// HTTP protocol preference for plaintext TCP backends.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BackendHttpProtocol {
    /// Mirror incoming request version (`HTTP/2` -> h2c, `HTTP/1.1` -> HTTP/1.1).
    #[default]
    Auto,
    Http1,
    Http2,
}

/// Upstream backend target for a host slot.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum BackendTarget {
    Tcp {
        addr: String,
        #[serde(default)]
        use_tls: bool,
        #[serde(default)]
        tls_server_name: Option<String>,
        #[serde(default)]
        protocol: BackendHttpProtocol,
    },
    Unix {
        path: PathBuf,
    },
}

/// Upstream endpoints served by one host slot (`blue` or `green`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SlotEndpoints {
    pub lan: BackendTarget,
    pub platform_socket: PathBuf,
    pub management_socket: PathBuf,
    #[serde(default)]
    pub account_pull_issuer: Option<BackendTarget>,
}

/// Configuration for an `Ingress` proxy instance.
#[derive(Clone)]
pub struct IngressConfig {
    pub listen: SocketAddr,
    pub account_pull_issuer_listen: Option<SocketAddr>,
    pub tls_cert_pem: Vec<u8>,
    pub tls_key_pem: Vec<u8>,
    pub backend_tls_ca_pem: Option<Vec<u8>>,
    pub slots_dir: PathBuf,
    /// Dedicated socket directory exposing ONLY least-privilege `platform.sock` to media analyzers.
    pub analyzer_sockets_dir: PathBuf,
    /// Dedicated socket directory exposing ONLY `management.sock` to local operators.
    pub client_sockets_dir: PathBuf,
    pub slots: BTreeMap<String, SlotEndpoints>,
    pub initial_slot: String,
    pub default_hold_ms: u64,
    pub drain_grace: Duration,
    pub control_socket: Option<PathBuf>,
    pub handoff_socket: Option<PathBuf>,
}

impl IngressConfig {
    pub fn control_socket_path(&self) -> PathBuf {
        self.control_socket
            .clone()
            .unwrap_or_else(|| self.slots_dir.join(DEFAULT_CONTROL_SOCKET_NAME))
    }

    pub fn handoff_socket_path(&self) -> PathBuf {
        self.handoff_socket
            .clone()
            .unwrap_or_else(|| self.slots_dir.join(DEFAULT_HANDOFF_SOCKET_NAME))
    }

    pub fn handoff_control_socket_path(&self) -> PathBuf {
        let handoff = self.handoff_socket_path();
        handoff
            .parent()
            .unwrap_or(&self.slots_dir)
            .join(DEFAULT_HANDOFF_CONTROL_SOCKET_NAME)
    }

    pub fn instance_control_socket_path(&self, instance_id: &str) -> PathBuf {
        self.slots_dir.join(format!(
            "{INSTANCE_CONTROL_SOCKET_PREFIX}{instance_id}.sock"
        ))
    }

    pub fn state_file_path(&self) -> PathBuf {
        self.slots_dir.join(STATE_FILE_NAME)
    }

    pub fn validate(&self) -> Result<(), IngressError> {
        if self.slots.is_empty() {
            return Err(IngressError::Invalid(
                "at least one backend slot is required".into(),
            ));
        }
        for slot_name in self.slots.keys() {
            validate_safe_id(slot_name, "slot name")?;
        }
        if !self.slots.contains_key(&self.initial_slot) {
            return Err(IngressError::Invalid(format!(
                "initial_slot '{}' is not configured in slots",
                self.initial_slot
            )));
        }
        if self.tls_cert_pem.is_empty() || self.tls_key_pem.is_empty() {
            return Err(IngressError::Invalid(
                "TLS certificate and private key PEM are required".into(),
            ));
        }
        if self.analyzer_sockets_dir.as_os_str().is_empty()
            || self.client_sockets_dir.as_os_str().is_empty()
        {
            return Err(IngressError::Invalid(
                "analyzer_sockets_dir and client_sockets_dir are required".into(),
            ));
        }
        if self.analyzer_sockets_dir == self.client_sockets_dir {
            return Err(IngressError::Invalid(
                "analyzer_sockets_dir and client_sockets_dir must be distinct directories".into(),
            ));
        }
        Ok(())
    }
}

/// Bound listener addresses reported when `Ingress` begins serving.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IngressBoundEndpoints {
    pub listen: SocketAddr,
    pub account_pull_issuer_listen: Option<SocketAddr>,
    pub platform_socket: PathBuf,
    pub management_socket: PathBuf,
    pub control_socket: PathBuf,
    pub instance_id: String,
    pub instance_control_socket: PathBuf,
}

/// Atomically persisted active-slot marker (`<slots_dir>/ingress-state.json`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PersistedIngressState {
    pub active_slot: String,
    pub updated_at_ms: i64,
}

/// Health and connection snapshot returned by `IngressRequest::Status`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IngressStatus {
    pub healthy: bool,
    pub active_slot: String,
    pub pid: u32,
    #[serde(default)]
    pub instance_id: String,
    #[serde(default)]
    pub instance_control_socket: PathBuf,
    pub inflight: usize,
    pub active_connections: usize,
    pub draining: bool,
    #[serde(default)]
    pub handed_off: bool,
    pub held: bool,
    #[serde(default)]
    pub expired_fenced: bool,
    #[serde(default)]
    pub last_stream_activity_ms: u64,
}

/// Result returned by `IngressRequest::Switch`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IngressSwitchResult {
    pub active_slot: String,
    pub switched: bool,
}

/// Result returned by `IngressRequest::HandoffFds`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IngressHandoffResult {
    pub handed_off: bool,
    pub fd_transferred: bool,
    pub active_slot: String,
}

/// Descriptor order metadata accompanying `SCM_RIGHTS` FD handoff.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum HandoffListenerKind {
    LanTcp,
    PlatformUnix { path: PathBuf },
    ManagementUnix { path: PathBuf },
    AccountPullIssuerTcp,
}

/// State transferred alongside live listening FDs during `Ingress` self-replacement.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IngressHandoffState {
    pub active_slot: String,
    pub slots: BTreeMap<String, SlotEndpoints>,
    pub listeners: Vec<HandoffListenerKind>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct HandoffAck {
    ok: bool,
    error: Option<String>,
}

/// Length-prefixed JSON RPC request accepted on `ingress-control.sock`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum IngressRequest {
    Status,
    Switch {
        slot: String,
        #[serde(default)]
        hold_ms: u64,
    },
    Hold {
        max_ms: u64,
    },
    ReleaseHold,
    HandoffFds {
        #[serde(default)]
        target_socket: Option<PathBuf>,
    },
}

/// Length-prefixed JSON RPC response returned on `ingress-control.sock`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum IngressResponse {
    Status(IngressStatus),
    Switch(IngressSwitchResult),
    Hold { held: bool },
    Handoff(IngressHandoffResult),
    Error { code: String, message: String },
}

/// Typed error returned by `Ingress` and `IngressClient`.
#[derive(Debug, thiserror::Error)]
pub enum IngressError {
    #[error("ingress RPC error ({code}): {message}")]
    Remote { code: String, message: String },
    #[error("invalid ingress configuration: {0}")]
    Invalid(String),
    #[error("TLS configuration failed: {0}")]
    Tls(String),
    #[error("ingress handoff failed: {0}")]
    Handoff(String),
    #[error("ingress I/O error: {0}")]
    Io(#[from] io::Error),
    #[error("ingress JSON error: {0}")]
    Json(#[from] serde_json::Error),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum EndpointKind {
    Lan,
    Platform,
    Management,
    AccountPullIssuer,
}

#[derive(Clone, Copy, Debug)]
struct HoldState {
    held: bool,
    expired_fenced: bool,
    generation: u64,
    deadline: Option<tokio::time::Instant>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum HoldWaitOutcome {
    Proceed,
    ExpiredFenced,
}

struct StreamActivity {
    started_at: tokio::time::Instant,
    stream_progress: AtomicU64,
    last_progress_elapsed_ms: AtomicU64,
    last_stream_activity_ms: AtomicU64,
}

impl StreamActivity {
    fn new() -> Self {
        Self {
            started_at: tokio::time::Instant::now(),
            stream_progress: AtomicU64::new(0),
            last_progress_elapsed_ms: AtomicU64::new(0),
            last_stream_activity_ms: AtomicU64::new(0),
        }
    }

    fn elapsed_ms(&self) -> u64 {
        u64::try_from(self.started_at.elapsed().as_millis()).unwrap_or(u64::MAX)
    }

    fn record(&self, bytes: u64) {
        if bytes == 0 {
            return;
        }
        let now_epoch_ms = u64::try_from(now_ms()).unwrap_or(0);
        self.last_stream_activity_ms
            .store(now_epoch_ms, Ordering::Release);
        self.last_progress_elapsed_ms
            .store(self.elapsed_ms(), Ordering::Release);
        self.stream_progress.fetch_add(bytes, Ordering::AcqRel);
    }

    fn progress(&self) -> u64 {
        self.stream_progress.load(Ordering::Acquire)
    }

    fn last_activity_ms(&self) -> u64 {
        self.last_stream_activity_ms.load(Ordering::Acquire)
    }

    fn since_last_progress(&self) -> Duration {
        let now = self.elapsed_ms();
        let last = self.last_progress_elapsed_ms.load(Ordering::Acquire);
        Duration::from_millis(now.saturating_sub(last))
    }
}

struct TrackedRequestBody {
    inner: Incoming,
    activity: Arc<StreamActivity>,
}

impl Body for TrackedRequestBody {
    type Data = Bytes;
    type Error = hyper::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let poll = Pin::new(&mut self.inner).poll_frame(cx);
        if let Poll::Ready(Some(Ok(ref frame))) = poll
            && let Some(data) = frame.data_ref()
            && !data.is_empty()
        {
            self.activity.record(data.len() as u64);
        }
        poll
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

struct SharedIngress {
    instance_id: String,
    instance_control_socket: PathBuf,
    state_file: PathBuf,
    default_handoff_socket: PathBuf,
    default_hold_ms: u64,
    slots: RwLock<BTreeMap<String, SlotEndpoints>>,
    active_slot: RwLock<String>,
    hold_tx: watch::Sender<HoldState>,
    ready_serving: AtomicBool,
    inflight: AtomicUsize,
    active_connections: AtomicUsize,
    draining: AtomicBool,
    handed_off: AtomicBool,
    activity: Arc<StreamActivity>,
    activity_tx: watch::Sender<u64>,
    activity_seq: AtomicU64,
    conn_graceful_stop: CancellationToken,
    tls_acceptor: TlsAcceptor,
    tls_connector: TlsConnector,
    h2_pool: AsyncMutex<
        HashMap<
            (String, EndpointKind),
            hyper::client::conn::http2::SendRequest<TrackedRequestBody>,
        >,
    >,
}

impl SharedIngress {
    fn status(&self) -> IngressStatus {
        let active_slot = self
            .active_slot
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let hold = *self.hold_tx.borrow();
        IngressStatus {
            healthy: self.ready_serving.load(Ordering::Acquire),
            active_slot,
            pid: std::process::id(),
            instance_id: self.instance_id.clone(),
            instance_control_socket: self.instance_control_socket.clone(),
            inflight: self.inflight.load(Ordering::Acquire),
            active_connections: self.active_connections.load(Ordering::Acquire),
            draining: self.draining.load(Ordering::Acquire),
            handed_off: self.handed_off.load(Ordering::Acquire),
            held: hold.held,
            expired_fenced: hold.expired_fenced,
            last_stream_activity_ms: self.activity.last_activity_ms(),
        }
    }

    fn record_stream_activity(&self, bytes: u64) {
        self.activity.record(bytes);
    }

    fn set_hold(self: &Arc<Self>, max_ms: u64) -> bool {
        let effective_ms = if max_ms == 0 {
            self.default_hold_ms.max(1)
        } else {
            max_ms
        };
        let clamped_ms = effective_ms.clamp(1, MAX_HOLD_MS);
        let deadline = tokio::time::Instant::now() + Duration::from_millis(clamped_ms);
        let mut generation = 0u64;
        self.hold_tx.send_modify(|state| {
            state.generation = state.generation.wrapping_add(1);
            generation = state.generation;
            state.held = true;
            state.expired_fenced = false;
            state.deadline = Some(deadline);
        });
        let shared = self.clone();
        tokio::spawn(async move {
            tokio::time::sleep_until(deadline).await;
            shared.expire_hold_if_generation(generation);
        });
        true
    }

    fn release_hold(&self) {
        self.hold_tx.send_modify(|state| {
            state.generation = state.generation.wrapping_add(1);
            state.held = false;
            state.expired_fenced = false;
            state.deadline = None;
        });
    }

    fn expire_hold_if_generation(&self, expected_gen: u64) {
        self.hold_tx.send_if_modified(|state| {
            if state.held && state.generation == expected_gen {
                state.generation = state.generation.wrapping_add(1);
                state.held = false;
                state.expired_fenced = true;
                state.deadline = None;
                true
            } else {
                false
            }
        });
    }

    async fn wait_for_hold_release(&self) -> HoldWaitOutcome {
        let mut rx = self.hold_tx.subscribe();
        loop {
            let snapshot = *rx.borrow_and_update();
            if snapshot.expired_fenced {
                return HoldWaitOutcome::ExpiredFenced;
            }
            if !snapshot.held {
                return HoldWaitOutcome::Proceed;
            }
            match snapshot.deadline {
                Some(deadline) => {
                    tokio::select! {
                        biased;
                        changed = rx.changed() => {
                            if changed.is_err() {
                                return HoldWaitOutcome::ExpiredFenced;
                            }
                        }
                        _ = tokio::time::sleep_until(deadline) => {
                            // Fail closed when the hold expires before Switch/ReleaseHold so
                            // queued requests are never forwarded back to a demoted backend.
                            self.expire_hold_if_generation(snapshot.generation);
                        }
                    }
                }
                None => {
                    if rx.changed().await.is_err() {
                        return HoldWaitOutcome::ExpiredFenced;
                    }
                }
            }
        }
    }

    async fn switch_slot(
        self: &Arc<Self>,
        slot: &str,
        hold_ms: u64,
    ) -> Result<IngressSwitchResult, IngressError> {
        validate_safe_id(slot, "slot name")?;
        {
            let slots = self.slots.read().unwrap_or_else(|e| e.into_inner());
            if !slots.contains_key(slot) {
                return Err(IngressError::Invalid(format!(
                    "unknown backend slot '{slot}'"
                )));
            }
        }
        let prev_hold = *self.hold_tx.borrow();
        let engaged_temp_hold = !prev_hold.held && !prev_hold.expired_fenced && hold_ms > 0;
        if engaged_temp_hold {
            self.set_hold(hold_ms);
        }
        // Evict cached upstream H2 handles on slot switch so newly promoted containers never
        // reuse pre-restart sockets and idle connections to the outgoing slot close cleanly,
        // while in-flight streams retain their active hyper connection driver until EOF.
        {
            let mut pool = self.h2_pool.lock().await;
            pool.clear();
        }
        let prev_slot = {
            let mut active = self.active_slot.write().unwrap_or_else(|e| e.into_inner());
            std::mem::replace(&mut *active, slot.to_owned())
        };
        if let Err(err) = write_json_atomic(
            &self.state_file,
            &PersistedIngressState {
                active_slot: slot.to_owned(),
                updated_at_ms: now_ms(),
            },
        ) {
            *self.active_slot.write().unwrap_or_else(|e| e.into_inner()) = prev_slot;
            if engaged_temp_hold {
                self.release_hold();
            }
            return Err(err.into());
        }
        self.release_hold();
        Ok(IngressSwitchResult {
            active_slot: slot.to_owned(),
            switched: true,
        })
    }

    fn active_target(&self, kind: EndpointKind) -> Result<(String, BackendTarget), IngressError> {
        let slot = self.active_slot.read().expect("active slot read").clone();
        let slots = self.slots.read().expect("slots read");
        let endpoints = slots
            .get(&slot)
            .ok_or_else(|| IngressError::Invalid(format!("active slot '{slot}' missing")))?;
        let target = match kind {
            EndpointKind::Lan => endpoints.lan.clone(),
            EndpointKind::Platform => BackendTarget::Unix {
                path: endpoints.platform_socket.clone(),
            },
            EndpointKind::Management => BackendTarget::Unix {
                path: endpoints.management_socket.clone(),
            },
            EndpointKind::AccountPullIssuer => {
                endpoints.account_pull_issuer.clone().ok_or_else(|| {
                    IngressError::Invalid(format!(
                        "slot '{slot}' has no account_pull_issuer backend"
                    ))
                })?
            }
        };
        Ok((slot, target))
    }

    fn enter_connection(self: &Arc<Self>) -> ConnectionGuard {
        self.active_connections.fetch_add(1, Ordering::AcqRel);
        ConnectionGuard {
            shared: self.clone(),
        }
    }

    fn enter_inflight(self: &Arc<Self>) -> InflightGuard {
        self.inflight.fetch_add(1, Ordering::AcqRel);
        InflightGuard {
            shared: self.clone(),
        }
    }

    fn maybe_notify_drained(&self) {
        if self.inflight.load(Ordering::Acquire) == 0
            && self.active_connections.load(Ordering::Acquire) == 0
        {
            let seq = self.activity_seq.fetch_add(1, Ordering::AcqRel) + 1;
            self.activity_tx.send_replace(seq);
        }
    }

    async fn wait_until_drained_activity_aware(&self, grace: Duration) {
        let mut rx = self.activity_tx.subscribe();
        let mut last_progress = self.activity.progress();
        let mut wait_budget = grace;
        loop {
            let drained = tokio::time::timeout(wait_budget, async {
                loop {
                    rx.borrow_and_update();
                    if self.inflight.load(Ordering::Acquire) == 0
                        && self.active_connections.load(Ordering::Acquire) == 0
                    {
                        break;
                    }
                    if rx.changed().await.is_err() {
                        break;
                    }
                }
            })
            .await
            .is_ok();
            if drained {
                return;
            }
            let active_conns = self.active_connections.load(Ordering::Acquire);
            let inflight = self.inflight.load(Ordering::Acquire);
            let now_progress = self.activity.progress();
            if (active_conns > 0 || inflight > 0) && now_progress != last_progress {
                // Existing streams are still forwarding bytes; extend graceful drain instead of
                // truncating live media/RPC streams at a fixed deadline.
                last_progress = now_progress;
                let since_last = self.activity.since_last_progress();
                if since_last < grace {
                    wait_budget = grace
                        .saturating_sub(since_last)
                        .max(Duration::from_millis(1));
                    continue;
                }
            }
            return;
        }
    }

    async fn get_or_connect_h2(
        &self,
        slot: &str,
        kind: EndpointKind,
        target: &BackendTarget,
    ) -> Result<hyper::client::conn::http2::SendRequest<TrackedRequestBody>, io::Error> {
        let key = (slot.to_owned(), kind);
        // Fast path: reuse an existing ready HTTP/2 multiplexed connection for this slot.
        if let Some(existing) = {
            let pool = self.h2_pool.lock().await;
            pool.get(&key).cloned()
        } && !existing.is_closed()
        {
            let mut candidate = existing;
            if candidate.ready().await.is_ok() {
                return Ok(candidate);
            }
        }

        // Slow path: open a fresh HTTP/2 connection to the backend slot.
        let sender = connect_h2_backend(target, &self.tls_connector).await?;
        let mut pool = self.h2_pool.lock().await;
        pool.insert(key, sender.clone());
        Ok(sender)
    }
}

struct ConnectionGuard {
    shared: Arc<SharedIngress>,
}

impl Drop for ConnectionGuard {
    fn drop(&mut self) {
        self.shared
            .active_connections
            .fetch_sub(1, Ordering::AcqRel);
        self.shared.maybe_notify_drained();
    }
}

struct InflightGuard {
    shared: Arc<SharedIngress>,
}

impl Drop for InflightGuard {
    fn drop(&mut self) {
        self.shared.inflight.fetch_sub(1, Ordering::AcqRel);
        self.shared.maybe_notify_drained();
    }
}

/// Zero-copy streaming body holding `InflightGuard` until EOF or cancellation.
struct TrackedBody<B> {
    inner: B,
    _guard: InflightGuard,
}

impl<B: Body + Unpin> Body for TrackedBody<B>
where
    B::Data: Buf,
{
    type Data = B::Data;
    type Error = B::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let poll = Pin::new(&mut self.inner).poll_frame(cx);
        if let Poll::Ready(Some(Ok(ref frame))) = poll
            && let Some(data) = frame.data_ref()
            && data.remaining() > 0
        {
            self._guard
                .shared
                .record_stream_activity(data.remaining() as u64);
        }
        poll
    }

    fn is_end_stream(&self) -> bool {
        self.inner.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
    }
}

enum ProxyBody {
    Upstream(TrackedBody<Incoming>),
    Full(Full<Bytes>),
}

impl Body for ProxyBody {
    type Data = Bytes;
    type Error = hyper::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        match self.get_mut() {
            Self::Upstream(body) => Pin::new(body).poll_frame(cx),
            Self::Full(body) => match Pin::new(body).poll_frame(cx) {
                Poll::Ready(Some(Ok(frame))) => Poll::Ready(Some(Ok(frame))),
                Poll::Ready(Some(Err(infallible))) => match infallible {},
                Poll::Ready(None) => Poll::Ready(None),
                Poll::Pending => Poll::Pending,
            },
        }
    }

    fn is_end_stream(&self) -> bool {
        match self {
            Self::Upstream(body) => body.is_end_stream(),
            Self::Full(body) => body.is_end_stream(),
        }
    }

    fn size_hint(&self) -> SizeHint {
        match self {
            Self::Upstream(body) => body.size_hint(),
            Self::Full(body) => body.size_hint(),
        }
    }
}

struct OwnedListeners {
    lan: TcpListener,
    platform: UnixListener,
    management: UnixListener,
    issuer: Option<TcpListener>,
    platform_guard: ManagedUnixSocket,
    management_guard: ManagedUnixSocket,
}

struct ActiveAcceptors {
    pause: CancellationToken,
    lan: tokio::task::JoinHandle<TcpListener>,
    platform: tokio::task::JoinHandle<UnixListener>,
    management: tokio::task::JoinHandle<UnixListener>,
    issuer: Option<tokio::task::JoinHandle<TcpListener>>,
    platform_guard: ManagedUnixSocket,
    management_guard: ManagedUnixSocket,
}

impl ActiveAcceptors {
    fn spawn(listeners: OwnedListeners, shared: Arc<SharedIngress>) -> Self {
        let pause = CancellationToken::new();
        let lan = tokio::spawn(run_tls_accept_loop(
            listeners.lan,
            EndpointKind::Lan,
            shared.clone(),
            pause.clone(),
        ));
        let platform = tokio::spawn(run_unix_accept_loop(
            listeners.platform,
            EndpointKind::Platform,
            shared.clone(),
            pause.clone(),
        ));
        let management = tokio::spawn(run_unix_accept_loop(
            listeners.management,
            EndpointKind::Management,
            shared.clone(),
            pause.clone(),
        ));
        let issuer = listeners.issuer.map(|listener| {
            tokio::spawn(run_tls_accept_loop(
                listener,
                EndpointKind::AccountPullIssuer,
                shared,
                pause.clone(),
            ))
        });
        Self {
            pause,
            lan,
            platform,
            management,
            issuer,
            platform_guard: listeners.platform_guard,
            management_guard: listeners.management_guard,
        }
    }

    fn arm_unlink(&self) {
        self.platform_guard.arm_unlink();
        self.management_guard.arm_unlink();
    }

    async fn reclaim(self) -> Result<OwnedListeners, IngressError> {
        self.pause.cancel();
        let lan = self
            .lan
            .await
            .map_err(|e| IngressError::Handoff(format!("lan accept task failed: {e}")))?;
        let platform = self
            .platform
            .await
            .map_err(|e| IngressError::Handoff(format!("platform accept task failed: {e}")))?;
        let management = self
            .management
            .await
            .map_err(|e| IngressError::Handoff(format!("management accept task failed: {e}")))?;
        let issuer = match self.issuer {
            Some(task) => Some(task.await.map_err(|e| {
                IngressError::Handoff(format!("account_pull_issuer accept task failed: {e}"))
            })?),
            None => None,
        };
        Ok(OwnedListeners {
            lan,
            platform,
            management,
            issuer,
            platform_guard: self.platform_guard,
            management_guard: self.management_guard,
        })
    }
}

/// Stable L7 TLS reverse proxy and UDS forwarder supporting hot `SCM_RIGHTS` self-replacement.
pub struct Ingress;

impl Ingress {
    /// Start a fresh `Ingress` instance binding external TLS and client UDS listeners directly.
    pub async fn serve(config: IngressConfig, stop: CancellationToken) -> Result<(), IngressError> {
        Self::serve_with_ready(config, None, stop).await
    }

    /// Start a fresh `Ingress` instance and optionally notify `ready` once all listeners are bound.
    pub async fn serve_with_ready(
        config: IngressConfig,
        ready: Option<oneshot::Sender<IngressBoundEndpoints>>,
        stop: CancellationToken,
    ) -> Result<(), IngressError> {
        config.validate()?;
        ensure_private_dir(&config.slots_dir)?;
        ensure_private_dir(&config.analyzer_sockets_dir)?;
        ensure_private_dir(&config.client_sockets_dir)?;

        let active_slot = load_or_initialize_active_slot(&config)?;
        let instance_id = uuid::Uuid::now_v7().to_string();
        let instance_control_path = config.instance_control_socket_path(&instance_id);
        let shared = build_shared_ingress(
            &config,
            active_slot,
            instance_id.clone(),
            instance_control_path.clone(),
            true,
        )?;

        let lan = TcpListener::bind(config.listen).await?;
        let lan_addr = lan.local_addr()?;
        let issuer = match config.account_pull_issuer_listen {
            Some(addr) => Some(TcpListener::bind(addr).await?),
            None => None,
        };
        let issuer_addr = issuer.as_ref().map(|l| l.local_addr()).transpose()?;

        let platform_path = config.analyzer_sockets_dir.join("platform.sock");
        let management_path = config.client_sockets_dir.join("management.sock");
        let (platform_guard, platform) = ManagedUnixSocket::bind(&platform_path)?;
        let (management_guard, management) = ManagedUnixSocket::bind(&management_path)?;

        let control_path = config.control_socket_path();
        let (control_guard, control_listener) = ManagedUnixSocket::bind(&control_path)?;
        let (instance_control_guard, instance_control_listener) =
            ManagedUnixSocket::bind(&instance_control_path)?;

        let listeners = OwnedListeners {
            lan,
            platform,
            management,
            issuer,
            platform_guard,
            management_guard,
        };
        let bound = IngressBoundEndpoints {
            listen: lan_addr,
            account_pull_issuer_listen: issuer_addr,
            platform_socket: platform_path,
            management_socket: management_path,
            control_socket: control_path,
            instance_id,
            instance_control_socket: instance_control_path,
        };

        let instance_control_stop = CancellationToken::new();
        let instance_control_task = tokio::spawn(serve_status_only_control_loop(
            instance_control_listener,
            instance_control_guard,
            shared.clone(),
            instance_control_stop.clone(),
        ));

        run_ingress_lifecycle(
            config,
            shared,
            listeners,
            control_guard,
            control_listener,
            instance_control_stop,
            instance_control_task,
            bound,
            ready,
            stop,
        )
        .await
    }

    /// Start a candidate `Ingress` instance in `--handoff-receive` mode.
    ///
    /// Listens only on `<handoff_socket>` until the previous `Ingress` transfers live
    /// listening FDs and active-slot state via `SCM_RIGHTS`, then immediately starts
    /// accepting with zero bind conflicts and zero dropped connections.
    pub async fn serve_handoff_receive(
        config: IngressConfig,
        handoff_ready: Option<oneshot::Sender<PathBuf>>,
        serving_ready: Option<oneshot::Sender<IngressBoundEndpoints>>,
        stop: CancellationToken,
    ) -> Result<(), IngressError> {
        config.validate()?;
        ensure_private_dir(&config.slots_dir)?;
        ensure_private_dir(&config.analyzer_sockets_dir)?;
        ensure_private_dir(&config.client_sockets_dir)?;

        // Reboot/crash recovery: if `committed-slot.json` is present and no live predecessor
        // ingress is listening on `ingress-control.sock`, bind listeners directly instead of
        // hanging forever waiting for a dead handoff sender.
        if let Some(recovered_slot) = try_reboot_recovery_slot(&config) {
            let mut recovered = config;
            recovered.initial_slot = recovered_slot;
            return Self::serve_with_ready(recovered, serving_ready, stop).await;
        }

        let instance_id = uuid::Uuid::now_v7().to_string();
        let instance_control_path = config.instance_control_socket_path(&instance_id);
        let shared = build_shared_ingress(
            &config,
            config.initial_slot.clone(),
            instance_id.clone(),
            instance_control_path.clone(),
            false,
        )?;

        let handoff_path = config.handoff_socket_path();
        let (handoff_guard, handoff_listener) = ManagedUnixSocket::bind(&handoff_path)?;
        let (instance_control_guard, instance_control_listener) =
            ManagedUnixSocket::bind(&instance_control_path)?;
        let handoff_control_path = config.handoff_control_socket_path();
        let (handoff_control_guard, handoff_control_listener) =
            ManagedUnixSocket::bind(&handoff_control_path)?;

        let instance_control_stop = CancellationToken::new();
        let instance_control_task = tokio::spawn(serve_status_only_control_loop(
            instance_control_listener,
            instance_control_guard,
            shared.clone(),
            instance_control_stop.clone(),
        ));
        let handoff_control_stop = CancellationToken::new();
        let handoff_control_task = tokio::spawn(serve_status_only_control_loop(
            handoff_control_listener,
            handoff_control_guard,
            shared.clone(),
            handoff_control_stop.clone(),
        ));

        if let Some(tx) = handoff_ready {
            let _ = tx.send(handoff_path.clone());
        }

        let handoff_phase: Result<Option<_>, IngressError> = async {
            let mut stream = tokio::select! {
                biased;
                _ = stop.cancelled() => return Ok(None),
                accepted = handoff_listener.accept() => accepted?.0,
            };

            let (payload, fds) = tokio::time::timeout(
                HANDOFF_IO_TIMEOUT,
                weft_host::unix::fd_passing::recv_fds_async(
                    &stream,
                    HANDOFF_MAX_PAYLOAD,
                    HANDOFF_MAX_FDS,
                ),
            )
            .await
            .map_err(|_| IngressError::Handoff("timed out receiving handoff FDs".into()))??;

            let adopted = adopt_handoff_listeners(&payload, fds);
            let (handoff_state, listeners) = match adopted {
                Ok(result) => result,
                Err(error) => {
                    let _ = write_frame(
                        &mut stream,
                        &HandoffAck {
                            ok: false,
                            error: Some(error.to_string()),
                        },
                    )
                    .await;
                    return Err(error);
                }
            };

            let mut merged_config = config.clone();
            merged_config.slots = handoff_state.slots.clone();
            merged_config.initial_slot = handoff_state.active_slot.clone();
            write_json_atomic(
                &merged_config.state_file_path(),
                &PersistedIngressState {
                    active_slot: handoff_state.active_slot.clone(),
                    updated_at_ms: now_ms(),
                },
            )?;

            *shared.slots.write().unwrap_or_else(|e| e.into_inner()) = handoff_state.slots;
            *shared
                .active_slot
                .write()
                .unwrap_or_else(|e| e.into_inner()) = handoff_state.active_slot;

            let lan_addr = listeners.lan.local_addr()?;
            let issuer_addr = listeners
                .issuer
                .as_ref()
                .map(|l| l.local_addr())
                .transpose()?;
            let platform_path = listeners.platform_guard.path().to_path_buf();
            let management_path = listeners.management_guard.path().to_path_buf();

            // Start accepting on all handed-off FDs BEFORE acknowledging so the old
            // instance can drop its listener copies with zero gap. Adopted socket guards
            // remain DISARMED until commit ACK succeeds so any pre-ACK failure preserves
            // the outgoing ingress's live socket paths!
            let acceptors = ActiveAcceptors::spawn(listeners, shared.clone());
            shared.ready_serving.store(true, Ordering::Release);

            if let Err(err) = write_frame(
                &mut stream,
                &HandoffAck {
                    ok: true,
                    error: None,
                },
            )
            .await
            {
                shared.ready_serving.store(false, Ordering::Release);
                acceptors.pause.cancel();
                return Err(err.into());
            }
            acceptors.arm_unlink();
            drop(stream);
            drop(handoff_listener);
            drop(handoff_guard);

            // Bind control socket (briefly retrying if taking over shared default ingress-control.sock).
            let control_path = merged_config.control_socket_path();
            let (control_guard, control_listener) = bind_control_socket_with_retry(
                &control_path,
                merged_config.control_socket.is_none(),
            )
            .await?;

            let bound = IngressBoundEndpoints {
                listen: lan_addr,
                account_pull_issuer_listen: issuer_addr,
                platform_socket: platform_path,
                management_socket: management_path,
                control_socket: control_path,
                instance_id,
                instance_control_socket: instance_control_path,
            };

            Ok(Some((
                merged_config,
                acceptors,
                control_guard,
                control_listener,
                bound,
            )))
        }
        .await;

        handoff_control_stop.cancel();
        let _ = handoff_control_task.await;

        let (merged_config, acceptors, control_guard, control_listener, bound) = match handoff_phase
        {
            Ok(Some(state)) => state,
            Ok(None) => {
                instance_control_stop.cancel();
                let _ = instance_control_task.await;
                return Ok(());
            }
            Err(error) => {
                instance_control_stop.cancel();
                let _ = instance_control_task.await;
                return Err(error);
            }
        };

        run_ingress_lifecycle_with_acceptors(
            merged_config,
            shared,
            acceptors,
            control_guard,
            control_listener,
            instance_control_stop,
            instance_control_task,
            bound,
            serving_ready,
            stop,
        )
        .await
    }
}

async fn bind_control_socket_with_retry(
    path: &Path,
    allow_takeover_retry: bool,
) -> Result<(ManagedUnixSocket, UnixListener), io::Error> {
    let attempts = if allow_takeover_retry { 200 } else { 1 };
    let mut last_err = None;
    for attempt in 0..attempts {
        match ManagedUnixSocket::bind(path) {
            Ok(pair) => return Ok(pair),
            Err(error) if allow_takeover_retry && error.kind() == io::ErrorKind::AddrInUse => {
                last_err = Some(error);
                if attempt + 1 < attempts {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }
            Err(error) => return Err(error),
        }
    }
    Err(last_err.unwrap_or_else(|| io::Error::new(io::ErrorKind::AddrInUse, "control socket busy")))
}

fn adopt_handoff_listeners(
    payload: &[u8],
    fds: Vec<OwnedFd>,
) -> Result<(IngressHandoffState, OwnedListeners), IngressError> {
    let state: IngressHandoffState = serde_json::from_slice(payload)?;
    if state.listeners.len() != fds.len() {
        return Err(IngressError::Handoff(format!(
            "descriptor count mismatch: metadata declared {}, received {}",
            state.listeners.len(),
            fds.len()
        )));
    }
    if !state.slots.contains_key(&state.active_slot) {
        return Err(IngressError::Handoff(format!(
            "handoff active_slot '{}' missing from slots map",
            state.active_slot
        )));
    }

    let mut lan = None;
    let mut platform = None;
    let mut management = None;
    let mut issuer = None;

    for (kind, fd) in state.listeners.iter().zip(fds) {
        match kind {
            HandoffListenerKind::LanTcp => {
                let std_tcp = std::net::TcpListener::from(fd);
                std_tcp.set_nonblocking(true)?;
                lan = Some(TcpListener::from_std(std_tcp)?);
            }
            HandoffListenerKind::PlatformUnix { path } => {
                let std_unix = std::os::unix::net::UnixListener::from(fd);
                std_unix.set_nonblocking(true)?;
                let guard = ManagedUnixSocket::adopt_existing(path.clone())?;
                platform = Some((guard, UnixListener::from_std(std_unix)?));
            }
            HandoffListenerKind::ManagementUnix { path } => {
                let std_unix = std::os::unix::net::UnixListener::from(fd);
                std_unix.set_nonblocking(true)?;
                let guard = ManagedUnixSocket::adopt_existing(path.clone())?;
                management = Some((guard, UnixListener::from_std(std_unix)?));
            }
            HandoffListenerKind::AccountPullIssuerTcp => {
                let std_tcp = std::net::TcpListener::from(fd);
                std_tcp.set_nonblocking(true)?;
                issuer = Some(TcpListener::from_std(std_tcp)?);
            }
        }
    }

    let lan = lan.ok_or_else(|| IngressError::Handoff("missing LanTcp listener FD".into()))?;
    let (platform_guard, platform) =
        platform.ok_or_else(|| IngressError::Handoff("missing PlatformUnix listener FD".into()))?;
    let (management_guard, management) = management
        .ok_or_else(|| IngressError::Handoff("missing ManagementUnix listener FD".into()))?;

    Ok((
        state,
        OwnedListeners {
            lan,
            platform,
            management,
            issuer,
            platform_guard,
            management_guard,
        },
    ))
}

#[allow(clippy::too_many_arguments)]
async fn run_ingress_lifecycle(
    config: IngressConfig,
    shared: Arc<SharedIngress>,
    listeners: OwnedListeners,
    control_guard: ManagedUnixSocket,
    control_listener: UnixListener,
    instance_control_stop: CancellationToken,
    instance_control_task: tokio::task::JoinHandle<()>,
    bound: IngressBoundEndpoints,
    ready: Option<oneshot::Sender<IngressBoundEndpoints>>,
    stop: CancellationToken,
) -> Result<(), IngressError> {
    let acceptors = ActiveAcceptors::spawn(listeners, shared.clone());
    run_ingress_lifecycle_with_acceptors(
        config,
        shared,
        acceptors,
        control_guard,
        control_listener,
        instance_control_stop,
        instance_control_task,
        bound,
        ready,
        stop,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn run_ingress_lifecycle_with_acceptors(
    config: IngressConfig,
    shared: Arc<SharedIngress>,
    acceptors: ActiveAcceptors,
    control_guard: ManagedUnixSocket,
    control_listener: UnixListener,
    instance_control_stop: CancellationToken,
    instance_control_task: tokio::task::JoinHandle<()>,
    bound: IngressBoundEndpoints,
    ready: Option<oneshot::Sender<IngressBoundEndpoints>>,
    stop: CancellationToken,
) -> Result<(), IngressError> {
    let acceptors_slot = Arc::new(AsyncMutex::new(Some(acceptors)));
    let handed_off_token = CancellationToken::new();
    let release_shared_control = config.control_socket.is_none();
    let control_stop = CancellationToken::new();

    let control_task = tokio::spawn(serve_control_loop(
        control_listener,
        control_guard,
        shared.clone(),
        acceptors_slot.clone(),
        handed_off_token.clone(),
        release_shared_control,
        control_stop.clone(),
    ));

    if let Some(tx) = ready {
        let _ = tx.send(bound);
    }

    let handed_off = tokio::select! {
        biased;
        _ = stop.cancelled() => false,
        _ = handed_off_token.cancelled() => true,
    };

    if !handed_off {
        // Normal shutdown: stop accepting new connections and close listeners.
        shared.draining.store(true, Ordering::Release);
        shared.release_hold();
        if let Some(active) = acceptors_slot.lock().await.take() {
            let _ = active.reclaim().await;
        }
        shared.conn_graceful_stop.cancel();
    }

    // Drain in-flight requests and connections cleanly while extending grace for actively
    // progressing streams. The private per-instance control socket stays alive throughout
    // this drain phase so deploy can observe outgoing counters without hitting the receiver.
    shared
        .wait_until_drained_activity_aware(config.drain_grace)
        .await;

    control_stop.cancel();
    let _ = control_task.await;
    instance_control_stop.cancel();
    let _ = instance_control_task.await;
    Ok(())
}

async fn serve_status_only_control_loop(
    listener: UnixListener,
    _guard: ManagedUnixSocket,
    shared: Arc<SharedIngress>,
    stop: CancellationToken,
) {
    let mut connections = tokio::task::JoinSet::new();
    loop {
        tokio::select! {
            biased;
            _ = stop.cancelled() => break,
            Some(_) = connections.join_next() => {},
            accepted = listener.accept() => {
                let (stream, _) = match accepted {
                    Ok(pair) => pair,
                    Err(_) => break,
                };
                let shared = shared.clone();
                let conn_stop = stop.clone();
                connections.spawn(async move {
                    handle_status_only_control_connection(stream, shared, conn_stop).await;
                });
            }
        }
    }
    drop(listener);
    drop(_guard);
    let _ = tokio::time::timeout(Duration::from_secs(2), async {
        while connections.join_next().await.is_some() {}
    })
    .await;
}

async fn handle_status_only_control_connection(
    mut stream: UnixStream,
    shared: Arc<SharedIngress>,
    stop: CancellationToken,
) {
    loop {
        let request = tokio::select! {
            biased;
            _ = stop.cancelled() => break,
            frame = read_frame::<IngressRequest>(&mut stream) => {
                match frame {
                    Ok(Some(req)) => req,
                    Ok(None) | Err(_) => break,
                }
            }
        };
        let response = match request {
            IngressRequest::Status => IngressResponse::Status(shared.status()),
            _ => IngressResponse::Error {
                code: "readonly".into(),
                message: "per-instance control socket only supports status queries".into(),
            },
        };
        if write_frame(&mut stream, &response).await.is_err() {
            break;
        }
    }
}

async fn serve_control_loop(
    listener: UnixListener,
    _guard: ManagedUnixSocket,
    shared: Arc<SharedIngress>,
    acceptors_slot: Arc<AsyncMutex<Option<ActiveAcceptors>>>,
    handed_off_token: CancellationToken,
    release_shared_control: bool,
    stop: CancellationToken,
) {
    let mut connections = tokio::task::JoinSet::new();
    let release_control = CancellationToken::new();
    loop {
        tokio::select! {
            biased;
            _ = stop.cancelled() => break,
            _ = release_control.cancelled() => break,
            Some(_) = connections.join_next() => {},
            accepted = listener.accept() => {
                let (stream, _) = match accepted {
                    Ok(pair) => pair,
                    Err(_) => break,
                };
                let shared = shared.clone();
                let acceptors_slot = acceptors_slot.clone();
                let handed_off_token = handed_off_token.clone();
                let release_control = release_control.clone();
                let conn_stop = stop.clone();
                connections.spawn(async move {
                    handle_control_connection(
                        stream,
                        shared,
                        acceptors_slot,
                        handed_off_token,
                        release_shared_control,
                        release_control,
                        conn_stop,
                    )
                    .await;
                });
            }
        }
    }
    drop(listener);
    drop(_guard);
    let _ = tokio::time::timeout(Duration::from_secs(2), async {
        while connections.join_next().await.is_some() {}
    })
    .await;
}

async fn handle_control_connection(
    mut stream: UnixStream,
    shared: Arc<SharedIngress>,
    acceptors_slot: Arc<AsyncMutex<Option<ActiveAcceptors>>>,
    handed_off_token: CancellationToken,
    release_shared_control: bool,
    release_control: CancellationToken,
    stop: CancellationToken,
) {
    loop {
        let request = tokio::select! {
            biased;
            _ = stop.cancelled() => break,
            frame = read_frame::<IngressRequest>(&mut stream) => {
                match frame {
                    Ok(Some(req)) => req,
                    Ok(None) | Err(_) => break,
                }
            }
        };

        let mut handed_off_now = false;
        let response = match request {
            IngressRequest::Status => IngressResponse::Status(shared.status()),
            IngressRequest::Switch { slot, hold_ms } => {
                match shared.switch_slot(&slot, hold_ms).await {
                    Ok(result) => IngressResponse::Switch(result),
                    Err(error) => IngressResponse::Error {
                        code: "invalid".into(),
                        message: error.to_string(),
                    },
                }
            }
            IngressRequest::Hold { max_ms } => {
                let held = shared.set_hold(max_ms);
                IngressResponse::Hold { held }
            }
            IngressRequest::ReleaseHold => {
                shared.release_hold();
                IngressResponse::Hold { held: false }
            }
            IngressRequest::HandoffFds { target_socket } => {
                let target = target_socket.unwrap_or_else(|| shared.default_handoff_socket.clone());
                match perform_fd_handoff(&target, &shared, &acceptors_slot).await {
                    Ok(result) => {
                        handed_off_now = true;
                        // Finalize control-socket release & lifecycle drain BEFORE writing
                        // the JSON reply so a disconnected or slow control client can NEVER
                        // leave the outgoing ingress holding `ingress-control.sock`!
                        if release_shared_control {
                            release_control.cancel();
                        }
                        handed_off_token.cancel();
                        IngressResponse::Handoff(result)
                    }
                    Err(error) => IngressResponse::Error {
                        code: "handoff_failed".into(),
                        message: error.to_string(),
                    },
                }
            }
        };

        if write_frame(&mut stream, &response).await.is_err() {
            break;
        }

        if handed_off_now && release_shared_control {
            break;
        }
    }
}

async fn perform_fd_handoff(
    target_socket: &Path,
    shared: &Arc<SharedIngress>,
    acceptors_slot: &Arc<AsyncMutex<Option<ActiveAcceptors>>>,
) -> Result<IngressHandoffResult, IngressError> {
    let mut slot_guard = acceptors_slot.lock().await;
    if slot_guard.is_none() || shared.draining.load(Ordering::Acquire) {
        return Err(IngressError::Handoff(
            "ingress has already handed off or is draining".into(),
        ));
    }

    // Connect to ingress-next BEFORE stopping accept loops so a failed connect causes zero pause.
    let mut handoff_stream = UnixStream::connect(target_socket).await.map_err(|e| {
        IngressError::Handoff(format!(
            "failed to connect to handoff socket {}: {e}",
            target_socket.display()
        ))
    })?;

    let active = slot_guard
        .take()
        .ok_or_else(|| IngressError::Handoff("no active listeners available".into()))?;
    let listeners = active.reclaim().await?;

    let active_slot = shared.active_slot.read().expect("active slot read").clone();
    let slots = shared.slots.read().expect("slots read").clone();

    let mut listener_kinds = vec![
        HandoffListenerKind::LanTcp,
        HandoffListenerKind::PlatformUnix {
            path: listeners.platform_guard.path().to_path_buf(),
        },
        HandoffListenerKind::ManagementUnix {
            path: listeners.management_guard.path().to_path_buf(),
        },
    ];
    let mut borrowed_fds: Vec<BorrowedFd<'_>> = vec![
        listeners.lan.as_fd(),
        listeners.platform.as_fd(),
        listeners.management.as_fd(),
    ];
    if let Some(ref issuer) = listeners.issuer {
        listener_kinds.push(HandoffListenerKind::AccountPullIssuerTcp);
        borrowed_fds.push(issuer.as_fd());
    }

    let payload = serde_json::to_vec(&IngressHandoffState {
        active_slot: active_slot.clone(),
        slots,
        listeners: listener_kinds,
    })?;

    let send_and_ack = async {
        tokio::time::timeout(
            HANDOFF_IO_TIMEOUT,
            weft_host::unix::fd_passing::send_fds_async(&handoff_stream, &payload, &borrowed_fds),
        )
        .await
        .map_err(|_| IngressError::Handoff("timed out sending handoff FDs".into()))??;

        let ack: HandoffAck = tokio::time::timeout(
            HANDOFF_IO_TIMEOUT,
            read_frame::<HandoffAck>(&mut handoff_stream),
        )
        .await
        .map_err(|_| IngressError::Handoff("timed out waiting for handoff ACK".into()))??
        .ok_or_else(|| IngressError::Handoff("handoff peer closed without ACK".into()))?;
        if !ack.ok {
            return Err(IngressError::Handoff(
                ack.error
                    .unwrap_or_else(|| "handoff rejected by candidate".into()),
            ));
        }
        Ok(())
    }
    .await;

    if let Err(error) = send_and_ack {
        // Restore accept loops immediately so old ingress continues serving with zero lost FDs.
        *slot_guard = Some(ActiveAcceptors::spawn(listeners, shared.clone()));
        return Err(error);
    }

    // Candidate adopted all listening FDs and began accepting. Disarm UDS unlink guards so
    // old ingress never removes client socket paths owned by ingress-next!
    listeners.platform_guard.disarm_unlink();
    listeners.management_guard.disarm_unlink();
    drop(listeners);

    shared.handed_off.store(true, Ordering::Release);
    shared.draining.store(true, Ordering::Release);
    shared.release_hold();
    shared.conn_graceful_stop.cancel();

    Ok(IngressHandoffResult {
        handed_off: true,
        fd_transferred: true,
        active_slot,
    })
}

async fn run_tls_accept_loop(
    listener: TcpListener,
    kind: EndpointKind,
    shared: Arc<SharedIngress>,
    pause: CancellationToken,
) -> TcpListener {
    loop {
        tokio::select! {
            biased;
            _ = pause.cancelled() => return listener,
            accepted = listener.accept() => {
                let (tcp, _) = match accepted {
                    Ok(pair) => pair,
                    Err(_) => continue,
                };
                let _ = tcp.set_nodelay(true);
                let shared = shared.clone();
                tokio::spawn(async move {
                    let _conn_guard = shared.enter_connection();
                    let tls = match tokio::time::timeout(
                        TLS_HANDSHAKE_TIMEOUT,
                        shared.tls_acceptor.accept(tcp),
                    )
                    .await
                    {
                        Ok(Ok(stream)) => stream,
                        _ => return,
                    };
                    let svc_shared = shared.clone();
                    let first_req_seen = CancellationToken::new();
                    let svc_first_req = first_req_seen.clone();
                    let service = hyper::service::service_fn(move |req: Request<Incoming>| {
                        svc_first_req.cancel();
                        let shared = svc_shared.clone();
                        async move {
                            Ok::<_, Infallible>(proxy_request(req, kind, shared).await)
                        }
                    });
                    let builder = hyper_auto::Builder::new(TokioExecutor::new());
                    let conn = builder.serve_connection(TokioIo::new(tls), service);
                    tokio::pin!(conn);
                    tokio::select! {
                        _ = &mut conn => {},
                        _ = shared.conn_graceful_stop.cancelled() => {
                            // Allow a freshly accepted connection that completed TLS right as
                            // handoff fired a brief window to deliver its first request before
                            // issuing GOAWAY(last_stream_id=0); already-used keep-alive
                            // connections begin graceful shutdown immediately.
                            if !first_req_seen.is_cancelled() {
                                let wait_first = tokio::time::sleep(Duration::from_millis(200));
                                tokio::pin!(wait_first);
                                tokio::select! {
                                    _ = &mut conn => return,
                                    _ = first_req_seen.cancelled() => {}
                                    _ = &mut wait_first => {}
                                }
                            }
                            conn.as_mut().graceful_shutdown();
                            let _ = conn.await;
                        }
                    }
                });
            }
        }
    }
}

async fn run_unix_accept_loop(
    listener: UnixListener,
    kind: EndpointKind,
    shared: Arc<SharedIngress>,
    pause: CancellationToken,
) -> UnixListener {
    loop {
        tokio::select! {
            biased;
            _ = pause.cancelled() => return listener,
            accepted = listener.accept() => {
                let (stream, _) = match accepted {
                    Ok(pair) => pair,
                    Err(_) => continue,
                };
                let shared = shared.clone();
                tokio::spawn(async move {
                    let _conn_guard = shared.enter_connection();
                    let svc_shared = shared.clone();
                    let first_req_seen = CancellationToken::new();
                    let svc_first_req = first_req_seen.clone();
                    let service = hyper::service::service_fn(move |req: Request<Incoming>| {
                        svc_first_req.cancel();
                        let shared = svc_shared.clone();
                        async move {
                            Ok::<_, Infallible>(proxy_request(req, kind, shared).await)
                        }
                    });
                    let builder = hyper::server::conn::http2::Builder::new(TokioExecutor::new());
                    let conn = builder.serve_connection(TokioIo::new(stream), service);
                    tokio::pin!(conn);
                    tokio::select! {
                        _ = &mut conn => {},
                        _ = shared.conn_graceful_stop.cancelled() => {
                            if !first_req_seen.is_cancelled() {
                                let wait_first = tokio::time::sleep(Duration::from_millis(200));
                                tokio::pin!(wait_first);
                                tokio::select! {
                                    _ = &mut conn => return,
                                    _ = first_req_seen.cancelled() => {}
                                    _ = &mut wait_first => {}
                                }
                            }
                            conn.as_mut().graceful_shutdown();
                            let _ = conn.await;
                        }
                    }
                });
            }
        }
    }
}

async fn proxy_request(
    req: Request<Incoming>,
    kind: EndpointKind,
    shared: Arc<SharedIngress>,
) -> Response<ProxyBody> {
    let inflight_guard = shared.enter_inflight();

    // Wait on bounded cutover hold barrier if currently active; fail closed if the hold expired.
    if shared.wait_for_hold_release().await == HoldWaitOutcome::ExpiredFenced {
        return hold_expired_response(kind, req.headers());
    }

    let (slot, target) = match shared.active_target(kind) {
        Ok(pair) => pair,
        Err(error) => {
            return error_response(StatusCode::SERVICE_UNAVAILABLE, error.to_string());
        }
    };

    let incoming_version = req.version();
    match forward_to_backend(req, &slot, kind, &target, &shared).await {
        Ok(mut response) => {
            sanitize_response_headers(response.headers_mut(), incoming_version);
            let (parts, body) = response.into_parts();
            Response::from_parts(
                parts,
                ProxyBody::Upstream(TrackedBody {
                    inner: body,
                    _guard: inflight_guard,
                }),
            )
        }
        Err(error) => error_response(StatusCode::BAD_GATEWAY, error.to_string()),
    }
}

async fn forward_to_backend(
    req: Request<Incoming>,
    slot: &str,
    kind: EndpointKind,
    target: &BackendTarget,
    shared: &SharedIngress,
) -> Result<Response<Incoming>, io::Error> {
    let mut req = req.map(|inner| TrackedRequestBody {
        inner,
        activity: shared.activity.clone(),
    });
    let use_h2 = match target {
        BackendTarget::Unix { .. } => true,
        BackendTarget::Tcp {
            use_tls: true,
            protocol,
            ..
        } => match protocol {
            BackendHttpProtocol::Http1 => false,
            BackendHttpProtocol::Http2 | BackendHttpProtocol::Auto => true,
        },
        BackendTarget::Tcp {
            use_tls: false,
            protocol,
            ..
        } => match protocol {
            BackendHttpProtocol::Http2 => true,
            BackendHttpProtocol::Http1 => false,
            BackendHttpProtocol::Auto => req.version() == Version::HTTP_2,
        },
    };

    if use_h2 {
        // For TLS TCP backends with Auto, ALPN decides if the server only speaks HTTP/1.1.
        if let BackendTarget::Tcp {
            addr,
            use_tls: true,
            tls_server_name,
            protocol: BackendHttpProtocol::Auto,
        } = target
        {
            // Fast path: reuse cached H2 connection if already established for this slot.
            let key = (slot.to_owned(), kind);
            if let Some(mut sender) = {
                let pool = shared.h2_pool.lock().await;
                pool.get(&key).cloned()
            } && !sender.is_closed()
                && sender.ready().await.is_ok()
            {
                prepare_h2_request(&mut req, target)?;
                return sender.send_request(req).await.map_err(io::Error::other);
            }

            let tls_stream =
                connect_tls_tcp(addr, tls_server_name.as_deref(), &shared.tls_connector).await?;
            let negotiated_h2 = tls_stream.get_ref().1.alpn_protocol() == Some(b"h2");
            if negotiated_h2 {
                let (mut sender, conn) = hyper::client::conn::http2::handshake(
                    TokioExecutor::new(),
                    TokioIo::new(tls_stream),
                )
                .await
                .map_err(io::Error::other)?;
                tokio::spawn(async move {
                    let _ = conn.await;
                });
                shared.h2_pool.lock().await.insert(key, sender.clone());
                sender.ready().await.map_err(io::Error::other)?;
                prepare_h2_request(&mut req, target)?;
                return sender.send_request(req).await.map_err(io::Error::other);
            } else {
                let (mut sender, conn) =
                    hyper::client::conn::http1::handshake(TokioIo::new(tls_stream))
                        .await
                        .map_err(io::Error::other)?;
                tokio::spawn(async move {
                    let _ = conn.await;
                });
                sender.ready().await.map_err(io::Error::other)?;
                prepare_h1_request(&mut req, target)?;
                return sender.send_request(req).await.map_err(io::Error::other);
            }
        }

        let mut sender = shared.get_or_connect_h2(slot, kind, target).await?;
        prepare_h2_request(&mut req, target)?;
        sender.send_request(req).await.map_err(io::Error::other)
    } else {
        match target {
            BackendTarget::Tcp {
                addr,
                use_tls: true,
                tls_server_name,
                ..
            } => {
                let tls_stream =
                    connect_tls_tcp(addr, tls_server_name.as_deref(), &shared.tls_connector)
                        .await?;
                let (mut sender, conn) =
                    hyper::client::conn::http1::handshake(TokioIo::new(tls_stream))
                        .await
                        .map_err(io::Error::other)?;
                tokio::spawn(async move {
                    let _ = conn.await;
                });
                sender.ready().await.map_err(io::Error::other)?;
                prepare_h1_request(&mut req, target)?;
                sender.send_request(req).await.map_err(io::Error::other)
            }
            BackendTarget::Tcp {
                addr,
                use_tls: false,
                ..
            } => {
                let tcp = TcpStream::connect(addr).await?;
                let _ = tcp.set_nodelay(true);
                let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(tcp))
                    .await
                    .map_err(io::Error::other)?;
                tokio::spawn(async move {
                    let _ = conn.await;
                });
                sender.ready().await.map_err(io::Error::other)?;
                prepare_h1_request(&mut req, target)?;
                sender.send_request(req).await.map_err(io::Error::other)
            }
            BackendTarget::Unix { path } => {
                let unix = UnixStream::connect(path).await?;
                let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(unix))
                    .await
                    .map_err(io::Error::other)?;
                tokio::spawn(async move {
                    let _ = conn.await;
                });
                sender.ready().await.map_err(io::Error::other)?;
                prepare_h1_request(&mut req, target)?;
                sender.send_request(req).await.map_err(io::Error::other)
            }
        }
    }
}

async fn connect_h2_backend(
    target: &BackendTarget,
    tls_connector: &TlsConnector,
) -> Result<hyper::client::conn::http2::SendRequest<TrackedRequestBody>, io::Error> {
    match target {
        BackendTarget::Unix { path } => {
            let stream = UnixStream::connect(path).await?;
            let (mut sender, conn) =
                hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(stream))
                    .await
                    .map_err(io::Error::other)?;
            tokio::spawn(async move {
                let _ = conn.await;
            });
            sender.ready().await.map_err(io::Error::other)?;
            Ok(sender)
        }
        BackendTarget::Tcp {
            addr,
            use_tls: false,
            ..
        } => {
            let tcp = TcpStream::connect(addr).await?;
            let _ = tcp.set_nodelay(true);
            let (mut sender, conn) =
                hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(tcp))
                    .await
                    .map_err(io::Error::other)?;
            tokio::spawn(async move {
                let _ = conn.await;
            });
            sender.ready().await.map_err(io::Error::other)?;
            Ok(sender)
        }
        BackendTarget::Tcp {
            addr,
            use_tls: true,
            tls_server_name,
            ..
        } => {
            let tls_stream =
                connect_tls_tcp(addr, tls_server_name.as_deref(), tls_connector).await?;
            let (mut sender, conn) = hyper::client::conn::http2::handshake(
                TokioExecutor::new(),
                TokioIo::new(tls_stream),
            )
            .await
            .map_err(io::Error::other)?;
            tokio::spawn(async move {
                let _ = conn.await;
            });
            sender.ready().await.map_err(io::Error::other)?;
            Ok(sender)
        }
    }
}

async fn connect_tls_tcp(
    addr: &str,
    tls_server_name: Option<&str>,
    connector: &TlsConnector,
) -> Result<tokio_rustls::client::TlsStream<TcpStream>, io::Error> {
    let tcp = TcpStream::connect(addr).await?;
    let _ = tcp.set_nodelay(true);
    let host_owned = match tls_server_name {
        Some(name) => name.to_owned(),
        None => extract_host(addr),
    };
    let server_name = ServerName::try_from(host_owned)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "invalid TLS server name"))?;
    connector.connect(server_name, tcp).await
}

fn extract_host(addr: &str) -> String {
    if let Some(stripped) = addr.strip_prefix('[')
        && let Some((host, _)) = stripped.split_once(']')
    {
        return host.to_owned();
    }
    addr.rsplit_once(':')
        .map(|(h, _)| h.to_owned())
        .unwrap_or_else(|| addr.to_owned())
}

fn strip_hop_by_hop_request_headers(headers: &mut HeaderMap, target_h2: bool) {
    // Remove headers listed in Connection before removing Connection itself.
    let extra: Vec<String> = headers
        .get_all(header::CONNECTION)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|s| s.split(','))
        .map(|token| token.trim().to_ascii_lowercase())
        .filter(|token| !token.is_empty())
        .collect();
    for name in extra {
        if let Ok(hdr) = header::HeaderName::from_bytes(name.as_bytes()) {
            headers.remove(hdr);
        }
    }
    headers.remove(header::CONNECTION);
    headers.remove("keep-alive");
    headers.remove("proxy-connection");
    headers.remove(header::UPGRADE);
    if target_h2 {
        headers.remove(header::TRANSFER_ENCODING);
        let keep_te = headers
            .get(header::TE)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.eq_ignore_ascii_case("trailers"));
        if !keep_te {
            headers.remove(header::TE);
        }
    }
}

fn sanitize_response_headers(headers: &mut HeaderMap, client_version: Version) {
    let extra: Vec<String> = headers
        .get_all(header::CONNECTION)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|s| s.split(','))
        .map(|token| token.trim().to_ascii_lowercase())
        .filter(|token| !token.is_empty())
        .collect();
    for name in extra {
        if let Ok(hdr) = header::HeaderName::from_bytes(name.as_bytes()) {
            headers.remove(hdr);
        }
    }
    headers.remove(header::CONNECTION);
    headers.remove("keep-alive");
    headers.remove("proxy-connection");
    headers.remove(header::UPGRADE);
    if client_version == Version::HTTP_2 {
        headers.remove(header::TRANSFER_ENCODING);
    }
}

fn prepare_h2_request<B>(req: &mut Request<B>, target: &BackendTarget) -> io::Result<()> {
    let host_header = req
        .headers()
        .get(header::HOST)
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    strip_hop_by_hop_request_headers(req.headers_mut(), true);
    req.headers_mut().remove(header::HOST);

    let scheme = match target {
        BackendTarget::Tcp { use_tls: true, .. } => "https",
        _ => "http",
    };
    let authority = req
        .uri()
        .authority()
        .map(|a| a.as_str().to_owned())
        .or(host_header)
        .unwrap_or_else(|| match target {
            BackendTarget::Tcp { addr, .. } => addr.clone(),
            BackendTarget::Unix { .. } => "localhost".to_owned(),
        });
    let path_and_query = req
        .uri()
        .path_and_query()
        .map(|pq| pq.as_str())
        .unwrap_or("/");
    let uri = Uri::builder()
        .scheme(scheme)
        .authority(authority.as_str())
        .path_and_query(path_and_query)
        .build()
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
    *req.uri_mut() = uri;
    *req.version_mut() = Version::HTTP_2;
    Ok(())
}

fn prepare_h1_request<B>(req: &mut Request<B>, target: &BackendTarget) -> io::Result<()> {
    let authority = req.uri().authority().map(|a| a.as_str().to_owned());
    strip_hop_by_hop_request_headers(req.headers_mut(), false);
    if !req.headers().contains_key(header::HOST) {
        let host = authority.unwrap_or_else(|| match target {
            BackendTarget::Tcp { addr, .. } => addr.clone(),
            BackendTarget::Unix { .. } => "localhost".to_owned(),
        });
        let value = HeaderValue::from_str(&host)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
        req.headers_mut().insert(header::HOST, value);
    }
    let path_and_query = req
        .uri()
        .path_and_query()
        .map(|pq| pq.as_str())
        .unwrap_or("/");
    let uri: Uri = path_and_query
        .parse()
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
    *req.uri_mut() = uri;
    *req.version_mut() = Version::HTTP_11;
    Ok(())
}

fn is_connect_request(headers: &HeaderMap) -> bool {
    if headers.contains_key("connect-protocol-version") {
        return true;
    }
    headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|ct| {
            let media = ct.split(';').next().unwrap_or("").trim();
            media.eq_ignore_ascii_case("application/proto")
                || media.eq_ignore_ascii_case("application/json")
                || media
                    .to_ascii_lowercase()
                    .starts_with("application/connect+")
        })
}

fn hold_expired_response(kind: EndpointKind, req_headers: &HeaderMap) -> Response<ProxyBody> {
    if matches!(kind, EndpointKind::Platform | EndpointKind::Management)
        || is_connect_request(req_headers)
    {
        let body = serde_json::json!({
            "code": "unavailable",
            "message": HOLD_EXPIRED_FENCED_MESSAGE,
        })
        .to_string();
        let mut response = Response::new(ProxyBody::Full(Full::new(Bytes::from(body))));
        *response.status_mut() = StatusCode::SERVICE_UNAVAILABLE;
        response.headers_mut().insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        response
    } else {
        error_response(
            StatusCode::SERVICE_UNAVAILABLE,
            HOLD_EXPIRED_FENCED_MESSAGE.to_owned(),
        )
    }
}

fn error_response(status: StatusCode, message: String) -> Response<ProxyBody> {
    let mut response = Response::new(ProxyBody::Full(Full::new(Bytes::from(message))));
    *response.status_mut() = status;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    response
}

#[derive(Deserialize)]
struct CommittedSlotMarker {
    active_slot: String,
    #[serde(default)]
    active_ingress: Option<String>,
}

fn try_reboot_recovery_slot(config: &IngressConfig) -> Option<String> {
    let committed_path = config.slots_dir.join(COMMITTED_SLOT_FILE_NAME);
    if regular_or_missing(&committed_path).is_err() || !committed_path.exists() {
        return None;
    }
    let bytes = fs::read(&committed_path).ok()?;
    let committed: CommittedSlotMarker = serde_json::from_slice(&bytes).ok()?;
    if !config.slots.contains_key(&committed.active_slot) {
        return None;
    }
    if let Ok(svc_name) = std::env::var("TROVE_INGRESS_SERVICE") {
        let trimmed = svc_name.trim();
        if !trimmed.is_empty() && committed.active_ingress.as_deref() != Some(trimmed) {
            return None;
        }
    }
    let control_path = config.control_socket_path();
    match StdUnixStream::connect(&control_path) {
        Ok(_) => None, // Live predecessor ingress is running; wait for SCM_RIGHTS handoff.
        Err(err)
            if matches!(
                err.kind(),
                io::ErrorKind::NotFound | io::ErrorKind::ConnectionRefused
            ) =>
        {
            Some(committed.active_slot)
        }
        Err(_) => None,
    }
}

fn load_or_initialize_active_slot(config: &IngressConfig) -> Result<String, IngressError> {
    let state_path = config.state_file_path();
    if let Ok(bytes) = fs::read(&state_path)
        && let Ok(persisted) = serde_json::from_slice::<PersistedIngressState>(&bytes)
        && config.slots.contains_key(&persisted.active_slot)
    {
        return Ok(persisted.active_slot);
    }
    write_json_atomic(
        &state_path,
        &PersistedIngressState {
            active_slot: config.initial_slot.clone(),
            updated_at_ms: now_ms(),
        },
    )?;
    Ok(config.initial_slot.clone())
}

fn build_shared_ingress(
    config: &IngressConfig,
    active_slot: String,
    instance_id: String,
    instance_control_socket: PathBuf,
    ready_serving: bool,
) -> Result<Arc<SharedIngress>, IngressError> {
    let tls_acceptor = build_tls_acceptor(&config.tls_cert_pem, &config.tls_key_pem)?;
    let ca_pem = config
        .backend_tls_ca_pem
        .as_deref()
        .unwrap_or(&config.tls_cert_pem);
    let tls_connector = build_tls_connector(ca_pem)?;
    let (hold_tx, _) = watch::channel(HoldState {
        held: false,
        expired_fenced: false,
        generation: 0,
        deadline: None,
    });
    let (activity_tx, _) = watch::channel(0u64);
    Ok(Arc::new(SharedIngress {
        instance_id,
        instance_control_socket,
        state_file: config.state_file_path(),
        default_handoff_socket: config.handoff_socket_path(),
        default_hold_ms: config.default_hold_ms.max(1),
        slots: RwLock::new(config.slots.clone()),
        active_slot: RwLock::new(active_slot),
        hold_tx,
        ready_serving: AtomicBool::new(ready_serving),
        inflight: AtomicUsize::new(0),
        active_connections: AtomicUsize::new(0),
        draining: AtomicBool::new(false),
        handed_off: AtomicBool::new(false),
        activity: Arc::new(StreamActivity::new()),
        activity_tx,
        activity_seq: AtomicU64::new(0),
        conn_graceful_stop: CancellationToken::new(),
        tls_acceptor,
        tls_connector,
        h2_pool: AsyncMutex::new(HashMap::new()),
    }))
}

fn build_tls_acceptor(cert_pem: &[u8], key_pem: &[u8]) -> Result<TlsAcceptor, IngressError> {
    let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(cert_pem)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| IngressError::Tls("invalid TLS certificate PEM".into()))?;
    if certs.is_empty() {
        return Err(IngressError::Tls("TLS certificate PEM is empty".into()));
    }
    let key = PrivateKeyDer::from_pem_slice(key_pem)
        .map_err(|_| IngressError::Tls("invalid TLS private key PEM".into()))?;
    #[allow(deprecated)]
    let provider = rustls::crypto::ring::default_provider();
    let mut cfg = rustls::ServerConfig::builder_with_provider(Arc::new(provider))
        .with_safe_default_protocol_versions()
        .map_err(|_| IngressError::Tls("invalid TLS protocol versions".into()))?
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .map_err(|_| IngressError::Tls("TLS certificate and key mismatch".into()))?;
    cfg.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    Ok(TlsAcceptor::from(Arc::new(cfg)))
}

fn build_tls_connector(ca_pem: &[u8]) -> Result<TlsConnector, IngressError> {
    let mut roots = rustls::RootCertStore::empty();
    let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(ca_pem)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| IngressError::Tls("invalid backend CA PEM".into()))?;
    for cert in certs {
        roots
            .add(cert)
            .map_err(|_| IngressError::Tls("invalid backend CA certificate".into()))?;
    }
    #[allow(deprecated)]
    let provider = rustls::crypto::ring::default_provider();
    let mut cfg = rustls::ClientConfig::builder_with_provider(Arc::new(provider))
        .with_safe_default_protocol_versions()
        .map_err(|_| IngressError::Tls("invalid backend TLS protocol versions".into()))?
        .with_root_certificates(roots)
        .with_no_client_auth();
    cfg.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    Ok(TlsConnector::from(Arc::new(cfg)))
}

/// Async control client for `ingress-control.sock`.
pub struct IngressClient {
    stream: UnixStream,
}

impl IngressClient {
    pub async fn connect(socket_path: impl AsRef<Path>) -> Result<Self, IngressError> {
        let stream = UnixStream::connect(socket_path.as_ref()).await?;
        Ok(Self { stream })
    }

    async fn call(&mut self, request: &IngressRequest) -> Result<IngressResponse, IngressError> {
        write_frame(&mut self.stream, request).await?;
        let response: IngressResponse = read_frame(&mut self.stream)
            .await?
            .ok_or_else(|| IngressError::Io(io::Error::from(io::ErrorKind::UnexpectedEof)))?;
        if let IngressResponse::Error { code, message } = response {
            return Err(IngressError::Remote { code, message });
        }
        Ok(response)
    }

    pub async fn status(&mut self) -> Result<IngressStatus, IngressError> {
        match self.call(&IngressRequest::Status).await? {
            IngressResponse::Status(status) => Ok(status),
            other => Err(IngressError::Invalid(format!(
                "unexpected status response: {other:?}"
            ))),
        }
    }

    pub async fn switch(
        &mut self,
        slot: impl Into<String>,
        hold_ms: u64,
    ) -> Result<IngressSwitchResult, IngressError> {
        match self
            .call(&IngressRequest::Switch {
                slot: slot.into(),
                hold_ms,
            })
            .await?
        {
            IngressResponse::Switch(result) => Ok(result),
            other => Err(IngressError::Invalid(format!(
                "unexpected switch response: {other:?}"
            ))),
        }
    }

    pub async fn hold(&mut self, max_ms: u64) -> Result<bool, IngressError> {
        match self.call(&IngressRequest::Hold { max_ms }).await? {
            IngressResponse::Hold { held } => Ok(held),
            other => Err(IngressError::Invalid(format!(
                "unexpected hold response: {other:?}"
            ))),
        }
    }

    pub async fn release_hold(&mut self) -> Result<bool, IngressError> {
        match self.call(&IngressRequest::ReleaseHold).await? {
            IngressResponse::Hold { held } => Ok(held),
            other => Err(IngressError::Invalid(format!(
                "unexpected release_hold response: {other:?}"
            ))),
        }
    }

    pub async fn handoff_fds(
        &mut self,
        target_socket: Option<PathBuf>,
    ) -> Result<IngressHandoffResult, IngressError> {
        match self
            .call(&IngressRequest::HandoffFds { target_socket })
            .await?
        {
            IngressResponse::Handoff(result) => Ok(result),
            other => Err(IngressError::Invalid(format!(
                "unexpected handoff response: {other:?}"
            ))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use http_body_util::{BodyExt, StreamBody};

    struct TestTls {
        cert_pem: Vec<u8>,
        key_pem: Vec<u8>,
    }

    impl TestTls {
        fn generate() -> Self {
            let certified = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
            Self {
                cert_pem: certified.cert.pem().into_bytes(),
                key_pem: certified.signing_key.serialize_pem().into_bytes(),
            }
        }

        fn client_connector(&self, alpn: Vec<Vec<u8>>) -> TlsConnector {
            let mut roots = rustls::RootCertStore::empty();
            for cert in CertificateDer::pem_slice_iter(&self.cert_pem) {
                roots.add(cert.unwrap()).unwrap();
            }
            #[allow(deprecated)]
            let provider = rustls::crypto::ring::default_provider();
            let mut cfg = rustls::ClientConfig::builder_with_provider(Arc::new(provider))
                .with_safe_default_protocol_versions()
                .unwrap()
                .with_root_certificates(roots)
                .with_no_client_auth();
            cfg.alpn_protocols = alpn;
            TlsConnector::from(Arc::new(cfg))
        }
    }

    /// Spawn a real HTTP/2 + HTTP/1.1 test backend supporting both fast unary requests and
    /// deterministic channel-gated slow streaming responses (`/slow`).
    async fn spawn_tcp_backend(
        tag: &'static str,
        slow_started: CancellationToken,
        slow_release: CancellationToken,
        stop: CancellationToken,
    ) -> (SocketAddr, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    _ = stop.cancelled() => break,
                    accepted = listener.accept() => {
                        let (stream, _) = match accepted {
                            Ok(pair) => pair,
                            Err(_) => break,
                        };
                        let slow_started = slow_started.clone();
                        let slow_release = slow_release.clone();
                        tokio::spawn(async move {
                            let svc = hyper::service::service_fn(move |req: Request<Incoming>| {
                                let slow_started = slow_started.clone();
                                let slow_release = slow_release.clone();
                                async move {
                                    if req.uri().path() == "/slow" {
                                        let stream = async_stream::stream! {
                                            yield Ok::<_, Infallible>(Frame::data(Bytes::from(format!("{tag}:chunk1;"))));
                                            slow_started.cancel();
                                            slow_release.cancelled().await;
                                            yield Ok::<_, Infallible>(Frame::data(Bytes::from(format!("{tag}:chunk2"))));
                                        };
                                        let body = StreamBody::new(stream).boxed_unsync();
                                        Ok::<_, Infallible>(
                                            Response::builder()
                                                .status(StatusCode::OK)
                                                .header("x-backend", tag)
                                                .body(body)
                                                .unwrap(),
                                        )
                                    } else {
                                        let body = Full::new(Bytes::from(format!(
                                            "{tag}:{}",
                                            req.uri().path()
                                        )))
                                        .map_err(|never| match never {})
                                        .boxed_unsync();
                                        Ok::<_, Infallible>(
                                            Response::builder()
                                                .status(StatusCode::OK)
                                                .header("x-backend", tag)
                                                .body(body)
                                                .unwrap(),
                                        )
                                    }
                                }
                            });
                            let _ = hyper_auto::Builder::new(TokioExecutor::new())
                                .serve_connection(TokioIo::new(stream), svc)
                                .await;
                        });
                    }
                }
            }
        });
        (addr, task)
    }

    async fn spawn_unix_h2_backend(
        path: PathBuf,
        tag: &'static str,
        stop: CancellationToken,
    ) -> tokio::task::JoinHandle<()> {
        let listener = UnixListener::bind(&path).unwrap();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    _ = stop.cancelled() => break,
                    accepted = listener.accept() => {
                        let (stream, _) = match accepted {
                            Ok(pair) => pair,
                            Err(_) => break,
                        };
                        tokio::spawn(async move {
                            let svc = hyper::service::service_fn(move |req: Request<Incoming>| async move {
                                Ok::<_, Infallible>(
                                    Response::builder()
                                        .status(StatusCode::OK)
                                        .header("x-backend", tag)
                                        .body(Full::new(Bytes::from(format!("{tag}:{}", req.uri().path()))))
                                        .unwrap(),
                                )
                            });
                            let _ = hyper::server::conn::http2::Builder::new(TokioExecutor::new())
                                .serve_connection(TokioIo::new(stream), svc)
                                .await;
                        });
                    }
                }
            }
        })
    }

    async fn connect_tls_h2(
        addr: SocketAddr,
        tls: &TestTls,
    ) -> hyper::client::conn::http2::SendRequest<Full<Bytes>> {
        let tcp = TcpStream::connect(addr).await.unwrap();
        let connector = tls.client_connector(vec![b"h2".to_vec()]);
        let tls_stream = connector
            .connect(ServerName::try_from("localhost").unwrap(), tcp)
            .await
            .unwrap();
        assert_eq!(
            tls_stream.get_ref().1.alpn_protocol(),
            Some(b"h2".as_slice())
        );
        let (mut sender, conn) =
            hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(tls_stream))
                .await
                .unwrap();
        tokio::spawn(async move {
            let _ = conn.await;
        });
        sender.ready().await.unwrap();
        sender
    }

    async fn send_tls_h1_get(addr: SocketAddr, tls: &TestTls, path: &str) -> (StatusCode, String) {
        let tcp = TcpStream::connect(addr).await.unwrap();
        let connector = tls.client_connector(vec![b"http/1.1".to_vec()]);
        let tls_stream = connector
            .connect(ServerName::try_from("localhost").unwrap(), tcp)
            .await
            .unwrap();
        let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(tls_stream))
            .await
            .unwrap();
        tokio::spawn(async move {
            let _ = conn.await;
        });
        sender.ready().await.unwrap();
        let req = Request::builder()
            .method("GET")
            .uri(path)
            .header(header::HOST, "localhost")
            .body(Full::new(Bytes::new()))
            .unwrap();
        let resp = sender.send_request(req).await.unwrap();
        let status = resp.status();
        let body = resp.into_body().collect().await.unwrap().to_bytes();
        (status, String::from_utf8(body.to_vec()).unwrap())
    }

    #[tokio::test]
    async fn ingress_pins_inflight_stream_switches_same_h2_connection_and_holds_concurrent_cutover()
    {
        let dir = tempfile::tempdir_in("/tmp").unwrap();
        let slots_dir = dir.path().join("slots");
        let analyzer_sockets_dir = dir.path().join("analyzer-sockets");
        let client_sockets_dir = dir.path().join("client-sockets");
        let blue_dir = slots_dir.join("blue");
        let green_dir = slots_dir.join("green");
        ensure_private_dir(&slots_dir).unwrap();
        ensure_private_dir(&analyzer_sockets_dir).unwrap();
        ensure_private_dir(&client_sockets_dir).unwrap();
        ensure_private_dir(&blue_dir).unwrap();
        ensure_private_dir(&green_dir).unwrap();

        let tls = TestTls::generate();
        let backend_stop = CancellationToken::new();
        let slow_started = CancellationToken::new();
        let slow_release = CancellationToken::new();

        let (blue_lan, blue_lan_task) = spawn_tcp_backend(
            "blue",
            slow_started.clone(),
            slow_release.clone(),
            backend_stop.clone(),
        )
        .await;
        let (green_lan, green_lan_task) = spawn_tcp_backend(
            "green",
            CancellationToken::new(),
            CancellationToken::new(),
            backend_stop.clone(),
        )
        .await;

        let blue_plat = blue_dir.join("platform.sock");
        let blue_mgmt = blue_dir.join("management.sock");
        let green_plat = green_dir.join("platform.sock");
        let green_mgmt = green_dir.join("management.sock");
        let _bp = spawn_unix_h2_backend(blue_plat.clone(), "blue-plat", backend_stop.clone()).await;
        let _bm = spawn_unix_h2_backend(blue_mgmt.clone(), "blue-mgmt", backend_stop.clone()).await;
        let _gp =
            spawn_unix_h2_backend(green_plat.clone(), "green-plat", backend_stop.clone()).await;
        let _gm =
            spawn_unix_h2_backend(green_mgmt.clone(), "green-mgmt", backend_stop.clone()).await;

        let mut slots = BTreeMap::new();
        slots.insert(
            "blue".into(),
            SlotEndpoints {
                lan: BackendTarget::Tcp {
                    addr: blue_lan.to_string(),
                    use_tls: false,
                    tls_server_name: None,
                    protocol: BackendHttpProtocol::Auto,
                },
                platform_socket: blue_plat,
                management_socket: blue_mgmt,
                account_pull_issuer: None,
            },
        );
        slots.insert(
            "green".into(),
            SlotEndpoints {
                lan: BackendTarget::Tcp {
                    addr: green_lan.to_string(),
                    use_tls: false,
                    tls_server_name: None,
                    protocol: BackendHttpProtocol::Auto,
                },
                platform_socket: green_plat,
                management_socket: green_mgmt,
                account_pull_issuer: None,
            },
        );

        let config = IngressConfig {
            listen: "127.0.0.1:0".parse().unwrap(),
            account_pull_issuer_listen: None,
            tls_cert_pem: tls.cert_pem.clone(),
            tls_key_pem: tls.key_pem.clone(),
            backend_tls_ca_pem: None,
            slots_dir: slots_dir.clone(),
            analyzer_sockets_dir: analyzer_sockets_dir.clone(),
            client_sockets_dir: client_sockets_dir.clone(),
            slots,
            initial_slot: "blue".into(),
            default_hold_ms: 5_000,
            drain_grace: Duration::from_secs(5),
            control_socket: None,
            handoff_socket: None,
        };

        let ingress_stop = CancellationToken::new();
        let (ready_tx, ready_rx) = oneshot::channel();
        let ingress_task = tokio::spawn(Ingress::serve_with_ready(
            config,
            Some(ready_tx),
            ingress_stop.clone(),
        ));
        let bound = ready_rx.await.unwrap();

        // 1. Open ONE persistent TLS HTTP/2 client connection AND ONE persistent platform.sock HTTP/2 connection.
        let mut h2_client = connect_tls_h2(bound.listen, &tls).await;
        let unix_stream = UnixStream::connect(&bound.platform_socket).await.unwrap();
        let (mut uds_h2, uds_conn) =
            hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(unix_stream))
                .await
                .unwrap();
        tokio::spawn(async move {
            let _ = uds_conn.await;
        });

        // Verify initial routing hits blue on both TLS HTTP/2, HTTP/1.1, and platform.sock UDS HTTP/2.
        let r0 = h2_client
            .send_request(
                Request::builder()
                    .uri("https://localhost/ping")
                    .body(Full::new(Bytes::new()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(r0.status(), StatusCode::OK);
        assert_eq!(
            r0.into_body().collect().await.unwrap().to_bytes(),
            "blue:/ping"
        );

        let (h1_status, h1_body) = send_tls_h1_get(bound.listen, &tls, "/h1").await;
        assert_eq!(h1_status, StatusCode::OK);
        assert_eq!(h1_body, "blue:/h1");

        uds_h2.ready().await.unwrap();
        let u0 = uds_h2
            .send_request(
                Request::builder()
                    .uri("http://localhost/rpc1")
                    .body(Full::new(Bytes::new()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            u0.into_body().collect().await.unwrap().to_bytes(),
            "blue-plat:/rpc1"
        );

        // 2. Start a slow streaming response on Backend A (blue) on the SAME HTTP/2 connection!
        h2_client.ready().await.unwrap();
        let mut slow_resp = h2_client
            .send_request(
                Request::builder()
                    .uri("https://localhost/slow")
                    .body(Full::new(Bytes::new()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(slow_resp.status(), StatusCode::OK);
        let first_frame = slow_resp
            .body_mut()
            .frame()
            .await
            .unwrap()
            .unwrap()
            .into_data()
            .unwrap();
        assert_eq!(first_frame, Bytes::from_static(b"blue:chunk1;"));
        slow_started.cancelled().await;

        let mut ctrl = IngressClient::connect(&bound.control_socket).await.unwrap();
        let status_mid = ctrl.status().await.unwrap();
        assert_eq!(status_mid.active_slot, "blue");
        assert!(status_mid.inflight >= 1);

        // 3. Engage Hold, send concurrent requests while held, then Switch to green!
        assert!(ctrl.hold(5_000).await.unwrap());
        let mut held_handles = Vec::new();
        for i in 0..8 {
            let mut client = h2_client.clone();
            held_handles.push(tokio::spawn(async move {
                client.ready().await.unwrap();
                let resp = client
                    .send_request(
                        Request::builder()
                            .uri(format!("https://localhost/held/{i}"))
                            .body(Full::new(Bytes::new()))
                            .unwrap(),
                    )
                    .await
                    .unwrap();
                assert_eq!(resp.status(), StatusCode::OK);
                let bytes = resp.into_body().collect().await.unwrap().to_bytes();
                String::from_utf8(bytes.to_vec()).unwrap()
            }));
        }

        // Switch atomically to green — releases hold and routes all 8 held requests straight to green!
        let switched = ctrl.switch("green", 5_000).await.unwrap();
        assert_eq!(switched.active_slot, "green");
        assert!(switched.switched);

        for (i, handle) in held_handles.into_iter().enumerate() {
            let body = handle.await.unwrap();
            assert_eq!(body, format!("green:/held/{i}"));
        }

        // Verify the SAME long-lived platform.sock HTTP/2 connection now routes to green with ZERO reconnect!
        uds_h2.ready().await.unwrap();
        let u1 = uds_h2
            .send_request(
                Request::builder()
                    .uri("http://localhost/rpc2")
                    .body(Full::new(Bytes::new()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            u1.into_body().collect().await.unwrap().to_bytes(),
            "green-plat:/rpc2"
        );

        // 4. Unblock the slow stream still pinned on blue and verify it finishes cleanly!
        slow_release.cancel();
        let remaining = slow_resp.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(remaining, Bytes::from_static(b"blue:chunk2"));

        // Verify active slot persisted to disk (`ingress-state.json`).
        let persisted: PersistedIngressState =
            serde_json::from_slice(&fs::read(slots_dir.join(STATE_FILE_NAME)).unwrap()).unwrap();
        assert_eq!(persisted.active_slot, "green");

        drop(h2_client);
        drop(uds_h2);
        drop(ctrl);
        ingress_stop.cancel();
        ingress_task.await.unwrap().unwrap();
        backend_stop.cancel();
        blue_lan_task.await.unwrap();
        green_lan_task.await.unwrap();
    }

    #[tokio::test]
    async fn ingress_scm_rights_self_replacement_transfers_live_fds_with_zero_drops() {
        let dir = tempfile::tempdir_in("/tmp").unwrap();
        let slots_dir = dir.path().join("slots");
        let analyzer_sockets_dir = dir.path().join("analyzer-sockets");
        let client_sockets_dir = dir.path().join("client-sockets");
        let blue_dir = slots_dir.join("blue");
        ensure_private_dir(&slots_dir).unwrap();
        ensure_private_dir(&analyzer_sockets_dir).unwrap();
        ensure_private_dir(&client_sockets_dir).unwrap();
        ensure_private_dir(&blue_dir).unwrap();

        let tls = TestTls::generate();
        let backend_stop = CancellationToken::new();
        let slow_started = CancellationToken::new();
        let slow_release = CancellationToken::new();

        let (blue_lan, blue_lan_task) = spawn_tcp_backend(
            "blue",
            slow_started.clone(),
            slow_release.clone(),
            backend_stop.clone(),
        )
        .await;
        let blue_plat = blue_dir.join("platform.sock");
        let blue_mgmt = blue_dir.join("management.sock");
        let _bp = spawn_unix_h2_backend(blue_plat.clone(), "blue-plat", backend_stop.clone()).await;
        let _bm = spawn_unix_h2_backend(blue_mgmt.clone(), "blue-mgmt", backend_stop.clone()).await;

        let mut slots = BTreeMap::new();
        slots.insert(
            "blue".into(),
            SlotEndpoints {
                lan: BackendTarget::Tcp {
                    addr: blue_lan.to_string(),
                    use_tls: false,
                    tls_server_name: None,
                    protocol: BackendHttpProtocol::Auto,
                },
                platform_socket: blue_plat,
                management_socket: blue_mgmt,
                account_pull_issuer: None,
            },
        );

        let old_ctrl_sock = slots_dir.join("ingress-control-old.sock");
        let next_ctrl_sock = slots_dir.join("ingress-control-next.sock");
        let handoff_sock = slots_dir.join("ingress-handoff.sock");

        let old_config = IngressConfig {
            listen: "127.0.0.1:0".parse().unwrap(),
            account_pull_issuer_listen: None,
            tls_cert_pem: tls.cert_pem.clone(),
            tls_key_pem: tls.key_pem.clone(),
            backend_tls_ca_pem: None,
            slots_dir: slots_dir.clone(),
            analyzer_sockets_dir: analyzer_sockets_dir.clone(),
            client_sockets_dir: client_sockets_dir.clone(),
            slots: slots.clone(),
            initial_slot: "blue".into(),
            default_hold_ms: 5_000,
            drain_grace: Duration::from_secs(5),
            control_socket: Some(old_ctrl_sock.clone()),
            handoff_socket: Some(handoff_sock.clone()),
        };

        let old_stop = CancellationToken::new();
        let (old_ready_tx, old_ready_rx) = oneshot::channel();
        let old_task = tokio::spawn(Ingress::serve_with_ready(
            old_config.clone(),
            Some(old_ready_tx),
            old_stop.clone(),
        ));
        let bound_old = old_ready_rx.await.unwrap();

        // Start a slow streaming request on ingress-old BEFORE handoff to verify clean draining.
        let mut pinned_h2 = connect_tls_h2(bound_old.listen, &tls).await;
        let mut slow_resp = pinned_h2
            .send_request(
                Request::builder()
                    .uri("https://localhost/slow")
                    .body(Full::new(Bytes::new()))
                    .unwrap(),
            )
            .await
            .unwrap();
        let chunk1 = slow_resp
            .body_mut()
            .frame()
            .await
            .unwrap()
            .unwrap()
            .into_data()
            .unwrap();
        assert_eq!(chunk1, Bytes::from_static(b"blue:chunk1;"));
        slow_started.cancelled().await;

        // Launch ingress-next in --handoff-receive mode.
        let mut next_config = old_config;
        next_config.control_socket = Some(next_ctrl_sock.clone());
        let next_stop = CancellationToken::new();
        let (handoff_ready_tx, handoff_ready_rx) = oneshot::channel();
        let (next_serving_tx, next_serving_rx) = oneshot::channel();
        let next_task = tokio::spawn(Ingress::serve_handoff_receive(
            next_config,
            Some(handoff_ready_tx),
            Some(next_serving_tx),
            next_stop.clone(),
        ));
        let ready_handoff_sock = handoff_ready_rx.await.unwrap();
        assert_eq!(ready_handoff_sock, handoff_sock);

        // Start continuous HTTP/2 requests hitting the EXACT SAME TLS port across the SCM_RIGHTS handoff!
        let traffic_stop = CancellationToken::new();
        let succeeded = Arc::new(AtomicUsize::new(0));
        let failed = Arc::new(AtomicUsize::new(0));
        let traffic_task = tokio::spawn({
            let tls_cert = tls.cert_pem.clone();
            let tls_key = tls.key_pem.clone();
            let addr = bound_old.listen;
            let stop = traffic_stop.clone();
            let succeeded = succeeded.clone();
            let failed = failed.clone();
            async move {
                let test_tls = TestTls {
                    cert_pem: tls_cert,
                    key_pem: tls_key,
                };
                let mut seq = 0usize;
                while !stop.is_cancelled() {
                    seq += 1;
                    let tcp = match TcpStream::connect(addr).await {
                        Ok(s) => s,
                        Err(_) => {
                            failed.fetch_add(1, Ordering::AcqRel);
                            continue;
                        }
                    };
                    let connector = test_tls.client_connector(vec![b"h2".to_vec()]);
                    let tls_stream = match connector
                        .connect(ServerName::try_from("localhost").unwrap(), tcp)
                        .await
                    {
                        Ok(s) => s,
                        Err(_) => {
                            failed.fetch_add(1, Ordering::AcqRel);
                            continue;
                        }
                    };
                    let (mut sender, conn) = match hyper::client::conn::http2::handshake(
                        TokioExecutor::new(),
                        TokioIo::new(tls_stream),
                    )
                    .await
                    {
                        Ok(pair) => pair,
                        Err(_) => {
                            failed.fetch_add(1, Ordering::AcqRel);
                            continue;
                        }
                    };
                    tokio::spawn(async move {
                        let _ = conn.await;
                    });
                    if sender.ready().await.is_err() {
                        failed.fetch_add(1, Ordering::AcqRel);
                        continue;
                    }
                    let req = Request::builder()
                        .uri(format!("https://localhost/hit/{seq}"))
                        .body(Full::new(Bytes::new()))
                        .unwrap();
                    match sender.send_request(req).await {
                        Ok(resp) if resp.status() == StatusCode::OK => {
                            let body = resp.into_body().collect().await.unwrap().to_bytes();
                            if body == format!("blue:/hit/{seq}") {
                                succeeded.fetch_add(1, Ordering::AcqRel);
                            } else {
                                failed.fetch_add(1, Ordering::AcqRel);
                            }
                        }
                        _ => {
                            failed.fetch_add(1, Ordering::AcqRel);
                        }
                    }
                }
            }
        });

        // Wait for at least one request to succeed before handoff.
        while succeeded.load(Ordering::Acquire) == 0 {
            tokio::task::yield_now().await;
        }

        // Trigger live SCM_RIGHTS handoff from ingress-old -> ingress-next!
        let mut old_ctrl = IngressClient::connect(&old_ctrl_sock).await.unwrap();
        let handoff = old_ctrl
            .handoff_fds(Some(handoff_sock.clone()))
            .await
            .unwrap();
        assert!(handoff.handed_off);
        assert!(handoff.fd_transferred);
        assert_eq!(handoff.active_slot, "blue");

        // Confirm ingress-next adopted the EXACT SAME port and client UDS paths and is healthy!
        let bound_next = next_serving_rx.await.unwrap();
        assert_eq!(bound_next.listen, bound_old.listen);
        assert_eq!(bound_next.platform_socket, bound_old.platform_socket);
        assert_eq!(bound_next.management_socket, bound_old.management_socket);

        let mut next_ctrl = IngressClient::connect(&next_ctrl_sock).await.unwrap();
        let next_status = next_ctrl.status().await.unwrap();
        assert!(next_status.healthy);
        assert_eq!(next_status.active_slot, "blue");
        assert!(!next_status.draining);

        // Confirm ingress-old reports draining while the slow stream is still in flight!
        let old_status = old_ctrl.status().await.unwrap();
        assert!(old_status.draining);
        assert!(old_status.inflight >= 1);

        // Let traffic hit ingress-next after handoff and also test platform.sock on ingress-next!
        let before_next_hits = succeeded.load(Ordering::Acquire);
        while succeeded.load(Ordering::Acquire) < before_next_hits + 5 {
            tokio::task::yield_now().await;
        }

        let uds_stream = UnixStream::connect(&bound_next.platform_socket)
            .await
            .unwrap();
        let (mut uds_h2, uds_conn) =
            hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(uds_stream))
                .await
                .unwrap();
        tokio::spawn(async move {
            let _ = uds_conn.await;
        });
        uds_h2.ready().await.unwrap();
        let u_resp = uds_h2
            .send_request(
                Request::builder()
                    .uri("http://localhost/after-handoff")
                    .body(Full::new(Bytes::new()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            u_resp.into_body().collect().await.unwrap().to_bytes(),
            "blue-plat:/after-handoff"
        );
        drop(uds_h2);

        // Stop continuous traffic generator and verify ZERO dropped/failed requests across handoff!
        traffic_stop.cancel();
        traffic_task.await.unwrap();
        assert_eq!(failed.load(Ordering::Acquire), 0);
        assert!(succeeded.load(Ordering::Acquire) >= 6);

        // Release slow stream on ingress-old -> completes cleanly and ingress-old exits cleanly!
        slow_release.cancel();
        let remaining = slow_resp.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(remaining, Bytes::from_static(b"blue:chunk2"));
        drop(pinned_h2);
        drop(old_ctrl);

        // ingress-old must drain and exit cleanly on its own (without even needing old_stop!).
        old_task.await.unwrap().unwrap();

        // Meanwhile ingress-next STILL owns platform.sock and keeps serving!
        assert!(bound_next.platform_socket.exists());
        let (h1_status, h1_body) = send_tls_h1_get(bound_next.listen, &tls, "/still-alive").await;
        assert_eq!(h1_status, StatusCode::OK);
        assert_eq!(h1_body, "blue:/still-alive");

        drop(next_ctrl);
        next_stop.cancel();
        next_task.await.unwrap().unwrap();
        backend_stop.cancel();
        blue_lan_task.await.unwrap();
    }

    #[tokio::test]
    async fn ingress_isolates_analyzer_and_client_socket_dirs_and_recovers_on_reboot() {
        let dir = tempfile::tempdir_in("/tmp").unwrap();
        let slots_dir = dir.path().join("slots");
        let analyzer_sockets_dir = dir.path().join("analyzer-sockets");
        let client_sockets_dir = dir.path().join("client-sockets");
        let blue_dir = slots_dir.join("blue");
        let green_dir = slots_dir.join("green");
        for d in [
            &slots_dir,
            &analyzer_sockets_dir,
            &client_sockets_dir,
            &blue_dir,
            &green_dir,
        ] {
            ensure_private_dir(d).unwrap();
        }
        let tls = TestTls::generate();
        let mut slots = BTreeMap::new();
        for (name, slot_dir) in [("blue", &blue_dir), ("green", &green_dir)] {
            slots.insert(
                name.into(),
                SlotEndpoints {
                    lan: BackendTarget::Unix {
                        path: slot_dir.join("backend-http.sock"),
                    },
                    platform_socket: slot_dir.join("analyzer-platform.sock"),
                    management_socket: slot_dir.join("management.sock"),
                    account_pull_issuer: None,
                },
            );
        }

        // Reject shared analyzer/client directory (P0 #2 / P1 #14).
        let bad = IngressConfig {
            listen: "127.0.0.1:0".parse().unwrap(),
            account_pull_issuer_listen: None,
            tls_cert_pem: tls.cert_pem.clone(),
            tls_key_pem: tls.key_pem.clone(),
            backend_tls_ca_pem: None,
            slots_dir: slots_dir.clone(),
            analyzer_sockets_dir: client_sockets_dir.clone(),
            client_sockets_dir: client_sockets_dir.clone(),
            slots: slots.clone(),
            initial_slot: "blue".into(),
            default_hold_ms: 5_000,
            drain_grace: Duration::from_secs(2),
            control_socket: None,
            handoff_socket: None,
        };
        assert!(bad.validate().is_err());

        // Write committed-slot.json with active_slot = "green" and NO live ingress-control.sock.
        // serve_handoff_receive must recover directly into serving "green" (P1 #7)!
        write_json_atomic(
            &slots_dir.join(COMMITTED_SLOT_FILE_NAME),
            &serde_json::json!({
                "active_slot": "green",
                "active_ingress": "ingress-next",
                "active_supervisor": "worker-supervisor",
                "active_supervisor_socket": "/slots/worker-supervisor.sock",
                "active_supervisor_image": "sha256:0",
                "active_ingress_image": "sha256:0"
            }),
        )
        .unwrap();

        let cfg = IngressConfig {
            listen: "127.0.0.1:0".parse().unwrap(),
            account_pull_issuer_listen: None,
            tls_cert_pem: tls.cert_pem.clone(),
            tls_key_pem: tls.key_pem.clone(),
            backend_tls_ca_pem: None,
            slots_dir: slots_dir.clone(),
            analyzer_sockets_dir: analyzer_sockets_dir.clone(),
            client_sockets_dir: client_sockets_dir.clone(),
            slots,
            initial_slot: "blue".into(),
            default_hold_ms: 5_000,
            drain_grace: Duration::from_secs(2),
            control_socket: None,
            handoff_socket: None,
        };
        let stop = CancellationToken::new();
        let (serving_tx, serving_rx) = oneshot::channel();
        let task = tokio::spawn(Ingress::serve_handoff_receive(
            cfg,
            None,
            Some(serving_tx),
            stop.clone(),
        ));
        let bound = tokio::time::timeout(Duration::from_secs(5), serving_rx)
            .await
            .expect("reboot recovery must not hang waiting for dead sender")
            .unwrap();
        assert_eq!(
            bound.platform_socket,
            analyzer_sockets_dir.join("platform.sock")
        );
        assert_eq!(
            bound.management_socket,
            client_sockets_dir.join("management.sock")
        );

        // Verify analyzer dir contains ONLY platform.sock and client dir contains ONLY management.sock!
        let analyzer_entries: Vec<String> = fs::read_dir(&analyzer_sockets_dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(analyzer_entries, vec!["platform.sock"]);
        let client_entries: Vec<String> = fs::read_dir(&client_sockets_dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(client_entries, vec!["management.sock"]);

        let mut ctrl = IngressClient::connect(&bound.control_socket).await.unwrap();
        let st = ctrl.status().await.unwrap();
        assert_eq!(st.active_slot, "green");

        drop(ctrl);
        stop.cancel();
        task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn adopted_socket_guards_start_disarmed_and_sender_finalizes_even_on_client_disconnect() {
        let dir = tempfile::tempdir_in("/tmp").unwrap();
        let slots_dir = dir.path().join("slots");
        let analyzer_sockets_dir = dir.path().join("analyzer-sockets");
        let client_sockets_dir = dir.path().join("client-sockets");
        let blue_dir = slots_dir.join("blue");
        for d in [
            &slots_dir,
            &analyzer_sockets_dir,
            &client_sockets_dir,
            &blue_dir,
        ] {
            ensure_private_dir(d).unwrap();
        }

        // P1 #17: adopt_existing must start DISARMED so dropping on pre-ACK failure never unlinks!
        let live_sock = analyzer_sockets_dir.join("probe.sock");
        let (_owner_guard, _owner_listener) = ManagedUnixSocket::bind(&live_sock).unwrap();
        let adopted = ManagedUnixSocket::adopt_existing(live_sock.clone()).unwrap();
        assert!(!adopted.is_unlink_armed());
        drop(adopted);
        assert!(
            live_sock.exists(),
            "dropping a disarmed adopted socket must preserve the owner's live socket path"
        );
        drop(_owner_listener);
        drop(_owner_guard);
        assert!(!live_sock.exists());

        // P1 #18: Sender releases shared ingress-control.sock and exits even if the control client
        // disconnects immediately after sending HandoffFds (before reading the reply)!
        let tls = TestTls::generate();
        let mut slots = BTreeMap::new();
        slots.insert(
            "blue".into(),
            SlotEndpoints {
                lan: BackendTarget::Unix {
                    path: blue_dir.join("backend-http.sock"),
                },
                platform_socket: blue_dir.join("analyzer-platform.sock"),
                management_socket: blue_dir.join("management.sock"),
                account_pull_issuer: None,
            },
        );
        let cfg = IngressConfig {
            listen: "127.0.0.1:0".parse().unwrap(),
            account_pull_issuer_listen: None,
            tls_cert_pem: tls.cert_pem.clone(),
            tls_key_pem: tls.key_pem.clone(),
            backend_tls_ca_pem: None,
            slots_dir: slots_dir.clone(),
            analyzer_sockets_dir: analyzer_sockets_dir.clone(),
            client_sockets_dir: client_sockets_dir.clone(),
            slots,
            initial_slot: "blue".into(),
            default_hold_ms: 5_000,
            drain_grace: Duration::from_secs(2),
            control_socket: None,
            handoff_socket: None,
        };

        let old_stop = CancellationToken::new();
        let (old_tx, old_rx) = oneshot::channel();
        let old_task = tokio::spawn(Ingress::serve_with_ready(
            cfg.clone(),
            Some(old_tx),
            old_stop.clone(),
        ));
        let bound_old = old_rx.await.unwrap();

        let next_stop = CancellationToken::new();
        let (h_tx, h_rx) = oneshot::channel();
        let (s_tx, s_rx) = oneshot::channel();
        let next_task = tokio::spawn(Ingress::serve_handoff_receive(
            cfg,
            Some(h_tx),
            Some(s_tx),
            next_stop.clone(),
        ));
        let handoff_sock = h_rx.await.unwrap();

        // Send HandoffFds frame and IMMEDIATELY drop the control connection without reading reply!
        let mut raw_ctrl = UnixStream::connect(&bound_old.control_socket)
            .await
            .unwrap();
        write_frame(
            &mut raw_ctrl,
            &IngressRequest::HandoffFds {
                target_socket: Some(handoff_sock),
            },
        )
        .await
        .unwrap();
        drop(raw_ctrl);

        // ingress-old must STILL release ingress-control.sock and exit cleanly on its own,
        // and ingress-next must STILL acquire ingress-control.sock and become ready!
        tokio::time::timeout(Duration::from_secs(5), old_task)
            .await
            .expect("old ingress must exit even after control client disconnect")
            .unwrap()
            .unwrap();
        let bound_next = tokio::time::timeout(Duration::from_secs(5), s_rx)
            .await
            .expect("next ingress must bind shared control socket after old ingress releases it")
            .unwrap();
        assert_eq!(bound_next.control_socket, bound_old.control_socket);

        let mut next_ctrl = IngressClient::connect(&bound_next.control_socket)
            .await
            .unwrap();
        assert!(next_ctrl.status().await.unwrap().healthy);
        drop(next_ctrl);
        next_stop.cancel();
        next_task.await.unwrap().unwrap();
    }

    async fn spawn_counting_tcp_backend(
        tag: &'static str,
        hits: Arc<AtomicUsize>,
        stop: CancellationToken,
    ) -> (SocketAddr, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    _ = stop.cancelled() => break,
                    accepted = listener.accept() => {
                        let (stream, _) = match accepted {
                            Ok(pair) => pair,
                            Err(_) => break,
                        };
                        let hits = hits.clone();
                        tokio::spawn(async move {
                            let svc = hyper::service::service_fn(move |req: Request<Incoming>| {
                                let hits = hits.clone();
                                async move {
                                    hits.fetch_add(1, Ordering::AcqRel);
                                    let body = Full::new(Bytes::from(format!(
                                        "{tag}:{}",
                                        req.uri().path()
                                    )))
                                    .map_err(|never| match never {})
                                    .boxed_unsync();
                                    Ok::<_, Infallible>(
                                        Response::builder()
                                            .status(StatusCode::OK)
                                            .header("x-backend", tag)
                                            .body(body)
                                            .unwrap(),
                                    )
                                }
                            });
                            let _ = hyper_auto::Builder::new(TokioExecutor::new())
                                .serve_connection(TokioIo::new(stream), svc)
                                .await;
                        });
                    }
                }
            }
        });
        (addr, task)
    }

    async fn spawn_counting_unix_h2_backend(
        path: PathBuf,
        tag: &'static str,
        hits: Arc<AtomicUsize>,
        stop: CancellationToken,
    ) -> tokio::task::JoinHandle<()> {
        let listener = UnixListener::bind(&path).unwrap();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    _ = stop.cancelled() => break,
                    accepted = listener.accept() => {
                        let (stream, _) = match accepted {
                            Ok(pair) => pair,
                            Err(_) => break,
                        };
                        let hits = hits.clone();
                        tokio::spawn(async move {
                            let svc = hyper::service::service_fn(move |req: Request<Incoming>| {
                                let hits = hits.clone();
                                async move {
                                    hits.fetch_add(1, Ordering::AcqRel);
                                    Ok::<_, Infallible>(
                                        Response::builder()
                                            .status(StatusCode::OK)
                                            .header("x-backend", tag)
                                            .body(Full::new(Bytes::from(format!(
                                                "{tag}:{}",
                                                req.uri().path()
                                            ))))
                                            .unwrap(),
                                    )
                                }
                            });
                            let _ = hyper::server::conn::http2::Builder::new(TokioExecutor::new())
                                .serve_connection(TokioIo::new(stream), svc)
                                .await;
                        });
                    }
                }
            }
        })
    }

    #[tokio::test(start_paused = true)]
    async fn hold_supports_180s_clamp_extension_past_10s_and_fail_closed_expiry() {
        let dir = tempfile::tempdir_in("/tmp").unwrap();
        let slots_dir = dir.path().join("slots");
        let analyzer_sockets_dir = dir.path().join("analyzer-sockets");
        let client_sockets_dir = dir.path().join("client-sockets");
        for d in [&slots_dir, &analyzer_sockets_dir, &client_sockets_dir] {
            ensure_private_dir(d).unwrap();
        }
        let tls = TestTls::generate();
        let mut slots = BTreeMap::new();
        for name in ["blue", "green"] {
            let slot_dir = slots_dir.join(name);
            ensure_private_dir(&slot_dir).unwrap();
            slots.insert(
                name.into(),
                SlotEndpoints {
                    lan: BackendTarget::Unix {
                        path: slot_dir.join("backend-http.sock"),
                    },
                    platform_socket: slot_dir.join("analyzer-platform.sock"),
                    management_socket: slot_dir.join("management.sock"),
                    account_pull_issuer: None,
                },
            );
        }
        let cfg = IngressConfig {
            listen: "127.0.0.1:0".parse().unwrap(),
            account_pull_issuer_listen: None,
            tls_cert_pem: tls.cert_pem,
            tls_key_pem: tls.key_pem,
            backend_tls_ca_pem: None,
            slots_dir,
            analyzer_sockets_dir,
            client_sockets_dir,
            slots,
            initial_slot: "blue".into(),
            default_hold_ms: 10_000,
            drain_grace: Duration::from_secs(5),
            control_socket: None,
            handoff_socket: None,
        };
        let shared = build_shared_ingress(
            &cfg,
            "blue".into(),
            "inst-hold-test".into(),
            cfg.instance_control_socket_path("inst-hold-test"),
            true,
        )
        .unwrap();

        // 1. Engage a 15s hold (> 10s), advance 11s -> still held; renew for 30s -> generation-1
        // timer at t=15s must NOT expire or fence the renewed hold!
        assert!(shared.set_hold(15_000));
        let waiter = tokio::spawn({
            let shared = shared.clone();
            async move { shared.wait_for_hold_release().await }
        });
        tokio::task::yield_now().await;

        tokio::time::advance(Duration::from_secs(11)).await;
        tokio::task::yield_now().await;
        assert!(!waiter.is_finished());
        let st = shared.status();
        assert!(st.held);
        assert!(!st.expired_fenced);

        // Renew active hold cleanly before t=15s.
        assert!(shared.set_hold(30_000));
        tokio::time::advance(Duration::from_secs(10)).await;
        tokio::task::yield_now().await;
        assert!(!waiter.is_finished());
        let st = shared.status();
        assert!(st.held);
        assert!(!st.expired_fenced);

        // Switching slot releases the hold cleanly with Proceed.
        shared.switch_slot("green", 0).await.unwrap();
        assert_eq!(waiter.await.unwrap(), HoldWaitOutcome::Proceed);
        let st = shared.status();
        assert_eq!(st.active_slot, "green");
        assert!(!st.held);
        assert!(!st.expired_fenced);

        // 2. Clamp check: requesting 300_000ms clamps to MAX_HOLD_MS (180_000ms),
        // stays held at 179s, and transitions to fail-closed expired_fenced after 180s.
        assert!(shared.set_hold(300_000));
        let waiter2 = tokio::spawn({
            let shared = shared.clone();
            async move { shared.wait_for_hold_release().await }
        });
        tokio::task::yield_now().await;

        tokio::time::advance(Duration::from_secs(179)).await;
        tokio::task::yield_now().await;
        assert!(!waiter2.is_finished());
        assert!(shared.status().held);
        assert!(!shared.status().expired_fenced);

        tokio::time::advance(Duration::from_secs(2)).await;
        tokio::task::yield_now().await;
        assert_eq!(waiter2.await.unwrap(), HoldWaitOutcome::ExpiredFenced);
        let st = shared.status();
        assert!(!st.held);
        assert!(st.expired_fenced);

        // New requests while fenced fail closed immediately without blocking.
        assert_eq!(
            shared.wait_for_hold_release().await,
            HoldWaitOutcome::ExpiredFenced
        );

        // ReleaseHold clears expired_fenced and restores normal serving.
        shared.release_hold();
        let st = shared.status();
        assert!(!st.held);
        assert!(!st.expired_fenced);
        assert_eq!(
            shared.wait_for_hold_release().await,
            HoldWaitOutcome::Proceed
        );
    }

    #[tokio::test]
    async fn ingress_hold_renewal_queues_and_switches_zero_writes_to_old_slot() {
        let dir = tempfile::tempdir_in("/tmp").unwrap();
        let slots_dir = dir.path().join("slots");
        let analyzer_sockets_dir = dir.path().join("analyzer-sockets");
        let client_sockets_dir = dir.path().join("client-sockets");
        let blue_dir = slots_dir.join("blue");
        let green_dir = slots_dir.join("green");
        for d in [
            &slots_dir,
            &analyzer_sockets_dir,
            &client_sockets_dir,
            &blue_dir,
            &green_dir,
        ] {
            ensure_private_dir(d).unwrap();
        }

        let tls = TestTls::generate();
        let backend_stop = CancellationToken::new();
        let blue_hits = Arc::new(AtomicUsize::new(0));
        let green_hits = Arc::new(AtomicUsize::new(0));

        let (blue_lan, blue_lan_task) =
            spawn_counting_tcp_backend("blue", blue_hits.clone(), backend_stop.clone()).await;
        let (green_lan, green_lan_task) =
            spawn_counting_tcp_backend("green", green_hits.clone(), backend_stop.clone()).await;

        let blue_plat = blue_dir.join("platform.sock");
        let blue_mgmt = blue_dir.join("management.sock");
        let green_plat = green_dir.join("platform.sock");
        let green_mgmt = green_dir.join("management.sock");
        let _bp = spawn_counting_unix_h2_backend(
            blue_plat.clone(),
            "blue-plat",
            blue_hits.clone(),
            backend_stop.clone(),
        )
        .await;
        let _bm = spawn_counting_unix_h2_backend(
            blue_mgmt.clone(),
            "blue-mgmt",
            blue_hits.clone(),
            backend_stop.clone(),
        )
        .await;
        let _gp = spawn_counting_unix_h2_backend(
            green_plat.clone(),
            "green-plat",
            green_hits.clone(),
            backend_stop.clone(),
        )
        .await;
        let _gm = spawn_counting_unix_h2_backend(
            green_mgmt.clone(),
            "green-mgmt",
            green_hits.clone(),
            backend_stop.clone(),
        )
        .await;

        let mut slots = BTreeMap::new();
        slots.insert(
            "blue".into(),
            SlotEndpoints {
                lan: BackendTarget::Tcp {
                    addr: blue_lan.to_string(),
                    use_tls: false,
                    tls_server_name: None,
                    protocol: BackendHttpProtocol::Auto,
                },
                platform_socket: blue_plat,
                management_socket: blue_mgmt,
                account_pull_issuer: None,
            },
        );
        slots.insert(
            "green".into(),
            SlotEndpoints {
                lan: BackendTarget::Tcp {
                    addr: green_lan.to_string(),
                    use_tls: false,
                    tls_server_name: None,
                    protocol: BackendHttpProtocol::Auto,
                },
                platform_socket: green_plat,
                management_socket: green_mgmt,
                account_pull_issuer: None,
            },
        );

        let config = IngressConfig {
            listen: "127.0.0.1:0".parse().unwrap(),
            account_pull_issuer_listen: None,
            tls_cert_pem: tls.cert_pem.clone(),
            tls_key_pem: tls.key_pem.clone(),
            backend_tls_ca_pem: None,
            slots_dir,
            analyzer_sockets_dir,
            client_sockets_dir,
            slots,
            initial_slot: "blue".into(),
            default_hold_ms: 10_000,
            drain_grace: Duration::from_secs(5),
            control_socket: None,
            handoff_socket: None,
        };

        let ingress_stop = CancellationToken::new();
        let (ready_tx, ready_rx) = oneshot::channel();
        let ingress_task = tokio::spawn(Ingress::serve_with_ready(
            config,
            Some(ready_tx),
            ingress_stop.clone(),
        ));
        let bound = ready_rx.await.unwrap();

        let mut h2_client = connect_tls_h2(bound.listen, &tls).await;
        let mgmt_stream = UnixStream::connect(&bound.management_socket).await.unwrap();
        let (mgmt_h2, mgmt_conn) =
            hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(mgmt_stream))
                .await
                .unwrap();
        tokio::spawn(async move {
            let _ = mgmt_conn.await;
        });

        // Baseline request hits blue.
        let r0 = h2_client
            .send_request(
                Request::builder()
                    .uri("https://localhost/baseline")
                    .body(Full::new(Bytes::new()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(r0.status(), StatusCode::OK);
        assert_eq!(
            r0.into_body().collect().await.unwrap().to_bytes(),
            "blue:/baseline"
        );
        assert_eq!(blue_hits.load(Ordering::Acquire), 1);

        // Engage > 10s hold (15s), queue 8 TLS writes + 2 UDS writes, renew hold to 120s,
        // and switch to green.
        let mut ctrl = IngressClient::connect(&bound.control_socket).await.unwrap();
        assert!(ctrl.hold(15_000).await.unwrap());

        let mut tls_handles = Vec::new();
        for i in 0..8 {
            let mut client = h2_client.clone();
            tls_handles.push(tokio::spawn(async move {
                client.ready().await.unwrap();
                let resp = client
                    .send_request(
                        Request::builder()
                            .method("POST")
                            .uri(format!("https://localhost/write/{i}"))
                            .body(Full::new(Bytes::new()))
                            .unwrap(),
                    )
                    .await
                    .unwrap();
                assert_eq!(resp.status(), StatusCode::OK);
                let bytes = resp.into_body().collect().await.unwrap().to_bytes();
                String::from_utf8(bytes.to_vec()).unwrap()
            }));
        }
        let mut uds_handles = Vec::new();
        for i in 0..2 {
            let mut client = mgmt_h2.clone();
            uds_handles.push(tokio::spawn(async move {
                client.ready().await.unwrap();
                let resp = client
                    .send_request(
                        Request::builder()
                            .method("POST")
                            .uri(format!("http://localhost/mgmt-write/{i}"))
                            .body(Full::new(Bytes::new()))
                            .unwrap(),
                    )
                    .await
                    .unwrap();
                assert_eq!(resp.status(), StatusCode::OK);
                let bytes = resp.into_body().collect().await.unwrap().to_bytes();
                String::from_utf8(bytes.to_vec()).unwrap()
            }));
        }

        // Wait deterministically until all 10 requests are queued in proxy_request.
        while ctrl.status().await.unwrap().inflight < 10 {
            tokio::task::yield_now().await;
        }
        // Renew the active hold cleanly and verify zero writes reached old slot blue.
        assert!(ctrl.hold(120_000).await.unwrap());
        assert_eq!(blue_hits.load(Ordering::Acquire), 1);
        assert_eq!(green_hits.load(Ordering::Acquire), 0);

        let switched = ctrl.switch("green", 5_000).await.unwrap();
        assert_eq!(switched.active_slot, "green");
        assert!(switched.switched);

        for (i, handle) in tls_handles.into_iter().enumerate() {
            assert_eq!(handle.await.unwrap(), format!("green:/write/{i}"));
        }
        for (i, handle) in uds_handles.into_iter().enumerate() {
            assert_eq!(handle.await.unwrap(), format!("green-mgmt:/mgmt-write/{i}"));
        }
        assert_eq!(
            blue_hits.load(Ordering::Acquire),
            1,
            "zero queued writes may reach old slot A"
        );
        assert_eq!(green_hits.load(Ordering::Acquire), 10);

        drop(h2_client);
        drop(mgmt_h2);
        drop(ctrl);
        ingress_stop.cancel();
        ingress_task.await.unwrap().unwrap();
        backend_stop.cancel();
        blue_lan_task.await.unwrap();
        green_lan_task.await.unwrap();
    }

    #[tokio::test]
    async fn ingress_hold_expiry_fails_closed_and_recovers_on_release_or_switch() {
        let dir = tempfile::tempdir_in("/tmp").unwrap();
        let slots_dir = dir.path().join("slots");
        let analyzer_sockets_dir = dir.path().join("analyzer-sockets");
        let client_sockets_dir = dir.path().join("client-sockets");
        let blue_dir = slots_dir.join("blue");
        let green_dir = slots_dir.join("green");
        for d in [
            &slots_dir,
            &analyzer_sockets_dir,
            &client_sockets_dir,
            &blue_dir,
            &green_dir,
        ] {
            ensure_private_dir(d).unwrap();
        }

        let tls = TestTls::generate();
        let backend_stop = CancellationToken::new();
        let blue_hits = Arc::new(AtomicUsize::new(0));
        let green_hits = Arc::new(AtomicUsize::new(0));

        let (blue_lan, blue_lan_task) =
            spawn_counting_tcp_backend("blue", blue_hits.clone(), backend_stop.clone()).await;
        let (green_lan, green_lan_task) =
            spawn_counting_tcp_backend("green", green_hits.clone(), backend_stop.clone()).await;

        let blue_plat = blue_dir.join("platform.sock");
        let blue_mgmt = blue_dir.join("management.sock");
        let green_plat = green_dir.join("platform.sock");
        let green_mgmt = green_dir.join("management.sock");
        let _bp = spawn_counting_unix_h2_backend(
            blue_plat.clone(),
            "blue-plat",
            blue_hits.clone(),
            backend_stop.clone(),
        )
        .await;
        let _bm = spawn_counting_unix_h2_backend(
            blue_mgmt.clone(),
            "blue-mgmt",
            blue_hits.clone(),
            backend_stop.clone(),
        )
        .await;
        let _gp = spawn_counting_unix_h2_backend(
            green_plat.clone(),
            "green-plat",
            green_hits.clone(),
            backend_stop.clone(),
        )
        .await;
        let _gm = spawn_counting_unix_h2_backend(
            green_mgmt.clone(),
            "green-mgmt",
            green_hits.clone(),
            backend_stop.clone(),
        )
        .await;

        let mut slots = BTreeMap::new();
        slots.insert(
            "blue".into(),
            SlotEndpoints {
                lan: BackendTarget::Tcp {
                    addr: blue_lan.to_string(),
                    use_tls: false,
                    tls_server_name: None,
                    protocol: BackendHttpProtocol::Auto,
                },
                platform_socket: blue_plat,
                management_socket: blue_mgmt,
                account_pull_issuer: None,
            },
        );
        slots.insert(
            "green".into(),
            SlotEndpoints {
                lan: BackendTarget::Tcp {
                    addr: green_lan.to_string(),
                    use_tls: false,
                    tls_server_name: None,
                    protocol: BackendHttpProtocol::Auto,
                },
                platform_socket: green_plat,
                management_socket: green_mgmt,
                account_pull_issuer: None,
            },
        );

        let config = IngressConfig {
            listen: "127.0.0.1:0".parse().unwrap(),
            account_pull_issuer_listen: None,
            tls_cert_pem: tls.cert_pem.clone(),
            tls_key_pem: tls.key_pem.clone(),
            backend_tls_ca_pem: None,
            slots_dir,
            analyzer_sockets_dir,
            client_sockets_dir,
            slots,
            initial_slot: "blue".into(),
            default_hold_ms: 10_000,
            drain_grace: Duration::from_secs(5),
            control_socket: None,
            handoff_socket: None,
        };

        let ingress_stop = CancellationToken::new();
        let (ready_tx, ready_rx) = oneshot::channel();
        let ingress_task = tokio::spawn(Ingress::serve_with_ready(
            config,
            Some(ready_tx),
            ingress_stop.clone(),
        ));
        let bound = ready_rx.await.unwrap();

        let h2_client = connect_tls_h2(bound.listen, &tls).await;
        let mgmt_stream = UnixStream::connect(&bound.management_socket).await.unwrap();
        let (mut mgmt_h2, mgmt_conn) =
            hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(mgmt_stream))
                .await
                .unwrap();
        tokio::spawn(async move {
            let _ = mgmt_conn.await;
        });

        // Baseline hits on blue before hold.
        let (s0, b0) = send_tls_h1_get(bound.listen, &tls, "/ok0").await;
        assert_eq!(s0, StatusCode::OK);
        assert_eq!(b0, "blue:/ok0");
        assert_eq!(blue_hits.load(Ordering::Acquire), 1);

        // Engage long hold first so all 3 requests deterministically queue before expiry.
        let mut ctrl = IngressClient::connect(&bound.control_socket).await.unwrap();
        assert!(ctrl.hold(30_000).await.unwrap());

        let q_h2 = tokio::spawn({
            let mut client = h2_client.clone();
            async move {
                client.ready().await.unwrap();
                let resp = client
                    .send_request(
                        Request::builder()
                            .method("POST")
                            .uri("https://localhost/queued-h2")
                            .body(Full::new(Bytes::new()))
                            .unwrap(),
                    )
                    .await
                    .unwrap();
                let status = resp.status();
                let body = resp.into_body().collect().await.unwrap().to_bytes();
                (status, String::from_utf8(body.to_vec()).unwrap())
            }
        });
        let q_h1 = tokio::spawn({
            let addr = bound.listen;
            let tls_copy = TestTls {
                cert_pem: tls.cert_pem.clone(),
                key_pem: tls.key_pem.clone(),
            };
            async move { send_tls_h1_get(addr, &tls_copy, "/queued-h1").await }
        });
        let q_uds = tokio::spawn({
            let mut client = mgmt_h2.clone();
            async move {
                client.ready().await.unwrap();
                let resp = client
                    .send_request(
                        Request::builder()
                            .method("POST")
                            .uri("http://localhost/trove.management.v1.Management/Create")
                            .header(header::CONTENT_TYPE, "application/json")
                            .header("connect-protocol-version", "1")
                            .body(Full::new(Bytes::from_static(b"{}")))
                            .unwrap(),
                    )
                    .await
                    .unwrap();
                let status = resp.status();
                let ct = resp
                    .headers()
                    .get(header::CONTENT_TYPE)
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("")
                    .to_owned();
                let body = resp.into_body().collect().await.unwrap().to_bytes();
                (status, ct, String::from_utf8(body.to_vec()).unwrap())
            }
        });

        while ctrl.status().await.unwrap().inflight < 3 {
            tokio::task::yield_now().await;
        }
        // Shorten the hold to 1ms so expiry fires cleanly with zero race.
        assert!(ctrl.hold(1).await.unwrap());

        let (h2_status, h2_body) = q_h2.await.unwrap();
        assert_eq!(h2_status, StatusCode::SERVICE_UNAVAILABLE);
        assert!(h2_body.contains(HOLD_EXPIRED_FENCED_MESSAGE));

        let (h1_status, h1_body) = q_h1.await.unwrap();
        assert_eq!(h1_status, StatusCode::SERVICE_UNAVAILABLE);
        assert!(h1_body.contains(HOLD_EXPIRED_FENCED_MESSAGE));

        let (uds_status, uds_ct, uds_body) = q_uds.await.unwrap();
        assert_eq!(uds_status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(uds_ct, "application/json");
        let uds_json: serde_json::Value = serde_json::from_str(&uds_body).unwrap();
        assert_eq!(uds_json["code"], "unavailable");
        assert_eq!(uds_json["message"], HOLD_EXPIRED_FENCED_MESSAGE);

        // ZERO queued requests may have reached demoted slot blue!
        assert_eq!(blue_hits.load(Ordering::Acquire), 1);
        let fenced_status = ctrl.status().await.unwrap();
        assert!(!fenced_status.held);
        assert!(fenced_status.expired_fenced);

        // Fresh post-expiry requests while fenced must also fail closed immediately.
        let (post_h1_status, post_h1_body) =
            send_tls_h1_get(bound.listen, &tls, "/post-expiry").await;
        assert_eq!(post_h1_status, StatusCode::SERVICE_UNAVAILABLE);
        assert!(post_h1_body.contains(HOLD_EXPIRED_FENCED_MESSAGE));

        mgmt_h2.ready().await.unwrap();
        let post_uds = mgmt_h2
            .send_request(
                Request::builder()
                    .method("POST")
                    .uri("http://localhost/trove.management.v1.Management/AfterExpiry")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Full::new(Bytes::from_static(b"{}")))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(post_uds.status(), StatusCode::SERVICE_UNAVAILABLE);
        let post_uds_json: serde_json::Value =
            serde_json::from_slice(&post_uds.into_body().collect().await.unwrap().to_bytes())
                .unwrap();
        assert_eq!(post_uds_json["code"], "unavailable");
        assert_eq!(post_uds_json["message"], HOLD_EXPIRED_FENCED_MESSAGE);
        assert_eq!(
            blue_hits.load(Ordering::Acquire),
            1,
            "zero post-expiry requests may reach demoted slot A"
        );

        // 1) Recovery via ReleaseHold restores normal serving on blue.
        assert!(!ctrl.release_hold().await.unwrap());
        assert!(!ctrl.status().await.unwrap().expired_fenced);
        let (rec_status, rec_body) = send_tls_h1_get(bound.listen, &tls, "/after-release").await;
        assert_eq!(rec_status, StatusCode::OK);
        assert_eq!(rec_body, "blue:/after-release");
        assert_eq!(blue_hits.load(Ordering::Acquire), 2);

        // 2) Re-trigger expiry fence, then recover via Switch to green.
        assert!(ctrl.hold(1).await.unwrap());
        while !ctrl.status().await.unwrap().expired_fenced {
            tokio::task::yield_now().await;
        }
        let (fenced2_status, _) = send_tls_h1_get(bound.listen, &tls, "/fenced-again").await;
        assert_eq!(fenced2_status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(blue_hits.load(Ordering::Acquire), 2);

        let sw = ctrl.switch("green", 5_000).await.unwrap();
        assert_eq!(sw.active_slot, "green");
        assert!(!ctrl.status().await.unwrap().expired_fenced);

        let (green_status, green_body) = send_tls_h1_get(bound.listen, &tls, "/after-switch").await;
        assert_eq!(green_status, StatusCode::OK);
        assert_eq!(green_body, "green:/after-switch");
        assert_eq!(blue_hits.load(Ordering::Acquire), 2);
        assert_eq!(green_hits.load(Ordering::Acquire), 1);

        drop(h2_client);
        drop(mgmt_h2);
        drop(ctrl);
        ingress_stop.cancel();
        ingress_task.await.unwrap().unwrap();
        backend_stop.cancel();
        blue_lan_task.await.unwrap();
        green_lan_task.await.unwrap();
    }

    #[tokio::test]
    async fn per_instance_control_socket_survives_shared_handoff_and_reports_distinct_identity() {
        let dir = tempfile::tempdir_in("/tmp").unwrap();
        let slots_dir = dir.path().join("slots");
        let analyzer_sockets_dir = dir.path().join("analyzer-sockets");
        let client_sockets_dir = dir.path().join("client-sockets");
        let blue_dir = slots_dir.join("blue");
        for d in [
            &slots_dir,
            &analyzer_sockets_dir,
            &client_sockets_dir,
            &blue_dir,
        ] {
            ensure_private_dir(d).unwrap();
        }

        let tls = TestTls::generate();
        let backend_stop = CancellationToken::new();
        let slow_started = CancellationToken::new();
        let slow_release = CancellationToken::new();

        let (blue_lan, blue_lan_task) = spawn_tcp_backend(
            "blue",
            slow_started.clone(),
            slow_release.clone(),
            backend_stop.clone(),
        )
        .await;
        let blue_plat = blue_dir.join("platform.sock");
        let blue_mgmt = blue_dir.join("management.sock");
        let _bp = spawn_unix_h2_backend(blue_plat.clone(), "blue-plat", backend_stop.clone()).await;
        let _bm = spawn_unix_h2_backend(blue_mgmt.clone(), "blue-mgmt", backend_stop.clone()).await;

        let mut slots = BTreeMap::new();
        slots.insert(
            "blue".into(),
            SlotEndpoints {
                lan: BackendTarget::Tcp {
                    addr: blue_lan.to_string(),
                    use_tls: false,
                    tls_server_name: None,
                    protocol: BackendHttpProtocol::Auto,
                },
                platform_socket: blue_plat,
                management_socket: blue_mgmt,
                account_pull_issuer: None,
            },
        );

        let cfg = IngressConfig {
            listen: "127.0.0.1:0".parse().unwrap(),
            account_pull_issuer_listen: None,
            tls_cert_pem: tls.cert_pem.clone(),
            tls_key_pem: tls.key_pem.clone(),
            backend_tls_ca_pem: None,
            slots_dir: slots_dir.clone(),
            analyzer_sockets_dir,
            client_sockets_dir,
            slots,
            initial_slot: "blue".into(),
            default_hold_ms: 5_000,
            drain_grace: Duration::from_secs(5),
            control_socket: None,
            handoff_socket: None,
        };

        let old_stop = CancellationToken::new();
        let (old_tx, old_rx) = oneshot::channel();
        let old_task = tokio::spawn(Ingress::serve_with_ready(
            cfg.clone(),
            Some(old_tx),
            old_stop.clone(),
        ));
        let bound_old = old_rx.await.unwrap();
        assert!(!bound_old.instance_id.is_empty());
        assert_eq!(
            bound_old.instance_control_socket,
            cfg.instance_control_socket_path(&bound_old.instance_id)
        );
        assert!(bound_old.instance_control_socket.exists());

        // Start a slow streaming request pinned on outgoing ingress before handoff.
        let mut pinned_h2 = connect_tls_h2(bound_old.listen, &tls).await;
        let mut slow_resp = pinned_h2
            .send_request(
                Request::builder()
                    .uri("https://localhost/slow")
                    .body(Full::new(Bytes::new()))
                    .unwrap(),
            )
            .await
            .unwrap();
        let chunk1 = slow_resp
            .body_mut()
            .frame()
            .await
            .unwrap()
            .unwrap()
            .into_data()
            .unwrap();
        assert_eq!(chunk1, Bytes::from_static(b"blue:chunk1;"));
        slow_started.cancelled().await;

        // Start receiver in --handoff-receive mode sharing the default control socket path.
        let next_stop = CancellationToken::new();
        let (handoff_tx, handoff_rx) = oneshot::channel();
        let (serving_tx, serving_rx) = oneshot::channel();
        let next_task = tokio::spawn(Ingress::serve_handoff_receive(
            cfg.clone(),
            Some(handoff_tx),
            Some(serving_tx),
            next_stop.clone(),
        ));
        let _ = handoff_rx.await.unwrap();

        // Receiver exposes distinct identity via handoff-control and its own private socket pre-handoff.
        let mut pre_ctrl = IngressClient::connect(cfg.handoff_control_socket_path())
            .await
            .unwrap();
        let next_pre = pre_ctrl.status().await.unwrap();
        drop(pre_ctrl);
        assert!(!next_pre.instance_id.is_empty());
        assert_ne!(next_pre.instance_id, bound_old.instance_id);
        assert_ne!(
            next_pre.instance_control_socket,
            bound_old.instance_control_socket
        );
        assert!(!next_pre.healthy);
        assert!(!next_pre.handed_off);

        let mut next_priv_pre = IngressClient::connect(&next_pre.instance_control_socket)
            .await
            .unwrap();
        let next_priv_st = next_priv_pre.status().await.unwrap();
        drop(next_priv_pre);
        assert_eq!(next_priv_st.instance_id, next_pre.instance_id);
        assert!(!next_priv_st.healthy);

        // Trigger handoff on the shared control socket.
        let mut shared_ctrl = IngressClient::connect(&bound_old.control_socket)
            .await
            .unwrap();
        let handoff = shared_ctrl.handoff_fds(None).await.unwrap();
        assert!(handoff.handed_off && handoff.fd_transferred);
        drop(shared_ctrl);

        let bound_next = serving_rx.await.unwrap();
        assert_eq!(bound_next.instance_id, next_pre.instance_id);
        assert_eq!(bound_next.control_socket, bound_old.control_socket);

        // Shared control socket now belongs to receiver with zero active connections.
        let mut shared_after = IngressClient::connect(&bound_next.control_socket)
            .await
            .unwrap();
        let receiver_st = shared_after.status().await.unwrap();
        drop(shared_after);
        assert_eq!(receiver_st.instance_id, next_pre.instance_id);
        assert!(receiver_st.healthy);
        assert!(!receiver_st.draining);
        assert!(!receiver_st.handed_off);
        assert_eq!(receiver_st.inflight, 0);
        assert_eq!(receiver_st.active_connections, 0);

        // Outgoing ingress's PRIVATE control socket survives handoff and reports its OWN drain counters!
        let mut old_priv = IngressClient::connect(&bound_old.instance_control_socket)
            .await
            .unwrap();
        let old_drain_st = old_priv.status().await.unwrap();
        assert_eq!(old_drain_st.instance_id, bound_old.instance_id);
        assert_eq!(
            old_drain_st.instance_control_socket,
            bound_old.instance_control_socket
        );
        assert!(old_drain_st.draining);
        assert!(old_drain_st.handed_off);
        assert!(old_drain_st.inflight >= 1);
        assert!(old_drain_st.active_connections >= 1);
        assert!(old_drain_st.last_stream_activity_ms > 0);
        // Private per-instance socket rejects mutating operations.
        let mut_err = old_priv.switch("blue", 0).await.unwrap_err();
        assert!(matches!(
            &mut_err,
            IngressError::Remote { code, .. } if code == "readonly"
        ));
        drop(old_priv);

        // Finish the pinned stream -> outgoing drains cleanly and unlinks its private socket.
        slow_release.cancel();
        let remaining = slow_resp.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(remaining, Bytes::from_static(b"blue:chunk2"));
        drop(pinned_h2);

        tokio::time::timeout(Duration::from_secs(5), old_task)
            .await
            .expect("outgoing ingress must exit cleanly once drained")
            .unwrap()
            .unwrap();
        assert!(!bound_old.instance_control_socket.exists());

        // Receiver keeps serving on both shared and private control sockets.
        let mut next_priv_after = IngressClient::connect(&bound_next.instance_control_socket)
            .await
            .unwrap();
        assert!(next_priv_after.status().await.unwrap().healthy);
        drop(next_priv_after);

        next_stop.cancel();
        next_task.await.unwrap().unwrap();
        backend_stop.cancel();
        blue_lan_task.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn activity_aware_drain_keeps_progressing_stream_alive_past_drain_grace_and_exits_when_stalled()
     {
        let dir = tempfile::tempdir_in("/tmp").unwrap();
        let slots_dir = dir.path().join("slots");
        let analyzer_sockets_dir = dir.path().join("analyzer-sockets");
        let client_sockets_dir = dir.path().join("client-sockets");
        for d in [&slots_dir, &analyzer_sockets_dir, &client_sockets_dir] {
            ensure_private_dir(d).unwrap();
        }
        let tls = TestTls::generate();
        let blue_dir = slots_dir.join("blue");
        ensure_private_dir(&blue_dir).unwrap();
        let mut slots = BTreeMap::new();
        slots.insert(
            "blue".into(),
            SlotEndpoints {
                lan: BackendTarget::Unix {
                    path: blue_dir.join("backend-http.sock"),
                },
                platform_socket: blue_dir.join("analyzer-platform.sock"),
                management_socket: blue_dir.join("management.sock"),
                account_pull_issuer: None,
            },
        );
        let cfg = IngressConfig {
            listen: "127.0.0.1:0".parse().unwrap(),
            account_pull_issuer_listen: None,
            tls_cert_pem: tls.cert_pem,
            tls_key_pem: tls.key_pem,
            backend_tls_ca_pem: None,
            slots_dir,
            analyzer_sockets_dir,
            client_sockets_dir,
            slots,
            initial_slot: "blue".into(),
            default_hold_ms: 5_000,
            drain_grace: Duration::from_secs(30),
            control_socket: None,
            handoff_socket: None,
        };
        let shared = build_shared_ingress(
            &cfg,
            "blue".into(),
            "inst-drain-activity".into(),
            cfg.instance_control_socket_path("inst-drain-activity"),
            true,
        )
        .unwrap();

        // 1. Progressing stream emitting chunks every 20s survives > 80s (> 2.5x 30s drain_grace).
        let conn_guard = shared.enter_connection();
        let inflight_guard = shared.enter_inflight();
        let drain_task = tokio::spawn({
            let shared = shared.clone();
            async move {
                shared
                    .wait_until_drained_activity_aware(Duration::from_secs(30))
                    .await;
            }
        });
        tokio::task::yield_now().await;

        for _ in 0..4 {
            tokio::time::advance(Duration::from_secs(20)).await;
            tokio::task::yield_now().await;
            assert!(
                !drain_task.is_finished(),
                "actively progressing stream must NOT be cut off at fixed drain_grace"
            );
            shared.record_stream_activity(65_536);
        }
        assert!(shared.status().last_stream_activity_ms > 0);
        drop(inflight_guard);
        drop(conn_guard);
        tokio::task::yield_now().await;
        drain_task.await.unwrap();

        // 2. Stalled connection with zero byte progress exits cleanly once idle for drain_grace.
        let stalled_conn = shared.enter_connection();
        let stalled_inflight = shared.enter_inflight();
        let stalled_task = tokio::spawn({
            let shared = shared.clone();
            async move {
                shared
                    .wait_until_drained_activity_aware(Duration::from_secs(30))
                    .await;
            }
        });
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_secs(29)).await;
        tokio::task::yield_now().await;
        assert!(!stalled_task.is_finished());
        tokio::time::advance(Duration::from_secs(2)).await;
        tokio::task::yield_now().await;
        stalled_task.await.unwrap();
        drop(stalled_inflight);
        drop(stalled_conn);

        // 3. Stream progresses once at t=5s then stalls: survives past initial 30s, exits 30s after last chunk.
        let partial_conn = shared.enter_connection();
        let partial_inflight = shared.enter_inflight();
        let partial_task = tokio::spawn({
            let shared = shared.clone();
            async move {
                shared
                    .wait_until_drained_activity_aware(Duration::from_secs(30))
                    .await;
            }
        });
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_secs(5)).await;
        shared.record_stream_activity(1_024);
        tokio::time::advance(Duration::from_secs(29)).await;
        tokio::task::yield_now().await;
        assert!(
            !partial_task.is_finished(),
            "stream idle for only 29s since last chunk must still be draining"
        );
        tokio::time::advance(Duration::from_secs(2)).await;
        tokio::task::yield_now().await;
        partial_task.await.unwrap();
        drop(partial_inflight);
        drop(partial_conn);
    }
}
