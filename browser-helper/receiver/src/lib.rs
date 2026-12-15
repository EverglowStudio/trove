//! Bounded, authenticated, volatile capture inbox. No task or durable success claims.

mod credentials;
pub mod native;

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::Duration,
};

use axum::{
    Router,
    body::to_bytes,
    extract::{Request, State},
    http::{HeaderValue, Method, StatusCode},
    response::{IntoResponse, Response},
    routing::any,
};
use hyper_util::{rt::TokioIo, service::TowerToHyperService};
use subtle::ConstantTimeEq;
use tokio::{
    net::TcpListener,
    sync::{Notify, Semaphore},
    task::JoinSet,
};
pub use tokio_util::sync::CancellationToken;
use trove_browser_contract::{
    Capture, CaptureReceipt, CredentialTarget, MAX_CAPTURE_BYTES, ReceiptState, unix_ms,
};

pub use credentials::{CREDENTIAL_PATH, CREDENTIAL_TARGET_PATH};

pub const MAX_CAPTURES: usize = 32;
pub const MAX_CONNECTIONS: usize = 8;
pub const CAPTURE_PATH: &str = "/v1/browser/captures";

pub struct Config {
    pub capture_token: String,
    pub consumer_token: String,
    pub extension_origin: String,
    pub authorized_until_ms: u64,
}

pub struct Receiver {
    capture_token: [u8; 32],
    consumer_token: [u8; 32],
    origin: String,
    authorized_until_ms: u64,
    credential_target: Option<CredentialTarget>,
    entries: Mutex<Entries>,
    pending: Notify,
}

#[derive(Default)]
struct Entries {
    by_id: HashMap<String, Entry>,
    sealed: bool,
    credentials: Option<credentials::Entry>,
}

struct Entry {
    accepted_at_ms: u64,
    digest: blake3::Hash,
    receipt: CaptureReceipt,
    capture: Option<Capture>,
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("browser helper authorization is missing or expired")]
    Unauthorized,
    #[error("browser helper origin or operation is forbidden")]
    Forbidden,
    #[error("browser capture is absent or expired")]
    NotFound,
    #[error("browser capture ID was reused or already claimed")]
    Conflict,
    #[error("browser capture inbox is full")]
    Capacity,
    #[error("browser capture inbox is closed")]
    Closed,
    #[error("invalid browser helper request")]
    Invalid,
    #[error("browser capture request exceeds its byte budget")]
    TooLarge,
    #[error("browser helper state is unavailable")]
    Internal,
    #[error(transparent)]
    Capture(#[from] trove_browser_contract::Error),
}

impl Receiver {
    pub fn new(config: Config) -> Result<Arc<Self>, Error> {
        Self::configured(config, None)
    }

    fn configured(config: Config, target: Option<CredentialTarget>) -> Result<Arc<Self>, Error> {
        if let Some(target) = &target {
            target.validate(unix_ms()?)?;
            if target.expires_at_ms > config.authorized_until_ms {
                return Err(Error::Invalid);
            }
        }
        for token in [&config.capture_token, &config.consumer_token] {
            if token.len() < 32 || token.len() > 256 || !token.bytes().all(|b| b.is_ascii_graphic())
            {
                return Err(Error::Invalid);
            }
        }
        let extension_id = config
            .extension_origin
            .strip_prefix("chrome-extension://")
            .ok_or(Error::Invalid)?;
        if extension_id.len() != 32
            || !extension_id.bytes().all(|b| (b'a'..=b'p').contains(&b))
            || config.capture_token == config.consumer_token
            || config.authorized_until_ms <= unix_ms()?
        {
            return Err(Error::Invalid);
        }
        Ok(Arc::new(Self {
            capture_token: *blake3::hash(config.capture_token.as_bytes()).as_bytes(),
            consumer_token: *blake3::hash(config.consumer_token.as_bytes()).as_bytes(),
            origin: config.extension_origin,
            authorized_until_ms: config.authorized_until_ms,
            credential_target: target,
            entries: Mutex::new(Entries::default()),
            pending: Notify::new(),
        }))
    }

    pub fn accept(&self, capture: Capture, now_ms: u64) -> Result<CaptureReceipt, Error> {
        self.media_mode()?;
        self.active(now_ms)?;
        let bytes = capture.encode(now_ms)?;
        let digest = blake3::hash(&bytes);
        let mut entries = self.entries.lock().map_err(|_| Error::Internal)?;
        if entries.sealed {
            return Err(Error::Closed);
        }
        entries
            .by_id
            .retain(|_, entry| entry.receipt.expires_at_ms > now_ms);
        if let Some(entry) = entries.by_id.get(&capture.capture_id) {
            return if entry.digest == digest {
                Ok(entry.receipt.clone())
            } else {
                Err(Error::Conflict)
            };
        }
        if entries.by_id.len() >= MAX_CAPTURES {
            return Err(Error::Capacity);
        }
        let receipt = capture.receipt()?;
        entries.by_id.insert(
            capture.capture_id.clone(),
            Entry {
                accepted_at_ms: now_ms,
                digest,
                receipt: receipt.clone(),
                capture: Some(capture),
            },
        );
        drop(entries);
        self.pending.notify_waiters();
        Ok(receipt)
    }

    /// Observe the earliest pending receipt by acceptance time, then ID. This does
    /// not claim it: concurrent consumers still arbitrate through atomic `claim`.
    /// Cancellation or a sealed, drained inbox returns `None`; authorization
    /// expiry remains an error, including while draining a sealed inbox.
    pub async fn next_pending(
        &self,
        stop: &CancellationToken,
    ) -> Result<Option<CaptureReceipt>, Error> {
        self.media_mode()?;
        loop {
            if stop.is_cancelled() {
                return Ok(None);
            }
            let notified = self.pending.notified();
            tokio::pin!(notified);
            // Register before scanning so acceptance/sealing cannot lose a wakeup.
            notified.as_mut().enable();
            let remaining = {
                let entries = self.entries.lock().map_err(|_| Error::Internal)?;
                if stop.is_cancelled() {
                    return Ok(None);
                }
                let now_ms = unix_ms()?;
                self.active(now_ms)?;
                if let Some(entry) = entries
                    .by_id
                    .values()
                    .filter(|entry| entry.capture.is_some() && entry.receipt.expires_at_ms > now_ms)
                    .min_by_key(|entry| (entry.accepted_at_ms, entry.receipt.capture_id.as_str()))
                {
                    return Ok(Some(entry.receipt.clone()));
                }
                if entries.sealed {
                    return Ok(None);
                }
                Duration::from_millis(self.authorized_until_ms - now_ms)
            };
            tokio::select! { biased;
                _ = stop.cancelled() => return Ok(None),
                _ = notified => {},
                _ = tokio::time::sleep(remaining) => {},
            }
        }
    }

    /// Stop admission atomically with acceptance, preserving pending captures and
    /// tombstones for normal claim/revoke and expiry. The host drains before it
    /// stops `serve`, whose existing shutdown still clears all entries.
    pub fn seal(&self) -> Result<(), Error> {
        self.entries.lock().map_err(|_| Error::Internal)?.sealed = true;
        self.pending.notify_waiters();
        Ok(())
    }

    /// At most once within this process. Losing a claim response is an unknown
    /// handoff result, not permission to create another business task automatically.
    pub fn claim(&self, id: &str, now_ms: u64) -> Result<Capture, Error> {
        self.media_mode()?;
        self.active(now_ms)?;
        let mut entries = self.entries.lock().map_err(|_| Error::Internal)?;
        entries
            .by_id
            .retain(|_, entry| entry.receipt.expires_at_ms > now_ms);
        let entry = entries.by_id.get_mut(id).ok_or(Error::NotFound)?;
        let capture = entry.capture.take().ok_or(Error::Conflict)?;
        entry.receipt.state = ReceiptState::Claimed;
        Ok(capture)
    }

    /// Revokes only an unclaimed handoff. Task cancellation belongs to the host.
    pub fn revoke(&self, id: &str, now_ms: u64) -> Result<(), Error> {
        self.media_mode()?;
        self.active(now_ms)?;
        let mut entries = self.entries.lock().map_err(|_| Error::Internal)?;
        entries
            .by_id
            .retain(|_, entry| entry.receipt.expires_at_ms > now_ms);
        let entry = entries.by_id.get_mut(id).ok_or(Error::NotFound)?;
        // The original DELETE may have committed before its response was lost.
        // A claimed handoff still conflicts and can only be cancelled as a job.
        if entry.receipt.state == ReceiptState::Revoked {
            return Ok(());
        }
        if entry.capture.take().is_none() {
            return Err(Error::Conflict);
        }
        // Keep an idempotency tombstone until expiry, preventing retry resurrection.
        entry.receipt.state = ReceiptState::Revoked;
        Ok(())
    }

    pub fn expire(&self, now_ms: u64) -> Result<(), Error> {
        let mut entries = self.entries.lock().map_err(|_| Error::Internal)?;
        entries.by_id.retain(|_, entry| {
            now_ms < self.authorized_until_ms && now_ms < entry.receipt.expires_at_ms
        });
        let changed = entries
            .credentials
            .as_mut()
            .is_some_and(|entry| entry.expire_pending(now_ms));
        drop(entries);
        if changed {
            self.pending.notify_waiters();
        }
        Ok(())
    }

    pub fn clear(&self) -> Result<(), Error> {
        let mut entries = self.entries.lock().map_err(|_| Error::Internal)?;
        if self.credential_target.is_some() {
            entries.sealed = true;
            if entries
                .credentials
                .as_ref()
                .is_some_and(credentials::Entry::is_writing)
            {
                // Transport cleanup cannot erase an owned write awaiting its ACK.
                drop(entries);
                self.pending.notify_waiters();
                return Err(Error::Conflict);
            }
            entries.credentials = None;
        }
        entries.by_id.clear();
        drop(entries);
        self.pending.notify_waiters();
        Ok(())
    }

    fn media_mode(&self) -> Result<(), Error> {
        if self.credential_target.is_some() {
            return Err(Error::Forbidden);
        }
        Ok(())
    }

    fn active(&self, now_ms: u64) -> Result<(), Error> {
        if now_ms >= self.authorized_until_ms
            || self
                .credential_target
                .as_ref()
                .is_some_and(|target| now_ms >= target.expires_at_ms)
        {
            return Err(Error::Unauthorized);
        }
        Ok(())
    }

    fn authorize(&self, request: &Request, consumer: bool) -> Result<(), Error> {
        self.active(unix_ms()?)?;
        if let Some(origin) = request.headers().get("origin")
            && (consumer || origin.as_bytes() != self.origin.as_bytes())
        {
            return Err(Error::Forbidden);
        }
        let value = request
            .headers()
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("Bearer "))
            .ok_or(Error::Unauthorized)?;
        if value.len() > 256 {
            return Err(Error::Unauthorized);
        }
        let expected = if consumer {
            &self.consumer_token
        } else {
            &self.capture_token
        };
        if !bool::from(blake3::hash(value.as_bytes()).as_bytes().ct_eq(expected)) {
            return Err(Error::Unauthorized);
        }
        Ok(())
    }

    async fn dispatch(&self, request: Request) -> Result<Response, Error> {
        if request.uri().query().is_some() {
            return Err(Error::Invalid);
        }
        if self.credential_target.is_some() {
            return self.dispatch_credentials(request).await;
        }
        let method = request.method().clone();
        let path = request.uri().path().to_owned();
        if method == Method::OPTIONS {
            let allowed = if path == CAPTURE_PATH {
                "POST"
            } else if path
                .strip_prefix(&format!("{CAPTURE_PATH}/"))
                .is_some_and(valid_id)
            {
                "DELETE"
            } else {
                return Err(Error::Forbidden);
            };
            if request.headers().get("origin").map(HeaderValue::as_bytes)
                != Some(self.origin.as_bytes())
                || request
                    .headers()
                    .get("access-control-request-method")
                    .and_then(|v| v.to_str().ok())
                    != Some(allowed)
            {
                return Err(Error::Forbidden);
            }
            let mut response = StatusCode::NO_CONTENT.into_response();
            response.headers_mut().insert(
                "access-control-allow-methods",
                HeaderValue::from_static(allowed),
            );
            response.headers_mut().insert(
                "access-control-allow-headers",
                HeaderValue::from_static("authorization, content-type"),
            );
            return Ok(response);
        }
        if path == CAPTURE_PATH && method == Method::POST {
            self.authorize(&request, false)?;
            if request
                .headers()
                .get("content-type")
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.split(';').next())
                != Some("application/json")
            {
                return Err(Error::Invalid);
            }
            let bytes = to_bytes(request.into_body(), MAX_CAPTURE_BYTES)
                .await
                .map_err(|_| Error::TooLarge)?;
            let now = unix_ms()?;
            let capture = Capture::parse(&bytes, now)?;
            let receipt = self.accept(capture, now)?;
            return Ok((StatusCode::ACCEPTED, axum::Json(receipt)).into_response());
        }
        let suffix = path
            .strip_prefix(&format!("{CAPTURE_PATH}/"))
            .ok_or(Error::NotFound)?;
        if let Some(id) = suffix.strip_suffix("/claim") {
            if method != Method::POST || !valid_id(id) {
                return Err(Error::Invalid);
            }
            self.authorize(&request, true)?;
            let capture = self.claim(id, unix_ms()?)?;
            return Ok(axum::Json(capture).into_response());
        }
        if method == Method::DELETE && valid_id(suffix) {
            self.authorize(&request, false)?;
            self.revoke(suffix, unix_ms()?)?;
            return Ok(StatusCode::NO_CONTENT.into_response());
        }
        Err(Error::NotFound)
    }
}

fn valid_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
}

async fn handle(State(receiver): State<Arc<Receiver>>, request: Request) -> Response {
    let allow_origin = request
        .headers()
        .get("origin")
        .is_some_and(|v| v.as_bytes() == receiver.origin.as_bytes());
    let mut response = match receiver.dispatch(request).await {
        Ok(response) => response,
        Err(error) => error.into_response(),
    };
    response
        .headers_mut()
        .insert("cache-control", HeaderValue::from_static("no-store"));
    response.headers_mut().insert(
        "x-content-type-options",
        HeaderValue::from_static("nosniff"),
    );
    if allow_origin && let Ok(origin) = HeaderValue::from_str(&receiver.origin) {
        response
            .headers_mut()
            .insert("access-control-allow-origin", origin);
        response
            .headers_mut()
            .insert("vary", HeaderValue::from_static("Origin"));
    }
    response
}

impl IntoResponse for Error {
    fn into_response(self) -> Response {
        use trove_browser_contract::Error as CaptureError;
        let status = match self {
            Self::Unauthorized | Self::Capture(CaptureError::Expired) => StatusCode::UNAUTHORIZED,
            Self::Forbidden | Self::Capture(CaptureError::HeaderScope) => StatusCode::FORBIDDEN,
            Self::NotFound => StatusCode::NOT_FOUND,
            Self::Conflict => StatusCode::CONFLICT,
            Self::Capacity => StatusCode::TOO_MANY_REQUESTS,
            Self::Closed => StatusCode::SERVICE_UNAVAILABLE,
            Self::TooLarge | Self::Capture(CaptureError::Capacity) => StatusCode::PAYLOAD_TOO_LARGE,
            Self::Internal => StatusCode::INTERNAL_SERVER_ERROR,
            _ => StatusCode::BAD_REQUEST,
        };
        (
            status,
            axum::Json(serde_json::json!({"error": self.to_string()})),
        )
            .into_response()
    }
}

/// Bound TCP connections and total request time as well as decoded JSON size.
/// Only a same-machine helper binds here; NAS integration consumes Capture through
/// the authenticated product transport and issues a lease in its own namespace.
pub async fn serve(
    listener: TcpListener,
    receiver: Arc<Receiver>,
    stop: CancellationToken,
) -> std::io::Result<()> {
    if !listener.local_addr()?.ip().is_loopback() {
        return Err(std::io::Error::other("browser helper must bind loopback"));
    }
    let router = Router::new()
        .fallback(any(handle))
        .with_state(receiver.clone());
    let slots = Arc::new(Semaphore::new(MAX_CONNECTIONS));
    let mut tasks = JoinSet::new();
    let mut sweep = tokio::time::interval(Duration::from_secs(1));
    let transport_stop = stop.child_token();
    let mut result = loop {
        tokio::select! { biased;
            _ = stop.cancelled() => break Ok(()),
            joined = tasks.join_next(), if !tasks.is_empty() => {
                if joined.is_some_and(|result| result.is_err()) {
                    break Err(std::io::Error::other("browser helper connection task failed"));
                }
            }
            _ = sweep.tick() => {
                let expiry = unix_ms().map_err(Error::from).and_then(|now| receiver.expire(now));
                if expiry.is_err() { break Err(std::io::Error::other("browser helper expiry failed")); }
            }
            accepted = listener.accept() => {
                let (socket, _) = match accepted { Ok(value) => value, Err(error) => break Err(error) };
                let Ok(permit) = slots.clone().try_acquire_owned() else { drop(socket); continue; };
                let service = TowerToHyperService::new(router.clone());
                let stop = transport_stop.clone();
                tasks.spawn(async move {
                    let _permit = permit;
                    let mut builder = hyper::server::conn::http1::Builder::new();
                    builder.keep_alive(false).max_buf_size(16 * 1024);
                    tokio::select! {
                        _ = stop.cancelled() => {},
                        _ = tokio::time::timeout(Duration::from_secs(30), builder.serve_connection(TokioIo::new(socket), service)) => {},
                    }
                });
            }
        }
    };
    transport_stop.cancel();
    while let Some(joined) = tasks.join_next().await {
        if joined.is_err() && result.is_ok() {
            result = Err(std::io::Error::other(
                "browser helper connection task failed during close",
            ));
        }
    }
    receiver
        .clear()
        .map_err(|_| std::io::Error::other("browser helper cleanup failed"))?;
    result
}
