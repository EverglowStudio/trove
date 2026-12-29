//! Security-hardened browser ConnectRPC transport and portable endpoint/token/redaction
//! invariants for Trove remote management (P0-01 + P1-01).
//!
//! Security contract:
//! 1. Endpoint normalization allows ONLY `https://` or explicit loopback
//!    (`http://127.0.0.1`, `http://[::1]`, `http://localhost`), strictly rejecting
//!    embedded credentials, query strings, fragments, non-http(s) schemes, and
//!    non-loopback cleartext HTTP.
//! 2. Browser `fetch` (`wasm32`) explicitly enforces `credentials: "omit"`,
//!    `redirect: "error"`, `cache: "no-store"`, `referrerPolicy: "no-referrer"`, and
//!    per-request + live authorization-generation `AbortSignal` cancellation.
//! 3. `Authorization: Bearer <token>` and `x-trove-management: <token>` are validated as
//!    distinct sensitive tokens bound strictly to `(target_node_id, workspace_id, generation)`.
//!    Revoking authorization immediately aborts all in-flight fetches/streams and rejects new
//!    requests before touching the network.
//! 4. All HTTP redirects (3xx) are rejected without following, ambient cookie/credential
//!    headers are stripped, and upstream error bodies / tokens / URLs are strictly redacted
//!    to allowlisted static diagnostics before reaching UI snapshots, logs, or recordings.

use crate::{
    error::{UiError, UiErrorCode},
    management_ops::portable::{sanitize_management_error, static_management_error_message},
};
use bytes::Bytes;
use connectrpc::{
    ConnectError, ErrorCode, Protocol,
    client::{ClientBody, ClientConfig, ClientTransport},
};
use http::{
    HeaderMap, HeaderName, HeaderValue, Response, StatusCode, Uri,
    header::{AUTHORIZATION, COOKIE, PROXY_AUTHORIZATION, REFERER},
};
use http_body::{Body, Frame};
use http_body_util::BodyExt;
use std::{
    fmt,
    future::Future,
    net::{Ipv4Addr, Ipv6Addr},
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    task::{Context, Poll},
};
use tokio::sync::watch;
use trove_management::api::ManagementServiceClient;
use url::{Host, Url};

#[cfg(target_arch = "wasm32")]
use std::{collections::BTreeMap, sync::Mutex};

/// Canonical ConnectRPC service path prefix for `trove.management.v1.ManagementService`.
pub const MANAGEMENT_SERVICE_PREFIX: &str = "/trove.management.v1.ManagementService/";

/// Dedicated management authorization header required alongside Bearer authentication.
pub const MANAGEMENT_HEADER_NAME: &str = "x-trove-management";

/// Maximum Connect message size for remote management RPCs (2 MiB, matching native daemon/paired).
pub const MAX_MANAGEMENT_MESSAGE_BYTES: usize = 2 * 1024 * 1024;

/// Maximum Connect element memory budget for remote management RPCs (4 MiB).
pub const MAX_MANAGEMENT_ELEMENT_MEMORY_BYTES: usize = 4 * 1024 * 1024;

/// Maximum request body size buffered before issuing browser `fetch` (4 MiB).
#[cfg(target_arch = "wasm32")]
const MAX_WASM_REQUEST_BYTES: usize = 4 * 1024 * 1024;

/// Maximum single chunk size accepted from a browser `ReadableStreamDefaultReader` (4 MiB).
#[cfg(target_arch = "wasm32")]
const MAX_WASM_FETCH_CHUNK_BYTES: u32 = 4 * 1024 * 1024;

/// Maximum non-2xx upstream error body bytes inspected solely for a Connect JSON `"code"` field.
const MAX_ERROR_CODE_INSPECT_BYTES: usize = 16 * 1024;

const STRIPPED_AMBIENT_HEADERS: &[&str] = &[
    "x-trove-management",
    "x-weft-pair",
    "x-weft-remote",
    "forwarded",
    "x-forwarded-for",
    "x-forwarded-host",
    "x-forwarded-proto",
];

/// Map a [`ConnectError`] [`ErrorCode`] to a strictly allowlisted static diagnostic string.
pub fn static_connect_error_message(code: ErrorCode) -> &'static str {
    let ui_code = match code {
        ErrorCode::InvalidArgument | ErrorCode::OutOfRange => UiErrorCode::InvalidArgument,
        ErrorCode::AlreadyExists | ErrorCode::Aborted => UiErrorCode::Conflict,
        ErrorCode::ResourceExhausted => UiErrorCode::ResourceExhausted,
        ErrorCode::DeadlineExceeded => UiErrorCode::DeadlineExceeded,
        ErrorCode::Canceled => UiErrorCode::Cancelled,
        ErrorCode::FailedPrecondition => UiErrorCode::FailedPrecondition,
        ErrorCode::NotFound => UiErrorCode::NotFound,
        ErrorCode::PermissionDenied => UiErrorCode::PermissionDenied,
        ErrorCode::Unauthenticated => UiErrorCode::Unauthenticated,
        ErrorCode::Unavailable => UiErrorCode::Unavailable,
        ErrorCode::Unimplemented => UiErrorCode::Unsupported,
        _ => UiErrorCode::Internal,
    };
    static_management_error_message(ui_code)
}

/// Strictly redact a management [`UiError`] so Bearer tokens, management tokens, sensitive URL
/// segments, and raw upstream response bodies can NEVER leak into snapshots, logs, or recordings.
pub fn redact_management_error(error: &UiError) -> UiError {
    let mut sanitized = error.clone();
    sanitize_management_error(&mut sanitized);
    sanitized
}

/// Strictly redact a management [`ConnectError`] to its error code and an allowlisted static
/// message, discarding all raw upstream error bodies, URLs, tokens, headers, and source chains.
pub fn redact_management_connect_error(error: &ConnectError) -> ConnectError {
    ConnectError::new(error.code, static_connect_error_message(error.code))
}

fn is_explicit_loopback_host(host: &Host<&str>) -> bool {
    match host {
        Host::Domain(domain) => domain.eq_ignore_ascii_case("localhost"),
        Host::Ipv4(ip) => *ip == Ipv4Addr::LOCALHOST,
        Host::Ipv6(ip) => *ip == Ipv6Addr::LOCALHOST,
    }
}

fn canonical_host_key(host: &Host<&str>) -> String {
    match host {
        Host::Domain(domain) => domain.to_ascii_lowercase(),
        Host::Ipv4(ip) => ip.to_string(),
        Host::Ipv6(ip) => format!("[{ip}]"),
    }
}

fn contains_control_chars(value: &str) -> bool {
    value.bytes().any(|b| b <= 0x1F || b == 0x7F)
}

/// Validate and normalize a remote management base endpoint URL.
///
/// Allows ONLY:
/// - `https://<host>[:port][/optional/base/path]`
/// - Explicit loopback `http://127.0.0.1[:port][/...]`, `http://[::1][:port][/...]`,
///   or `http://localhost[:port][/...]`
///
/// Strictly rejects:
/// - Empty strings or control characters
/// - Embedded URL credentials (`username` or `password`)
/// - Query strings (`?...`) or fragments (`#...`)
/// - Non-HTTP(S) schemes or non-loopback cleartext `http://`
pub fn validate_management_endpoint(raw_url: &str) -> Result<String, UiError> {
    let trimmed = raw_url.trim();
    if trimmed.is_empty() || contains_control_chars(trimmed) {
        return Err(UiError::invalid_argument(
            "invalid management endpoint configuration",
        ));
    }
    let parsed = Url::parse(trimmed)
        .map_err(|_| UiError::invalid_argument("invalid management endpoint configuration"))?;
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err(UiError::invalid_argument(
            "management endpoint must not contain embedded credentials",
        ));
    }
    if parsed.query().is_some() || parsed.fragment().is_some() {
        return Err(UiError::invalid_argument(
            "management endpoint must not contain query parameters or fragments",
        ));
    }
    let host = parsed
        .host()
        .ok_or_else(|| UiError::invalid_argument("management endpoint requires a valid host"))?;
    let scheme = parsed.scheme();
    let allowed = match scheme {
        "https" => true,
        "http" => is_explicit_loopback_host(&host),
        _ => false,
    };
    if !allowed {
        return Err(UiError::invalid_argument(
            "management endpoint must use HTTPS or explicit loopback HTTP",
        ));
    }
    let normalized = parsed.as_str().trim_end_matches('/').to_owned();
    let uri: Uri = normalized
        .parse()
        .map_err(|_| UiError::invalid_argument("invalid management endpoint configuration"))?;
    if uri.scheme_str().is_none() || uri.authority().is_none() || uri.query().is_some() {
        return Err(UiError::invalid_argument(
            "invalid management endpoint configuration",
        ));
    }
    Ok(normalized)
}

fn validate_secret_token(raw: &str) -> Result<&str, UiError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(UiError::unauthenticated(static_management_error_message(
            UiErrorCode::Unauthenticated,
        )));
    }
    if trimmed
        .bytes()
        .any(|b| b <= 0x20 || b == 0x7F || !b.is_ascii())
    {
        return Err(UiError::invalid_argument(static_management_error_message(
            UiErrorCode::InvalidArgument,
        )));
    }
    Ok(trimmed)
}

fn validate_scope_id(raw: &str) -> Result<String, UiError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || contains_control_chars(trimmed) {
        return Err(UiError::invalid_argument(static_management_error_message(
            UiErrorCode::InvalidArgument,
        )));
    }
    Ok(trimmed.to_owned())
}

/// Live target-bound authorization handle controlling a [`RestrictedManagementTransport`].
///
/// Calling [`Self::revoke`] increments the authorization generation, wakes all active
/// requests and server streams, and (on `wasm32`) synchronously invokes `AbortController::abort()`
/// on every in-flight browser `fetch` and `ReadableStream`.
#[derive(Clone)]
pub struct ManagementAuthHandle {
    inner: Arc<ManagementAuthInner>,
}

struct ManagementAuthInner {
    target_node_id: String,
    workspace_id: String,
    generation: AtomicU64,
    revoked: AtomicBool,
    revocation_tx: watch::Sender<u64>,
    #[cfg(target_arch = "wasm32")]
    next_abort_id: AtomicU64,
    #[cfg(target_arch = "wasm32")]
    abort_registry: Mutex<BTreeMap<u64, send_wrapper::SendWrapper<web_sys::AbortController>>>,
}

impl fmt::Debug for ManagementAuthHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ManagementAuthHandle")
            .field("target_node_id", &self.inner.target_node_id)
            .field("workspace_id", &self.inner.workspace_id)
            .field("generation", &self.generation())
            .field("revoked", &self.is_revoked())
            .finish()
    }
}

impl ManagementAuthHandle {
    pub fn new(
        target_node_id: impl Into<String>,
        workspace_id: impl Into<String>,
    ) -> Result<Self, UiError> {
        let target_node_id = validate_scope_id(&target_node_id.into())?;
        let workspace_id = validate_scope_id(&workspace_id.into())?;
        let (revocation_tx, _rx) = watch::channel(1u64);
        Ok(Self {
            inner: Arc::new(ManagementAuthInner {
                target_node_id,
                workspace_id,
                generation: AtomicU64::new(1),
                revoked: AtomicBool::new(false),
                revocation_tx,
                #[cfg(target_arch = "wasm32")]
                next_abort_id: AtomicU64::new(1),
                #[cfg(target_arch = "wasm32")]
                abort_registry: Mutex::new(BTreeMap::new()),
            }),
        })
    }

    pub fn target_node_id(&self) -> &str {
        &self.inner.target_node_id
    }

    pub fn workspace_id(&self) -> &str {
        &self.inner.workspace_id
    }

    pub fn generation(&self) -> u64 {
        self.inner.generation.load(Ordering::Acquire)
    }

    pub fn is_revoked(&self) -> bool {
        self.inner.revoked.load(Ordering::Acquire)
    }

    /// Returns `true` iff authorization is live and still at `expected_generation`.
    pub fn is_generation_active(&self, expected_generation: u64) -> bool {
        !self.inner.revoked.load(Ordering::Acquire)
            && self.inner.generation.load(Ordering::Acquire) == expected_generation
    }

    /// Subscribe to authorization generation updates / revocation wakeups.
    pub fn subscribe_revocation(&self) -> watch::Receiver<u64> {
        self.inner.revocation_tx.subscribe()
    }

    /// Permanently revoke authorization for this handle, advancing the authorization generation
    /// and aborting every in-flight fetch request and stream immediately.
    pub fn revoke(&self) -> u64 {
        self.inner.revoked.store(true, Ordering::Release);
        let next_gen = self.inner.generation.fetch_add(1, Ordering::AcqRel) + 1;
        let _ = self.inner.revocation_tx.send_replace(next_gen);
        #[cfg(target_arch = "wasm32")]
        {
            let controllers: Vec<send_wrapper::SendWrapper<web_sys::AbortController>> = {
                let mut reg = self
                    .inner
                    .abort_registry
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                std::mem::take(&mut *reg).into_values().collect()
            };
            for controller in controllers {
                controller.abort();
            }
        }
        next_gen
    }

    #[cfg(target_arch = "wasm32")]
    fn register_abort_controller(
        &self,
        expected_generation: u64,
        controller: web_sys::AbortController,
    ) -> Result<u64, ConnectError> {
        let mut reg = self
            .inner
            .abort_registry
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if !self.is_generation_active(expected_generation) {
            controller.abort();
            return Err(ConnectError::permission_denied(
                static_management_error_message(UiErrorCode::PermissionDenied),
            ));
        }
        let id = self.inner.next_abort_id.fetch_add(1, Ordering::AcqRel);
        reg.insert(id, send_wrapper::SendWrapper::new(controller));
        Ok(id)
    }

    #[cfg(target_arch = "wasm32")]
    fn unregister_abort_controller(&self, id: u64) {
        let mut reg = self
            .inner
            .abort_registry
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        reg.remove(&id);
    }
}

/// Validated configuration binding a remote management endpoint, target identity, and distinct
/// dual tokens (`Authorization: Bearer` + `x-trove-management`) to an authorization generation.
#[derive(Clone)]
pub struct RestrictedManagementFetchConfig {
    endpoint: String,
    base_uri: Uri,
    origin_scheme: String,
    origin_host: String,
    origin_port: Option<u16>,
    base_path: String,
    target_node_id: String,
    workspace_id: String,
    bearer_header: HeaderValue,
    management_header: HeaderValue,
    bound_generation: u64,
    use_json: bool,
}

impl fmt::Debug for RestrictedManagementFetchConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RestrictedManagementFetchConfig")
            .field("endpoint", &self.endpoint)
            .field("target_node_id", &self.target_node_id)
            .field("workspace_id", &self.workspace_id)
            .field("bearer_header", &"<redacted>")
            .field("management_header", &"<redacted>")
            .field("bound_generation", &self.bound_generation)
            .field("use_json", &self.use_json)
            .finish()
    }
}

impl RestrictedManagementFetchConfig {
    /// Validate endpoint, target identity, and distinct dual tokens, returning the hardened
    /// configuration paired with its live [`ManagementAuthHandle`].
    pub fn new(
        endpoint: &str,
        target_node_id: impl Into<String>,
        workspace_id: impl Into<String>,
        bearer_token: &str,
        management_token: &str,
    ) -> Result<(Self, ManagementAuthHandle), UiError> {
        let normalized = validate_management_endpoint(endpoint)?;
        let parsed = Url::parse(&normalized)
            .map_err(|_| UiError::invalid_argument("invalid management endpoint configuration"))?;
        let base_uri: Uri = normalized
            .parse()
            .map_err(|_| UiError::invalid_argument("invalid management endpoint configuration"))?;
        let origin_scheme = parsed.scheme().to_owned();
        let host = parsed.host().ok_or_else(|| {
            UiError::invalid_argument("invalid management endpoint configuration")
        })?;
        let origin_host = canonical_host_key(&host);
        let origin_port = parsed.port_or_known_default();
        let base_path = parsed.path().trim_end_matches('/').to_owned();

        let target_node_id = validate_scope_id(&target_node_id.into())?;
        let workspace_id = validate_scope_id(&workspace_id.into())?;

        let bearer = validate_secret_token(bearer_token)?;
        let mgmt = validate_secret_token(management_token)?;
        if bearer == mgmt {
            return Err(UiError::invalid_argument(
                "library bearer token and management token must be distinct",
            ));
        }

        let mut bearer_header =
            HeaderValue::from_str(&format!("Bearer {bearer}")).map_err(|_| {
                UiError::invalid_argument(static_management_error_message(
                    UiErrorCode::InvalidArgument,
                ))
            })?;
        bearer_header.set_sensitive(true);
        let mut management_header = HeaderValue::from_str(mgmt).map_err(|_| {
            UiError::invalid_argument(static_management_error_message(
                UiErrorCode::InvalidArgument,
            ))
        })?;
        management_header.set_sensitive(true);

        let auth = ManagementAuthHandle::new(target_node_id.clone(), workspace_id.clone())?;
        let bound_generation = auth.generation();

        Ok((
            Self {
                endpoint: normalized,
                base_uri,
                origin_scheme,
                origin_host,
                origin_port,
                base_path,
                target_node_id,
                workspace_id,
                bearer_header,
                management_header,
                bound_generation,
                use_json: false,
            },
            auth,
        ))
    }

    /// Choose JSON (`true`) or binary Protobuf (`false`, default) Connect codec.
    pub fn with_json(mut self, use_json: bool) -> Self {
        self.use_json = use_json;
        self
    }

    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }

    pub fn base_uri(&self) -> &Uri {
        &self.base_uri
    }

    pub fn target_node_id(&self) -> &str {
        &self.target_node_id
    }

    pub fn workspace_id(&self) -> &str {
        &self.workspace_id
    }

    pub fn bound_generation(&self) -> u64 {
        self.bound_generation
    }

    /// Build a ConnectRPC [`ClientConfig`] scoped to this normalized endpoint.
    ///
    /// Tokens are intentionally NOT placed into `ClientConfig::default_headers()` so that
    /// [`RestrictedManagementTransport`] injects them ONLY after passing live authorization
    /// generation and URI origin checks on each call.
    pub fn client_config(&self) -> ClientConfig {
        let cfg = ClientConfig::new(self.base_uri.clone())
            .with_protocol(Protocol::Connect)
            .with_default_max_message_size(MAX_MANAGEMENT_MESSAGE_BYTES)
            .with_default_element_memory_limit(MAX_MANAGEMENT_ELEMENT_MEMORY_BYTES);
        if self.use_json {
            cfg.json()
        } else {
            cfg.proto()
        }
    }

    /// Verify that an outgoing ConnectRPC request URI targets the exact bound origin and
    /// `trove.management.v1.ManagementService` procedure path with zero embedded credentials.
    pub fn validate_request_uri(&self, uri: &Uri) -> Result<(), ConnectError> {
        let raw = uri.to_string();
        if contains_control_chars(&raw) {
            return Err(ConnectError::invalid_argument(
                static_management_error_message(UiErrorCode::InvalidArgument),
            ));
        }
        let parsed = Url::parse(&raw).map_err(|_| {
            ConnectError::invalid_argument(static_management_error_message(
                UiErrorCode::InvalidArgument,
            ))
        })?;
        if !parsed.username().is_empty() || parsed.password().is_some() {
            return Err(ConnectError::permission_denied(
                static_management_error_message(UiErrorCode::PermissionDenied),
            ));
        }
        if parsed.fragment().is_some() {
            return Err(ConnectError::invalid_argument(
                static_management_error_message(UiErrorCode::InvalidArgument),
            ));
        }
        let Some(host) = parsed.host() else {
            return Err(ConnectError::invalid_argument(
                static_management_error_message(UiErrorCode::InvalidArgument),
            ));
        };
        if parsed.scheme() != self.origin_scheme
            || canonical_host_key(&host) != self.origin_host
            || parsed.port_or_known_default() != self.origin_port
        {
            return Err(ConnectError::permission_denied(
                static_management_error_message(UiErrorCode::PermissionDenied),
            ));
        }
        let expected_prefix = format!("{}{}", self.base_path, MANAGEMENT_SERVICE_PREFIX);
        let path = parsed.path();
        if !path.starts_with(&expected_prefix) || path.len() <= expected_prefix.len() {
            return Err(ConnectError::permission_denied(
                static_management_error_message(UiErrorCode::PermissionDenied),
            ));
        }
        if path.contains("..") {
            return Err(ConnectError::permission_denied(
                static_management_error_message(UiErrorCode::PermissionDenied),
            ));
        }
        Ok(())
    }

    /// Strip ambient cookie/credential/forwarding headers and bind ONLY the validated
    /// `Authorization: Bearer` and `x-trove-management` headers.
    pub fn apply_security_headers(&self, headers: &mut HeaderMap) {
        headers.remove(COOKIE);
        headers.remove(AUTHORIZATION);
        headers.remove(PROXY_AUTHORIZATION);
        headers.remove(REFERER);
        for name in STRIPPED_AMBIENT_HEADERS {
            if let Ok(header_name) = HeaderName::from_bytes(name.as_bytes()) {
                headers.remove(&header_name);
            }
        }
        headers.insert(AUTHORIZATION, self.bearer_header.clone());
        headers.insert(
            HeaderName::from_static(MANAGEMENT_HEADER_NAME),
            self.management_header.clone(),
        );
    }
}

fn map_connect_code_and_status(connect_code: Option<&str>, status: StatusCode) -> ErrorCode {
    if let Some(raw) = connect_code {
        match raw.trim().to_ascii_lowercase().as_str() {
            "canceled" | "cancelled" => return ErrorCode::Canceled,
            "unknown" => return ErrorCode::Unknown,
            "invalid_argument" => return ErrorCode::InvalidArgument,
            "deadline_exceeded" => return ErrorCode::DeadlineExceeded,
            "not_found" => return ErrorCode::NotFound,
            "already_exists" => return ErrorCode::AlreadyExists,
            "permission_denied" => return ErrorCode::PermissionDenied,
            "resource_exhausted" => return ErrorCode::ResourceExhausted,
            "failed_precondition" => return ErrorCode::FailedPrecondition,
            "aborted" => return ErrorCode::Aborted,
            "out_of_range" => return ErrorCode::OutOfRange,
            "unimplemented" => return ErrorCode::Unimplemented,
            "internal" => return ErrorCode::Internal,
            "unavailable" => return ErrorCode::Unavailable,
            "data_loss" => return ErrorCode::DataLoss,
            "unauthenticated" => return ErrorCode::Unauthenticated,
            _ => {}
        }
    }
    match status.as_u16() {
        400 => ErrorCode::InvalidArgument,
        401 => ErrorCode::Unauthenticated,
        403 => ErrorCode::PermissionDenied,
        404 => ErrorCode::NotFound,
        409 => ErrorCode::Aborted,
        412 => ErrorCode::FailedPrecondition,
        429 => ErrorCode::ResourceExhausted,
        501 => ErrorCode::Unimplemented,
        504 => ErrorCode::DeadlineExceeded,
        500..=599 => ErrorCode::Unavailable,
        _ => ErrorCode::Internal,
    }
}

fn extract_connect_error_code_from_json(bytes: &[u8]) -> Option<String> {
    #[derive(serde::Deserialize)]
    struct WireErrorCode {
        code: Option<String>,
    }
    serde_json::from_slice::<WireErrorCode>(bytes)
        .ok()
        .and_then(|v| v.code)
}

async fn read_bounded_body<B>(mut body: B, limit: usize) -> Option<Vec<u8>>
where
    B: Body<Data = Bytes> + Unpin,
{
    let mut buf = Vec::new();
    while let Some(frame_res) = body.frame().await {
        let frame = frame_res.ok()?;
        if let Ok(data) = frame.into_data() {
            if buf.len().saturating_add(data.len()) > limit {
                return None;
            }
            buf.extend_from_slice(&data);
        }
    }
    Some(buf)
}

fn wait_revocation(
    mut rx: watch::Receiver<u64>,
    expected_generation: u64,
) -> Pin<Box<dyn Future<Output = ()> + Send + 'static>> {
    Box::pin(async move {
        loop {
            if *rx.borrow_and_update() != expected_generation {
                return;
            }
            if rx.changed().await.is_err() {
                return;
            }
        }
    })
}

/// Response body wrapper that immediately aborts and drops the underlying response stream
/// upon authorization revocation and strictly redacts every transport/body error.
pub struct RevocableRedactedBody<B> {
    inner: Option<Pin<Box<B>>>,
    auth: ManagementAuthHandle,
    bound_generation: u64,
    revocation_wait: Pin<Box<dyn Future<Output = ()> + Send + 'static>>,
    ended: bool,
}

impl<B> fmt::Debug for RevocableRedactedBody<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RevocableRedactedBody")
            .field("bound_generation", &self.bound_generation)
            .field("ended", &self.ended)
            .finish()
    }
}

impl<B> RevocableRedactedBody<B> {
    fn new(inner: B, auth: ManagementAuthHandle, bound_generation: u64) -> Self {
        let rx = auth.subscribe_revocation();
        Self {
            inner: Some(Box::pin(inner)),
            auth,
            bound_generation,
            revocation_wait: wait_revocation(rx, bound_generation),
            ended: false,
        }
    }
}

impl<B> Body for RevocableRedactedBody<B>
where
    B: Body<Data = Bytes> + Send + 'static,
    B::Error: fmt::Display,
{
    type Data = Bytes;
    type Error = ConnectError;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        if self.ended {
            return Poll::Ready(None);
        }
        if !self.auth.is_generation_active(self.bound_generation)
            || self.revocation_wait.as_mut().poll(cx).is_ready()
        {
            self.ended = true;
            // Drop the underlying HTTP/Fetch stream immediately to abort network I/O.
            let _ = self.inner.take();
            return Poll::Ready(Some(Err(ConnectError::permission_denied(
                static_management_error_message(UiErrorCode::PermissionDenied),
            ))));
        }
        let Some(inner) = self.inner.as_mut() else {
            self.ended = true;
            return Poll::Ready(None);
        };
        match inner.as_mut().poll_frame(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(None) => {
                self.ended = true;
                let _ = self.inner.take();
                Poll::Ready(None)
            }
            Poll::Ready(Some(Ok(frame))) => {
                if !self.auth.is_generation_active(self.bound_generation) {
                    self.ended = true;
                    let _ = self.inner.take();
                    return Poll::Ready(Some(Err(ConnectError::permission_denied(
                        static_management_error_message(UiErrorCode::PermissionDenied),
                    ))));
                }
                Poll::Ready(Some(Ok(frame)))
            }
            Poll::Ready(Some(Err(_err))) => {
                self.ended = true;
                let _ = self.inner.take();
                let code = if !self.auth.is_generation_active(self.bound_generation) {
                    ErrorCode::PermissionDenied
                } else {
                    ErrorCode::Unavailable
                };
                Poll::Ready(Some(Err(ConnectError::new(
                    code,
                    static_connect_error_message(code),
                ))))
            }
        }
    }
}

/// Security-hardened ConnectRPC [`ClientTransport`] wrapper enforcing endpoint/origin binding,
/// ambient credential stripping, dual-token attachment, redirect rejection, live authorization
/// revocation abort, and strict error redaction across ANY inner `ClientTransport`
/// (browser Fetch on `wasm32`, or Hyper/HTTP/mock transport on native).
#[derive(Clone)]
pub struct RestrictedManagementTransport<T> {
    config: Arc<RestrictedManagementFetchConfig>,
    auth: ManagementAuthHandle,
    inner: T,
}

impl<T> fmt::Debug for RestrictedManagementTransport<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RestrictedManagementTransport")
            .field("config", &self.config)
            .field("auth", &self.auth)
            .finish()
    }
}

impl<T> RestrictedManagementTransport<T> {
    pub fn new(
        config: RestrictedManagementFetchConfig,
        auth: ManagementAuthHandle,
        inner: T,
    ) -> Result<Self, UiError> {
        if config.target_node_id() != auth.target_node_id()
            || config.workspace_id() != auth.workspace_id()
        {
            return Err(UiError::permission_denied(static_management_error_message(
                UiErrorCode::PermissionDenied,
            )));
        }
        Ok(Self {
            config: Arc::new(config),
            auth,
            inner,
        })
    }

    pub fn config(&self) -> &RestrictedManagementFetchConfig {
        &self.config
    }

    pub fn auth(&self) -> &ManagementAuthHandle {
        &self.auth
    }
}

impl<T> RestrictedManagementTransport<T>
where
    T: ClientTransport,
    T::ResponseBody: Unpin,
    <T::ResponseBody as Body>::Error: fmt::Display,
{
    /// Construct a typed ConnectRPC [`ManagementServiceClient`] backed by this hardened transport.
    pub fn client(&self) -> ManagementServiceClient<Self> {
        ManagementServiceClient::new(self.clone(), self.config.client_config())
    }
}

impl<T> ClientTransport for RestrictedManagementTransport<T>
where
    T: ClientTransport,
    T::ResponseBody: Unpin,
    <T::ResponseBody as Body>::Error: fmt::Display,
{
    type ResponseBody = RevocableRedactedBody<T::ResponseBody>;
    type Error = ConnectError;

    fn send(
        &self,
        mut request: http::Request<ClientBody>,
    ) -> connectrpc::client::BoxFuture<'static, Result<Response<Self::ResponseBody>, Self::Error>>
    {
        let config = Arc::clone(&self.config);
        let auth = self.auth.clone();
        let inner = self.inner.clone();
        let bound_generation = config.bound_generation();

        Box::pin(async move {
            // 1. Pre-flight live authorization check BEFORE touching the network.
            if !auth.is_generation_active(bound_generation) {
                return Err(ConnectError::permission_denied(
                    static_management_error_message(UiErrorCode::PermissionDenied),
                ));
            }

            // 2. Enforce exact bound origin + ManagementService path prefix + zero URL credentials.
            config.validate_request_uri(request.uri())?;

            // 3. Strip ambient cookies/credentials/forwarding headers and attach bound dual tokens.
            config.apply_security_headers(request.headers_mut());

            // 4. Send request raced against immediate revocation cancellation.
            let revocation_rx = auth.subscribe_revocation();
            let response = tokio::select! {
                biased;
                _ = wait_revocation(revocation_rx, bound_generation) => {
                    return Err(ConnectError::permission_denied(
                        static_management_error_message(UiErrorCode::PermissionDenied),
                    ));
                }
                result = inner.send(request) => match result {
                    Ok(resp) => resp,
                    Err(err) => {
                        if !auth.is_generation_active(bound_generation) {
                            return Err(ConnectError::permission_denied(
                                static_management_error_message(UiErrorCode::PermissionDenied),
                            ));
                        }
                        // Preserve classified ConnectError code when present, stripping all raw detail.
                        let code = extract_connect_code_from_err(&err).unwrap_or(ErrorCode::Unavailable);
                        return Err(ConnectError::new(code, static_connect_error_message(code)));
                    }
                }
            };

            if !auth.is_generation_active(bound_generation) {
                return Err(ConnectError::permission_denied(
                    static_management_error_message(UiErrorCode::PermissionDenied),
                ));
            }

            // 5. Reject ALL HTTP redirects (300..400) fail-closed without following or leaking Location.
            let status = response.status();
            if status.is_redirection() {
                return Err(ConnectError::permission_denied(
                    static_management_error_message(UiErrorCode::PermissionDenied),
                ));
            }

            // 6. Redact non-2xx upstream responses: inspect ONLY a bounded Connect JSON `"code"`
            //    field and drop the raw upstream body so secrets/stack traces NEVER propagate.
            if !status.is_success() {
                let bytes =
                    read_bounded_body(response.into_body(), MAX_ERROR_CODE_INSPECT_BYTES).await;
                let connect_code = bytes
                    .as_deref()
                    .and_then(extract_connect_error_code_from_json);
                let mapped = map_connect_code_and_status(connect_code.as_deref(), status);
                return Err(ConnectError::new(
                    mapped,
                    static_connect_error_message(mapped),
                ));
            }

            // 7. Wrap 2xx body with mid-stream revocation abort + strict error redaction.
            let (parts, body) = response.into_parts();
            let wrapped = RevocableRedactedBody::new(body, auth, bound_generation);
            Ok(Response::from_parts(parts, wrapped))
        })
    }
}

fn extract_connect_code_from_err(err: &(dyn std::error::Error + 'static)) -> Option<ErrorCode> {
    let mut cur: Option<&(dyn std::error::Error + 'static)> = Some(err);
    while let Some(e) = cur {
        if let Some(ce) = e.downcast_ref::<ConnectError>() {
            return Some(ce.code);
        }
        cur = e.source();
    }
    None
}

// ============================================================================
// WASM32 Security-Hardened Browser Fetch Executor
// ============================================================================

#[cfg(target_arch = "wasm32")]
mod wasm_fetch {
    use super::*;
    use send_wrapper::SendWrapper;
    use wasm_bindgen::{JsCast, JsValue};
    use wasm_bindgen_futures::JsFuture;

    /// Hardened browser `fetch` [`ClientTransport`] setting `credentials: "omit"`,
    /// `redirect: "error"`, `cache: "no-store"`, `referrerPolicy: "no-referrer"`, and
    /// live authorization-generation `AbortSignal` registration.
    #[derive(Clone)]
    pub struct WasmFetchTransport {
        auth: ManagementAuthHandle,
        bound_generation: u64,
    }

    impl WasmFetchTransport {
        pub fn new(auth: ManagementAuthHandle, bound_generation: u64) -> Self {
            Self {
                auth,
                bound_generation,
            }
        }
    }

    /// Concrete browser ConnectRPC management transport combining [`RestrictedManagementTransport`]
    /// with [`WasmFetchTransport`].
    pub type RestrictedManagementFetchTransport = RestrictedManagementTransport<WasmFetchTransport>;

    impl RestrictedManagementFetchTransport {
        /// Create a security-hardened browser Fetch Connect transport bound to `config` and `auth`.
        pub fn browser_fetch(
            config: RestrictedManagementFetchConfig,
            auth: ManagementAuthHandle,
        ) -> Result<Self, UiError> {
            let bound_generation = config.bound_generation();
            let inner = WasmFetchTransport::new(auth.clone(), bound_generation);
            RestrictedManagementTransport::new(config, auth, inner)
        }
    }

    fn redacted_fetch_io_error(auth: &ManagementAuthHandle, bound_generation: u64) -> ConnectError {
        if !auth.is_generation_active(bound_generation) {
            ConnectError::permission_denied(static_management_error_message(
                UiErrorCode::PermissionDenied,
            ))
        } else {
            ConnectError::unavailable(static_management_error_message(UiErrorCode::Unavailable))
        }
    }

    struct AbortGuard {
        controller: Option<web_sys::AbortController>,
        auth: ManagementAuthHandle,
        abort_id: Option<u64>,
    }

    impl Drop for AbortGuard {
        fn drop(&mut self) {
            if let Some(id) = self.abort_id.take() {
                self.auth.unregister_abort_controller(id);
            }
            if let Some(controller) = self.controller.take() {
                controller.abort();
            }
        }
    }

    struct LocalFetchBody {
        reader: Option<web_sys::ReadableStreamDefaultReader>,
        controller: web_sys::AbortController,
        auth: ManagementAuthHandle,
        abort_id: Option<u64>,
        bound_generation: u64,
        pending: Option<Pin<Box<JsFuture>>>,
        ended: bool,
    }

    impl Drop for LocalFetchBody {
        fn drop(&mut self) {
            if let Some(id) = self.abort_id.take() {
                self.auth.unregister_abort_controller(id);
            }
            self.controller.abort();
            self.pending.take();
            if let Some(reader) = self.reader.take() {
                let promise = reader.cancel();
                let cleanup = async move {
                    let _ = JsFuture::from(promise).await;
                    reader.release_lock();
                };
                if let Some(context) = rust_runtime::current_context() {
                    let _ = context.defer_cleanup(cleanup);
                } else {
                    drop(rust_runtime::spawn(cleanup));
                }
            }
        }
    }

    pub struct WasmFetchBody(SendWrapper<LocalFetchBody>);

    impl Body for WasmFetchBody {
        type Data = Bytes;
        type Error = ConnectError;

        fn poll_frame(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
        ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
            let body = &mut *self.0;
            if body.ended {
                return Poll::Ready(None);
            }
            if !body.auth.is_generation_active(body.bound_generation) {
                body.ended = true;
                body.controller.abort();
                return Poll::Ready(Some(Err(ConnectError::permission_denied(
                    static_management_error_message(UiErrorCode::PermissionDenied),
                ))));
            }
            let Some(reader) = body.reader.as_ref() else {
                body.ended = true;
                return Poll::Ready(None);
            };
            if body.pending.is_none() {
                body.pending = Some(Box::pin(JsFuture::from(reader.read())));
            }
            let result = match body.pending.as_mut().unwrap().as_mut().poll(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(v) => v,
            };
            body.pending.take();
            match result {
                Err(_) => {
                    body.ended = true;
                    Poll::Ready(Some(Err(redacted_fetch_io_error(
                        &body.auth,
                        body.bound_generation,
                    ))))
                }
                Ok(chunk_obj) => {
                    let done = js_sys::Reflect::get(&chunk_obj, &JsValue::from_str("done"))
                        .ok()
                        .and_then(|v| v.as_bool())
                        .unwrap_or(false);
                    if done {
                        body.ended = true;
                        if let Some(id) = body.abort_id.take() {
                            body.auth.unregister_abort_controller(id);
                        }
                        if let Some(reader) = body.reader.take() {
                            reader.release_lock();
                        }
                        return Poll::Ready(None);
                    }
                    let Ok(value) = js_sys::Reflect::get(&chunk_obj, &JsValue::from_str("value"))
                    else {
                        body.ended = true;
                        return Poll::Ready(Some(Err(redacted_fetch_io_error(
                            &body.auth,
                            body.bound_generation,
                        ))));
                    };
                    let array = js_sys::Uint8Array::new(&value);
                    if array.length() > MAX_WASM_FETCH_CHUNK_BYTES {
                        body.ended = true;
                        body.controller.abort();
                        return Poll::Ready(Some(Err(ConnectError::resource_exhausted(
                            static_management_error_message(UiErrorCode::ResourceExhausted),
                        ))));
                    }
                    Poll::Ready(Some(Ok(Frame::data(Bytes::from(array.to_vec())))))
                }
            }
        }
    }

    async fn execute_browser_fetch(
        request: http::Request<ClientBody>,
        auth: ManagementAuthHandle,
        bound_generation: u64,
    ) -> Result<Response<WasmFetchBody>, ConnectError> {
        let (parts, body) = request.into_parts();
        let bytes = http_body_util::Limited::new(body, MAX_WASM_REQUEST_BYTES)
            .collect()
            .await
            .map_err(|_| {
                ConnectError::resource_exhausted(static_management_error_message(
                    UiErrorCode::ResourceExhausted,
                ))
            })?
            .to_bytes();

        let headers = web_sys::Headers::new()
            .map_err(|_| redacted_fetch_io_error(&auth, bound_generation))?;
        for (key, value) in &parts.headers {
            let val = value.to_str().map_err(|_| {
                ConnectError::invalid_argument(static_management_error_message(
                    UiErrorCode::InvalidArgument,
                ))
            })?;
            headers
                .append(key.as_str(), val)
                .map_err(|_| redacted_fetch_io_error(&auth, bound_generation))?;
        }

        let controller = web_sys::AbortController::new()
            .map_err(|_| redacted_fetch_io_error(&auth, bound_generation))?;
        let abort_id = auth.register_abort_controller(bound_generation, controller.clone())?;
        let mut guard = AbortGuard {
            controller: Some(controller.clone()),
            auth: auth.clone(),
            abort_id: Some(abort_id),
        };

        let init = web_sys::RequestInit::new();
        init.set_method(parts.method.as_str());
        init.set_headers(&headers);
        init.set_body(&js_sys::Uint8Array::from(bytes.as_ref()));
        // Hardened browser security contract (P0-01):
        init.set_credentials(web_sys::RequestCredentials::Omit);
        init.set_redirect(web_sys::RequestRedirect::Error);
        init.set_cache(web_sys::RequestCache::NoStore);
        init.set_referrer_policy(web_sys::ReferrerPolicy::NoReferrer);
        init.set_signal(Some(&controller.signal()));

        let web_request = web_sys::Request::new_with_str_and_init(&parts.uri.to_string(), &init)
            .map_err(|_| redacted_fetch_io_error(&auth, bound_generation))?;

        let global = js_sys::global();
        let fetch_fn: js_sys::Function = js_sys::Reflect::get(&global, &JsValue::from_str("fetch"))
            .map_err(|_| redacted_fetch_io_error(&auth, bound_generation))?
            .dyn_into()
            .map_err(|_| redacted_fetch_io_error(&auth, bound_generation))?;
        let promise: js_sys::Promise = fetch_fn
            .call1(&global, &web_request)
            .map_err(|_| redacted_fetch_io_error(&auth, bound_generation))?
            .dyn_into()
            .map_err(|_| redacted_fetch_io_error(&auth, bound_generation))?;
        let response: web_sys::Response = JsFuture::from(promise)
            .await
            .map_err(|_| redacted_fetch_io_error(&auth, bound_generation))?
            .dyn_into()
            .map_err(|_| redacted_fetch_io_error(&auth, bound_generation))?;

        // Defensive redirect rejection even if an ambient fetch shim ignored `redirect: "error"`.
        let status_code = response.status();
        if response.redirected() || (300..400).contains(&status_code) {
            return Err(ConnectError::permission_denied(
                static_management_error_message(UiErrorCode::PermissionDenied),
            ));
        }

        let mut builder = Response::builder().status(status_code);
        if let Some(entries) = js_sys::try_iter(&response.headers())
            .map_err(|_| redacted_fetch_io_error(&auth, bound_generation))?
        {
            for pair in entries {
                let pair: js_sys::Array = pair
                    .map_err(|_| redacted_fetch_io_error(&auth, bound_generation))?
                    .into();
                if let (Some(key), Some(value)) = (pair.get(0).as_string(), pair.get(1).as_string())
                {
                    if !key.eq_ignore_ascii_case("content-encoding")
                        && !key.eq_ignore_ascii_case("content-length")
                    {
                        builder = builder.header(key, value);
                    }
                }
            }
        }

        let reader: Option<web_sys::ReadableStreamDefaultReader> =
            match response.body() {
                Some(stream) => Some(stream.get_reader().dyn_into().map_err(
                    |_: js_sys::Object| redacted_fetch_io_error(&auth, bound_generation),
                )?),
                None => None,
            };

        let handed_off_abort_id = guard.abort_id.take();
        let handed_off_controller = guard.controller.take().unwrap_or(controller);
        let ended = reader.is_none();
        let fetch_body = WasmFetchBody(SendWrapper::new(LocalFetchBody {
            reader,
            controller: handed_off_controller,
            auth,
            abort_id: handed_off_abort_id,
            bound_generation,
            pending: None,
            ended,
        }));

        builder.body(fetch_body).map_err(|_| {
            ConnectError::internal(static_management_error_message(UiErrorCode::Internal))
        })
    }

    impl ClientTransport for WasmFetchTransport {
        type ResponseBody = WasmFetchBody;
        type Error = ConnectError;

        fn send(
            &self,
            request: http::Request<ClientBody>,
        ) -> connectrpc::client::BoxFuture<'static, Result<Response<Self::ResponseBody>, Self::Error>>
        {
            let auth = self.auth.clone();
            let bound_generation = self.bound_generation;
            // Safe on single-threaded WASM realm without atomics (matches `weft-core/src/fetch.rs`).
            Box::pin(SendWrapper::new(execute_browser_fetch(
                request,
                auth,
                bound_generation,
            )))
        }
    }
}

#[cfg(target_arch = "wasm32")]
pub use wasm_fetch::{RestrictedManagementFetchTransport, WasmFetchBody, WasmFetchTransport};

#[cfg(test)]
mod tests {
    use super::*;
    use http_body_util::{Empty, Full};
    use std::sync::Mutex;
    use tokio::sync::oneshot;

    #[derive(Clone)]
    struct MockInnerTransport {
        captured_headers: Arc<Mutex<Vec<HeaderMap>>>,
        call_count: Arc<AtomicU64>,
        mode: MockMode,
    }

    #[derive(Clone)]
    enum MockMode {
        OkJson(&'static str),
        Redirect(StatusCode, &'static str),
        ErrorBody(StatusCode, &'static str),
        HoldUntilDropped(Arc<Mutex<Option<oneshot::Sender<()>>>>),
    }

    impl ClientTransport for MockInnerTransport {
        type ResponseBody = http_body_util::combinators::UnsyncBoxBody<Bytes, ConnectError>;
        type Error = ConnectError;

        fn send(
            &self,
            request: http::Request<ClientBody>,
        ) -> connectrpc::client::BoxFuture<'static, Result<Response<Self::ResponseBody>, Self::Error>>
        {
            self.call_count.fetch_add(1, Ordering::AcqRel);
            self.captured_headers
                .lock()
                .unwrap()
                .push(request.headers().clone());
            let mode = self.mode.clone();
            Box::pin(async move {
                match mode {
                    MockMode::OkJson(body) => Ok(Response::builder()
                        .status(StatusCode::OK)
                        .header("content-type", "application/json")
                        .body(
                            Full::new(Bytes::from_static(body.as_bytes()))
                                .map_err(|never| match never {})
                                .boxed_unsync(),
                        )
                        .unwrap()),
                    MockMode::Redirect(status, location) => Ok(Response::builder()
                        .status(status)
                        .header("location", location)
                        .body(Empty::new().map_err(|never| match never {}).boxed_unsync())
                        .unwrap()),
                    MockMode::ErrorBody(status, body) => Ok(Response::builder()
                        .status(status)
                        .header("content-type", "application/json")
                        .body(
                            Full::new(Bytes::from_static(body.as_bytes()))
                                .map_err(|never| match never {})
                                .boxed_unsync(),
                        )
                        .unwrap()),
                    MockMode::HoldUntilDropped(tx_slot) => {
                        struct DropNotifier(Option<oneshot::Sender<()>>);
                        impl Drop for DropNotifier {
                            fn drop(&mut self) {
                                if let Some(tx) = self.0.take() {
                                    let _ = tx.send(());
                                }
                            }
                        }
                        let _drop_guard = DropNotifier(tx_slot.lock().unwrap().take());
                        std::future::pending::<()>().await;
                        unreachable!()
                    }
                }
            })
        }
    }

    #[test]
    fn endpoint_validation_allows_https_and_explicit_loopback_only() {
        assert_eq!(
            validate_management_endpoint("https://nas.example.invalid:8443/").unwrap(),
            "https://nas.example.invalid:8443"
        );
        assert_eq!(
            validate_management_endpoint("https://nas.example.invalid/api/v1///").unwrap(),
            "https://nas.example.invalid/api/v1"
        );
        assert_eq!(
            validate_management_endpoint("http://127.0.0.1:19280/").unwrap(),
            "http://127.0.0.1:19280"
        );
        assert_eq!(
            validate_management_endpoint("http://[::1]:19280").unwrap(),
            "http://[::1]:19280"
        );
        assert_eq!(
            validate_management_endpoint("http://LOCALHOST:19280/").unwrap(),
            "http://localhost:19280"
        );

        for rejected in [
            "",
            "   ",
            "http://nas.example.invalid:8080",
            "http://127.0.0.2:8080",
            "http://10.0.0.5:8080",
            "ws://127.0.0.1:8080",
            "wss://nas.example.invalid",
            "file:///tmp/mgmt.sock",
            concat!("https://user:secret-pass", "@nas.example.invalid"),
            concat!("https://user", "@nas.example.invalid"),
            "http://user:pass@127.0.0.1:8080",
            "https://nas.example.invalid?token=secret",
            "https://nas.example.invalid#fragment",
            "https://nas.example.invalid\nX-Injected: 1",
        ] {
            let err = validate_management_endpoint(rejected)
                .expect_err(&format!("must reject `{rejected}`"));
            assert_eq!(err.code, UiErrorCode::InvalidArgument);
            assert!(
                !err.message.contains("secret") && !err.message.contains("pass"),
                "validation error leaked secret input: {}",
                err.message
            );
        }
    }

    #[test]
    fn config_rejects_missing_or_duplicate_tokens_and_redacts_debug() {
        assert!(
            RestrictedManagementFetchConfig::new(
                "https://nas.example.invalid",
                "node-1",
                "ws-1",
                "",
                "mgmt-tok",
            )
            .is_err()
        );
        assert!(
            RestrictedManagementFetchConfig::new(
                "https://nas.example.invalid",
                "node-1",
                "ws-1",
                "bearer-tok",
                "",
            )
            .is_err()
        );
        assert!(
            RestrictedManagementFetchConfig::new(
                "https://nas.example.invalid",
                "node-1",
                "ws-1",
                "same-token",
                "same-token",
            )
            .is_err()
        );
        assert!(
            RestrictedManagementFetchConfig::new(
                "https://nas.example.invalid",
                "node-1",
                "ws-1",
                "bad\r\ntoken",
                "mgmt-tok",
            )
            .is_err()
        );

        let (cfg, auth) = RestrictedManagementFetchConfig::new(
            "https://nas.example.invalid",
            "node-1",
            "ws-1",
            "SECRET_BEARER_VALUE",
            "SECRET_MGMT_VALUE",
        )
        .expect("valid config");
        let dbg = format!("{cfg:?} {auth:?}");
        assert!(!dbg.contains("SECRET_BEARER_VALUE"));
        assert!(!dbg.contains("SECRET_MGMT_VALUE"));
    }

    #[tokio::test]
    async fn transport_strips_ambient_headers_binds_dual_tokens_rejects_redirects_and_redacts() {
        let (cfg, auth) = RestrictedManagementFetchConfig::new(
            "http://127.0.0.1:19280",
            "node-1",
            "ws-1",
            "BEARER_SECRET_111",
            "MGMT_SECRET_222",
        )
        .unwrap();

        // 1. Ambient Cookie / Proxy-Authorization / x-weft-pair stripped; dual tokens attached.
        let captured = Arc::new(Mutex::new(Vec::new()));
        let calls = Arc::new(AtomicU64::new(0));
        let mock = MockInnerTransport {
            captured_headers: captured.clone(),
            call_count: calls.clone(),
            mode: MockMode::OkJson("{}"),
        };
        let transport =
            RestrictedManagementTransport::new(cfg.clone(), auth.clone(), mock).unwrap();
        let req = http::Request::builder()
            .method(http::Method::POST)
            .uri("http://127.0.0.1:19280/trove.management.v1.ManagementService/ListRoutes")
            .header(COOKIE, "session=ambient-cookie")
            .header(PROXY_AUTHORIZATION, "Basic leaked")
            .header(REFERER, "https://app.example/private")
            .header("x-weft-pair", "ambient-pair")
            .header("x-weft-remote", "ambient-remote")
            .body(connectrpc::client::full_body(Bytes::from_static(b"{}")))
            .unwrap();
        let resp = transport.send(req).await.expect("ok response");
        assert_eq!(resp.status(), StatusCode::OK);
        let headers = captured.lock().unwrap()[0].clone();
        assert!(headers.get(COOKIE).is_none());
        assert!(headers.get(PROXY_AUTHORIZATION).is_none());
        assert!(headers.get(REFERER).is_none());
        assert!(headers.get("x-weft-pair").is_none());
        assert!(headers.get("x-weft-remote").is_none());
        assert_eq!(
            headers.get(AUTHORIZATION).unwrap().to_str().unwrap(),
            "Bearer BEARER_SECRET_111"
        );
        assert_eq!(
            headers
                .get(MANAGEMENT_HEADER_NAME)
                .unwrap()
                .to_str()
                .unwrap(),
            "MGMT_SECRET_222"
        );

        // 2. Rejects cross-origin and non-ManagementService paths BEFORE touching inner transport.
        let prev_calls = calls.load(Ordering::Acquire);
        let bad_origin = http::Request::builder()
            .method(http::Method::POST)
            .uri("https://evil.example/trove.management.v1.ManagementService/ListRoutes")
            .body(connectrpc::client::full_body(Bytes::new()))
            .unwrap();
        assert_eq!(
            transport.send(bad_origin).await.unwrap_err().code,
            ErrorCode::PermissionDenied
        );
        let bad_path = http::Request::builder()
            .method(http::Method::POST)
            .uri("http://127.0.0.1:19280/other.service/Op")
            .body(connectrpc::client::full_body(Bytes::new()))
            .unwrap();
        assert_eq!(
            transport.send(bad_path).await.unwrap_err().code,
            ErrorCode::PermissionDenied
        );
        assert_eq!(calls.load(Ordering::Acquire), prev_calls);

        // 3. Rejects 301/302/303/307/308 redirects without leaking Location.
        for status in [
            StatusCode::MOVED_PERMANENTLY,
            StatusCode::FOUND,
            StatusCode::SEE_OTHER,
            StatusCode::TEMPORARY_REDIRECT,
            StatusCode::PERMANENT_REDIRECT,
        ] {
            let redir_mock = MockInnerTransport {
                captured_headers: Arc::new(Mutex::new(Vec::new())),
                call_count: Arc::new(AtomicU64::new(0)),
                mode: MockMode::Redirect(status, "https://attacker.invalid/?steal=SECRET_LOC"),
            };
            let t =
                RestrictedManagementTransport::new(cfg.clone(), auth.clone(), redir_mock).unwrap();
            let req = http::Request::builder()
                .method(http::Method::POST)
                .uri("http://127.0.0.1:19280/trove.management.v1.ManagementService/ListRoutes")
                .body(connectrpc::client::full_body(Bytes::from_static(b"{}")))
                .unwrap();
            let err = t.send(req).await.unwrap_err();
            assert_eq!(err.code, ErrorCode::PermissionDenied);
            assert!(!err.to_string().contains("SECRET_LOC"));
            assert!(!err.to_string().contains("attacker.invalid"));
        }

        // 4. Redacts non-2xx upstream error bodies completely.
        let err_mock = MockInnerTransport {
            captured_headers: Arc::new(Mutex::new(Vec::new())),
            call_count: Arc::new(AtomicU64::new(0)),
            mode: MockMode::ErrorBody(
                StatusCode::FORBIDDEN,
                r#"{"code":"permission_denied","message":"LEAKED_UPSTREAM BEARER_SECRET_111"}"#,
            ),
        };
        let t_err =
            RestrictedManagementTransport::new(cfg.clone(), auth.clone(), err_mock).unwrap();
        let req = http::Request::builder()
            .method(http::Method::POST)
            .uri("http://127.0.0.1:19280/trove.management.v1.ManagementService/ListRoutes")
            .body(connectrpc::client::full_body(Bytes::from_static(b"{}")))
            .unwrap();
        let err = t_err.send(req).await.unwrap_err();
        assert_eq!(err.code, ErrorCode::PermissionDenied);
        assert!(!err.to_string().contains("LEAKED_UPSTREAM"));
        assert!(!err.to_string().contains("BEARER_SECRET_111"));

        // 5. Mid-flight revocation immediately aborts in-flight request AND blocks subsequent calls.
        let (drop_tx, drop_rx) = oneshot::channel();
        let hold_calls = Arc::new(AtomicU64::new(0));
        let hold_mock = MockInnerTransport {
            captured_headers: Arc::new(Mutex::new(Vec::new())),
            call_count: hold_calls.clone(),
            mode: MockMode::HoldUntilDropped(Arc::new(Mutex::new(Some(drop_tx)))),
        };
        let t_hold = RestrictedManagementTransport::new(cfg, auth.clone(), hold_mock).unwrap();
        let req = http::Request::builder()
            .method(http::Method::POST)
            .uri("http://127.0.0.1:19280/trove.management.v1.ManagementService/ListRoutes")
            .body(connectrpc::client::full_body(Bytes::from_static(b"{}")))
            .unwrap();
        let task = tokio::spawn({
            let t = t_hold.clone();
            async move { t.send(req).await }
        });
        tokio::task::yield_now().await;
        auth.revoke();
        let send_err = tokio::time::timeout(std::time::Duration::from_secs(2), task)
            .await
            .expect("revoked request must abort promptly")
            .unwrap()
            .unwrap_err();
        assert_eq!(send_err.code, ErrorCode::PermissionDenied);
        tokio::time::timeout(std::time::Duration::from_secs(2), drop_rx)
            .await
            .expect("inner future must be dropped on revocation")
            .unwrap();

        let count_after_revoke = hold_calls.load(Ordering::Acquire);
        let post_revoke_req = http::Request::builder()
            .method(http::Method::POST)
            .uri("http://127.0.0.1:19280/trove.management.v1.ManagementService/ListRoutes")
            .body(connectrpc::client::full_body(Bytes::from_static(b"{}")))
            .unwrap();
        assert_eq!(
            t_hold.send(post_revoke_req).await.unwrap_err().code,
            ErrorCode::PermissionDenied
        );
        assert_eq!(
            hold_calls.load(Ordering::Acquire),
            count_after_revoke,
            "post-revocation request MUST NOT touch the inner transport"
        );
    }
}
