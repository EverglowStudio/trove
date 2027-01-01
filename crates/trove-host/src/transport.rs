use crate::{Error, Result, TroveHost};
use connectrpc::{RequestContext, Response, ServiceResult, ServiceStream};
use futures::StreamExt;
use http::{HeaderName, HeaderValue};
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    fmt,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};
use subtle::ConstantTimeEq;
use tracing::instrument::WithSubscriber;
use trove_management::api::{PrivateAccountInput, PrivateAccountOutput, PrivateAccountOutputView};
use weft_core::{
    ConnectError,
    file_http::{FileHttp, TicketAuthorizer},
    files::FileScopeAuthorizer,
    server::UnixFileAccess,
    service::Owner,
};
use weft_file_host::FileHost;
pub use weft_storage::pairings::PairingRoute;

const MAX_FILE_WORKSPACE_GRANTS: usize = 1024;
const MAX_TRACKED_TICKET_SCOPES_PER_GRANT: usize = 16 * 1024;
const TICKET_SCOPE_RETENTION: Duration = Duration::from_secs(301);
const MAX_LOCAL_CONTROL_BYTES: usize = 64 * 1024;
const LOCAL_CONTROL_TIMEOUT: Duration = Duration::from_secs(15);

/// Local-UDS-only Connect service mounted exclusively on `management.sock`.
/// Never mounted on `platform.sock`, HTTPS, or any remote router.
pub const LOCAL_CONTROL_SERVICE: &str = "trove.host.v1.LocalDaemonControl";
pub const ISSUE_FILE_GRANT_METHOD: &str = "IssueFileGrant";
pub const ISSUE_FILE_GRANT_PATH: &str = "/trove.host.v1.LocalDaemonControl/IssueFileGrant";
const LEASE_FILE_GRANT_METHOD: &str = "LeaseFileGrant";
const LEASE_FILE_GRANT_PATH: &str = "/trove.host.v1.LocalDaemonControl/LeaseFileGrant";
pub const RESOLVE_PAIRED_ENDPOINT_METHOD: &str = "ResolvePairedEndpoint";
pub const RESOLVE_PAIRED_ENDPOINT_PATH: &str =
    "/trove.host.v1.LocalDaemonControl/ResolvePairedEndpoint";

/// Authenticated remote pairing connection details resolved over the local
/// owner-only `management.sock` Unix domain socket.
#[derive(Clone, PartialEq, Eq)]
pub struct ResolvedPairedEndpoint {
    pub route: PairingRoute,
    pub base_url: String,
    pub trusted_cert_pem: String,
    pub bearer_token: String,
}

impl fmt::Debug for ResolvedPairedEndpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ResolvedPairedEndpoint")
            .field("route", &self.route)
            .field("base_url", &self.base_url)
            .field("trusted_cert_pem_len", &self.trusted_cert_pem.len())
            .field("bearer_token", &"<redacted>")
            .finish()
    }
}

impl ResolvedPairedEndpoint {
    /// Build a genuine authenticated `weft_core::client::Client` for this paired
    /// endpoint (`Client::peer` for HTTPS or `Client::authenticated_loopback` for
    /// SSH loopback).
    pub fn connect_client(&self) -> std::result::Result<weft_core::client::Client, ConnectError> {
        match &self.route {
            PairingRoute::Https => weft_core::client::Client::peer(
                &self.base_url,
                &self.trusted_cert_pem,
                &self.bearer_token,
            ),
            PairingRoute::SshLoopback => weft_core::client::Client::authenticated_loopback(
                &self.base_url,
                &self.bearer_token,
            ),
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct IssueFileGrantRequest {
    workspace_id: String,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct IssueFileGrantResponse {
    grant_token: String,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ResolvePairedEndpointRequest {
    workspace_id: String,
    pairing_id: String,
}

#[derive(Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum WirePairingRoute {
    Https,
    SshLoopback,
}

impl From<PairingRoute> for WirePairingRoute {
    fn from(route: PairingRoute) -> Self {
        match route {
            PairingRoute::Https => Self::Https,
            PairingRoute::SshLoopback => Self::SshLoopback,
        }
    }
}

impl From<WirePairingRoute> for PairingRoute {
    fn from(route: WirePairingRoute) -> Self {
        match route {
            WirePairingRoute::Https => Self::Https,
            WirePairingRoute::SshLoopback => Self::SshLoopback,
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ResolvePairedEndpointResponse {
    route: WirePairingRoute,
    base_url: String,
    trusted_cert_pem: String,
    bearer_token: String,
}

fn require_direct_local_uds(
    context: &RequestContext,
    closing: &AtomicBool,
    stop: &tokio_util::sync::CancellationToken,
) -> std::result::Result<(), ConnectError> {
    if context.header("x-weft-remote").is_some() || context.header("x-weft-pair").is_some() {
        return Err(ConnectError::permission_denied(
            "local daemon control requires direct UDS connection",
        ));
    }
    if closing.load(Ordering::Acquire) || stop.is_cancelled() {
        return Err(ConnectError::unavailable("trove host is closing"));
    }
    Ok(())
}

fn issue_grant(
    file_grants: &FileWorkspaceGrants,
    req: PrivateAccountInput,
) -> std::result::Result<String, ConnectError> {
    let input: IssueFileGrantRequest = serde_json::from_slice(&req.private_json)
        .map_err(|_| ConnectError::invalid_argument("invalid file grant request"))?;

    file_grants
        .issue(&input.workspace_id)
        .map_err(|err| match err {
            Error::Invalid("file workspace grant capacity reached") => {
                ConnectError::resource_exhausted("file workspace grant capacity reached")
            }
            Error::Invalid(msg) => ConnectError::invalid_argument(msg),
            _ => ConnectError::internal("failed to issue file workspace grant"),
        })
}

// The response stream owns exactly one grant, including while its first
// message is in flight. Losing the connection also releases the ticket scopes.
struct SessionGrant {
    digest: [u8; 32],
    grants: Arc<FileWorkspaceGrants>,
    file_http: Arc<Mutex<Option<FileHttp>>>,
}

impl Drop for SessionGrant {
    fn drop(&mut self) {
        self.grants.revoke_digest(&self.digest, &self.file_http);
    }
}

async fn lease_grant(
    context: RequestContext,
    mut requests: ServiceStream<PrivateAccountInput>,
    grants: Arc<FileWorkspaceGrants>,
    file_http: Arc<Mutex<Option<FileHttp>>>,
    closing: Arc<AtomicBool>,
    stop: tokio_util::sync::CancellationToken,
) -> ServiceResult<ServiceStream<PrivateAccountOutput>> {
    require_direct_local_uds(&context, &closing, &stop)?;
    let request = tokio::time::timeout(LOCAL_CONTROL_TIMEOUT, requests.next())
        .await
        .map_err(|_| ConnectError::deadline_exceeded("missing grant request"))?
        .ok_or_else(|| ConnectError::invalid_argument("missing grant request"))??;
    require_direct_local_uds(&context, &closing, &stop)?;
    let grant_token = issue_grant(&grants, request)?;
    let grant = SessionGrant {
        digest: *blake3::hash(grant_token.as_bytes()).as_bytes(),
        grants,
        file_http,
    };
    let response = grant_response(grant_token)?;
    Ok(Response::new(Box::pin(async_stream::try_stream! {
        yield response;
        let next = tokio::select! {
            _ = stop.cancelled() => None,
            next = requests.next() => next,
        };
        drop(grant);
        if next.transpose()?.is_some() {
            Err(ConnectError::invalid_argument("unexpected grant request"))?;
        }
    })))
}

fn grant_response(grant_token: String) -> std::result::Result<PrivateAccountOutput, ConnectError> {
    let private_json = serde_json::to_vec(&IssueFileGrantResponse { grant_token })
        .map_err(|_| ConnectError::internal("failed to encode file grant response"))?;
    Ok(PrivateAccountOutput {
        private_json,
        ..Default::default()
    })
}

fn local_daemon_control_router(
    owner: Arc<Owner>,
    file_grants: Arc<FileWorkspaceGrants>,
    file_http: Arc<Mutex<Option<FileHttp>>>,
    closing: Arc<AtomicBool>,
    stop: tokio_util::sync::CancellationToken,
) -> connectrpc::Router {
    let route_limits = || {
        connectrpc::Limits::default()
            .with_max_request_body_size(MAX_LOCAL_CONTROL_BYTES)
            .with_max_message_size(MAX_LOCAL_CONTROL_BYTES)
            .with_element_memory_limit(MAX_LOCAL_CONTROL_BYTES)
    };

    let grant_closing = closing.clone();
    let grant_stop = stop.clone();
    let lease_closing = closing.clone();
    let lease_stop = stop.clone();
    let leases = file_grants.clone();
    let router = connectrpc::Router::new()
        .route_bidi_stream::<_, PrivateAccountInput, PrivateAccountOutput>(
            LOCAL_CONTROL_SERVICE,
            LEASE_FILE_GRANT_METHOD,
            connectrpc::bidi_streaming_handler_fn(move |context, requests| {
                lease_grant(
                    context,
                    requests,
                    leases.clone(),
                    file_http.clone(),
                    lease_closing.clone(),
                    lease_stop.clone(),
                )
            }),
        )
        .with_route_limits(LEASE_FILE_GRANT_PATH, route_limits())
        .route(
            LOCAL_CONTROL_SERVICE,
            ISSUE_FILE_GRANT_METHOD,
            connectrpc::handler_fn(move |context: RequestContext, req: PrivateAccountInput| {
                let file_grants = file_grants.clone();
                let closing = grant_closing.clone();
                let stop = grant_stop.clone();
                async move {
                    require_direct_local_uds(&context, &closing, &stop)?;
                    let grant_token = issue_grant(&file_grants, req)?;
                    Ok(Response::new(grant_response(grant_token)?))
                }
            }),
        )
        .with_route_limits(ISSUE_FILE_GRANT_PATH, route_limits());

    router
        .route(
            LOCAL_CONTROL_SERVICE,
            RESOLVE_PAIRED_ENDPOINT_METHOD,
            connectrpc::handler_fn(move |context: RequestContext, req: PrivateAccountInput| {
                let owner = owner.clone();
                let closing = closing.clone();
                let stop = stop.clone();
                async move {
                    require_direct_local_uds(&context, &closing, &stop)?;
                    let input: ResolvePairedEndpointRequest =
                        serde_json::from_slice(&req.private_json).map_err(|_| {
                            ConnectError::invalid_argument("invalid paired endpoint request")
                        })?;
                    validate_workspace_id(&input.workspace_id).map_err(|_| {
                        ConnectError::invalid_argument("invalid workspace identifier")
                    })?;
                    if input.pairing_id.is_empty() || input.pairing_id.len() > 128 {
                        return Err(ConnectError::invalid_argument("invalid pairing identifier"));
                    }
                    let record = owner
                        .paired_record("trove", &input.workspace_id, &input.pairing_id)
                        .await?;
                    let private_json = serde_json::to_vec(&ResolvePairedEndpointResponse {
                        route: record.route.into(),
                        base_url: record.base_url,
                        trusted_cert_pem: record.trusted_cert_pem,
                        bearer_token: record.bearer_token,
                    })
                    .map_err(|_| {
                        ConnectError::internal("failed to encode paired endpoint response")
                    })?;
                    let result: ServiceResult<PrivateAccountOutput> =
                        Ok(Response::new(PrivateAccountOutput {
                            private_json,
                            ..Default::default()
                        }));
                    result
                }
            }),
        )
        .with_route_limits(RESOLVE_PAIRED_ENDPOINT_PATH, route_limits())
}

async fn local_control_connection(
    management_sock: &Path,
) -> std::result::Result<
    (
        connectrpc::client::SharedHttp2Connection,
        connectrpc::client::ClientConfig,
    ),
    ConnectError,
> {
    use connectrpc::client::{ClientConfig, Http2Connection};
    let uri = "http://trove.management"
        .parse()
        .expect("constant authority");
    let connection = Http2Connection::connect_unix(management_sock.to_path_buf(), uri)
        .await?
        .shared(4);
    let config = ClientConfig::new(
        "http://trove.management"
            .parse()
            .expect("constant authority"),
    )
    .with_default_max_message_size(MAX_LOCAL_CONTROL_BYTES)
    .with_default_element_memory_limit(MAX_LOCAL_CONTROL_BYTES);
    Ok((connection, config))
}

/// A local grant held by a single Connect stream. Closing the request half
/// releases the grant. Clean response EOF acknowledges server-side cleanup.
pub struct LocalFileGrantLease {
    stream: connectrpc::BidiStream<
        hyper::body::Incoming,
        PrivateAccountInput,
        PrivateAccountOutputView<'static>,
    >,
}

impl LocalFileGrantLease {
    pub async fn acquire(
        management_sock: &Path,
        workspace_id: &str,
    ) -> std::result::Result<(Self, String), ConnectError> {
        use connectrpc::client::{CallOptions, call_bidi_stream};
        validate_workspace_id(workspace_id)
            .map_err(|_| ConnectError::invalid_argument("invalid workspace identifier"))?;
        tokio::time::timeout(LOCAL_CONTROL_TIMEOUT, async {
            let (connection, config) = local_control_connection(management_sock).await?;
            let mut stream = call_bidi_stream::<
                _,
                PrivateAccountInput,
                PrivateAccountOutputView<'static>,
            >(
                &connection,
                &config,
                connectrpc::Spec::client(LEASE_FILE_GRANT_PATH, connectrpc::StreamType::BidiStream),
                CallOptions::default(),
            )
            .await?;
            let private_json = serde_json::to_vec(&IssueFileGrantRequest {
                workspace_id: workspace_id.to_owned(),
            })
            .map_err(|_| ConnectError::internal("failed to encode file grant request"))?;
            stream
                .send(PrivateAccountInput {
                    private_json,
                    ..Default::default()
                })
                .await?;
            let message = stream
                .message()
                .await?
                .ok_or_else(|| ConnectError::unavailable("missing file grant"))?;
            let response: IssueFileGrantResponse =
                serde_json::from_slice(&message.to_owned_message().private_json)
                    .map_err(|_| ConnectError::internal("invalid file grant response"))?;
            if !is_hex_64(&response.grant_token) {
                return Err(ConnectError::internal(
                    "daemon returned malformed file workspace grant token",
                ));
            }
            Ok((Self { stream }, response.grant_token))
        })
        .await
        .map_err(|_| ConnectError::deadline_exceeded("local grant acquisition timed out"))?
    }

    pub async fn close(mut self) -> std::result::Result<(), ConnectError> {
        self.stream.close_send();
        if tokio::time::timeout(LOCAL_CONTROL_TIMEOUT, self.stream.message())
            .await
            .map_err(|_| ConnectError::deadline_exceeded("local grant release timed out"))??
            .is_some()
        {
            return Err(ConnectError::internal("unexpected grant response"));
        }
        Ok(())
    }
}

async fn call_local_control<Req: Serialize, Resp: for<'de> Deserialize<'de>>(
    management_sock: &Path,
    path: &'static str,
    payload: &Req,
) -> std::result::Result<Resp, ConnectError> {
    use connectrpc::client::{CallOptions, call_unary};
    let private_json = serde_json::to_vec(payload)
        .map_err(|_| ConnectError::internal("failed to encode local control request"))?;
    let (connection, config) = local_control_connection(management_sock).await?;
    let response = call_unary::<_, _, PrivateAccountOutputView<'static>>(
        &connection,
        &config,
        connectrpc::Spec::client(path, connectrpc::StreamType::Unary),
        PrivateAccountInput {
            private_json,
            ..Default::default()
        },
        CallOptions::default().with_timeout(LOCAL_CONTROL_TIMEOUT),
    )
    .await?;
    let owned = response.into_view().to_owned_message();
    serde_json::from_slice(&owned.private_json)
        .map_err(|_| ConnectError::internal("invalid local control response"))
}

/// Request a workspace-scoped 64-lowercase-hex local UDS file-read capability
/// grant from the running daemon over its owner-only `management.sock`.
pub async fn issue_local_file_grant(
    management_sock: impl AsRef<Path>,
    workspace_id: &str,
) -> std::result::Result<String, ConnectError> {
    validate_workspace_id(workspace_id)
        .map_err(|_| ConnectError::invalid_argument("invalid workspace identifier"))?;
    let response: IssueFileGrantResponse = call_local_control(
        management_sock.as_ref(),
        ISSUE_FILE_GRANT_PATH,
        &IssueFileGrantRequest {
            workspace_id: workspace_id.to_owned(),
        },
    )
    .await?;
    if !is_hex_64(&response.grant_token) {
        return Err(ConnectError::internal(
            "daemon returned malformed file workspace grant token",
        ));
    }
    Ok(response.grant_token)
}

/// Resolve an enabled paired peer endpoint `(route, base_url, trusted_cert_pem, bearer_token)`
/// from the running daemon over its owner-only `management.sock`.
pub async fn resolve_local_paired_endpoint(
    management_sock: impl AsRef<Path>,
    workspace_id: &str,
    pairing_id: &str,
) -> std::result::Result<ResolvedPairedEndpoint, ConnectError> {
    validate_workspace_id(workspace_id)
        .map_err(|_| ConnectError::invalid_argument("invalid workspace identifier"))?;
    if pairing_id.is_empty() || pairing_id.len() > 128 {
        return Err(ConnectError::invalid_argument("invalid pairing identifier"));
    }
    let response: ResolvePairedEndpointResponse = call_local_control(
        management_sock.as_ref(),
        RESOLVE_PAIRED_ENDPOINT_PATH,
        &ResolvePairedEndpointRequest {
            workspace_id: workspace_id.to_owned(),
            pairing_id: pairing_id.to_owned(),
        },
    )
    .await?;
    Ok(ResolvedPairedEndpoint {
        route: response.route.into(),
        base_url: response.base_url,
        trusted_cert_pem: response.trusted_cert_pem,
        bearer_token: response.bearer_token,
    })
}

/// Mandatory capability-token header authorizing local UDS `FileService` RPCs
/// for the single `"trove"` workspace bound to that grant.
pub const FILE_GRANT_HEADER: &str = "x-trove-file-grant";
/// Optional client-asserted workspace header. When supplied on UDS `FileService`
/// requests, it MUST exactly match the workspace bound to `FILE_GRANT_HEADER`.
pub const WORKSPACE_HEADER: &str = "x-trove-workspace";

/// Construct the UDS default headers (`x-trove-file-grant` + `x-trove-workspace`)
/// for `weft_core::client::Client::unix_with_headers`.
pub fn file_grant_headers(
    workspace_id: &str,
    grant_token: &str,
) -> Result<Vec<(HeaderName, HeaderValue)>> {
    validate_workspace_id(workspace_id)?;
    if !is_hex_64(grant_token) {
        return Err(Error::Invalid(
            "file grant token must be 64 lowercase hexadecimal characters",
        ));
    }
    let mut grant_value = HeaderValue::from_str(grant_token)
        .map_err(|_| Error::Invalid("invalid file grant header value"))?;
    grant_value.set_sensitive(true);
    let workspace_value = HeaderValue::from_str(workspace_id)
        .map_err(|_| Error::Invalid("invalid workspace header value"))?;
    Ok(vec![
        (HeaderName::from_static(FILE_GRANT_HEADER), grant_value),
        (HeaderName::from_static(WORKSPACE_HEADER), workspace_value),
    ])
}

#[derive(Clone)]
struct GrantEntry {
    token_digest: [u8; 32],
    workspace_id: String,
    scope: String,
    /// Exact composite `BoundLocalTicketScope` strings issued under this grant
    /// (timestamped for expiry pruning) so grant/workspace revocation immediately
    /// evicts every matching ticket from `FileHttp`'s bounded quota registry.
    bound_ticket_scopes: HashMap<String, Instant>,
}

const GRANT_SHUTDOWN: &str = "trove.host.v1.LocalFileGrantShutdown";

fn grant_shutdown() -> ConnectError {
    ConnectError::unavailable("local daemon is shutting down").with_detail(
        connectrpc::ErrorDetail {
            type_url: GRANT_SHUTDOWN.into(),
            value: None,
            debug: None,
        },
    )
}

/// Only meaningful on a direct local daemon connection. This identifies an
/// interrupted grant check and never authorizes a request or a retry.
pub fn is_local_grant_shutdown(error: &ConnectError) -> bool {
    error.code == weft_core::ErrorCode::Unavailable
        && error.source_arc().is_none()
        && matches!(error.details.as_slice(), [detail]
            if detail.type_url == GRANT_SHUTDOWN && detail.value.is_none() && detail.debug.is_none())
}

fn denied_grant() -> ConnectError {
    ConnectError::permission_denied("unknown or revoked file workspace grant")
}

enum GrantScope {
    Active(String),
    Shutdown,
}

struct StoppedGrant {
    workspace_id: String,
    scope: String,
}

#[derive(Default)]
struct GrantsState {
    by_token_digest: HashMap<[u8; 32], GrantEntry>,
    by_scope: HashMap<String, [u8; 32]>,
    // Only during listener drain. No tokens, ticket claims or live lookups.
    stopped: Option<HashMap<[u8; 32], StoppedGrant>>,
}

/// Host-owned registry of workspace-scoped local UDS file read capability grants.
#[derive(Default)]
pub(crate) struct FileWorkspaceGrants {
    state: Mutex<GrantsState>,
}

impl FileWorkspaceGrants {
    pub(crate) fn revoke(&self, token: &str, file_http: &Mutex<Option<FileHttp>>) -> bool {
        is_hex_64(token) && self.revoke_digest(blake3::hash(token.as_bytes()).as_bytes(), file_http)
    }

    fn revoke_digest(&self, digest: &[u8; 32], file_http: &Mutex<Option<FileHttp>>) -> bool {
        let Some(scopes) = self.remove_grant(digest) else {
            return false;
        };
        if let Some(file_http) = file_http.lock().expect("Trove host file_http").as_ref() {
            for scope in &scopes {
                if let Err(error) = file_http.revoke_scope(scope) {
                    tracing::warn!(
                        target: "trove_host",
                        %error,
                        "failed to revoke local FileHttp scope"
                    );
                }
            }
        }
        true
    }

    pub(crate) fn issue(&self, workspace_id: &str) -> Result<String> {
        validate_workspace_id(workspace_id)?;
        let mut state = self.state.lock().expect("Trove host file grants");
        if state.stopped.is_some() {
            return Err(Error::Invalid("host closing"));
        }
        if state.by_token_digest.len() >= MAX_FILE_WORKSPACE_GRANTS {
            return Err(Error::Invalid("file workspace grant capacity reached"));
        }
        let (token, token_digest) = loop {
            let token = weft_storage::random_secret_hex()
                .map_err(|_| Error::Invalid("file workspace grant randomness unavailable"))?;
            let token_digest = *blake3::hash(token.as_bytes()).as_bytes();
            if !state.by_token_digest.contains_key(&token_digest) {
                break (token, token_digest);
            }
        };
        let grant_id = uuid::Uuid::now_v7().to_string();
        let scope = format!("{workspace_id}:{grant_id}");
        state.by_scope.insert(scope.clone(), token_digest);
        state.by_token_digest.insert(
            token_digest,
            GrantEntry {
                token_digest,
                workspace_id: workspace_id.to_owned(),
                scope,
                bound_ticket_scopes: HashMap::new(),
            },
        );
        Ok(token)
    }

    fn record_ticket_scope(
        &self,
        grant_scope: &str,
        composite_scope: String,
    ) -> std::result::Result<(), ConnectError> {
        let mut state = self.state.lock().map_err(|_| denied_grant())?;
        // Shutdown can race the asynchronous Ready/lineage check. Only the
        // exact previously checked scope may receive the shutdown detail.
        if let Some(stopped) = &state.stopped {
            if stopped.values().any(|grant| grant.scope == grant_scope) {
                return Err(grant_shutdown());
            }
            return Err(denied_grant());
        }
        let digest = *state.by_scope.get(grant_scope).ok_or_else(denied_grant)?;
        let entry = state
            .by_token_digest
            .get_mut(&digest)
            .ok_or_else(denied_grant)?;
        let now = Instant::now();
        entry
            .bound_ticket_scopes
            .retain(|_, seen| now.saturating_duration_since(*seen) <= TICKET_SCOPE_RETENTION);
        if entry.bound_ticket_scopes.len() >= MAX_TRACKED_TICKET_SCOPES_PER_GRANT
            && !entry.bound_ticket_scopes.contains_key(&composite_scope)
            && let Some(oldest) = entry
                .bound_ticket_scopes
                .iter()
                .min_by_key(|(_, seen)| **seen)
                .map(|(k, _)| k.clone())
        {
            entry.bound_ticket_scopes.remove(&oldest);
        }
        entry.bound_ticket_scopes.insert(composite_scope, now);
        Ok(())
    }

    fn remove_ticket_scope(&self, grant_scope: &str, composite_scope: &str) {
        if let Ok(mut state) = self.state.lock()
            && let Some(digest) = state.by_scope.get(grant_scope).copied()
            && let Some(entry) = state.by_token_digest.get_mut(&digest)
        {
            entry.bound_ticket_scopes.remove(composite_scope);
        }
    }

    fn resolve_token(&self, token: &str) -> Option<(String, GrantScope)> {
        if !is_hex_64(token) {
            return None;
        }
        let digest = *blake3::hash(token.as_bytes()).as_bytes();
        let state = self.state.lock().ok()?;
        if let Some(stopped) = &state.stopped {
            let (key, grant) = stopped.get_key_value(&digest)?;
            return bool::from(key.ct_eq(&digest))
                .then(|| (grant.workspace_id.clone(), GrantScope::Shutdown));
        }
        let entry = state.by_token_digest.get(&digest)?;
        if !bool::from(entry.token_digest.ct_eq(&digest)) {
            return None;
        }
        Some((
            entry.workspace_id.clone(),
            GrantScope::Active(entry.scope.clone()),
        ))
    }

    fn workspace_for_scope(&self, scope: &str) -> Option<String> {
        let state = self.state.lock().ok()?;
        let digest = state.by_scope.get(scope)?;
        let entry = state.by_token_digest.get(digest)?;
        Some(entry.workspace_id.clone())
    }

    fn remove_grant(&self, digest: &[u8; 32]) -> Option<Vec<String>> {
        let mut state = self.state.lock().expect("Trove host file grants");
        let entry = state.by_token_digest.remove(digest)?;
        state.by_scope.remove(&entry.scope);
        let mut scopes = Vec::with_capacity(1 + entry.bound_ticket_scopes.len());
        scopes.push(entry.scope);
        scopes.extend(entry.bound_ticket_scopes.into_keys());
        Some(scopes)
    }

    pub(crate) fn revoke_workspace(&self, workspace_id: &str) -> (usize, Vec<String>) {
        let mut state = self.state.lock().expect("Trove host file grants");
        let targets: Vec<[u8; 32]> = state
            .by_token_digest
            .iter()
            .filter(|(_, entry)| entry.workspace_id == workspace_id)
            .map(|(digest, _)| *digest)
            .collect();
        let revoked_grants = targets.len();
        let mut scopes = Vec::with_capacity(revoked_grants);
        for digest in targets {
            if let Some(entry) = state.by_token_digest.remove(&digest) {
                state.by_scope.remove(&entry.scope);
                scopes.push(entry.scope);
                scopes.extend(entry.bound_ticket_scopes.into_keys());
            }
        }
        (revoked_grants, scopes)
    }

    pub(crate) fn begin_shutdown(&self) {
        if let Ok(mut state) = self.state.lock()
            && state.stopped.is_none()
        {
            // Remove all authority under the same lock as explicit revocation.
            // SessionGrant drops during shutdown cannot erase the cause.
            state.by_scope.clear();
            let mut stopped = HashMap::with_capacity(state.by_token_digest.len());
            for (digest, grant) in state.by_token_digest.drain() {
                stopped.insert(
                    digest,
                    StoppedGrant {
                        workspace_id: grant.workspace_id,
                        scope: grant.scope,
                    },
                );
            }
            state.stopped = Some(stopped);
        }
    }

    pub(crate) fn clear(&self) {
        if let Ok(mut state) = self.state.lock() {
            state.by_token_digest.clear();
            state.by_scope.clear();
            state.stopped = Some(HashMap::new());
        }
    }
}

fn validate_workspace_id(workspace_id: &str) -> Result<()> {
    if workspace_id.is_empty()
        || workspace_id.len() > 128
        || workspace_id.contains('\0')
        || HeaderValue::from_str(workspace_id).is_err()
    {
        return Err(Error::Invalid("invalid workspace identifier"));
    }
    Ok(())
}

fn is_hex_64(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

#[derive(Clone, Debug)]
pub struct Endpoints {
    pub management: PathBuf,
    pub platform: PathBuf,
}

pub(crate) async fn file_services_failure(files: &FileHost) -> Error {
    let owner = files.owner();
    tokio::select! {
        error = weft_route::route_worker_failure(&owner) => error.into(),
        error = files.wait_failure() => error.into(),
    }
}

impl TroveHost {
    /// Local OS access to the private directory authorizes these UDS listeners.
    /// Credentials/account/route choices remain explicit Management requests.
    pub fn listen(&self) -> Result<Endpoints> {
        let mut admission = self.admission.lock().expect("Trove host admission");
        if admission.close.is_some() || admission.transport.is_some() {
            return Err(Error::Invalid("listeners already started or host closing"));
        }
        let native_directory = trove_browser_helper::native::default_directory()
            .map_err(trove_management::browser_credentials::AutomaticError::from)?;
        if let Some(preview) = &admission.preview {
            preview
                .require_initialized()
                .map_err(crate::image_preview::host_error)?;
        }
        if let Some(remux) = &admission.remux {
            remux
                .require_initialized()
                .map_err(crate::remote_remux::host_error)?;
        }
        let management = self.files.bind_local("management.sock")?;
        let platform = self.files.bind_local("platform.sock")?;
        let endpoints = Endpoints {
            management: self.files.root().join("management.sock"),
            platform: self.files.root().join("platform.sock"),
        };
        let local_stop = self.local_stop.clone();
        let platform_stop = self.platform_stop.clone();
        let local_control = local_daemon_control_router(
            self.files.owner(),
            self.file_grants.clone(),
            self.file_http.clone(),
            self.closing.clone(),
            local_stop.clone(),
        );
        let local = tokio::spawn(
            trove_management::rpc::serve_local_with_router(
                self.management.clone(),
                local_control,
                management,
                local_stop.clone(),
            )
            .with_subscriber(self.files.logging().dispatch()),
        );
        let router = local_platform_router(
            self.files.owner(),
            self.file_grants.clone(),
            Arc::new(|_| Ok(())),
        );
        let router = match &admission.preview {
            Some(preview) => preview.register(router),
            None => router,
        };
        let router = match &admission.remux {
            Some(remux) => remux.register(router),
            None => router,
        };
        let access = local_file_access(
            self.files.owner(),
            self.files.files().store(),
            self.file_grants.clone(),
            self.file_source.clone(),
        );
        *self.file_http.lock().expect("Trove host file_http") = Some(access.http.clone());
        let core = tokio::spawn(
            weft_core::server::serve_unix_service_with_files(
                platform,
                weft_core::rpc::configured_service(router),
                Some(access),
                platform_stop.clone(),
            )
            .with_subscriber(self.files.logging().dispatch()),
        );
        let diagnostics = self.management.clone();
        let task = tokio::spawn(async move {
            let local = weft_core::task::Owned::observe(
                async move { local.await?.map_err(Error::from) },
                Error::task_lost,
            );
            let core = weft_core::task::Owned::observe(
                async move { core.await?.map_err(Error::from) },
                Error::task_lost,
            );
            let period = Duration::from_secs(60);
            let mut interval =
                tokio::time::interval_at(tokio::time::Instant::now() + period, period);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    _ = local.clone() => break,
                    _ = core.clone() => break,
                    _ = interval.tick() => { diagnostics.log_status(); }
                }
            }
            local_stop.cancel();
            platform_stop.cancel();
            Error::combine(local.await, core.await)
        });
        admission.transport = Some(weft_core::task::Owned::observe(
            async move { task.await? },
            Error::task_lost,
        ));
        admission.automatic = Some(
            trove_management::browser_credentials::AutomaticSession::start(
                self.management.clone(),
                self.files.owner().changes(),
                native_directory,
            ),
        );
        if admission.search_warmup.is_none() {
            admission.search_warmup =
                Some(Arc::new(crate::search_warmup::SearchWarmupWorker::start(
                    self.files.owner(),
                    self.files.logging().dispatch(),
                    Vec::new(),
                    self.derived_activity.clone(),
                    Some(self.files.root().join("library.sqlite-wal")),
                )));
        }
        Ok(endpoints)
    }
    /// Observe route and file failures while mount or initial sync preparation precedes local listeners.
    pub async fn wait_file_services_failure(&self) -> Error {
        file_services_failure(&self.files).await
    }

    /// The daemon selects this result against SIGINT/SIGTERM, then always closes.
    pub async fn wait_stopped(&self) -> Result<()> {
        self.wait_serving(false).await
    }

    /// A shared library owner outlives a clean native detach. A mount fault
    /// or any host service failure still reaches the daemon immediately.
    #[cfg(target_os = "macos")]
    pub async fn wait_shared_stopped(&self) -> Result<()> {
        self.wait_serving(true).await
    }

    async fn wait_serving(&self, _keep_serving: bool) -> Result<()> {
        let capture = self
            .admission
            .lock()
            .expect("Trove host admission")
            .capture
            .clone();
        let automatic = self
            .admission
            .lock()
            .expect("Trove host admission")
            .automatic
            .clone();
        let done = self
            .admission
            .lock()
            .expect("Trove host admission")
            .transport
            .clone()
            .ok_or(Error::Invalid("listeners have not started"))?;
        #[cfg(target_os = "macos")]
        let mount = self.wait_serving_mount(_keep_serving);
        #[cfg(not(target_os = "macos"))]
        let mount = futures::future::pending::<Result<()>>();
        tokio::select! {
            result = done => result,
            result = async move {
                match automatic {
                    Some(automatic) => automatic.wait_stopped().await.map_err(Error::from),
                    None => futures::future::pending::<Result<()>>().await,
                }
            } => result,
            result = async move {
                match capture {
                    Some(capture) => capture.wait_stopped().await,
                    None => futures::future::pending::<Result<()>>().await,
                }
            } => result,
            error = file_services_failure(&self.files) => Err(error),
            result = mount => result,
        }
    }
}

/// Compose the platform and Trove's optional replication services on one transport.
///
/// When `local` is `true`, mounts trusted local UDS services (`Handler::local_owner`,
/// `SearchService::local`, `ViewQueryService::local`).
/// When `local` is `false`, item/relay handlers fail closed until scoped to a workspace;
/// remote listeners MUST use [`platform_router_for_workspace`].
pub fn platform_router(
    owner: Arc<weft_core::service::Owner>,
    local: bool,
    authorize: weft_account_private::Authorizer,
) -> connectrpc::Router {
    use trove_core::library::{catalog::search::SearchService, views::ViewQueryService};
    let handler = if local {
        weft_core::rpc::Handler::local_owner(owner.clone())
    } else {
        weft_core::rpc::Handler::Owner {
            owner: owner.clone(),
            allow_proxy: false,
        }
    };
    let router = weft_route::register(handler.clone(), weft_core::rpc::router(handler));
    let router = weft_account_private::PrivateService::register(owner.clone(), authorize, router);
    if local {
        let router = SearchService::local(owner.clone()).register(router);
        ViewQueryService::local(owner).register(router)
    } else {
        router
    }
}

/// Compose the remote platform, replication, search, and view-query services on one
/// transport, strictly scoped to a single `"trove"` workspace.
pub fn platform_router_for_workspace(
    owner: Arc<weft_core::service::Owner>,
    workspace_id: impl Into<String>,
    authorize: weft_account_private::Authorizer,
) -> connectrpc::Router {
    use trove_core::library::{catalog::search::SearchService, views::ViewQueryService};
    let workspace_id = workspace_id.into();
    let handler =
        weft_core::rpc::Handler::for_workspace(owner.clone(), false, "trove", workspace_id.clone());
    let router = weft_route::register(handler.clone(), weft_core::rpc::router(handler));
    let router = weft_account_private::PrivateService::register(owner.clone(), authorize, router);
    if workspace_id.is_empty() {
        return router;
    }
    let router = SearchService::for_workspace(owner.clone(), workspace_id.clone()).register(router);
    ViewQueryService::for_workspace(owner, workspace_id).register(router)
}

/// Least-privilege local router for media analyzers (`ItemService` + `SearchService` only),
/// strictly scoped to a single `"trove"` workspace.
///
/// Strictly omits `Rollout`, `AccountPrivateService`, `RouteService`, `RelayService`,
/// `PlacementControl`, and `ManagementService`.
pub fn analyzer_platform_router(
    owner: Arc<weft_core::service::Owner>,
    workspace_id: impl Into<String>,
) -> connectrpc::Router {
    use trove_core::library::catalog::search::SearchService;
    let workspace_id = workspace_id.into();
    let handler = Arc::new(weft_core::rpc::Handler::for_workspace(
        owner.clone(),
        false,
        "trove",
        workspace_id.clone(),
    ));
    let router = weft_core::proto::weft::items::v1::ItemServiceExt::register(
        handler,
        connectrpc::Router::new(),
    );
    if workspace_id.is_empty() {
        return router;
    }
    SearchService::for_workspace(owner, workspace_id).register(router)
}

fn local_platform_router(
    owner: Arc<weft_core::service::Owner>,
    grants: Arc<FileWorkspaceGrants>,
    authorize: weft_account_private::Authorizer,
) -> connectrpc::Router {
    use trove_core::library::{catalog::search::SearchService, views::ViewQueryService};
    let handler = weft_core::rpc::Handler::scoped_owner(
        owner.clone(),
        true,
        local_item_space_authorizer(grants.clone()),
    );
    let workspace_authorizer = local_workspace_authorizer(grants);
    let router = weft_route::register(handler.clone(), weft_core::rpc::router(handler));
    let router = weft_account_private::PrivateService::register(owner.clone(), authorize, router);
    let router = SearchService::local(owner.clone())
        .with_workspace_authorizer(workspace_authorizer.clone())
        .register(router);
    ViewQueryService::local(owner)
        .with_workspace_authorizer(workspace_authorizer)
        .register(router)
}

fn authorize_local_workspace_headers(
    ctx: &connectrpc::RequestContext,
    grants: &FileWorkspaceGrants,
    app_id: &str,
    workspace_id: &str,
) -> std::result::Result<(), ConnectError> {
    let headers = ctx.headers();
    if headers.contains_key(FILE_GRANT_HEADER) {
        authorize_workspace_grant(ctx, grants, Some((app_id, workspace_id)))?;
        return Ok(());
    }
    let mut workspace_values = headers.get_all(WORKSPACE_HEADER).iter();
    if let Some(raw_workspace) = workspace_values.next() {
        if workspace_values.next().is_some() {
            return Err(ConnectError::permission_denied(
                "ambiguous x-trove-workspace header",
            ));
        }
        let asserted_workspace = raw_workspace
            .to_str()
            .map_err(|_| ConnectError::permission_denied("invalid x-trove-workspace header"))?;
        if asserted_workspace.is_empty()
            || asserted_workspace.len() > 128
            || asserted_workspace.contains('\0')
            || app_id != "trove"
            || workspace_id != asserted_workspace
        {
            return Err(ConnectError::permission_denied(
                "workspace does not match x-trove-workspace",
            ));
        }
    }
    Ok(())
}

fn local_item_space_authorizer(
    grants: Arc<FileWorkspaceGrants>,
) -> weft_core::rpc::ItemSpaceAuthorizer {
    Arc::new(move |ctx, space| {
        authorize_local_workspace_headers(ctx, &grants, &space.app_id, &space.workspace_id)
    })
}

fn local_workspace_authorizer(
    grants: Arc<FileWorkspaceGrants>,
) -> trove_core::library::catalog::search::WorkspaceAuthorizer {
    Arc::new(move |ctx, workspace_id| {
        authorize_local_workspace_headers(ctx, &grants, "trove", workspace_id)
    })
}

fn authorize_workspace_grant(
    ctx: &connectrpc::RequestContext,
    grants: &FileWorkspaceGrants,
    requested: Option<(&str, &str)>,
) -> std::result::Result<(String, String), ConnectError> {
    let headers = ctx.headers();
    if headers.contains_key("x-weft-remote") || headers.contains_key("x-weft-pair") {
        return Err(ConnectError::permission_denied(
            "remote routing requires a local endpoint",
        ));
    }
    let mut grant_values = headers.get_all(FILE_GRANT_HEADER).iter();
    let Some(raw_grant) = grant_values.next() else {
        return Err(ConnectError::permission_denied(
            "missing x-trove-file-grant header",
        ));
    };
    if grant_values.next().is_some() {
        return Err(ConnectError::permission_denied(
            "ambiguous x-trove-file-grant header",
        ));
    }
    let grant_token = raw_grant
        .to_str()
        .map_err(|_| ConnectError::permission_denied("invalid x-trove-file-grant header"))?;
    let (trusted_workspace, bound_scope) =
        grants.resolve_token(grant_token).ok_or_else(denied_grant)?;
    if requested.is_some_and(|(app, workspace)| app != "trove" || workspace != trusted_workspace) {
        return Err(ConnectError::permission_denied(
            "workspace is not authorized for this file workspace grant",
        ));
    }

    let mut workspace_values = headers.get_all(WORKSPACE_HEADER).iter();
    if let Some(raw_workspace) = workspace_values.next() {
        if workspace_values.next().is_some() {
            return Err(ConnectError::permission_denied(
                "ambiguous x-trove-workspace header",
            ));
        }
        let asserted_workspace = raw_workspace
            .to_str()
            .map_err(|_| ConnectError::permission_denied("invalid x-trove-workspace header"))?;
        if asserted_workspace.is_empty()
            || asserted_workspace.len() > 128
            || asserted_workspace.contains('\0')
            || asserted_workspace != trusted_workspace
        {
            return Err(ConnectError::permission_denied(
                "x-trove-workspace does not match file grant",
            ));
        }
    }
    match bound_scope {
        GrantScope::Active(scope) => Ok((trusted_workspace, scope)),
        GrantScope::Shutdown => Err(grant_shutdown()),
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PeerTicket {
    size: u64,
    epoch: u64,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct BoundLocalTicketScope {
    peer: Option<PeerTicket>,
    grant_scope: String,
    workspace_id: String,
    space_epoch: String,
    lineage: Vec<(String, u64)>,
}

pub(crate) type HostFileSource = Arc<Mutex<Option<PeerFileSource>>>;

#[derive(Clone)]
pub(crate) struct PeerFileSource {
    pub workspace: String,
    pub peer: weft_file_cache::ReadPeer,
    pub cache: Arc<weft_file_cache::FileCache>,
}

fn local_file_access(
    owner: Arc<Owner>,
    store: weft_core::files::FileStore,
    grants: Arc<FileWorkspaceGrants>,
    source: HostFileSource,
) -> UnixFileAccess {
    let validator = local_ticket_authorizer(owner.clone(), grants.clone());
    let authorize = local_file_authorizer(owner, grants, source.clone());
    let http = FileHttp::with_scoped_source(
        store,
        validator,
        Arc::new(move |hash, encoded| {
            let source = source.clone();
            let hash = hash.to_owned();
            let bound = serde_json::from_str::<BoundLocalTicketScope>(encoded);
            Box::pin(async move {
                let bound =
                    bound.map_err(|_| ConnectError::permission_denied("invalid file scope"))?;
                let Some(ticket) = bound.peer else {
                    return Ok(None);
                };
                let source = source
                    .lock()
                    .expect("host file source")
                    .as_ref()
                    .filter(|source| source.workspace == bound.workspace_id)
                    .cloned()
                    .ok_or_else(|| ConnectError::permission_denied("inactive peer file scope"))?;
                let scope = weft_core::peer::PeerScope {
                    app_id: "trove".into(),
                    workspace_id: bound.workspace_id,
                };
                let manifest = weft_core::files::Manifest {
                    hash: hash.clone(),
                    size: ticket.size,
                };
                let file = source
                    .peer
                    .scoped_file(&scope, manifest, source.cache)
                    .await?;
                // The scoped reader pins its epoch before this check and rejects later changes.
                if source.peer.file_epoch(&hash) != ticket.epoch {
                    return Err(ConnectError::permission_denied("revoked peer file ticket").into());
                }
                Ok(Some(file))
            })
        }),
    );
    UnixFileAccess::scoped(http, authorize)
}

/// Per-blob UDS file authorizer verifying that the caller presents an active
/// host-issued workspace grant (`x-trove-file-grant`, with optional matching
/// `x-trove-workspace`) and that `hash` is currently live-authorized in that
/// exact `"trove"` workspace on the local `Owner` (including derived-media
/// source lineage and durable revocation epochs). Returns `Ok(Some(encoded))`
/// so `UnixFileAccess::scoped` binds both the workspace grant and the live
/// authorization witness onto every issued `FileHttp` read ticket.
fn local_file_authorizer(
    owner: Arc<Owner>,
    grants: Arc<FileWorkspaceGrants>,
    source: HostFileSource,
) -> FileScopeAuthorizer {
    Arc::new(move |ctx, hash| {
        let owner = owner.clone();
        let grants = grants.clone();
        let hash = hash.to_owned();
        let source = source.clone();
        let auth_result = authorize_workspace_grant(ctx, &grants, None);
        Box::pin(async move {
            let (trusted_workspace, grant_scope) = auth_result?;
            if !is_hex_64(&hash) {
                return Err(ConnectError::invalid_argument(
                    "hash must be 64 lowercase hexadecimal characters",
                ));
            }
            let space = weft_core::items::ItemSpaceKey {
                app_id: "trove".into(),
                workspace_id: trusted_workspace.clone(),
            };
            let binding = match owner
                .authorize_ready_file_hash(space.clone(), hash.clone())
                .await?
            {
                Some(auth) => Some((None, auth)),
                None => {
                    let epoch = source
                        .lock()
                        .expect("host file source")
                        .as_ref()
                        .filter(|peer| peer.workspace == trusted_workspace)
                        .map(|peer| peer.peer.file_epoch(&hash));
                    match epoch {
                        Some(epoch) => owner
                            .missing_file_binding(space, hash)
                            .await?
                            .map(|(size, auth)| (Some(PeerTicket { size, epoch }), auth)),
                        None => None,
                    }
                }
            };
            let Some((peer, auth)) = binding else {
                return Err(ConnectError::permission_denied(
                    "blob is not bound to an authorized file item",
                ));
            };
            let encoded = serde_json::to_string(&BoundLocalTicketScope {
                peer,
                grant_scope: grant_scope.clone(),
                workspace_id: trusted_workspace,
                space_epoch: auth.space_epoch,
                lineage: auth.lineage,
            })
            .map_err(|_| ConnectError::internal("failed to encode ticket scope"))?;
            grants.record_ticket_scope(&grant_scope, encoded.clone())?;
            Ok(Some(encoded))
        })
    })
}

/// Live per-request `FileHttp` ticket revalidator. Fails closed (`false`) if
/// the bound workspace grant was revoked, if the space epoch or any lineage
/// revocation epoch bumped (preventing unused-ticket revival), or if `hash` is
/// no longer live-authorized in that exact bound `"trove"` workspace.
fn local_ticket_authorizer(
    owner: Arc<Owner>,
    grants: Arc<FileWorkspaceGrants>,
) -> TicketAuthorizer {
    Arc::new(move |hash, bound_scope| {
        let owner = owner.clone();
        let grants = grants.clone();
        let hash = hash.to_owned();
        let raw_scope = bound_scope.map(str::to_owned);
        let parsed = bound_scope
            .and_then(|raw| serde_json::from_str::<BoundLocalTicketScope>(raw).ok())
            .and_then(|bound| {
                let trusted_workspace = grants.workspace_for_scope(&bound.grant_scope)?;
                (trusted_workspace == bound.workspace_id).then_some(bound)
            });
        Box::pin(async move {
            let Some(bound) = parsed else {
                return false;
            };
            let space = weft_core::items::ItemSpaceKey {
                app_id: "trove".into(),
                workspace_id: bound.workspace_id,
            };
            let expected = weft_core::items::FileHashAuthorization {
                space_epoch: bound.space_epoch,
                lineage: bound.lineage,
            };
            let valid = match bound.peer {
                Some(PeerTicket { size, .. }) => owner
                    .missing_file_binding(space, hash)
                    .await
                    .map(|binding| binding == Some((size, expected))),
                None => {
                    owner
                        .verify_file_hash_authorization(space, hash, expected)
                        .await
                }
            };
            match valid {
                // Revocation or shutdown may have won while the Owner checked lineage.
                Ok(true) => grants.workspace_for_scope(&bound.grant_scope).is_some(),
                Ok(false) => {
                    if let Some(raw) = raw_scope.as_deref() {
                        grants.remove_ticket_scope(&bound.grant_scope, raw);
                    }
                    false
                }
                Err(_) => false,
            }
        })
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use weft_core::{
        ErrorCode,
        files::FileStore,
        items::{ApplyItems, ItemContentKind, ItemFile, ItemMutation, ItemRef, ItemSpaceKey},
    };

    fn ctx_with_grant(workspace: &str, token: &str) -> RequestContext {
        let mut headers = http::HeaderMap::new();
        headers.insert(
            HeaderName::from_static(crate::FILE_GRANT_HEADER),
            HeaderValue::from_str(token).unwrap(),
        );
        headers.insert(
            HeaderName::from_static(crate::WORKSPACE_HEADER),
            HeaderValue::from_str(workspace).unwrap(),
        );
        RequestContext::new(headers)
    }

    #[test]
    fn local_grant_shutdown_only_marks_live_matching_grants_during_drain() {
        let grants = FileWorkspaceGrants::default();
        let token = grants.issue("a").unwrap();
        let valid = ctx_with_grant("a", &token);
        let revoked = grants.issue("a").unwrap();
        assert!(grants.revoke(&revoked, &Mutex::new(None)));
        let other = grants.issue("b").unwrap();
        assert_eq!(grants.revoke_workspace("b").0, 1);
        let check = |ctx: &RequestContext, app: &str, workspace: &str| {
            authorize_local_workspace_headers(ctx, &grants, app, workspace)
        };
        check(&valid, "trove", "a").unwrap();
        grants.begin_shutdown();
        assert!(grants.issue("a").is_err());
        assert_eq!(grants.revoke_workspace("a").0, 0);
        assert!(is_local_grant_shutdown(
            &check(&valid, "trove", "a").unwrap_err()
        ));
        for error in [
            check(&valid, "trove", "b").unwrap_err(),
            check(&valid, "other", "a").unwrap_err(),
            check(&ctx_with_grant("b", &token), "trove", "a").unwrap_err(),
            check(&ctx_with_grant("a", &revoked), "trove", "a").unwrap_err(),
            check(&ctx_with_grant("b", &other), "trove", "b").unwrap_err(),
            check(&ctx_with_grant("a", &"0".repeat(64)), "trove", "a").unwrap_err(),
        ] {
            assert_eq!(error.code, ErrorCode::PermissionDenied);
            assert!(error.details.is_empty());
        }
        grants.clear();
        assert_eq!(
            check(&valid, "trove", "a").unwrap_err().code,
            ErrorCode::PermissionDenied
        );
        assert!(grants.issue("a").is_err());
    }

    #[test]
    fn local_grant_shutdown_rejects_unmarked_malformed_and_mixed_errors() {
        let mut error = grant_shutdown();
        error.message = None;
        assert!(is_local_grant_shutdown(&error));
        assert!(!is_local_grant_shutdown(&ConnectError::unavailable(
            "local daemon is shutting down"
        )));
        let mut denied = error.clone();
        denied.code = ErrorCode::PermissionDenied;
        assert!(!is_local_grant_shutdown(&denied));
        let mut malformed = error.clone();
        malformed.details[0].value = Some("AA".into());
        assert!(!is_local_grant_shutdown(&malformed));
        let detail = error.details[0].clone();
        assert!(!is_local_grant_shutdown(&error.with_detail(detail)));
    }

    #[tokio::test]
    async fn local_file_and_ticket_authorizers_enforce_revocation_epochs_and_derived_lineage() {
        let dir = tempfile::tempdir_in("/tmp").unwrap();
        let store = FileStore::open(dir.path().join("cas")).unwrap();
        let owner = Owner::open("sqlite::memory:").await.unwrap();
        owner.attach_files(store.clone()).unwrap();

        let src_path = dir.path().join("src.jpg");
        std::fs::write(&src_path, b"source-image-bytes").unwrap();
        let src_manifest = store.import_file(&src_path).unwrap();

        let prev_path = dir.path().join("prev.jpg");
        std::fs::write(&prev_path, b"derived-preview-bytes").unwrap();
        let prev_manifest = store.import_file(&prev_path).unwrap();

        let space_a = ItemSpaceKey {
            app_id: "trove".into(),
            workspace_id: "ws-a".into(),
        };
        let space_b = ItemSpaceKey {
            app_id: "trove".into(),
            workspace_id: "ws-b".into(),
        };

        // Install publication tables and record a derived preview bound to `src_manifest` in ws-a.
        owner
            .storage_write(|st| {
                Box::pin(async move {
                    use weft_storage::sea_orm::{ConnectionTrait, Statement};
                    let conn = st.connection();
                    let backend = conn.get_database_backend();
                    conn.execute_raw(Statement::from_string(
                        backend,
                        "CREATE TABLE IF NOT EXISTS weft_publication_scope (
                            namespace TEXT NOT NULL,
                            publication_scope TEXT NOT NULL,
                            plugin_id TEXT NOT NULL,
                            target_node TEXT NOT NULL,
                            app_id TEXT NOT NULL,
                            workspace_id TEXT NOT NULL,
                            PRIMARY KEY (namespace, publication_scope)
                        )",
                    ))
                    .await
                    .map_err(|e| Owner::storage_error(weft_storage::StoreError::from(e)))?;
                    conn.execute_raw(Statement::from_string(
                        backend,
                        "CREATE TABLE IF NOT EXISTS weft_publication_object (
                            namespace TEXT NOT NULL,
                            publication_scope TEXT NOT NULL,
                            target_key TEXT NOT NULL,
                            canonical_id TEXT NOT NULL,
                            item_id TEXT NOT NULL,
                            revision BIGINT NOT NULL,
                            source_version TEXT NOT NULL,
                            kind TEXT NOT NULL,
                            file BLOB NULL,
                            file_hash TEXT NULL,
                            baseline BLOB NOT NULL,
                            PRIMARY KEY (namespace, publication_scope, target_key)
                        )",
                    ))
                    .await
                    .map_err(|e| Owner::storage_error(weft_storage::StoreError::from(e)))?;
                    Ok(())
                })
            })
            .await
            .unwrap();

        let created = owner
            .item_apply(ApplyItems {
                space: space_a.clone(),
                command_id: "seed-a".into(),
                expected_version: None,
                mutations: vec![
                    ItemMutation::Create {
                        temp_id: "src".into(),
                        kind: ItemContentKind::File,
                        types: Vec::new(),
                        title: "src.jpg".into(),
                        properties: Default::default(),
                        file: Some(ItemFile {
                            hash: src_manifest.hash.clone(),
                            size: src_manifest.size,
                            media_type: "image/jpeg".into(),
                        }),
                    },
                    ItemMutation::Create {
                        temp_id: "prev".into(),
                        kind: ItemContentKind::File,
                        types: Vec::new(),
                        title: "prev.jpg".into(),
                        properties: Default::default(),
                        file: Some(ItemFile {
                            hash: prev_manifest.hash.clone(),
                            size: prev_manifest.size,
                            media_type: "image/jpeg".into(),
                        }),
                    },
                ],
            })
            .await
            .unwrap()
            .created_items;
        let src_item_id = created["src"].clone();
        let prev_item_id = created["prev"].clone();
        owner
            .item_mark_local_ready(space_a.clone(), src_item_id.clone())
            .await
            .unwrap();
        owner
            .item_mark_local_ready(space_a.clone(), prev_item_id.clone())
            .await
            .unwrap();

        let canonical_id = serde_json::json!({
            "source": { "hash": src_manifest.hash, "size": src_manifest.size }
        })
        .to_string();
        let prev_id_copy = prev_item_id.clone();
        let prev_hash_copy = prev_manifest.hash.clone();
        owner
            .storage_write(move |st| {
                Box::pin(async move {
                    use weft_storage::sea_orm::{ConnectionTrait, Statement, Value};
                    let conn = st.connection();
                    let backend = conn.get_database_backend();
                    conn.execute_raw(Statement::from_sql_and_values(
                        backend,
                        "INSERT INTO weft_publication_scope
                         (namespace, publication_scope, plugin_id, target_node, app_id, workspace_id)
                         VALUES (?, ?, ?, ?, ?, ?)",
                        [
                            Value::from("weft.media-derive"),
                            Value::from("scope-1"),
                            Value::from("weft.media-derive"),
                            Value::from("node-1"),
                            Value::from("trove"),
                            Value::from("ws-a"),
                        ],
                    ))
                    .await
                    .map_err(|e| Owner::storage_error(weft_storage::StoreError::from(e)))?;
                    conn.execute_raw(Statement::from_sql_and_values(
                        backend,
                        "INSERT INTO weft_publication_object
                         (namespace, publication_scope, target_key, canonical_id, item_id, revision, source_version, kind, file, file_hash, baseline)
                         VALUES (?, ?, ?, ?, ?, 1, 'v1', 'file', NULL, ?, X'00')",
                        [
                            Value::from("weft.media-derive"),
                            Value::from("scope-1"),
                            Value::from("tk-prev"),
                            Value::from(canonical_id),
                            Value::from(prev_id_copy),
                            Value::from(prev_hash_copy),
                        ],
                    ))
                    .await
                    .map_err(|e| Owner::storage_error(weft_storage::StoreError::from(e)))?;
                    Ok(())
                })
            })
            .await
            .unwrap();

        // Also bind the exact same source hash in ws-b so shared CAS remains referenced there.
        let b_created = owner
            .item_apply(ApplyItems {
                space: space_b.clone(),
                command_id: "seed-b".into(),
                expected_version: None,
                mutations: vec![ItemMutation::Create {
                    temp_id: "src_b".into(),
                    kind: ItemContentKind::File,
                    types: Vec::new(),
                    title: "src-b.jpg".into(),
                    properties: Default::default(),
                    file: Some(ItemFile {
                        hash: src_manifest.hash.clone(),
                        size: src_manifest.size,
                        media_type: "image/jpeg".into(),
                    }),
                }],
            })
            .await
            .unwrap()
            .created_items;
        owner
            .item_mark_local_ready(space_b.clone(), b_created["src_b"].clone())
            .await
            .unwrap();

        let grants = Arc::new(FileWorkspaceGrants::default());
        let grant_a = grants.issue("ws-a").unwrap();
        let grant_b = grants.issue("ws-b").unwrap();
        let file_auth = local_file_authorizer(owner.clone(), grants.clone(), Default::default());
        let ticket_auth = local_ticket_authorizer(owner.clone(), grants.clone());

        let ctx_a = ctx_with_grant("ws-a", &grant_a);
        let ctx_b = ctx_with_grant("ws-b", &grant_b);

        // Positive controls: ws-a authorizes both source and derived preview; ws-b authorizes source but NOT ws-a's preview.
        let src_scope_a = file_auth(&ctx_a, &src_manifest.hash)
            .await
            .unwrap()
            .expect("bound scope for src");
        let prev_scope_a = file_auth(&ctx_a, &prev_manifest.hash)
            .await
            .unwrap()
            .expect("bound scope for derived preview");
        let src_scope_b = file_auth(&ctx_b, &src_manifest.hash)
            .await
            .unwrap()
            .expect("bound scope for ws-b");
        assert_eq!(
            file_auth(&ctx_b, &prev_manifest.hash)
                .await
                .unwrap_err()
                .code,
            ErrorCode::PermissionDenied
        );
        assert!(ticket_auth(&src_manifest.hash, Some(&src_scope_a)).await);
        assert!(ticket_auth(&prev_manifest.hash, Some(&prev_scope_a)).await);
        assert!(ticket_auth(&src_manifest.hash, Some(&src_scope_b)).await);
        // Unscoped tickets fail closed.
        assert!(!ticket_auth(&src_manifest.hash, None).await);

        // Delete the source item in ws-a -> BOTH source AND derived preview immediately fail closed in ws-a,
        // while ws-b retains live access to the shared CAS source blob!
        owner
            .item_apply(ApplyItems {
                space: space_a.clone(),
                command_id: "delete-src-a".into(),
                expected_version: None,
                mutations: vec![ItemMutation::Delete {
                    item: ItemRef::Id(src_item_id),
                }],
            })
            .await
            .unwrap();
        assert_eq!(
            file_auth(&ctx_a, &src_manifest.hash)
                .await
                .unwrap_err()
                .code,
            ErrorCode::PermissionDenied
        );
        assert_eq!(
            file_auth(&ctx_a, &prev_manifest.hash)
                .await
                .unwrap_err()
                .code,
            ErrorCode::PermissionDenied
        );
        assert!(!ticket_auth(&src_manifest.hash, Some(&src_scope_a)).await);
        assert!(!ticket_auth(&prev_manifest.hash, Some(&prev_scope_a)).await);
        assert!(ticket_auth(&src_manifest.hash, Some(&src_scope_b)).await);

        // Re-bind the source item in ws-a -> old ticket scopes MUST NEVER revive (durable revocation epoch bumped),
        // while freshly authorized scopes succeed!
        let rebound = owner
            .item_apply(ApplyItems {
                space: space_a.clone(),
                command_id: "rebind-src-a".into(),
                expected_version: None,
                mutations: vec![ItemMutation::Create {
                    temp_id: "src2".into(),
                    kind: ItemContentKind::File,
                    types: Vec::new(),
                    title: "src2.jpg".into(),
                    properties: Default::default(),
                    file: Some(ItemFile {
                        hash: src_manifest.hash.clone(),
                        size: src_manifest.size,
                        media_type: "image/jpeg".into(),
                    }),
                }],
            })
            .await
            .unwrap()
            .created_items;
        owner
            .item_mark_local_ready(space_a.clone(), rebound["src2"].clone())
            .await
            .unwrap();

        assert!(
            !ticket_auth(&src_manifest.hash, Some(&src_scope_a)).await,
            "old source ticket scope must not revive after re-bind"
        );
        assert!(
            !ticket_auth(&prev_manifest.hash, Some(&prev_scope_a)).await,
            "old derived preview ticket scope must not revive after source re-bind"
        );
        let fresh_prev_scope = file_auth(&ctx_a, &prev_manifest.hash)
            .await
            .unwrap()
            .expect("fresh preview scope after re-bind");
        assert!(ticket_auth(&prev_manifest.hash, Some(&fresh_prev_scope)).await);

        // Revoking grant_a immediately fails closed on the freshly authorized ticket scope.
        assert!(grants.revoke(&grant_a, &Mutex::new(None)));
        assert!(!ticket_auth(&prev_manifest.hash, Some(&fresh_prev_scope)).await);
        assert_eq!(
            file_auth(&ctx_a, &prev_manifest.hash)
                .await
                .unwrap_err()
                .code,
            ErrorCode::PermissionDenied
        );
        assert!(ticket_auth(&src_manifest.hash, Some(&src_scope_b)).await);

        // The first request has already resolved its grant, but has yet to
        // finish the asynchronous binding check and register its ticket.
        let pending = file_auth(&ctx_b, &src_manifest.hash);
        let pending_ticket = ticket_auth(&src_manifest.hash, Some(&src_scope_b));
        grants.begin_shutdown();
        assert!(!pending_ticket.await);
        assert!(is_local_grant_shutdown(&pending.await.unwrap_err()));
        assert!(is_local_grant_shutdown(
            &file_auth(&ctx_b, &src_manifest.hash).await.unwrap_err()
        ));
        assert!(!ticket_auth(&src_manifest.hash, Some(&src_scope_b)).await);
        assert_eq!(
            file_auth(&ctx_a, &src_manifest.hash)
                .await
                .unwrap_err()
                .code,
            ErrorCode::PermissionDenied
        );

        owner.close().await.unwrap();
    }
}

#[cfg(test)]
pub(crate) mod mount_read;
