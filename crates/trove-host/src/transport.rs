use crate::{Error, Result, TroveHost};
use connectrpc::{RequestContext, Response, ServiceResult};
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
    time::Duration,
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

const MAX_LOCAL_FILE_AUTH_BATCH: u64 = 64;
const MAX_FILE_WORKSPACE_GRANTS: usize = 1024;
const MAX_LOCAL_CONTROL_BYTES: usize = 64 * 1024;
const LOCAL_CONTROL_TIMEOUT: Duration = Duration::from_secs(15);

/// Local-UDS-only Connect service mounted exclusively on `management.sock`.
/// Never mounted on `platform.sock`, HTTPS, or any remote router.
pub const LOCAL_CONTROL_SERVICE: &str = "trove.host.v1.LocalDaemonControl";
pub const ISSUE_FILE_GRANT_METHOD: &str = "IssueFileGrant";
pub const ISSUE_FILE_GRANT_PATH: &str = "/trove.host.v1.LocalDaemonControl/IssueFileGrant";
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
            PairingRoute::SshLoopback => {
                weft_core::client::Client::authenticated_loopback(
                    &self.base_url,
                    &self.bearer_token,
                )
            }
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

fn local_daemon_control_router(
    owner: Arc<Owner>,
    file_grants: Arc<FileWorkspaceGrants>,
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
    let router = connectrpc::Router::new()
        .route(
            LOCAL_CONTROL_SERVICE,
            ISSUE_FILE_GRANT_METHOD,
            connectrpc::handler_fn(
                move |context: RequestContext, req: PrivateAccountInput| {
                    let file_grants = file_grants.clone();
                    let closing = grant_closing.clone();
                    let stop = grant_stop.clone();
                    async move {
                        require_direct_local_uds(&context, &closing, &stop)?;
                        let input: IssueFileGrantRequest =
                            serde_json::from_slice(&req.private_json).map_err(|_| {
                                ConnectError::invalid_argument("invalid file grant request")
                            })?;
                        let grant_token = file_grants.issue(&input.workspace_id).map_err(|err| {
                            match err {
                                Error::Invalid("file workspace grant capacity reached") => {
                                    ConnectError::resource_exhausted(
                                        "file workspace grant capacity reached",
                                    )
                                }
                                Error::Invalid(msg) => ConnectError::invalid_argument(msg),
                                _ => ConnectError::internal("failed to issue file workspace grant"),
                            }
                        })?;
                        let private_json =
                            serde_json::to_vec(&IssueFileGrantResponse { grant_token }).map_err(
                                |_| ConnectError::internal("failed to encode file grant response"),
                            )?;
                        let result: ServiceResult<PrivateAccountOutput> =
                            Ok(Response::new(PrivateAccountOutput {
                                private_json,
                                ..Default::default()
                            }));
                        result
                    }
                },
            ),
        )
        .with_route_limits(ISSUE_FILE_GRANT_PATH, route_limits());

    router
        .route(
            LOCAL_CONTROL_SERVICE,
            RESOLVE_PAIRED_ENDPOINT_METHOD,
            connectrpc::handler_fn(
                move |context: RequestContext, req: PrivateAccountInput| {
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
                            return Err(ConnectError::invalid_argument(
                                "invalid pairing identifier",
                            ));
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
                },
            ),
        )
        .with_route_limits(RESOLVE_PAIRED_ENDPOINT_PATH, route_limits())
}

async fn call_local_control<Req: Serialize, Resp: for<'de> Deserialize<'de>>(
    management_sock: &Path,
    path: &'static str,
    payload: &Req,
) -> std::result::Result<Resp, ConnectError> {
    use connectrpc::client::{CallOptions, ClientConfig, Http2Connection, call_unary};
    let private_json = serde_json::to_vec(payload)
        .map_err(|_| ConnectError::internal("failed to encode local control request"))?;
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
}

#[derive(Default)]
struct GrantsState {
    by_token_digest: HashMap<[u8; 32], GrantEntry>,
    by_scope: HashMap<String, [u8; 32]>,
}

/// Host-owned registry of workspace-scoped local UDS file read capability grants.
#[derive(Default)]
pub(crate) struct FileWorkspaceGrants {
    state: Mutex<GrantsState>,
}

impl FileWorkspaceGrants {
    pub(crate) fn issue(&self, workspace_id: &str) -> Result<String> {
        validate_workspace_id(workspace_id)?;
        let mut state = self.state.lock().expect("Trove host file grants");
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
            },
        );
        Ok(token)
    }

    fn resolve_token(&self, token: &str) -> Option<(String, String)> {
        if !is_hex_64(token) {
            return None;
        }
        let digest = *blake3::hash(token.as_bytes()).as_bytes();
        let state = self.state.lock().ok()?;
        let entry = state.by_token_digest.get(&digest)?;
        if !bool::from(entry.token_digest.ct_eq(&digest)) {
            return None;
        }
        Some((entry.workspace_id.clone(), entry.scope.clone()))
    }

    fn workspace_for_scope(&self, scope: &str) -> Option<String> {
        let state = self.state.lock().ok()?;
        let digest = state.by_scope.get(scope)?;
        let entry = state.by_token_digest.get(digest)?;
        Some(entry.workspace_id.clone())
    }

    pub(crate) fn revoke_token(&self, token: &str) -> Option<String> {
        if !is_hex_64(token) {
            return None;
        }
        let digest = *blake3::hash(token.as_bytes()).as_bytes();
        let mut state = self.state.lock().expect("Trove host file grants");
        let entry = state.by_token_digest.remove(&digest)?;
        state.by_scope.remove(&entry.scope);
        Some(entry.scope)
    }

    pub(crate) fn revoke_workspace(&self, workspace_id: &str) -> Vec<String> {
        let mut state = self.state.lock().expect("Trove host file grants");
        let targets: Vec<([u8; 32], String)> = state
            .by_token_digest
            .iter()
            .filter(|(_, entry)| entry.workspace_id == workspace_id)
            .map(|(digest, entry)| (*digest, entry.scope.clone()))
            .collect();
        let mut scopes = Vec::with_capacity(targets.len());
        for (digest, scope) in targets {
            state.by_token_digest.remove(&digest);
            state.by_scope.remove(&scope);
            scopes.push(scope);
        }
        scopes
    }

    pub(crate) fn clear(&self) {
        if let Ok(mut state) = self.state.lock() {
            state.by_token_digest.clear();
            state.by_scope.clear();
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
        let ticket_authorizer =
            local_ticket_authorizer(self.files.owner(), self.file_grants.clone());
        let file_http =
            FileHttp::with_ticket_authorizer(self.files.files().store(), ticket_authorizer);
        *self.file_http.lock().expect("Trove host file_http") = Some(file_http.clone());
        let file_authorizer = local_file_authorizer(self.files.owner(), self.file_grants.clone());
        let core = tokio::spawn(
            weft_core::server::serve_unix_service_with_files(
                platform,
                weft_core::rpc::configured_service(router),
                Some(UnixFileAccess::scoped(file_http, file_authorizer)),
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
        #[cfg(target_os = "macos")]
        let mount = self
            .admission
            .lock()
            .expect("Trove host admission")
            .mount
            .clone();
        let done = self
            .admission
            .lock()
            .expect("Trove host admission")
            .transport
            .clone()
            .ok_or(Error::Invalid("listeners have not started"))?;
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
            result = async move {
                #[cfg(target_os = "macos")]
                if let Some(mount) = mount {
                    return mount.wait_stopped().await;
                }
                futures::future::pending::<Result<()>>().await
            } => result,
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
    let handler = weft_core::rpc::Handler::for_workspace(
        owner.clone(),
        false,
        "trove",
        workspace_id.clone(),
    );
    let router = weft_route::register(handler.clone(), weft_core::rpc::router(handler));
    let router = weft_account_private::PrivateService::register(owner.clone(), authorize, router);
    if workspace_id.is_empty() {
        return router;
    }
    let router = SearchService::for_workspace(owner.clone(), workspace_id.clone()).register(router);
    ViewQueryService::for_workspace(owner, workspace_id).register(router)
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
        let (trusted_workspace, _) = authorize_workspace_grant(ctx, grants)?;
        if app_id != "trove" || workspace_id != trusted_workspace {
            return Err(ConnectError::permission_denied(
                "workspace is not authorized for this file workspace grant",
            ));
        }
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
    let (trusted_workspace, bound_scope) = grants
        .resolve_token(grant_token)
        .ok_or_else(|| ConnectError::permission_denied("unknown or revoked file workspace grant"))?;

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
    Ok((trusted_workspace, bound_scope))
}

/// Per-blob UDS file authorizer verifying that the caller presents an active
/// host-issued workspace grant (`x-trove-file-grant`, with optional matching
/// `x-trove-workspace`) and that `hash` is currently bound to an alive, locally
/// Ready `File` Item in that exact `"trove"` workspace on the local `Owner`.
/// Returns `Ok(Some(bound_scope))` so `UnixFileAccess::scoped` binds the grant
/// scope onto every issued `FileHttp` read ticket.
fn local_file_authorizer(
    owner: Arc<Owner>,
    grants: Arc<FileWorkspaceGrants>,
) -> FileScopeAuthorizer {
    Arc::new(move |ctx, hash| {
        let owner = owner.clone();
        let hash = hash.to_owned();
        let auth_result = authorize_workspace_grant(ctx, &grants);
        Box::pin(async move {
            let (trusted_workspace, bound_scope) = auth_result?;
            if is_local_file_hash_authorized(&owner, &trusted_workspace, &hash).await? {
                Ok(Some(bound_scope))
            } else {
                Err(ConnectError::permission_denied(
                    "blob is not bound to an authorized ready file item",
                ))
            }
        })
    })
}

/// Live per-request `FileHttp` ticket revalidator. Fails closed (`false`) if the
/// bound workspace grant was revoked OR if `hash` is no longer bound to an alive,
/// locally Ready `File` Item in that exact bound `"trove"` workspace.
fn local_ticket_authorizer(
    owner: Arc<Owner>,
    grants: Arc<FileWorkspaceGrants>,
) -> TicketAuthorizer {
    Arc::new(move |hash, bound_scope| {
        let owner = owner.clone();
        let hash = hash.to_owned();
        let trusted_workspace = bound_scope.and_then(|scope| grants.workspace_for_scope(scope));
        Box::pin(async move {
            let Some(workspace) = trusted_workspace else {
                return false;
            };
            is_local_file_hash_authorized(&owner, &workspace, &hash)
                .await
                .unwrap_or(false)
        })
    })
}

async fn is_local_file_hash_authorized(
    owner: &Arc<Owner>,
    workspace: &str,
    hash: &str,
) -> std::result::Result<bool, ConnectError> {
    use weft_storage::sea_orm::{
        ConnectionTrait,
        sea_query::{Alias, Expr, ExprTrait, JoinType, Order, Query},
    };
    if !is_hex_64(hash) {
        return Err(ConnectError::invalid_argument(
            "hash must be 64 lowercase hexadecimal characters",
        ));
    }
    if workspace.is_empty() || workspace.len() > 128 || workspace.contains('\0') {
        return Ok(false);
    }
    let hash = hash.to_owned();
    let workspace = workspace.to_owned();
    owner
        .storage(move |store| {
            Box::pin(async move {
                let conn = store.connection();
                let mut cursor: Option<String> = None;
                loop {
                    let mut ready_query = Query::select();
                    ready_query
                        .column(Alias::new("item_id"))
                        .column(Alias::new("verified_bytes"))
                        .from(Alias::new("weft_item_local_file"))
                        .and_where(Expr::col(Alias::new("hash")).eq(hash.as_str()))
                        .and_where(Expr::col(Alias::new("app_id")).eq("trove"))
                        .and_where(Expr::col(Alias::new("workspace_id")).eq(workspace.as_str()))
                        .and_where(Expr::col(Alias::new("status")).eq("ready"))
                        .order_by(Alias::new("item_id"), Order::Asc)
                        .limit(MAX_LOCAL_FILE_AUTH_BATCH);
                    if let Some(after_id) = cursor.as_deref() {
                        ready_query.and_where(Expr::col(Alias::new("item_id")).gt(after_id));
                    }
                    let rows = conn
                        .query_all(&ready_query)
                        .await
                        .map_err(|error| Owner::storage_error(weft_storage::StoreError::from(error)))?;
                    if rows.is_empty() {
                        return Ok(false);
                    }
                    let batch_len = rows.len();
                    let mut last_id = None;
                    for row in rows {
                        let item_id: String = row
                            .try_get("", "item_id")
                            .map_err(|error| Owner::storage_error(weft_storage::StoreError::from(error)))?;
                        let verified_bytes: i64 = row
                            .try_get("", "verified_bytes")
                            .map_err(|error| Owner::storage_error(weft_storage::StoreError::from(error)))?;
                        last_id = Some(item_id.clone());
                        let Ok(uuid) = uuid::Uuid::parse_str(&item_id) else {
                            continue;
                        };
                        let mut item_query = Query::select();
                        item_query
                            .expr(Expr::val(1i32))
                            .from_as(Alias::new("weft_item"), Alias::new("i"))
                            .join_as(
                                JoinType::InnerJoin,
                                Alias::new("weft_item_space_key"),
                                Alias::new("k"),
                                Expr::col((Alias::new("i"), Alias::new("space_id")))
                                    .eq(Expr::col((Alias::new("k"), Alias::new("space_id")))),
                            )
                            .and_where(
                                Expr::col((Alias::new("k"), Alias::new("app_id"))).eq("trove"),
                            )
                            .and_where(
                                Expr::col((Alias::new("k"), Alias::new("workspace_id")))
                                    .eq(workspace.as_str()),
                            )
                            .and_where(
                                Expr::col((Alias::new("i"), Alias::new("item_id")))
                                    .eq(uuid.as_bytes().to_vec()),
                            )
                            .and_where(Expr::col((Alias::new("i"), Alias::new("alive"))).eq(true))
                            .and_where(Expr::col((Alias::new("i"), Alias::new("kind"))).eq("file"))
                            .and_where(
                                Expr::col((Alias::new("i"), Alias::new("file_hash")))
                                    .eq(hash.as_str()),
                            )
                            .and_where(
                                Expr::col((Alias::new("i"), Alias::new("file_size")))
                                    .eq(verified_bytes),
                            )
                            .limit(1);
                        let found = conn
                            .query_one(&item_query)
                            .await
                            .map_err(|error| Owner::storage_error(weft_storage::StoreError::from(error)))?;
                        if found.is_some() {
                            return Ok(true);
                        }
                    }
                    if (batch_len as u64) < MAX_LOCAL_FILE_AUTH_BATCH {
                        return Ok(false);
                    }
                    cursor = last_id;
                }
            })
        })
        .await
}
