//! UniFFI handle over `trove_ui::PortableManagementCore` (Sink 10b), cleanly splitting
//! portable management business rules (`SubscriptionOps`, `RouteOps`, `ActivitySession`,
//! capability clamping, R3 sensitive claim vault, R2 `CloseBarrier`, R4 `Calls` revocation)
//! from platform transport executors (`UnixUds` / `HttpsConnect` / `WebWorkerBridge` / `HostClaim`).

#[cfg(unix)]
use super::LiveManagementRecord;
use super::{
    AppCoordinator, ClosableSession, MANAGEMENT_OPS_CLOSE_TIMEOUT, ManagementScope, RetainedDrain,
    TroveUiApp, UiCloseReport, UiDiagnostics, UiFactEvent, UiFfiError, UiSnapshotEnvelope,
    UiTaskRef,
    coordinator::barrier_report_to_ui_close,
    publisher::RevocablePublisher,
    session::{PendingWorkSnapshotWire, format_pending_update_event},
};
use crate::MediaReadCancellation;
#[cfg(unix)]
use crate::library::{LibraryError, TroveLibrary};
use connectrpc::client::ClientTransport;
use connectrpc::http_body::Body as HttpBody;
use futures::{StreamExt, stream};
use rust_runtime::{BoxFuture, BoxStream, CancellationToken, SendOutsideWasm, SyncOutsideWasm};
use rust_state::{ClaimError, Event, TaskRef};
use std::{
    fmt,
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
};
use trove_ui::{
    ActivityIntent, ActivityReply, Capabilities, ManagementTransportExecutor,
    ManagementTransportKind, ManagementTransportRequest, ManagementTransportResponse,
    PortableManagementCore, RouteOpsIntent, RouteOpsReply, SubscriptionOpsIntent,
    SubscriptionOpsReply, UiError, UiErrorCode,
    driver::{
        ManagementAuthHandle, RestrictedManagementFetchConfig, RestrictedManagementTransport,
    },
    management_ops::portable::{PortableManagementFactEvent, PortablePublishedSnapshot},
    sanitize_activity_reply, sanitize_route_reply, sanitize_subscription_reply,
    static_management_error_message,
};
#[cfg(unix)]
use weft_core::{ConnectError, client::Client, transport::Transport};

/// Foreign-implemented platform transport executor usable by Apple, Electron, and Web
/// (`wasm32-unknown-unknown`) hosts to plug `UDS` / `HTTPS` / `Worker` transports into
/// Rust's portable management core.
#[uniffi::export(foreign)]
pub trait UiManagementTransportCallback: SendOutsideWasm + SyncOutsideWasm {
    /// Transport kind identifier: `"unix_uds" | "https_connect" | "web_worker_bridge" | "host_claim"`.
    fn transport_kind(&self) -> String;

    /// Execute one serialized `ManagementTransportRequest` JSON and return a serialized
    /// `ManagementTransportResponse` JSON, honoring `cancellation`.
    fn execute_json(
        &self,
        request_json: String,
        cancellation: Arc<MediaReadCancellation>,
    ) -> BoxFuture<'_, Result<String, UiFfiError>>;
}

fn parse_transport_kind(raw: &str) -> ManagementTransportKind {
    match raw.trim() {
        "unix_uds" => ManagementTransportKind::UnixUds,
        "https_connect" => ManagementTransportKind::HttpsConnect,
        "web_worker_bridge" => ManagementTransportKind::WebWorkerBridge,
        _ => ManagementTransportKind::HostClaim,
    }
}

fn ffi_to_ui_error(err: UiFfiError) -> UiError {
    let code = match &err {
        UiFfiError::InvalidInput { .. } | UiFfiError::Serialization { .. } => {
            UiErrorCode::InvalidArgument
        }
        UiFfiError::NotFound { .. } => UiErrorCode::NotFound,
        UiFfiError::PermissionDenied { .. } => UiErrorCode::PermissionDenied,
        UiFfiError::Unauthenticated { .. } => UiErrorCode::Unauthenticated,
        UiFfiError::Conflict { .. } => UiErrorCode::Conflict,
        UiFfiError::VersionChanged { .. } => UiErrorCode::VersionChanged,
        UiFfiError::FailedPrecondition { .. } => UiErrorCode::FailedPrecondition,
        UiFfiError::Unavailable { .. } => UiErrorCode::Unavailable,
        UiFfiError::Unsupported { .. } => UiErrorCode::Unsupported,
        UiFfiError::Closed => UiErrorCode::Closed,
        UiFfiError::Internal { .. } => UiErrorCode::Internal,
    };
    // P0-4: NEVER leak arbitrary callback error strings into management snapshots!
    UiError::new(code, static_management_error_message(code))
}

fn claim_error_to_ffi(err: ClaimError) -> UiFfiError {
    match err {
        ClaimError::Closed => UiFfiError::Closed,
        ClaimError::Unauthorized => UiFfiError::PermissionDenied {
            message: "management claim authority is unauthorized or revoked".into(),
        },
        ClaimError::AlreadyClaimed => UiFfiError::Conflict {
            message: "management work task was already claimed".into(),
        },
        ClaimError::NotFound => UiFfiError::NotFound {
            message: "management work task not found".into(),
        },
        ClaimError::WrongSource => UiFfiError::invalid_input("management task wrong source"),
    }
}

pub(super) struct ForeignManagementTransportExecutor {
    kind: ManagementTransportKind,
    callback: Arc<dyn UiManagementTransportCallback>,
}

impl ForeignManagementTransportExecutor {
    pub(super) fn new(callback: Arc<dyn UiManagementTransportCallback>) -> Self {
        let kind = parse_transport_kind(&callback.transport_kind());
        Self { kind, callback }
    }
}

impl ManagementTransportExecutor for ForeignManagementTransportExecutor {
    fn transport_kind(&self) -> ManagementTransportKind {
        self.kind
    }

    fn execute(
        &self,
        request: ManagementTransportRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'static, Result<ManagementTransportResponse, UiError>> {
        let callback = Arc::clone(&self.callback);
        Box::pin(async move {
            let request_json = serde_json::to_string(&request).map_err(|_| {
                // P0-4: never leak serde diagnostics carrying secret URLs/tokens.
                UiError::new(
                    UiErrorCode::Internal,
                    static_management_error_message(UiErrorCode::Internal),
                )
            })?;
            let token = Arc::new(MediaReadCancellation { inner: cancel });
            let response_json = callback
                .execute_json(request_json, token)
                .await
                .map_err(ffi_to_ui_error)?;
            serde_json::from_str(&response_json).map_err(|_| {
                UiError::invalid_argument(static_management_error_message(
                    UiErrorCode::InvalidArgument,
                ))
            })
        })
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Domain {
    Subscriptions,
    Routes,
    Activity,
}

fn parse_domain(raw: &str) -> Result<Domain, UiFfiError> {
    match raw.trim() {
        "subscriptions" => Ok(Domain::Subscriptions),
        "routes" => Ok(Domain::Routes),
        "activity" => Ok(Domain::Activity),
        other => Err(UiFfiError::invalid_input(format!(
            "unknown management domain `{other}` (expected subscriptions, routes, or activity)"
        ))),
    }
}

fn domain_session_owner(domain: Domain) -> (u64, &'static str) {
    match domain {
        Domain::Subscriptions => (1, "subscriptions"),
        Domain::Routes => (2, "routes"),
        Domain::Activity => (3, "activity"),
    }
}

fn resolve_management_task_ref(
    task: &UiTaskRef,
    expected_instance_id: &str,
) -> Result<(Domain, TaskRef), UiFfiError> {
    if task.instance_id.is_empty() || task.instance_id != expected_instance_id {
        return Err(UiFfiError::invalid_input(
            "task.instance_id belongs to a different management session instance",
        ));
    }
    let domain = parse_domain(&task.session_id)?;
    let (owner, label) = domain_session_owner(domain);
    let resolved = task.resolve(expected_instance_id, label, owner)?;
    Ok((domain, resolved))
}

/// Independently owned drain & acknowledgement endpoint retained in `ChildRegistry`
/// indexed by `instance_id` until every claimed host task settles so dropping
/// `TroveUiPortableManagement` can NEVER abandon claimed work or bypass
/// `TroveUiApp::close()` drain (P0-1 / P1-10).
pub(super) struct PortableManagementDrain {
    instance_id: Arc<str>,
    inner: Arc<PortableManagementCore>,
    #[cfg(unix)]
    client_handle: Mutex<Option<Client>>,
    on_close: Mutex<Option<Box<dyn FnOnce() + Send + Sync>>>,
    closed_flag: Arc<AtomicBool>,
    stream_revoked: Arc<AtomicBool>,
    handle_dropped: Arc<AtomicBool>,
    terminal: AtomicBool,
    close_once: Arc<OnceLock<rust_runtime::SharedTask<UiCloseReport>>>,
}

impl PortableManagementDrain {
    fn unsettled_tasks(&self) -> Vec<UiTaskRef> {
        let (subs, routes, act) = self.inner.unsettled_claimed_tasks();
        let mut out = Vec::with_capacity(subs.len() + routes.len() + act.len());
        for t in subs {
            out.push(UiTaskRef::new(&self.instance_id, "subscriptions", t));
        }
        for t in routes {
            out.push(UiTaskRef::new(&self.instance_id, "routes", t));
        }
        for t in act {
            out.push(UiTaskRef::new(&self.instance_id, "activity", t));
        }
        out
    }

    async fn close_retained(&self) -> UiCloseReport {
        self.closed_flag.store(true, Ordering::Release);
        self.stream_revoked.store(true, Ordering::Release);
        let inner = Arc::clone(&self.inner);
        let notify = Arc::clone(self.inner.settled_notify());

        // Wait up to MANAGEMENT_OPS_CLOSE_TIMEOUT for all claimed host tasks to settle
        // via handle or retained ChildRegistry acknowledgement endpoints. NEVER force-cancel!
        if inner.has_unsettled_claimed_tasks() {
            inner.begin_close_engines();
            let _ = weft_core::timeout(MANAGEMENT_OPS_CLOSE_TIMEOUT, async {
                loop {
                    let notified = notify.notified();
                    tokio::pin!(notified);
                    notified.as_mut().enable();
                    if !inner.has_unsettled_claimed_tasks() {
                        break;
                    }
                    notified.await;
                }
            })
            .await;
            if inner.has_unsettled_claimed_tasks() {
                let remaining = self.unsettled_tasks();
                let ids: Vec<String> = remaining
                    .iter()
                    .map(|t| format!("{}:{}:{}", t.session_id, t.generation, t.task_id))
                    .collect();
                let reason = if self.handle_dropped.load(Ordering::Acquire) {
                    format!(
                        "portable_management `{}` handle dropped with {} unsettled claimed host task(s): {:?}",
                        self.instance_id,
                        ids.len(),
                        ids
                    )
                } else {
                    format!(
                        "portable_management `{}` close timed out with {} unsettled claimed host task(s): {:?}",
                        self.instance_id,
                        ids.len(),
                        ids
                    )
                };
                // Keep `terminal == false` so ChildRegistry retains the ack endpoint!
                return UiCloseReport {
                    clean: false,
                    errors: vec![reason],
                };
            }
        }

        #[cfg(unix)]
        let client = self
            .client_handle
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        let on_close = self
            .on_close
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        let task = self.close_once.get_or_init(|| {
            rust_runtime::spawn(async move {
                let report = barrier_report_to_ui_close(inner.close().await);
                #[cfg(unix)]
                if let Some(client) = client {
                    client.close().await;
                }
                if let Some(cb) = on_close {
                    cb();
                }
                report
            })
            .shared()
        });
        let report = match task.wait().await.business {
            Ok(report) => report,
            Err(err) => UiCloseReport {
                clean: false,
                errors: vec![err.to_string()],
            },
        };
        self.terminal.store(true, Ordering::Release);
        report
    }

    fn on_handle_drop(&self) {
        self.closed_flag.store(true, Ordering::Release);
        self.stream_revoked.store(true, Ordering::Release);
        self.handle_dropped.store(true, Ordering::Release);
        self.inner.begin_close_engines();
        if let Some(cb) = self
            .on_close
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            cb();
        }
        self.inner.settled_notify().notify_waiters();
    }
}

impl ClosableSession for PortableManagementDrain {
    fn close_erased(&self) -> BoxFuture<'_, UiCloseReport> {
        Box::pin(self.close_retained())
    }
}

impl RetainedDrain for PortableManagementDrain {
    fn instance_id(&self) -> &str {
        &self.instance_id
    }

    fn is_terminal(&self) -> bool {
        self.terminal.load(Ordering::Acquire)
    }

    fn acknowledge_cancelled_task(&self, task: &UiTaskRef) -> Result<bool, UiFfiError> {
        let (domain, resolved) = resolve_management_task_ref(task, &self.instance_id)?;
        let acked = match domain {
            Domain::Subscriptions => self.inner.acknowledge_cancelled_subscriptions(&[resolved]),
            Domain::Routes => self.inner.acknowledge_cancelled_routes(&[resolved]),
            Domain::Activity => self.inner.acknowledge_cancelled_activity(&[resolved]),
        };
        Ok(acked > 0)
    }

    fn unsettled_claimed_tasks(&self) -> Vec<UiTaskRef> {
        self.unsettled_tasks()
    }
}

/// Atomic observation cut pairing an initial authoritative [`UiSnapshotEnvelope`] with its
/// strictly subsequent ordered update stream and non-coalescible fact stream starting after
/// `event_cursor` (matching [`super::coordinator::TroveUiObservedStream`]).
#[derive(uniffi::Object)]
pub struct TroveUiPortableObservedStream {
    initial: UiSnapshotEnvelope,
    stream: Mutex<Option<BoxStream<'static, Result<UiSnapshotEnvelope, UiFfiError>>>>,
    facts: Mutex<Option<BoxStream<'static, Result<UiFactEvent, UiFfiError>>>>,
}

#[uniffi::export]
impl TroveUiPortableObservedStream {
    pub fn initial_envelope(&self) -> UiSnapshotEnvelope {
        self.initial.clone()
    }

    pub fn initial_envelope_json(&self) -> Result<String, UiFfiError> {
        serde_json::to_string(&self.initial).map_err(UiFfiError::serialization)
    }

    pub fn instance_id(&self) -> String {
        self.initial.instance_id.clone()
    }

    pub fn event_cursor(&self) -> u64 {
        self.initial.event_cursor
    }

    pub fn updates(
        &self,
    ) -> Result<BoxStream<'static, Result<UiSnapshotEnvelope, UiFfiError>>, UiFfiError> {
        self.stream
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
            .ok_or_else(|| UiFfiError::FailedPrecondition {
                message: "observed update stream already consumed".into(),
            })
    }

    pub fn updates_json(
        &self,
    ) -> Result<BoxStream<'static, Result<String, UiFfiError>>, UiFfiError> {
        let stream = self.updates()?;
        Ok(Box::pin(stream.map(|item| {
            item.and_then(|env| serde_json::to_string(&env).map_err(UiFfiError::serialization))
        })))
    }

    pub fn facts(&self) -> Result<BoxStream<'static, Result<UiFactEvent, UiFfiError>>, UiFfiError> {
        self.facts
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
            .ok_or_else(|| UiFfiError::FailedPrecondition {
                message: "observed fact stream already consumed".into(),
            })
    }
}

fn frame_to_envelope(
    instance_id: &str,
    domain: Option<Domain>,
    frame: PortablePublishedSnapshot,
) -> Result<UiSnapshotEnvelope, UiFfiError> {
    let json = match domain {
        None => serde_json::to_string(&frame.snapshot).map_err(UiFfiError::serialization)?,
        Some(Domain::Subscriptions) => serde_json::to_string(&frame.snapshot.subscriptions)
            .map_err(UiFfiError::serialization)?,
        Some(Domain::Routes) => {
            serde_json::to_string(&frame.snapshot.routes).map_err(UiFfiError::serialization)?
        }
        Some(Domain::Activity) => {
            serde_json::to_string(&frame.snapshot.activity).map_err(UiFfiError::serialization)?
        }
    };
    Ok(UiSnapshotEnvelope {
        instance_id: instance_id.to_owned(),
        decision_json: None,
        sequence: frame.sequence,
        revision: frame.revision,
        view_revision: frame.view_revision,
        pending_revision: frame.pending_revision,
        event_cursor: frame.event_cursor,
        generation: frame.generation,
        json,
    })
}

fn fact_event_to_ui_fact(ev: Event<PortableManagementFactEvent>) -> UiFactEvent {
    match ev {
        Event::Item { cursor, value } => UiFactEvent {
            cursor,
            kind: format!("{}.{}", value.domain, value.kind),
            json: value.json,
        },
        Event::Gap { after, through } => UiFactEvent {
            cursor: through,
            kind: "delivery_gap".into(),
            json: serde_json::json!({
                "after": after.to_string(),
                "through": through.to_string(),
            })
            .to_string(),
        },
    }
}

/// Portable UniFFI handle over Rust's [`PortableManagementCore`] (Native + WASM).
///
/// Works across ALL modes with a single unified handle (ZERO Unix dual-track):
/// - **Direct Rust Connect mode** (`UnixUds`, paired `HttpsConnect`, and `wasm32` hardened
///   browser Fetch `RestrictedManagementFetchTransport`),
/// - **Foreign Transport-Executor mode** (backed by [`UiManagementTransportCallback`]), AND
/// - **R3 Host-Claim mode** (`pending_meta_json` / `pending_updates_json` / `claim_ready_json`
///   / `complete_work_json` / `acknowledge_cancelled_batch` / `acknowledge_activity_batch`).
#[derive(uniffi::Object)]
pub struct TroveUiPortableManagement {
    instance_id: Arc<str>,
    inner: Arc<PortableManagementCore>,
    coordinator: Arc<AppCoordinator>,
    bound_node_id: String,
    bound_authority: Mutex<Option<(ManagementScope, u64)>>,
    revoked_by_retarget: AtomicBool,
    #[cfg(unix)]
    paired_library: Option<Arc<TroveLibrary>>,
    closed_flag: Arc<AtomicBool>,
    stream_revoked: Arc<AtomicBool>,
    pub(super) drain: Arc<PortableManagementDrain>,
}

impl TroveUiPortableManagement {
    pub(super) fn from_core(
        inner: Arc<PortableManagementCore>,
        coordinator: Arc<AppCoordinator>,
        bound_node_id: String,
        initial_authority: Option<(ManagementScope, u64)>,
    ) -> Arc<Self> {
        Self::from_core_with_on_close(inner, coordinator, bound_node_id, initial_authority, None)
    }

    pub(super) fn from_core_with_on_close(
        inner: Arc<PortableManagementCore>,
        coordinator: Arc<AppCoordinator>,
        bound_node_id: String,
        initial_authority: Option<(ManagementScope, u64)>,
        on_close: Option<Box<dyn FnOnce() + Send + Sync>>,
    ) -> Arc<Self> {
        let instance_id: Arc<str> = inner.instance_id().into();
        let closed_flag = Arc::new(AtomicBool::new(false));
        let stream_revoked = Arc::new(AtomicBool::new(false));
        let drain = Arc::new(PortableManagementDrain {
            instance_id: Arc::clone(&instance_id),
            inner: Arc::clone(&inner),
            #[cfg(unix)]
            client_handle: Mutex::new(None),
            on_close: Mutex::new(on_close),
            closed_flag: Arc::clone(&closed_flag),
            stream_revoked: Arc::clone(&stream_revoked),
            handle_dropped: Arc::new(AtomicBool::new(false)),
            terminal: AtomicBool::new(false),
            close_once: Arc::default(),
        });
        Arc::new(Self {
            instance_id,
            inner,
            coordinator,
            bound_node_id,
            bound_authority: Mutex::new(initial_authority),
            revoked_by_retarget: AtomicBool::new(false),
            #[cfg(unix)]
            paired_library: None,
            closed_flag,
            stream_revoked,
            drain,
        })
    }

    #[cfg(unix)]
    #[allow(clippy::too_many_arguments)]
    pub(super) fn from_core_unix(
        inner: Arc<PortableManagementCore>,
        coordinator: Arc<AppCoordinator>,
        bound_node_id: String,
        initial_authority: Option<(ManagementScope, u64)>,
        paired_library: Option<Arc<TroveLibrary>>,
        client_handle: Option<Client>,
        on_close: Option<Box<dyn FnOnce() + Send + Sync>>,
    ) -> Arc<Self> {
        let instance_id: Arc<str> = inner.instance_id().into();
        let closed_flag = Arc::new(AtomicBool::new(false));
        let stream_revoked = Arc::new(AtomicBool::new(false));
        let drain = Arc::new(PortableManagementDrain {
            instance_id: Arc::clone(&instance_id),
            inner: Arc::clone(&inner),
            client_handle: Mutex::new(client_handle),
            on_close: Mutex::new(on_close),
            closed_flag: Arc::clone(&closed_flag),
            stream_revoked: Arc::clone(&stream_revoked),
            handle_dropped: Arc::new(AtomicBool::new(false)),
            terminal: AtomicBool::new(false),
            close_once: Arc::default(),
        });
        Arc::new(Self {
            instance_id,
            inner,
            coordinator,
            bound_node_id,
            bound_authority: Mutex::new(initial_authority),
            revoked_by_retarget: AtomicBool::new(false),
            paired_library,
            closed_flag,
            stream_revoked,
            drain,
        })
    }

    pub(super) fn instance_id(&self) -> &str {
        &self.instance_id
    }

    pub(super) fn refresh_bound_authority(&self, authority: Option<(ManagementScope, u64)>) {
        let mut bound = self
            .bound_authority
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if !self.revoked_by_retarget.load(Ordering::Acquire) {
            *bound = authority;
        }
    }

    pub(super) fn is_closed(&self) -> bool {
        self.closed_flag.load(Ordering::Acquire) || self.inner.is_closed()
    }

    /// Atomically recompute and enforce the authoritative capability ceiling from
    /// `AppCoordinator` (bound target, epoch, scope, and read-only ceiling), propagating
    /// permanent revocation on target retarget, scope change, or explicit scope disable
    /// (P0-2 & P0-5).
    pub(super) fn sync_live_capabilities_sync(&self) -> Capabilities {
        if self.is_closed() {
            return Capabilities::none();
        }
        let mut bound = self
            .bound_authority
            .lock()
            .unwrap_or_else(|err| err.into_inner());
        let (live_auth, retargeted_away, mut ceiling, read_only, explicit_local, explicit_remote) = {
            let state = self
                .coordinator
                .target_state
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            let live_auth = state.authorize_target(&self.coordinator.node_id, &self.bound_node_id);
            let targets = state.configured_management_targets(&self.coordinator.node_id);
            let retargeted_away =
                !targets.is_empty() && !targets.iter().any(|t| t.node_id == self.bound_node_id);
            let caps = state.capabilities(
                &self.coordinator.node_id,
                self.coordinator.library_is_remote,
            );
            (
                live_auth,
                retargeted_away,
                caps,
                state.read_only_ceiling,
                state.explicit_local_mgmt,
                state.explicit_remote_mgmt,
            )
        };

        if self.revoked_by_retarget.load(Ordering::Acquire) || self.inner.is_revoked() {
            *bound = None;
            return Capabilities::none();
        }
        let scope_changed = match (*bound, live_auth) {
            (Some((prev_scope, _)), Some((next_scope, _))) => prev_scope != next_scope,
            _ => false,
        };
        let explicitly_revoked = match *bound {
            Some((ManagementScope::Local, _)) => explicit_local == Some(false),
            Some((ManagementScope::Remote, _)) => explicit_remote == Some(false),
            None => false,
        };
        if bound.is_some() && (retargeted_away || scope_changed || explicitly_revoked) {
            self.revoked_by_retarget.store(true, Ordering::Release);
            *bound = None;
            self.inner.revoke_authorization();
            return Capabilities::none();
        }
        if read_only || live_auth.is_none() {
            ceiling.local_management = false;
            ceiling.remote_management = false;
        } else if let Some(auth) = live_auth {
            match auth.0 {
                ManagementScope::Local => {
                    ceiling.remote_management = false;
                }
                ManagementScope::Remote => {
                    ceiling.local_management = false;
                }
            }
            *bound = Some(auth);
        }
        self.inner.set_capability_ceiling(ceiling);
        self.inner.capabilities()
    }

    pub(super) async fn sync_live_capabilities(&self) {
        let _ = self.sync_live_capabilities_sync();
    }

    async fn ensure_pairing_active(&self) -> Result<(), UiFfiError> {
        #[cfg(unix)]
        if let Some(library) = self.paired_library.as_ref() {
            library.verify_pairing_live().await?;
        }
        Ok(())
    }

    fn observe_domain(
        &self,
        domain: Option<Domain>,
    ) -> Result<Arc<TroveUiPortableObservedStream>, UiFfiError> {
        if self.is_closed() || self.stream_revoked.load(Ordering::Acquire) {
            return Err(UiFfiError::Closed);
        }
        let (initial_frame, tail, raw_facts) = self.inner.observe_published_with_facts()?;
        let initial = frame_to_envelope(&self.instance_id, domain, initial_frame)?;
        let instance_id = Arc::clone(&self.instance_id);
        let stream_revoked = Arc::clone(&self.stream_revoked);
        let mapped_stream: BoxStream<'static, Result<UiSnapshotEnvelope, UiFfiError>> =
            Box::pin(stream::unfold(
                (tail, instance_id, stream_revoked, domain),
                |(mut tail, inst, revoked, dom)| async move {
                    if revoked.load(Ordering::Acquire) {
                        return None;
                    }
                    let next = tail.next().await?;
                    if revoked.load(Ordering::Acquire) {
                        return None;
                    }
                    let res = next
                        .map_err(UiFfiError::from)
                        .and_then(|frame| frame_to_envelope(&inst, dom, frame));
                    Some((res, (tail, inst, revoked, dom)))
                },
            ));
        let fact_revoked = Arc::clone(&self.stream_revoked);
        let domain_filter = domain.map(|d| domain_session_owner(d).1);
        let mapped_facts: BoxStream<'static, Result<UiFactEvent, UiFfiError>> =
            Box::pin(stream::unfold(
                (raw_facts, fact_revoked, domain_filter),
                |(mut raw, revoked, filter)| async move {
                    loop {
                        if revoked.load(Ordering::Acquire) {
                            return None;
                        }
                        let ev = raw.next().await?;
                        if revoked.load(Ordering::Acquire) {
                            return None;
                        }
                        if let Some(expected_domain) = filter
                            && let Event::Item { ref value, .. } = ev
                            && value.domain != expected_domain
                        {
                            continue;
                        }
                        return Some((Ok(fact_event_to_ui_fact(ev)), (raw, revoked, filter)));
                    }
                },
            ));
        Ok(Arc::new(TroveUiPortableObservedStream {
            initial,
            stream: Mutex::new(Some(mapped_stream)),
            facts: Mutex::new(Some(mapped_facts)),
        }))
    }
}

impl RevocablePublisher for TroveUiPortableManagement {
    fn instance_id(&self) -> &str {
        &self.instance_id
    }

    fn session_id(&self) -> &str {
        &self.instance_id
    }

    fn revoke(&self) {
        self.stream_revoked.store(true, Ordering::Release);
        self.revoke_authorization();
    }

    fn is_revoked(&self) -> bool {
        self.stream_revoked.load(Ordering::Acquire) || self.inner.is_revoked()
    }
}

#[uniffi::export]
impl TroveUiPortableManagement {
    /// Per-open UUIDv7 instance identifier bound to every `UiSnapshotEnvelope` emitted by this handle.
    pub fn management_instance_id(&self) -> String {
        self.instance_id.to_string()
    }

    /// Combined read-only `PortableManagementSnapshot` JSON across subscriptions, routes & activity.
    pub fn snapshot_json(&self) -> Result<String, UiFfiError> {
        if self.is_closed() {
            return Err(UiFfiError::Closed);
        }
        let snap = self.inner.snapshot()?;
        serde_json::to_string(&snap).map_err(UiFfiError::serialization)
    }

    /// Authoritative ordered [`UiSnapshotEnvelope`] wrapping `PortableManagementSnapshot` JSON.
    pub fn snapshot_envelope(&self) -> Result<UiSnapshotEnvelope, UiFfiError> {
        if self.is_closed() || self.stream_revoked.load(Ordering::Acquire) {
            return Err(UiFfiError::Closed);
        }
        let frame = self.inner.published_snapshot()?;
        frame_to_envelope(&self.instance_id, None, frame)
    }

    /// Atomic observation cut returning `(initial_envelope, updates, facts)` from one serialized
    /// publication lock cut covering Store commits AND out-of-commit pure-pending updates.
    pub fn observe_states(&self) -> Result<Arc<TroveUiPortableObservedStream>, UiFfiError> {
        self.observe_domain(None)
    }

    /// Atomic observation cut scoped to `SubscriptionOpsSnapshot` envelopes & facts.
    pub fn observe_subscriptions(&self) -> Result<Arc<TroveUiPortableObservedStream>, UiFfiError> {
        self.observe_domain(Some(Domain::Subscriptions))
    }

    /// Atomic observation cut scoped to `RouteOpsSnapshot` envelopes & facts.
    pub fn observe_routes(&self) -> Result<Arc<TroveUiPortableObservedStream>, UiFfiError> {
        self.observe_domain(Some(Domain::Routes))
    }

    /// Atomic observation cut scoped to `ActivitySnapshot` envelopes & facts.
    pub fn observe_activity(&self) -> Result<Arc<TroveUiPortableObservedStream>, UiFfiError> {
        self.observe_domain(Some(Domain::Activity))
    }

    /// Stream canonical ordered [`UiSnapshotEnvelope`] JSON frames across subscriptions,
    /// routes, and activity (covering BOTH Store commits and out-of-commit pure-pending
    /// mutations such as `claim_ready_json`, `acknowledge_cancelled_batch`, and
    /// `acknowledge_activity_batch`).
    pub fn states_json(&self) -> BoxStream<'static, Result<String, UiFfiError>> {
        match self.observe_states() {
            Ok(obs) => {
                let first = obs.initial_envelope_json();
                match obs.updates_json() {
                    Ok(tail) => Box::pin(stream::once(async move { first }).chain(tail)),
                    Err(err) => Box::pin(stream::once(async move { Err(err) })),
                }
            }
            Err(err) => Box::pin(stream::once(async move { Err(err) })),
        }
    }

    /// Export a sanitized R3 lifecycle proof JSON verifying monotonic sequence continuity,
    /// zero eviction, cursor alignment, revocation generation, and terminal receipt settlement
    /// WITHOUT faking `integrity_verified`. Safe both while active and after `close()`.
    pub fn export_sanitized_lifecycle_proof_json(&self) -> Result<String, UiFfiError> {
        self.inner
            .export_sanitized_lifecycle_proof_json()
            .map_err(UiFfiError::from)
    }

    pub fn transport_kind(&self) -> String {
        match self.inner.transport_kind() {
            ManagementTransportKind::UnixUds => "unix_uds",
            ManagementTransportKind::HttpsConnect => "https_connect",
            ManagementTransportKind::WebWorkerBridge => "web_worker_bridge",
            ManagementTransportKind::HostClaim => "host_claim",
        }
        .to_owned()
    }

    pub async fn dispatch_subscriptions_json(
        &self,
        intent_json: String,
    ) -> Result<String, UiFfiError> {
        let intent: SubscriptionOpsIntent = serde_json::from_str(&intent_json)
            .map_err(|err| UiFfiError::redacted_invalid_json("subscription intent", &err))?;
        if !matches!(intent, SubscriptionOpsIntent::Close) {
            self.ensure_pairing_active().await?;
        }
        if self.is_closed() {
            return Err(UiFfiError::Closed);
        }
        let _ = self.sync_live_capabilities_sync();
        let _ = self.inner.dispatch_subscriptions(intent).await?;
        self.snapshot_json()
    }

    pub async fn refresh_subscription_clock_json(&self) -> Result<String, UiFfiError> {
        self.ensure_pairing_active().await?;
        if self.is_closed() {
            return Err(UiFfiError::Closed);
        }
        let _ = self.sync_live_capabilities_sync();
        let _ = self.inner.refresh_subscription_clock().await?;
        self.snapshot_json()
    }

    pub async fn dispatch_routes_json(&self, intent_json: String) -> Result<String, UiFfiError> {
        let intent: RouteOpsIntent = serde_json::from_str(&intent_json)
            .map_err(|err| UiFfiError::redacted_invalid_json("route intent", &err))?;
        if !matches!(intent, RouteOpsIntent::Close) {
            self.ensure_pairing_active().await?;
        }
        if self.is_closed() {
            return Err(UiFfiError::Closed);
        }
        let _ = self.sync_live_capabilities_sync();
        let _ = self.inner.dispatch_routes(intent).await?;
        self.snapshot_json()
    }

    pub async fn dispatch_activity_json(&self, intent_json: String) -> Result<String, UiFfiError> {
        let intent: ActivityIntent =
            serde_json::from_str(&intent_json).map_err(UiFfiError::invalid_json)?;
        if !matches!(intent, ActivityIntent::Close) {
            self.ensure_pairing_active().await?;
        }
        if self.is_closed() {
            return Err(UiFfiError::Closed);
        }
        let _ = self.sync_live_capabilities_sync();
        let _ = self.inner.dispatch_activity(intent).await?;
        self.snapshot_json()
    }

    /// Return the exact D06 `BatchViewOpenContext` JSON for the currently open `view_this_batch`.
    pub fn view_this_batch_context_json(&self) -> Result<Option<String>, UiFfiError> {
        if self.is_closed() {
            return Err(UiFfiError::Closed);
        }
        let snap = self.inner.snapshot()?;
        match snap.activity.view_this_batch.as_ref() {
            Some(batch) => serde_json::to_string(&batch.open_context())
                .map(Some)
                .map_err(UiFfiError::serialization),
            None => Ok(None),
        }
    }

    pub fn set_metrics_enabled(&self, enabled: bool) {
        self.inner.set_metrics_enabled(enabled);
    }

    pub fn drain_diagnostics(&self) -> UiDiagnostics {
        let mut snapshot = UiDiagnostics::default();
        snapshot.append(self.inner.drain_subscription_diagnostics());
        snapshot.append(self.inner.drain_route_diagnostics());
        snapshot.append(self.inner.drain_activity_diagnostics());
        snapshot
    }

    /// Update requested capabilities — ALWAYS intersected with the authoritative bound
    /// target, epoch, and read-only ceiling from `TroveUiApp` (P0-2).
    pub fn update_capabilities_json(&self, capabilities_json: String) -> Result<(), UiFfiError> {
        let caps: Capabilities =
            serde_json::from_str(&capabilities_json).map_err(UiFfiError::invalid_json)?;
        let _ = self.sync_live_capabilities_sync();
        self.inner.update_capabilities(caps);
        Ok(())
    }

    /// Permanently revoke management authorization (target retarget / de-auth).
    pub fn revoke_authorization(&self) {
        self.revoked_by_retarget.store(true, Ordering::Release);
        *self
            .bound_authority
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = None;
        self.inner.revoke_authorization();
    }

    /// Read-only redacted R3 `PendingSnapshot` JSON for `domain` (`subscriptions` | `routes` | `activity`).
    pub fn pending_meta_json(&self, domain: String) -> Result<String, UiFfiError> {
        let domain = parse_domain(&domain)?;
        let (_, label) = domain_session_owner(domain);
        let snap = match domain {
            Domain::Subscriptions => self.inner.subscription_pending_meta(),
            Domain::Routes => self.inner.route_pending_meta(),
            Domain::Activity => self.inner.activity_pending_meta(),
        };
        let wire = PendingWorkSnapshotWire::from_snapshot(&self.instance_id, label, &snap);
        serde_json::to_string(&wire).map_err(UiFfiError::serialization)
    }

    /// Decoupled R3 redacted `PendingUpdate` stream for `domain`.
    pub fn pending_updates_json(
        &self,
        domain: String,
    ) -> BoxStream<'static, Result<String, UiFfiError>> {
        let Ok(domain) = parse_domain(&domain) else {
            return Box::pin(futures::stream::once(async move {
                Err(UiFfiError::invalid_input(format!(
                    "unknown management domain `{domain}`"
                )))
            }));
        };
        let (_, label) = domain_session_owner(domain);
        let instance_id = Arc::clone(&self.instance_id);
        let stream = match domain {
            Domain::Subscriptions => self.inner.subscription_pending_updates(),
            Domain::Routes => self.inner.route_pending_updates(),
            Domain::Activity => self.inner.activity_pending_updates(),
        };
        Box::pin(stream.map(move |ev| format_pending_update_event(&instance_id, label, ev)))
    }

    /// Authorized R3 one-shot claim for queued work in `domain`, returning
    /// `[{"task": UiTaskRef, "work": ...}]` with full 4-tuple `(instance_id, session_id,
    /// generation, task_id)`. Sensitive payloads move out of the engine vault on claim.
    pub fn claim_ready_json(&self, domain: String) -> Result<String, UiFfiError> {
        if self.inner.transport_kind() != ManagementTransportKind::HostClaim {
            return Err(UiFfiError::FailedPrecondition {
                message:
                    "host-claim work loop is disabled when direct Rust Connect transport is active"
                        .into(),
            });
        }
        #[derive(serde::Serialize)]
        struct ClaimedItem<W> {
            task: UiTaskRef,
            work: W,
        }
        let domain = parse_domain(&domain)?;
        let (_, label) = domain_session_owner(domain);
        // P0-2 & P0-5: revalidate authoritative bound target, epoch, and read-only ceiling
        // before claiming queued work!
        let _ = self.sync_live_capabilities_sync();
        match domain {
            Domain::Subscriptions => {
                let claimed = self
                    .inner
                    .claim_subscription_work()
                    .map_err(claim_error_to_ffi)?;
                let items: Vec<_> = claimed
                    .into_iter()
                    .map(|c| ClaimedItem {
                        task: UiTaskRef::new(&self.instance_id, label, c.task),
                        work: c.into_payload(),
                    })
                    .collect();
                serde_json::to_string(&items).map_err(UiFfiError::serialization)
            }
            Domain::Routes => {
                let claimed = self.inner.claim_route_work().map_err(claim_error_to_ffi)?;
                let items: Vec<_> = claimed
                    .into_iter()
                    .map(|c| ClaimedItem {
                        task: UiTaskRef::new(&self.instance_id, label, c.task),
                        work: c.into_payload(),
                    })
                    .collect();
                serde_json::to_string(&items).map_err(UiFfiError::serialization)
            }
            Domain::Activity => {
                let claimed = self
                    .inner
                    .claim_activity_work()
                    .map_err(claim_error_to_ffi)?;
                let items: Vec<_> = claimed
                    .into_iter()
                    .map(|c| ClaimedItem {
                        task: UiTaskRef::new(&self.instance_id, label, c.task),
                        work: c.into_payload(),
                    })
                    .collect();
                serde_json::to_string(&items).map_err(UiFfiError::serialization)
            }
        }
    }

    /// Complete a claimed task validated by full 4-tuple `UiTaskRef` (`instance_id`,
    /// `session_id` = domain, `generation`, `task_id`) using R3 tiered `complete_and_acknowledge`.
    pub async fn complete_work_json(
        &self,
        task: UiTaskRef,
        reply_json: String,
    ) -> Result<String, UiFfiError> {
        if self.inner.transport_kind() != ManagementTransportKind::HostClaim {
            return Err(UiFfiError::FailedPrecondition {
                message:
                    "host-claim completion is disabled when direct Rust Connect transport is active"
                        .into(),
            });
        }
        let (domain, resolved) = resolve_management_task_ref(&task, &self.instance_id)?;
        match domain {
            Domain::Subscriptions => {
                let mut reply: SubscriptionOpsReply = serde_json::from_str(&reply_json)
                    .map_err(|err| UiFfiError::redacted_invalid_json("subscription reply", &err))?;
                sanitize_subscription_reply(&mut reply);
                let _ = self
                    .inner
                    .complete_subscription_work(resolved, reply)
                    .await?;
            }
            Domain::Routes => {
                let mut reply: RouteOpsReply = serde_json::from_str(&reply_json)
                    .map_err(|err| UiFfiError::redacted_invalid_json("route reply", &err))?;
                sanitize_route_reply(&mut reply);
                let _ = self.inner.complete_route_work(resolved, reply).await?;
            }
            Domain::Activity => {
                let mut reply: ActivityReply = serde_json::from_str(&reply_json)
                    .map_err(|err| UiFfiError::redacted_invalid_json("activity reply", &err))?;
                sanitize_activity_reply(&mut reply);
                let _ = self.inner.complete_activity_work(resolved, reply).await?;
            }
        }
        self.snapshot_json()
    }

    /// Confirm host-side abort for a batch of `CancelRequested` tasks validated by full 4-tuple
    /// `UiTaskRef` (`instance_id`, `session_id`, `generation`, `task_id`). Rejects any task with
    /// a mismatched `instance_id` or unknown domain before acknowledging.
    pub fn acknowledge_cancelled_batch(&self, tasks: Vec<UiTaskRef>) -> Result<u32, UiFfiError> {
        let mut sub_tasks = Vec::new();
        let mut route_tasks = Vec::new();
        let mut act_tasks = Vec::new();
        for task in &tasks {
            let (domain, resolved) = resolve_management_task_ref(task, &self.instance_id)?;
            match domain {
                Domain::Subscriptions => sub_tasks.push(resolved),
                Domain::Routes => route_tasks.push(resolved),
                Domain::Activity => act_tasks.push(resolved),
            }
        }
        let mut total = 0usize;
        if !sub_tasks.is_empty() {
            total += self.inner.acknowledge_cancelled_subscriptions(&sub_tasks);
        }
        if !route_tasks.is_empty() {
            total += self.inner.acknowledge_cancelled_routes(&route_tasks);
        }
        if !act_tasks.is_empty() {
            total += self.inner.acknowledge_cancelled_activity(&act_tasks);
        }
        Ok(u32::try_from(total).unwrap_or(u32::MAX))
    }

    /// Acknowledge a batch of accepted two-phase activity receipts (`StartWatchJobProgress`)
    /// validated by full 4-tuple `UiTaskRef` (`instance_id`, `session_id == "activity"`,
    /// `generation`, `task_id`).
    pub fn acknowledge_activity_batch(&self, tasks: Vec<UiTaskRef>) -> Result<u32, UiFfiError> {
        let mut resolved_tasks = Vec::with_capacity(tasks.len());
        for task in &tasks {
            let (domain, resolved) = resolve_management_task_ref(task, &self.instance_id)?;
            if domain != Domain::Activity {
                return Err(UiFfiError::invalid_input(
                    "acknowledge_activity_batch requires task.session_id == `activity`",
                ));
            }
            resolved_tasks.push(resolved);
        }
        Ok(
            u32::try_from(self.inner.acknowledge_activity_batch(&resolved_tasks))
                .unwrap_or(u32::MAX),
        )
    }

    /// Gracefully close all three management engines via R2 `CloseBarrier` and retire R4 `Calls`.
    pub async fn close(&self) -> UiCloseReport {
        self.drain.close_retained().await
    }
}

impl ClosableSession for TroveUiPortableManagement {
    fn close_erased(&self) -> BoxFuture<'_, UiCloseReport> {
        Box::pin(self.close())
    }
}

impl Drop for TroveUiPortableManagement {
    fn drop(&mut self) {
        self.drain.on_handle_drop();
        if !self.inner.has_unsettled_claimed_tasks() {
            let drain = Arc::clone(&self.drain);
            let _ = rust_runtime::spawn(async move {
                let _ = drain.close_retained().await;
            });
        }
    }
}

// ============================================================================
// Portable Security-Hardened Browser Fetch & Restricted Connect Constructors
// ============================================================================

#[uniffi::export]
impl TroveUiApp {
    /// Open a unified `TroveUiPortableManagement` session backed directly by Rust ConnectRPC
    /// over the security-hardened browser Fetch transport (`RestrictedManagementFetchTransport`,
    /// P0-01 + P1-01).
    ///
    /// Enforces identical security validation across all targets:
    /// - Endpoint normalized strictly to `https://` or explicit loopback `http://` with zero
    ///   embedded credentials, query parameters, or fragments;
    /// - Distinct non-empty `bearer_token` and `management_token`;
    /// - Exact `workspace_id` match against the connected `TroveLibrary` workspace;
    /// - On `wasm32`: executes directly via hardened browser `fetch` (`credentials: "omit"`,
    ///   `redirect: "error"`, `cache: "no-store"`, `referrerPolicy: "no-referrer"`, live
    ///   authorization-generation abort controller, and strict error redaction).
    pub fn open_portable_management_browser_fetch(
        &self,
        endpoint: String,
        management_node_id: String,
        workspace_id: String,
        bearer_token: String,
        management_token: String,
    ) -> Result<Arc<TroveUiPortableManagement>, UiFfiError> {
        let _guard = self
            .coordinator
            .registry
            .enter_factory(&self.coordinator.library)?;
        if management_node_id.trim().is_empty() || management_node_id.contains('\0') {
            return Err(UiFfiError::invalid_input(
                "management_node_id must be non-empty and valid",
            ));
        }
        if workspace_id.trim().is_empty() || workspace_id.contains('\0') {
            return Err(UiFfiError::invalid_input("invalid workspace_id"));
        }
        if workspace_id != self.coordinator.library.workspace_id() {
            return Err(UiFfiError::PermissionDenied {
                message: format!(
                    "management workspace_id '{workspace_id}' does not match connected library workspace '{}'",
                    self.coordinator.library.workspace_id()
                ),
            });
        }
        {
            let state = self
                .coordinator
                .target_state
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            if state.explicit_remote_mgmt == Some(false) {
                return Err(UiFfiError::PermissionDenied {
                    message: "remote management authorization is explicitly disabled".into(),
                });
            }
        }
        let (config, auth) = RestrictedManagementFetchConfig::new(
            &endpoint,
            management_node_id.trim().to_owned(),
            workspace_id,
            &bearer_token,
            &management_token,
        )?;
        #[cfg(target_arch = "wasm32")]
        {
            let inner =
                trove_ui::driver::WasmFetchTransport::new(auth.clone(), config.bound_generation());
            self.open_portable_management_with_restricted_transport(config, auth, inner)
        }
        #[cfg(not(target_arch = "wasm32"))]
        {
            let _ = (config, auth);
            Err(UiFfiError::Unsupported {
                message: "browser fetch management transport is only available on wasm32; use open_portable_management_unix or open_portable_management_paired on native".into(),
            })
        }
    }
}

impl TroveUiApp {
    /// Open a unified `TroveUiPortableManagement` session backed directly by Rust ConnectRPC
    /// through [`RestrictedManagementTransport<T>`], usable both on `wasm32` (browser Fetch)
    /// and in native security integration tests against isolated local HTTP Connect servers.
    pub fn open_portable_management_with_restricted_transport<T>(
        &self,
        config: RestrictedManagementFetchConfig,
        auth: ManagementAuthHandle,
        inner: T,
    ) -> Result<Arc<TroveUiPortableManagement>, UiFfiError>
    where
        T: ClientTransport,
        T::ResponseBody: Unpin,
        <T::ResponseBody as HttpBody>::Error: fmt::Display,
    {
        let _guard = self
            .coordinator
            .registry
            .enter_factory(&self.coordinator.library)?;
        let workspace_id = config.workspace_id().to_owned();
        let management_node_id = config.target_node_id().to_owned();
        if workspace_id != self.coordinator.library.workspace_id() {
            return Err(UiFfiError::PermissionDenied {
                message: format!(
                    "management workspace_id '{workspace_id}' does not match connected library workspace '{}'",
                    self.coordinator.library.workspace_id()
                ),
            });
        }
        let (mut caps, read_only) = {
            let state = self
                .coordinator
                .target_state
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            if state.explicit_remote_mgmt == Some(false) {
                return Err(UiFfiError::PermissionDenied {
                    message: "remote management authorization is explicitly disabled".into(),
                });
            }
            (
                state.capabilities(
                    &self.coordinator.node_id,
                    self.coordinator.library_is_remote,
                ),
                state.read_only_ceiling,
            )
        };
        caps.local_management = false;
        caps.remote_management = !read_only;

        let transport = RestrictedManagementTransport::new(config, auth.clone(), inner)?;
        let client = Arc::new(transport.client());

        #[cfg(unix)]
        let (handle_id, on_close): (u64, Option<Box<dyn FnOnce() + Send + Sync>>) = {
            let handle_id = self.coordinator.next_management_handle_id();
            let on_close_coord = self.coordinator.clone();
            let cb: Box<dyn FnOnce() + Send + Sync> = Box::new(move || {
                {
                    let mut state = on_close_coord
                        .target_state
                        .lock()
                        .unwrap_or_else(|err| err.into_inner());
                    state.live_managements.remove(&handle_id);
                    state.bump_management_authority_epoch();
                }
                if tokio::runtime::Handle::try_current().is_ok() {
                    let broadcast_coord = on_close_coord.clone();
                    let _ = rust_runtime::spawn(async move {
                        broadcast_coord.broadcast_capabilities_and_editors().await;
                    });
                }
            });
            (handle_id, Some(cb))
        };
        #[cfg(not(unix))]
        let on_close: Option<Box<dyn FnOnce() + Send + Sync>> = None;

        let core = PortableManagementCore::start_with_backend_and_auth(
            management_node_id.clone(),
            workspace_id,
            caps,
            ManagementTransportKind::HttpsConnect,
            client,
            Some(self.coordinator.core_library.clone()),
            Arc::new(trove_management::runtime_unix_ms),
            Some(auth),
        )?;
        let handle = TroveUiPortableManagement::from_core_with_on_close(
            core,
            self.coordinator.clone(),
            management_node_id.clone(),
            None,
            on_close,
        );
        self.coordinator
            .registry
            .try_register_portable_management(&handle)?;

        let (denied_after_connect, live_auth) = {
            let mut state = self
                .coordinator
                .target_state
                .lock()
                .unwrap_or_else(|err| err.into_inner());
            if state.explicit_remote_mgmt == Some(false) {
                (true, None)
            } else {
                #[cfg(unix)]
                state.live_managements.insert(
                    handle_id,
                    LiveManagementRecord {
                        is_remote: true,
                        node_id: management_node_id.clone(),
                        handle: Arc::downgrade(&handle),
                    },
                );
                #[cfg(not(unix))]
                if state.explicit_remote_mgmt.is_none() {
                    state.explicit_remote_mgmt = Some(true);
                    if state.explicit_mgmt_node_id.is_none() {
                        state.explicit_mgmt_node_id = Some(management_node_id.clone());
                    }
                }
                state.bump_management_authority_epoch();
                let auth = state.authorize_target(&self.coordinator.node_id, &management_node_id);
                (false, auth)
            }
        };
        if denied_after_connect {
            handle.revoke_authorization();
            let to_close = handle.clone();
            let _ = rust_runtime::spawn(async move {
                let _ = to_close.close().await;
            });
            return Err(UiFfiError::PermissionDenied {
                message: "remote management authorization is explicitly disabled".into(),
            });
        }
        handle.refresh_bound_authority(live_auth);
        let _ = handle.sync_live_capabilities_sync();
        Ok(handle)
    }
}

// ============================================================================
// Unix Native Management Transport Guard (`ProgressAuthority` + Live Pairing)
// ============================================================================

#[cfg(unix)]
pub(super) mod native_transport {
    use super::*;
    use trove_management::api::{
        self, ApplyPaidSubscriptionSyncReceipt, ApplyPaidSubscriptionSyncRequest,
        EnsureSubscriptionRequest, Job, JobKey, JobPage, JobProgress, JobResults,
        ListJobTargetsRequest, ListSubscriptionProviderGroupsRequest, ListSubscriptionsRequest,
        ManagementServiceClient, MappingPage, Mutation, Page, PaidSubscriptionPreview,
        PaidSubscriptionPreviewRequest, Receipt, Record, Records, RemoteKey, RouteEnable,
        RouteImport, RouteList, RoutePool, RouteRefresh, RouteSubscribe, RunSubscriptionNowReceipt,
        RunSubscriptionNowRequest, SetSubscriptionEnabledRequest, StatusDigest,
        StatusDigestRequest, SubscriptionCapabilities, SubscriptionCapabilitiesRequest,
        SubscriptionEntry, SubscriptionHistoryRequest, UpdateSubscriptionRequest,
    };
    use trove_ui::driver::ManagementBackend;

    /// Progress stream authority for a native Unix management transport.
    pub(in crate::ui) enum ProgressAuthority {
        Independent,
        Local(Arc<TroveLibrary>),
        Paired(Arc<TroveLibrary>, Arc<str>),
    }

    impl ProgressAuthority {
        pub(in crate::ui) fn paired_library(&self) -> Option<&Arc<TroveLibrary>> {
            match self {
                Self::Paired(library, _) => Some(library),
                _ => None,
            }
        }
    }

    fn progress_error(error: LibraryError) -> ConnectError {
        match error {
            LibraryError::PermissionDenied => ConnectError::permission_denied("job access denied"),
            LibraryError::Closed => ConnectError::failed_precondition("library session closed"),
            other => ConnectError::unavailable(other.to_string()),
        }
    }

    async fn verify_pairing_connect_error(library: &TroveLibrary) -> Result<(), ConnectError> {
        library
            .verify_pairing_live()
            .await
            .map_err(|err| match err {
                LibraryError::PermissionDenied => {
                    ConnectError::permission_denied("local daemon pairing disabled or revoked")
                }
                LibraryError::Closed => {
                    ConnectError::failed_precondition("paired library session closed")
                }
                other => ConnectError::unavailable(other.to_string()),
            })
    }

    /// Wraps a Connect `ManagementServiceClient` with live local-daemon pairing verification so
    /// revoking/disabling the local pairing fails closed before every management RPC and stream
    /// frame even while remote peer bearer + management tokens remain valid.
    pub(in crate::ui) struct LivePairingManagementBackend {
        pub(in crate::ui) inner: Arc<ManagementServiceClient<Transport>>,
        pub(in crate::ui) authority: ProgressAuthority,
    }

    impl LivePairingManagementBackend {
        async fn ensure_pairing_active(&self) -> Result<(), ConnectError> {
            let Some(library) = self.authority.paired_library() else {
                return Ok(());
            };
            verify_pairing_connect_error(library).await
        }

        fn progress(
            &self,
            req: JobKey,
            activity: Option<trove_ui::JobObservationKey>,
        ) -> BoxFuture<
            '_,
            Result<BoxStream<'static, Result<JobProgress, ConnectError>>, ConnectError>,
        > {
            Box::pin(async move {
                self.ensure_pairing_active().await?;
                let inner_stream: BoxStream<'static, Result<JobProgress, ConnectError>> =
                    match (&self.authority, activity) {
                        (ProgressAuthority::Independent, _) | (_, None) => {
                            ManagementBackend::watch_job_progress(self.inner.as_ref(), req).await?
                        }
                        (ProgressAuthority::Local(library), Some(key)) => Box::pin(
                            library
                                .activity_progress(key, None)
                                .map_err(progress_error)?
                                .map(|update| update.map_err(progress_error)),
                        ),
                        (ProgressAuthority::Paired(library, token), Some(key)) => Box::pin(
                            library
                                .activity_progress(key, Some(token.clone()))
                                .map_err(progress_error)?
                                .map(|update| update.map_err(progress_error)),
                        ),
                    };
                let paired_library = self.authority.paired_library().cloned();
                let guarded: BoxStream<'static, Result<JobProgress, ConnectError>> =
                    Box::pin(stream::unfold(
                        (inner_stream, paired_library, false),
                        |(mut s, paired_lib, done)| async move {
                            if done {
                                return None;
                            }
                            if let Some(lib) = paired_lib.as_ref()
                                && let Err(err) = verify_pairing_connect_error(lib).await
                            {
                                return Some((Err(err), (s, paired_lib, true)));
                            }
                            match s.next().await {
                                Some(Ok(msg)) => {
                                    if let Some(lib) = paired_lib.as_ref()
                                        && let Err(err) = verify_pairing_connect_error(lib).await
                                    {
                                        return Some((Err(err), (s, paired_lib, true)));
                                    }
                                    Some((Ok(msg), (s, paired_lib, false)))
                                }
                                Some(Err(err)) => Some((Err(err), (s, paired_lib, true))),
                                None => None,
                            }
                        },
                    ));
                Ok(guarded)
            })
        }
    }

    impl ManagementBackend for LivePairingManagementBackend {
        fn list_provider_groups(
            &self,
            req: ListSubscriptionProviderGroupsRequest,
        ) -> BoxFuture<'_, Result<api::SubscriptionProviderGroups, ConnectError>> {
            Box::pin(async move {
                self.ensure_pairing_active().await?;
                ManagementBackend::list_provider_groups(self.inner.as_ref(), req).await
            })
        }

        fn list_subscriptions(
            &self,
            req: ListSubscriptionsRequest,
        ) -> BoxFuture<'_, Result<api::SubscriptionEntries, ConnectError>> {
            Box::pin(async move {
                self.ensure_pairing_active().await?;
                ManagementBackend::list_subscriptions(self.inner.as_ref(), req).await
            })
        }

        fn ensure_subscription(
            &self,
            req: EnsureSubscriptionRequest,
        ) -> BoxFuture<'_, Result<SubscriptionEntry, ConnectError>> {
            Box::pin(async move {
                self.ensure_pairing_active().await?;
                ManagementBackend::ensure_subscription(self.inner.as_ref(), req).await
            })
        }

        fn update_subscription(
            &self,
            req: UpdateSubscriptionRequest,
        ) -> BoxFuture<'_, Result<SubscriptionEntry, ConnectError>> {
            Box::pin(async move {
                self.ensure_pairing_active().await?;
                ManagementBackend::update_subscription(self.inner.as_ref(), req).await
            })
        }

        fn set_subscription_enabled(
            &self,
            req: SetSubscriptionEnabledRequest,
        ) -> BoxFuture<'_, Result<SubscriptionEntry, ConnectError>> {
            Box::pin(async move {
                self.ensure_pairing_active().await?;
                ManagementBackend::set_subscription_enabled(self.inner.as_ref(), req).await
            })
        }

        fn run_subscription_now(
            &self,
            req: RunSubscriptionNowRequest,
        ) -> BoxFuture<'_, Result<RunSubscriptionNowReceipt, ConnectError>> {
            Box::pin(async move {
                self.ensure_pairing_active().await?;
                ManagementBackend::run_subscription_now(self.inner.as_ref(), req).await
            })
        }

        fn preview_paid_subscriptions(
            &self,
            req: PaidSubscriptionPreviewRequest,
        ) -> BoxFuture<'_, Result<PaidSubscriptionPreview, ConnectError>> {
            Box::pin(async move {
                self.ensure_pairing_active().await?;
                ManagementBackend::preview_paid_subscriptions(self.inner.as_ref(), req).await
            })
        }

        fn apply_paid_subscription_sync(
            &self,
            req: ApplyPaidSubscriptionSyncRequest,
        ) -> BoxFuture<'_, Result<ApplyPaidSubscriptionSyncReceipt, ConnectError>> {
            Box::pin(async move {
                self.ensure_pairing_active().await?;
                ManagementBackend::apply_paid_subscription_sync(self.inner.as_ref(), req).await
            })
        }

        fn list_subscription_runs(
            &self,
            req: SubscriptionHistoryRequest,
        ) -> BoxFuture<'_, Result<api::SubscriptionHistory, ConnectError>> {
            Box::pin(async move {
                self.ensure_pairing_active().await?;
                ManagementBackend::list_subscription_runs(self.inner.as_ref(), req).await
            })
        }

        fn list_routes(&self) -> BoxFuture<'_, Result<RouteList, ConnectError>> {
            Box::pin(async move {
                self.ensure_pairing_active().await?;
                ManagementBackend::list_routes(self.inner.as_ref()).await
            })
        }

        fn enable_route(&self, req: RouteEnable) -> BoxFuture<'_, Result<(), ConnectError>> {
            Box::pin(async move {
                self.ensure_pairing_active().await?;
                ManagementBackend::enable_route(self.inner.as_ref(), req).await
            })
        }

        fn put_route_pool(&self, req: RoutePool) -> BoxFuture<'_, Result<(), ConnectError>> {
            Box::pin(async move {
                self.ensure_pairing_active().await?;
                ManagementBackend::put_route_pool(self.inner.as_ref(), req).await
            })
        }

        fn import_routes(&self, req: RouteImport) -> BoxFuture<'_, Result<(), ConnectError>> {
            Box::pin(async move {
                self.ensure_pairing_active().await?;
                ManagementBackend::import_routes(self.inner.as_ref(), req).await
            })
        }

        fn subscribe_routes(&self, req: RouteSubscribe) -> BoxFuture<'_, Result<(), ConnectError>> {
            Box::pin(async move {
                self.ensure_pairing_active().await?;
                ManagementBackend::subscribe_routes(self.inner.as_ref(), req).await
            })
        }

        fn refresh_routes(&self, req: RouteRefresh) -> BoxFuture<'_, Result<(), ConnectError>> {
            Box::pin(async move {
                self.ensure_pairing_active().await?;
                ManagementBackend::refresh_routes(self.inner.as_ref(), req).await
            })
        }

        fn list_jobs(&self, req: JobPage) -> BoxFuture<'_, Result<api::Jobs, ConnectError>> {
            Box::pin(async move {
                self.ensure_pairing_active().await?;
                ManagementBackend::list_jobs(self.inner.as_ref(), req).await
            })
        }

        fn get_job(&self, req: JobKey) -> BoxFuture<'_, Result<Job, ConnectError>> {
            Box::pin(async move {
                self.ensure_pairing_active().await?;
                ManagementBackend::get_job(self.inner.as_ref(), req).await
            })
        }

        fn pause_job(&self, req: JobKey) -> BoxFuture<'_, Result<Job, ConnectError>> {
            Box::pin(async move {
                self.ensure_pairing_active().await?;
                ManagementBackend::pause_job(self.inner.as_ref(), req).await
            })
        }

        fn resume_job(&self, req: JobKey) -> BoxFuture<'_, Result<Job, ConnectError>> {
            Box::pin(async move {
                self.ensure_pairing_active().await?;
                ManagementBackend::resume_job(self.inner.as_ref(), req).await
            })
        }

        fn cancel_job(&self, req: JobKey) -> BoxFuture<'_, Result<Job, ConnectError>> {
            Box::pin(async move {
                self.ensure_pairing_active().await?;
                ManagementBackend::cancel_job(self.inner.as_ref(), req).await
            })
        }

        fn list_job_targets(
            &self,
            req: ListJobTargetsRequest,
        ) -> BoxFuture<'_, Result<api::ListJobTargetsResponse, ConnectError>> {
            Box::pin(async move {
                self.ensure_pairing_active().await?;
                ManagementBackend::list_job_targets(self.inner.as_ref(), req).await
            })
        }

        fn list_job_results(
            &self,
            req: MappingPage,
        ) -> BoxFuture<'_, Result<JobResults, ConnectError>> {
            Box::pin(async move {
                self.ensure_pairing_active().await?;
                ManagementBackend::list_job_results(self.inner.as_ref(), req).await
            })
        }

        fn watch_job_progress(
            &self,
            req: JobKey,
        ) -> BoxFuture<
            '_,
            Result<BoxStream<'static, Result<JobProgress, ConnectError>>, ConnectError>,
        > {
            self.progress(req, None)
        }

        fn watch_activity_progress(
            &self,
            key: trove_ui::JobObservationKey,
        ) -> BoxFuture<
            '_,
            Result<BoxStream<'static, Result<JobProgress, ConnectError>>, ConnectError>,
        > {
            let req = JobKey {
                command_id: key.run_command_id.clone(),
                workspace_id: Some(key.workspace_id.clone()),
                ..Default::default()
            };
            self.progress(req, Some(key))
        }

        fn get_status_digest(
            &self,
            req: StatusDigestRequest,
        ) -> BoxFuture<'_, Result<StatusDigest, ConnectError>> {
            Box::pin(async move {
                self.ensure_pairing_active().await?;
                ManagementBackend::get_status_digest(self.inner.as_ref(), req).await
            })
        }

        fn get_subscription_capabilities(
            &self,
            req: SubscriptionCapabilitiesRequest,
        ) -> BoxFuture<'_, Result<SubscriptionCapabilities, ConnectError>> {
            Box::pin(async move {
                self.ensure_pairing_active().await?;
                ManagementBackend::get_subscription_capabilities(self.inner.as_ref(), req).await
            })
        }

        fn mutate(&self, req: Mutation) -> BoxFuture<'_, Result<Receipt, ConnectError>> {
            Box::pin(async move {
                self.ensure_pairing_active().await?;
                ManagementBackend::mutate(self.inner.as_ref(), req).await
            })
        }

        fn lookup_remote(&self, req: RemoteKey) -> BoxFuture<'_, Result<Record, ConnectError>> {
            Box::pin(async move {
                self.ensure_pairing_active().await?;
                ManagementBackend::lookup_remote(self.inner.as_ref(), req).await
            })
        }

        fn list_records(&self, req: Page) -> BoxFuture<'_, Result<Records, ConnectError>> {
            Box::pin(async move {
                self.ensure_pairing_active().await?;
                ManagementBackend::list_records(self.inner.as_ref(), req).await
            })
        }
    }
}
