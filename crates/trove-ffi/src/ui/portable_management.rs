//! UniFFI handle over `trove_ui::PortableManagementCore` (Sink 10b), cleanly splitting
//! portable management business rules (`SubscriptionOps`, `RouteOps`, `ActivitySession`,
//! capability clamping, R3 sensitive claim vault, R2 `CloseBarrier`, R4 `Calls` revocation)
//! from platform transport executors (`UnixUds` / `HttpsConnect` / `WebWorkerBridge` / `HostClaim`).

use super::{
    ClosableSession, UiCloseReport, UiFfiError,
    coordinator::barrier_report_to_ui_close,
    session::{PendingWorkSnapshotWire, format_pending_update_event},
};
use crate::MediaReadCancellation;
use futures::StreamExt;
use rust_runtime::{BoxFuture, BoxStream, CancellationToken, SendOutsideWasm, SyncOutsideWasm};
use rust_state::{ClaimError, TaskRef};
use std::sync::{Arc, OnceLock};
use trove_ui::{
    ActivityIntent, ActivityReply, Capabilities, ManagementTransportExecutor,
    ManagementTransportKind, ManagementTransportRequest, ManagementTransportResponse,
    PortableManagementCore, RouteOpsIntent, RouteOpsReply, SubscriptionOpsIntent,
    SubscriptionOpsReply, UiError, UiErrorCode,
};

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
    UiError::new(code, err.to_string())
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
            let request_json = serde_json::to_string(&request).map_err(|err| {
                UiError::new(
                    UiErrorCode::Internal,
                    format!("serialize transport request: {err}"),
                )
            })?;
            let token = Arc::new(MediaReadCancellation { inner: cancel });
            let response_json = callback
                .execute_json(request_json, token)
                .await
                .map_err(ffi_to_ui_error)?;
            serde_json::from_str(&response_json).map_err(|err| {
                UiError::invalid_argument(format!("invalid transport response JSON: {err}"))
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

/// Portable UniFFI handle over Rust's [`PortableManagementCore`] (Native + WASM).
///
/// Works in BOTH:
/// - **R3 Host-Claim mode** (`pending_meta_json` / `pending_updates_json` / `claim_ready_json`
///   / `complete_work_json` / `acknowledge_cancelled_batch` / `acknowledge_activity_batch`), AND
/// - **Transport-Executor mode** (backed by any [`UiManagementTransportCallback`] or native transport).
#[derive(uniffi::Object)]
pub struct TroveUiPortableManagement {
    inner: Arc<PortableManagementCore>,
    close_once: Arc<OnceLock<rust_runtime::SharedTask<UiCloseReport>>>,
}

impl TroveUiPortableManagement {
    pub(super) fn from_core(inner: Arc<PortableManagementCore>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            close_once: Arc::default(),
        })
    }
}

#[uniffi::export]
impl TroveUiPortableManagement {
    /// Combined read-only `PortableManagementSnapshot` JSON across subscriptions, routes & activity.
    pub fn snapshot_json(&self) -> Result<String, UiFfiError> {
        let snap = self.inner.snapshot()?;
        serde_json::to_string(&snap).map_err(UiFfiError::serialization)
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
        let _ = self.inner.dispatch_subscriptions(intent).await?;
        self.snapshot_json()
    }

    pub async fn dispatch_routes_json(&self, intent_json: String) -> Result<String, UiFfiError> {
        let intent: RouteOpsIntent = serde_json::from_str(&intent_json)
            .map_err(|err| UiFfiError::redacted_invalid_json("route intent", &err))?;
        let _ = self.inner.dispatch_routes(intent).await?;
        self.snapshot_json()
    }

    pub async fn dispatch_activity_json(&self, intent_json: String) -> Result<String, UiFfiError> {
        let intent: ActivityIntent =
            serde_json::from_str(&intent_json).map_err(UiFfiError::invalid_json)?;
        let _ = self.inner.dispatch_activity(intent).await?;
        self.snapshot_json()
    }

    /// Update clamped capabilities and revoke affected R3 claim privileges and R4 `Calls` scopes.
    pub fn update_capabilities_json(&self, capabilities_json: String) -> Result<(), UiFfiError> {
        let caps: Capabilities =
            serde_json::from_str(&capabilities_json).map_err(UiFfiError::invalid_json)?;
        self.inner.update_capabilities(caps);
        Ok(())
    }

    /// Permanently revoke management authorization (target retarget / de-auth).
    pub fn revoke_authorization(&self) {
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
        let wire = PendingWorkSnapshotWire::from_snapshot(label, &snap);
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
        let stream = match domain {
            Domain::Subscriptions => self.inner.subscription_pending_updates(),
            Domain::Routes => self.inner.route_pending_updates(),
            Domain::Activity => self.inner.activity_pending_updates(),
        };
        Box::pin(stream.map(move |ev| format_pending_update_event(label, ev)))
    }

    /// Authorized R3 one-shot claim for queued work in `domain`, returning
    /// `[{"task_id": u64, "work": ...}]`. Sensitive payloads move out of engine vault on claim.
    pub fn claim_ready_json(&self, domain: String) -> Result<String, UiFfiError> {
        #[derive(serde::Serialize)]
        struct ClaimedItem<W> {
            task_id: u64,
            work: W,
        }
        let domain = parse_domain(&domain)?;
        match domain {
            Domain::Subscriptions => {
                let claimed = self
                    .inner
                    .claim_subscription_work()
                    .map_err(claim_error_to_ffi)?;
                let items: Vec<_> = claimed
                    .into_iter()
                    .map(|c| ClaimedItem {
                        task_id: c.task.id,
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
                        task_id: c.task.id,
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
                        task_id: c.task.id,
                        work: c.into_payload(),
                    })
                    .collect();
                serde_json::to_string(&items).map_err(UiFfiError::serialization)
            }
        }
    }

    /// Complete a claimed task in `domain` using R3 tiered `complete_and_acknowledge`.
    pub async fn complete_work_json(
        &self,
        domain: String,
        task_id: u64,
        reply_json: String,
    ) -> Result<String, UiFfiError> {
        let domain = parse_domain(&domain)?;
        let (owner, _) = domain_session_owner(domain);
        let task = TaskRef {
            session: owner,
            generation: 1,
            id: task_id,
        };
        match domain {
            Domain::Subscriptions => {
                let reply: SubscriptionOpsReply = serde_json::from_str(&reply_json)
                    .map_err(|err| UiFfiError::redacted_invalid_json("subscription reply", &err))?;
                let _ = self.inner.complete_subscription_work(task, reply).await?;
            }
            Domain::Routes => {
                let reply: RouteOpsReply = serde_json::from_str(&reply_json)
                    .map_err(|err| UiFfiError::redacted_invalid_json("route reply", &err))?;
                let _ = self.inner.complete_route_work(task, reply).await?;
            }
            Domain::Activity => {
                let reply: ActivityReply =
                    serde_json::from_str(&reply_json).map_err(UiFfiError::invalid_json)?;
                let _ = self.inner.complete_activity_work(task, reply).await?;
            }
        }
        self.snapshot_json()
    }

    /// Confirm host-side abort for a batch of `CancelRequested` tasks in `domain`.
    pub fn acknowledge_cancelled_batch(
        &self,
        domain: String,
        task_ids: Vec<u64>,
    ) -> Result<u32, UiFfiError> {
        let domain = parse_domain(&domain)?;
        let (owner, _) = domain_session_owner(domain);
        let tasks: Vec<TaskRef> = task_ids
            .into_iter()
            .map(|id| TaskRef {
                session: owner,
                generation: 1,
                id,
            })
            .collect();
        let acked = match domain {
            Domain::Subscriptions => self.inner.acknowledge_cancelled_subscriptions(&tasks),
            Domain::Routes => self.inner.acknowledge_cancelled_routes(&tasks),
            Domain::Activity => self.inner.acknowledge_cancelled_activity(&tasks),
        };
        Ok(u32::try_from(acked).unwrap_or(u32::MAX))
    }

    /// Acknowledge a batch of accepted two-phase activity receipts (`StartWatchJobProgress`).
    pub fn acknowledge_activity_batch(&self, task_ids: Vec<u64>) -> u32 {
        let tasks: Vec<TaskRef> = task_ids
            .into_iter()
            .map(|id| TaskRef {
                session: 3,
                generation: 1,
                id,
            })
            .collect();
        u32::try_from(self.inner.acknowledge_activity_batch(&tasks)).unwrap_or(u32::MAX)
    }

    /// Gracefully close all three management engines via R2 `CloseBarrier` and retire R4 `Calls`.
    pub async fn close(&self) -> UiCloseReport {
        let inner = self.inner.clone();
        let task = self.close_once.get_or_init(|| {
            rust_runtime::spawn(async move { barrier_report_to_ui_close(inner.close().await) })
                .shared()
        });
        match task.wait().await.business {
            Ok(report) => report,
            Err(err) => UiCloseReport {
                clean: false,
                errors: vec![err.to_string()],
            },
        }
    }
}

impl ClosableSession for TroveUiPortableManagement {
    fn close_erased(&self) -> BoxFuture<'_, UiCloseReport> {
        Box::pin(self.close())
    }
}
