//! Portable management business core split cleanly from platform transport executors
//! (Sink 10b + R2 `CloseBarrier` + R3 sensitive host work vault + R4 `Calls` revocation).
//!
//! Compiles identically on Native (Unix UDS / paired HTTPS executors) AND
//! `wasm32-unknown-unknown` (Web Worker / fetch transport executors or R3 host-claim mode).

use crate::{
    connection::Capabilities,
    driver::ManagementAuthHandle,
    error::{UiError, UiErrorCode},
    management_ops::{
        ActivityIntent, ActivityReply, ActivitySession, ActivitySnapshot, ActivityWork, RouteOps,
        RouteOpsIntent, RouteOpsReply, RouteOpsSnapshot, RouteOpsWork, SubscriptionOps,
        SubscriptionOpsIntent, SubscriptionOpsReply, SubscriptionOpsSnapshot, SubscriptionOpsWork,
    },
};
use futures::{StreamExt, stream};
use rust_runtime::{
    BoxFuture, BoxStream, CancellationToken, SendOutsideWasm, SyncOutsideWasm, TaskHandle,
};
use rust_state::{
    ActorError, BarrierReport, ClaimAuthority, ClaimError, ClaimToken, ClaimedTask, CloseBarrier,
    Command, Decision, Engine, Event, EventLog, PendingSnapshot, PendingUpdate,
    RedactedPublication, RuntimeFeature, TaskRef, WorkClassification,
};
use serde::{Deserialize, Serialize};
use std::{
    num::NonZeroUsize,
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
};
use tokio::sync::{Notify, watch};
use trove_core::scoped_calls::{
    CAP_LOCAL_MANAGEMENT, CAP_REMOTE_MANAGEMENT, ScopedCallHub, scoped_source_id,
};

const PORTABLE_PENDING_CAPACITY: usize = 256;
const PORTABLE_EVENT_CAPACITY: usize = 256;

/// Portable trusted wall-clock sampler returning Unix milliseconds on BOTH Native and WASM.
pub type PortableClockFn = Arc<dyn Fn() -> Option<u64> + Send + Sync>;

/// Atomic observation cut returned by `observe_published_with_facts`.
pub type PortableObservedStreams = (
    PortablePublishedSnapshot,
    BoxStream<'static, Result<PortablePublishedSnapshot, UiError>>,
    BoxStream<'static, Event<PortableManagementFactEvent>>,
);

/// Default portable trusted wall-clock sample in Unix milliseconds (`web_time::SystemTime`).
pub fn default_portable_unix_ms() -> Option<u64> {
    web_time::SystemTime::now()
        .duration_since(web_time::UNIX_EPOCH)
        .ok()
        .and_then(|d| u64::try_from(d.as_millis()).ok())
}

/// Allowlisted static diagnostic string for any management error code so transport
/// failures, serde errors, and host replies can NEVER leak secrets into snapshots (P0-4).
pub fn static_management_error_message(code: UiErrorCode) -> &'static str {
    match code {
        UiErrorCode::InvalidArgument => "invalid management request",
        UiErrorCode::NotFound => "management resource not found",
        UiErrorCode::Conflict => "management request conflict",
        UiErrorCode::PermissionDenied => "management permission denied",
        UiErrorCode::Unauthenticated => "management authentication required",
        UiErrorCode::FailedPrecondition => "management precondition failed",
        UiErrorCode::ResourceExhausted => "management resource limit reached",
        UiErrorCode::Unavailable => "management service unavailable",
        UiErrorCode::DeadlineExceeded => "management request timed out",
        UiErrorCode::Cancelled => "management request cancelled",
        UiErrorCode::OutcomeUnknown => "management request outcome unknown",
        UiErrorCode::VersionChanged => "management resource version changed",
        UiErrorCode::Unsupported => "management operation unsupported",
        UiErrorCode::Closed => "management session closed",
        UiErrorCode::Internal => "management request failed",
    }
}

/// Allowlist strictly safe opaque error IDs (`<= 64` ASCII `[A-Za-z0-9._:-]`, no secret keywords).
pub fn sanitize_management_error_id(raw: Option<String>) -> Option<String> {
    let trimmed = raw?.trim().to_owned();
    if trimmed.is_empty() || trimmed.len() > 64 {
        return None;
    }
    let lowered = trimmed.to_ascii_lowercase();
    if lowered.contains("://")
        || lowered.contains("token")
        || lowered.contains("secret")
        || lowered.contains("password")
        || lowered.contains("bearer")
        || lowered.contains("apikey")
        || lowered.contains("api_key")
        || lowered.contains("auth")
    {
        return None;
    }
    if trimmed
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b':'))
    {
        Some(trimmed)
    } else {
        None
    }
}

/// Sanitize a management [`UiError`] to an allowlisted static non-secret diagnostic
/// message and strictly validated opaque `error_id` before reducer admission (P0-4).
pub fn sanitize_management_error(error: &mut UiError) {
    error.error_id = sanitize_management_error_id(error.error_id.take());
    error.message = static_management_error_message(error.code).to_owned();
}

fn sanitize_run_now_reason(raw: &str, deferred: bool) -> String {
    let normalized = raw.trim().to_ascii_lowercase();
    match normalized.as_str() {
        "rate_limited" | "already_running" | "cooldown" | "disabled" | "quota_exceeded"
        | "queued" | "busy" | "not_due" | "paused" | "cancelled" | "unauthorized" => normalized,
        _ => {
            if deferred {
                "run-now deferred".into()
            } else {
                "run-now rejected".into()
            }
        }
    }
}

/// Sanitize a [`SubscriptionOpsReply`] before reducer admission so transport failures,
/// `error_id` values, and rejection reasons never leak sensitive payloads into snapshots (P0-4).
pub fn sanitize_subscription_reply(reply: &mut SubscriptionOpsReply) {
    match reply {
        SubscriptionOpsReply::Failed { error, .. }
        | SubscriptionOpsReply::RunNowFailed { error, .. }
        | SubscriptionOpsReply::PaidSyncApplyFailed { error, .. } => {
            sanitize_management_error(error);
        }
        SubscriptionOpsReply::RunNowReceipt {
            state: crate::management_ops::RunNowState::Deferred { reason, .. },
            ..
        } => {
            *reason = sanitize_run_now_reason(reason, true);
        }
        SubscriptionOpsReply::RunNowReceipt {
            state: crate::management_ops::RunNowState::Rejected { reason, .. },
            ..
        } => {
            *reason = sanitize_run_now_reason(reason, false);
        }
        _ => {}
    }
}

/// Sanitize a [`RouteOpsReply`] before reducer admission (P0-4).
pub fn sanitize_route_reply(reply: &mut RouteOpsReply) {
    match reply {
        RouteOpsReply::Failed { error, .. } => sanitize_management_error(error),
        RouteOpsReply::RoutesLoaded { catalog, .. } => {
            if catalog.failure.is_some() {
                catalog.failure = Some("route catalog unavailable".into());
            }
            for sub in &mut catalog.subscriptions {
                sub.masked_label =
                    crate::management_ops::mask_route_subscription_label(&sub.subscription_id);
                if sub.last_error.is_some() {
                    sub.last_error = Some("route feed refresh failed".into());
                }
            }
        }
        _ => {}
    }
}

/// Sanitize an [`ActivityReply`] before reducer admission (P0-4).
pub fn sanitize_activity_reply(reply: &mut ActivityReply) {
    match reply {
        ActivityReply::Failed { error } => sanitize_management_error(error),
        ActivityReply::JobsLoaded { jobs, .. } => {
            for job in jobs {
                job.error_id = sanitize_management_error_id(job.error_id.take());
            }
        }
        ActivityReply::DurableJobLoaded { job, .. } => {
            job.error_id = sanitize_management_error_id(job.error_id.take());
        }
        _ => {}
    }
}

#[derive(Clone, Copy, Debug)]
struct ManagementAuthState {
    requested: Capabilities,
    ceiling: Capabilities,
    revoked: bool,
}

impl ManagementAuthState {
    fn new(capabilities: Capabilities) -> Self {
        Self {
            requested: capabilities,
            ceiling: capabilities,
            revoked: false,
        }
    }

    fn effective(&self) -> Capabilities {
        if self.revoked {
            Capabilities::none()
        } else {
            self.requested.clamp(self.ceiling)
        }
    }

    fn can_manage(&self) -> bool {
        let eff = self.effective();
        !self.revoked && (eff.local_management || eff.remote_management)
    }
}

/// Platform transport kind attached to a [`PortableManagementCore`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ManagementTransportKind {
    UnixUds,
    HttpsConnect,
    WebWorkerBridge,
    HostClaim,
}

/// Transport-agnostic management RPC request dispatched by [`PortableManagementCore`]
/// to any platform [`ManagementTransportExecutor`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "domain", rename_all = "snake_case", deny_unknown_fields)]
pub enum ManagementTransportRequest {
    Subscription {
        node_id: String,
        workspace_id: String,
        work: Box<SubscriptionOpsWork>,
    },
    Route {
        node_id: String,
        work: Box<RouteOpsWork>,
    },
    Activity {
        node_id: String,
        workspace_id: String,
        work: Box<ActivityWork>,
    },
}

/// Transport-agnostic management RPC response returned by a [`ManagementTransportExecutor`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "domain", rename_all = "snake_case", deny_unknown_fields)]
pub enum ManagementTransportResponse {
    Subscription { reply: Box<SubscriptionOpsReply> },
    Route { reply: Box<RouteOpsReply> },
    Activity { reply: Box<ActivityReply> },
}

/// Platform transport executor trait cleanly decoupled from management business rules.
///
/// Implemented by:
/// - Unix UDS / paired HTTPS Connect client in `trove-ffi`,
/// - Electron IPC / Node bridge,
/// - Web Worker fetch / Connect-Web callback bridge (`wasm32-unknown-unknown`).
pub trait ManagementTransportExecutor: SendOutsideWasm + SyncOutsideWasm + 'static {
    fn transport_kind(&self) -> ManagementTransportKind;

    fn execute(
        &self,
        request: ManagementTransportRequest,
        cancel: CancellationToken,
    ) -> BoxFuture<'static, Result<ManagementTransportResponse, UiError>>;
}

/// Classify `SubscriptionOpsWork` for R3 `Engine::classify_host_work` so sensitive
/// mutation payloads stay in `rust-state`'s private vault and never leak into
/// snapshots, `pending_updates()`, or `Debug` logs.
pub fn classify_subscription_work(work: &SubscriptionOpsWork) -> WorkClassification {
    match work {
        SubscriptionOpsWork::ListProviderGroups { .. } => WorkClassification {
            sensitive: false,
            kind: Some("list_provider_groups".into()),
            privileged: false,
            irreversible_once_claimed: false,
            requires_two_phase_ack: false,
        },
        SubscriptionOpsWork::ListGroupSubscriptions { .. } => WorkClassification {
            sensitive: false,
            kind: Some("list_group_subscriptions".into()),
            privileged: false,
            irreversible_once_claimed: false,
            requires_two_phase_ack: false,
        },
        SubscriptionOpsWork::ListSubscriptionRuns { .. } => WorkClassification {
            sensitive: false,
            kind: Some("list_subscription_runs".into()),
            privileged: false,
            irreversible_once_claimed: false,
            requires_two_phase_ack: false,
        },
        SubscriptionOpsWork::RefreshSubscriptionStats { .. } => WorkClassification {
            sensitive: false,
            kind: Some("refresh_subscription_stats".into()),
            privileged: false,
            irreversible_once_claimed: false,
            requires_two_phase_ack: false,
        },
        SubscriptionOpsWork::EnsureSubscription { .. } => WorkClassification {
            sensitive: true,
            kind: Some("ensure_subscription".into()),
            privileged: true,
            irreversible_once_claimed: true,
            requires_two_phase_ack: false,
        },
        SubscriptionOpsWork::UpdateSubscription { .. } => WorkClassification {
            sensitive: true,
            kind: Some("update_subscription".into()),
            privileged: true,
            irreversible_once_claimed: true,
            requires_two_phase_ack: false,
        },
        SubscriptionOpsWork::SetSubscriptionEnabled { .. } => WorkClassification {
            sensitive: true,
            kind: Some("set_subscription_enabled".into()),
            privileged: true,
            irreversible_once_claimed: true,
            requires_two_phase_ack: false,
        },
        SubscriptionOpsWork::RunSubscriptionNow { query, cancel, .. } => WorkClassification {
            sensitive: !query,
            kind: Some("run_subscription_now".into()),
            privileged: !query,
            irreversible_once_claimed: !query && !cancel,
            requires_two_phase_ack: false,
        },
        SubscriptionOpsWork::PreviewPaidSync { .. } => WorkClassification {
            sensitive: true,
            kind: Some("preview_paid_sync".into()),
            privileged: true,
            irreversible_once_claimed: false,
            requires_two_phase_ack: false,
        },
        SubscriptionOpsWork::ApplyPaidSync { .. } => WorkClassification {
            sensitive: true,
            kind: Some("apply_paid_sync".into()),
            privileged: true,
            irreversible_once_claimed: true,
            requires_two_phase_ack: false,
        },
    }
}

/// Classify `RouteOpsWork` for R3 `Engine::classify_host_work` so subscribe URLs,
/// tokens, and import payloads stay isolated in `rust-state`'s private sensitive vault.
pub fn classify_route_work(work: &RouteOpsWork) -> WorkClassification {
    match work {
        RouteOpsWork::ListRoutes { .. } => WorkClassification {
            sensitive: false,
            kind: Some("list_routes".into()),
            privileged: false,
            irreversible_once_claimed: false,
            requires_two_phase_ack: false,
        },
        RouteOpsWork::PersistProviderRouteOverride { .. } => WorkClassification {
            sensitive: true,
            kind: Some("persist_provider_route_override".into()),
            privileged: true,
            irreversible_once_claimed: true,
            requires_two_phase_ack: false,
        },
        RouteOpsWork::EnableNode { .. } => WorkClassification {
            sensitive: true,
            kind: Some("enable_node".into()),
            privileged: true,
            irreversible_once_claimed: true,
            requires_two_phase_ack: false,
        },
        RouteOpsWork::PutPool { .. } => WorkClassification {
            sensitive: true,
            kind: Some("put_pool".into()),
            privileged: true,
            irreversible_once_claimed: true,
            requires_two_phase_ack: false,
        },
        RouteOpsWork::ImportFeed { .. } => WorkClassification {
            sensitive: true,
            kind: Some("import_feed".into()),
            privileged: true,
            irreversible_once_claimed: true,
            requires_two_phase_ack: false,
        },
        RouteOpsWork::SubscribeFeed { .. } => WorkClassification {
            sensitive: true,
            kind: Some("subscribe_feed".into()),
            privileged: true,
            irreversible_once_claimed: true,
            requires_two_phase_ack: false,
        },
        RouteOpsWork::RefreshFeed { .. } => WorkClassification {
            sensitive: true,
            kind: Some("refresh_feed".into()),
            privileged: true,
            irreversible_once_claimed: false,
            requires_two_phase_ack: false,
        },
    }
}

/// Classify `ActivityWork` for R3 `Engine::classify_host_work`.
pub fn classify_activity_work(work: &ActivityWork) -> WorkClassification {
    match work {
        ActivityWork::ListJobs { .. } => WorkClassification {
            sensitive: false,
            kind: Some("list_jobs".into()),
            privileged: false,
            irreversible_once_claimed: false,
            requires_two_phase_ack: false,
        },
        ActivityWork::StartWatchJobProgress { .. } => WorkClassification {
            sensitive: false,
            kind: Some("start_watch_job_progress".into()),
            privileged: false,
            irreversible_once_claimed: false,
            requires_two_phase_ack: true,
        },
        ActivityWork::StopWatchJobProgress { .. } => WorkClassification {
            sensitive: false,
            kind: Some("stop_watch_job_progress".into()),
            privileged: false,
            irreversible_once_claimed: false,
            requires_two_phase_ack: false,
        },
        ActivityWork::ReadDurableJobState { .. } => WorkClassification {
            sensitive: false,
            kind: Some("read_durable_job_state".into()),
            privileged: false,
            irreversible_once_claimed: false,
            requires_two_phase_ack: false,
        },
        ActivityWork::ListJobTargets { .. } => WorkClassification {
            sensitive: false,
            kind: Some("list_job_targets".into()),
            privileged: false,
            irreversible_once_claimed: false,
            requires_two_phase_ack: false,
        },
        ActivityWork::ListJobResults { .. } => WorkClassification {
            sensitive: false,
            kind: Some("list_job_results".into()),
            privileged: false,
            irreversible_once_claimed: false,
            requires_two_phase_ack: false,
        },
        ActivityWork::CheckLocalFileVisibility { .. } => WorkClassification {
            sensitive: false,
            kind: Some("check_local_file_visibility".into()),
            privileged: false,
            irreversible_once_claimed: false,
            requires_two_phase_ack: false,
        },
        ActivityWork::PauseJob { .. }
        | ActivityWork::ResumeJob { .. }
        | ActivityWork::CancelJob { .. } => WorkClassification {
            sensitive: true,
            kind: Some("control_job".into()),
            privileged: true,
            irreversible_once_claimed: true,
            requires_two_phase_ack: false,
        },
    }
}

/// Combined read-only snapshot published by [`PortableManagementCore`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PortableManagementSnapshot {
    pub node_id: String,
    pub workspace_id: String,
    pub transport_kind: ManagementTransportKind,
    #[serde(with = "crate::u64_decimal_serde")]
    pub route_generation: u64,
    pub capabilities: Capabilities,
    pub subscriptions: SubscriptionOpsSnapshot,
    pub routes: RouteOpsSnapshot,
    pub activity: ActivitySnapshot,
    pub closed: bool,
}

/// Ordered publication frame emitted by [`PortableManagementCore`]'s single-writer publisher.
///
/// Unifies Store commits (`observe_redacted`) and external out-of-commit pending updates
/// (`claim_ready`, `acknowledge`, `acknowledge_cancelled`, capability/revocation updates)
/// under one monotonic revision and aligned fact cursor.
#[derive(Clone, Debug, PartialEq)]
pub struct PortablePublishedSnapshot {
    pub sequence: u64,
    pub revision: u64,
    pub view_revision: u64,
    pub pending_revision: u64,
    pub event_cursor: u64,
    pub generation: u64,
    pub snapshot: PortableManagementSnapshot,
}

/// Non-coalescible redacted domain fact emitted on [`PortableManagementCore`]'s fact log.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PortableManagementFactEvent {
    pub domain: String,
    pub kind: String,
    pub json: String,
}

/// Per-domain R3 redacted lifecycle proof metrics (never contains secrets or raw replay inputs).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DomainLifecycleProof {
    pub domain: String,
    pub recording_class: String,
    #[serde(with = "crate::u64_decimal_serde")]
    pub commit_count: u64,
    #[serde(with = "crate::u64_decimal_serde")]
    pub last_sequence: u64,
    #[serde(with = "crate::u64_decimal_serde")]
    pub last_view_revision: u64,
    #[serde(with = "crate::u64_decimal_serde")]
    pub last_pending_revision: u64,
    #[serde(with = "crate::u64_decimal_serde")]
    pub pending_cursor: u64,
    pub sequence_monotonic: bool,
    pub zero_eviction: bool,
    pub cursor_aligned: bool,
    pub unsettled_claimed_count: usize,
    pub unacknowledged_receipt_count: usize,
    pub terminal_receipts_settled: bool,
}

/// Sanitized R3 management lifecycle proof verifying sequence continuity, zero eviction,
/// cursor alignment, revocation generation, and terminal receipt settlement WITHOUT ever
/// faking deterministic `ReplayPlayer` `integrity_verified`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PortableManagementLifecycleProof {
    pub proof_kind: String,
    pub recording_policy: String,
    /// Explicitly `false`: R3 `MetadataOnly` management vaults omit sensitive replay payloads
    /// and MUST NEVER fabricate `integrity_verified = true`.
    pub replay_integrity_verified: bool,
    pub node_id: String,
    pub workspace_id: String,
    pub transport_kind: ManagementTransportKind,
    #[serde(with = "crate::u64_decimal_serde")]
    pub revocation_generation: u64,
    pub revoked: bool,
    pub closed: bool,
    #[serde(with = "crate::u64_decimal_serde")]
    pub published_revision: u64,
    #[serde(with = "crate::u64_decimal_serde")]
    pub combined_sequence: u64,
    #[serde(with = "crate::u64_decimal_serde")]
    pub combined_pending_revision: u64,
    #[serde(with = "crate::u64_decimal_serde")]
    pub event_cursor: u64,
    pub sequence_monotonic: bool,
    pub zero_eviction: bool,
    pub cursor_aligned: bool,
    pub terminal_receipts_settled: bool,
    pub domains: Vec<DomainLifecycleProof>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum MgmtDomain {
    Subscriptions,
    Routes,
    Activity,
}

impl MgmtDomain {
    const fn as_str(self) -> &'static str {
        match self {
            Self::Subscriptions => "subscriptions",
            Self::Routes => "routes",
            Self::Activity => "activity",
        }
    }
}

#[derive(Clone, Debug)]
struct DomainPubState {
    commit_count: u64,
    sequence: u64,
    view_revision: u64,
    pending_revision: u64,
    pending_cursor: u64,
    sequence_monotonic: bool,
    eviction_detected: bool,
}

impl Default for DomainPubState {
    fn default() -> Self {
        Self {
            commit_count: 0,
            sequence: 0,
            view_revision: 0,
            pending_revision: 0,
            pending_cursor: 0,
            sequence_monotonic: true,
            eviction_detected: false,
        }
    }
}

fn apply_live_auth_to_activity(activity: &mut ActivitySnapshot, can_manage: bool) {
    if !can_manage {
        for job in &mut activity.jobs {
            job.supports_pause = false;
            job.supports_resume = false;
            job.supports_cancel = false;
            job.supports_retry = false;
        }
    }
}

struct CorePublicationState {
    node_id: Arc<Mutex<String>>,
    workspace_id: String,
    transport_kind: ManagementTransportKind,
    route_generation: Arc<AtomicU64>,
    auth: Arc<Mutex<ManagementAuthState>>,
    closed: Arc<AtomicBool>,
    stream_closed: bool,
    revision: u64,
    ack_pending_bumps: u64,
    sub: DomainPubState,
    route: DomainPubState,
    act: DomainPubState,
    sub_view: SubscriptionOpsSnapshot,
    route_view: RouteOpsSnapshot,
    act_view: ActivitySnapshot,
    tx: watch::Sender<Option<PortablePublishedSnapshot>>,
    facts: EventLog<PortableManagementFactEvent>,
}

impl CorePublicationState {
    #[allow(clippy::too_many_arguments)]
    fn new(
        node_id: Arc<Mutex<String>>,
        workspace_id: String,
        transport_kind: ManagementTransportKind,
        route_generation: Arc<AtomicU64>,
        auth: Arc<Mutex<ManagementAuthState>>,
        closed: Arc<AtomicBool>,
        sub_view: SubscriptionOpsSnapshot,
        route_view: RouteOpsSnapshot,
        act_view: ActivitySnapshot,
    ) -> Arc<Mutex<Self>> {
        let facts = EventLog::new(NonZeroUsize::new(PORTABLE_EVENT_CAPACITY).unwrap());
        let (tx, _rx) = watch::channel(None);
        let st = Self {
            node_id,
            workspace_id,
            transport_kind,
            route_generation,
            auth,
            closed,
            stream_closed: false,
            revision: 0,
            ack_pending_bumps: 0,
            sub: DomainPubState::default(),
            route: DomainPubState::default(),
            act: DomainPubState::default(),
            sub_view,
            route_view,
            act_view,
            tx,
            facts,
        };
        let initial = st.build_published(0);
        st.tx.send_replace(Some(initial));
        Arc::new(Mutex::new(st))
    }

    fn domain_mut(&mut self, domain: MgmtDomain) -> &mut DomainPubState {
        match domain {
            MgmtDomain::Subscriptions => &mut self.sub,
            MgmtDomain::Routes => &mut self.route,
            MgmtDomain::Activity => &mut self.act,
        }
    }

    fn combined_sequence(&self) -> u64 {
        self.sub
            .sequence
            .saturating_add(self.route.sequence)
            .saturating_add(self.act.sequence)
    }

    fn combined_view_revision(&self) -> u64 {
        self.sub
            .view_revision
            .saturating_add(self.route.view_revision)
            .saturating_add(self.act.view_revision)
    }

    fn combined_pending_revision(&self) -> u64 {
        self.sub
            .pending_revision
            .saturating_add(self.route.pending_revision)
            .saturating_add(self.act.pending_revision)
            .saturating_add(self.ack_pending_bumps)
    }

    fn build_snapshot(&self) -> PortableManagementSnapshot {
        let closed = self.closed.load(Ordering::Acquire);
        let (capabilities, can_manage) = {
            let guard = self.auth.lock().unwrap_or_else(|e| e.into_inner());
            (guard.effective(), !closed && guard.can_manage())
        };
        let node_id = self
            .node_id
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let mut activity = self.act_view.clone();
        apply_live_auth_to_activity(&mut activity, can_manage);
        PortableManagementSnapshot {
            node_id,
            workspace_id: self.workspace_id.clone(),
            transport_kind: self.transport_kind,
            route_generation: self.route_generation.load(Ordering::Acquire),
            capabilities,
            subscriptions: self.sub_view.clone(),
            routes: self.route_view.clone(),
            activity,
            closed,
        }
    }

    fn build_published(&self, revision: u64) -> PortablePublishedSnapshot {
        PortablePublishedSnapshot {
            sequence: self.combined_sequence(),
            revision,
            view_revision: self.combined_view_revision(),
            pending_revision: self.combined_pending_revision(),
            event_cursor: self.facts.cursor(),
            generation: self.route_generation.load(Ordering::Acquire),
            snapshot: self.build_snapshot(),
        }
    }

    fn publish_next(&mut self) {
        if self.stream_closed {
            return;
        }
        self.revision = self.revision.saturating_add(1);
        let published = self.build_published(self.revision);
        self.tx.send_replace(Some(published));
    }

    fn record_commit<S>(
        &mut self,
        domain: MgmtDomain,
        frame: &RedactedPublication<'_, S>,
        apply_view: impl FnOnce(&mut Self, S::View),
    ) -> Result<(), ActorError>
    where
        S: RuntimeFeature,
        S::Fact: Serialize,
        S::View: Clone,
    {
        if self.stream_closed {
            return Ok(());
        }
        for fact in frame.facts {
            let value = serde_json::to_value(fact).map_err(|_| ActorError::ExecutorStopped)?;
            let kind = value
                .get("kind")
                .and_then(|v| v.as_str())
                .unwrap_or("fact")
                .to_owned();
            self.facts.push(PortableManagementFactEvent {
                domain: domain.as_str().to_owned(),
                kind,
                json: value.to_string(),
            });
        }
        let d = self.domain_mut(domain);
        d.commit_count = d.commit_count.saturating_add(1);
        if frame.sequence < d.sequence || frame.sequence > d.sequence.saturating_add(1) {
            d.sequence_monotonic = false;
        }
        d.sequence = frame.sequence;
        d.view_revision = frame.revision;
        let pending_advanced = frame.pending_changed || frame.pending_revision > d.pending_revision;
        if frame.pending_revision > d.pending_revision {
            d.pending_revision = frame.pending_revision;
        }
        if frame.changed {
            apply_view(self, frame.view.clone());
        }
        if frame.changed || pending_advanced {
            self.publish_next();
        }
        Ok(())
    }

    fn sync_pending(&mut self, domain: MgmtDomain, snap: &PendingSnapshot) {
        if self.stream_closed {
            return;
        }
        let d = self.domain_mut(domain);
        if snap.cursor > d.pending_cursor {
            d.pending_cursor = snap.cursor;
        }
        if snap.revision > d.pending_revision {
            d.pending_revision = snap.revision;
            self.publish_next();
        }
    }

    fn mark_eviction(&mut self, domain: MgmtDomain) {
        self.domain_mut(domain).eviction_detected = true;
    }

    fn bump_ack_pending(&mut self) {
        if self.stream_closed {
            return;
        }
        self.ack_pending_bumps = self.ack_pending_bumps.saturating_add(1);
        self.publish_next();
    }

    fn mark_closed(&mut self) {
        self.stream_closed = true;
        self.tx.send_replace(None);
        self.facts.close();
    }
}

fn spawn_domain_pending_observer<S>(
    engine: &Arc<Engine<S>>,
    pub_state: Arc<Mutex<CorePublicationState>>,
    domain: MgmtDomain,
    cancel: CancellationToken,
) -> TaskHandle<()>
where
    S: RuntimeFeature,
    S::Work: Clone + SyncOutsideWasm,
    S::Reply: Clone + PartialEq + SyncOutsideWasm,
{
    let (_initial, mut stream) = engine.observe_pending();
    let weak_engine = Arc::downgrade(engine);
    rust_runtime::spawn(async move {
        loop {
            let next_event = tokio::select! {
                biased;
                _ = cancel.cancelled() => break,
                ev = stream.next() => match ev {
                    Some(ev) => ev,
                    None => break,
                },
            };
            let Some(engine) = weak_engine.upgrade() else {
                break;
            };
            let target_rev = match &next_event {
                Event::Item { cursor, value } => {
                    let covered = {
                        let mut st = pub_state.lock().unwrap_or_else(|e| e.into_inner());
                        if st.stream_closed {
                            break;
                        }
                        let d = st.domain_mut(domain);
                        if *cursor > d.pending_cursor {
                            d.pending_cursor = *cursor;
                        }
                        value.revision <= d.pending_revision
                    };
                    if covered {
                        continue;
                    }
                    Some(value.revision)
                }
                Event::Gap { .. } => {
                    engine.delivery_gap(false);
                    pub_state
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .mark_eviction(domain);
                    None
                }
            };

            // Linearize behind any in-flight Store commit without holding `pub_state`.
            let barrier = engine.request(Command::Inspect, |_, _| ()).await;
            if let Some(rev) = target_rev {
                let covered = {
                    let st = pub_state.lock().unwrap_or_else(|e| e.into_inner());
                    if st.stream_closed {
                        break;
                    }
                    let d = match domain {
                        MgmtDomain::Subscriptions => &st.sub,
                        MgmtDomain::Routes => &st.route,
                        MgmtDomain::Activity => &st.act,
                    };
                    rev <= d.pending_revision
                };
                if covered {
                    continue;
                }
            }
            let fresh = engine.pending_meta();
            let pub_for_apply = Arc::clone(&pub_state);
            let mut apply = Some(move || {
                pub_for_apply
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .sync_pending(domain, &fresh);
            });
            if barrier.is_ok() {
                let _ = engine
                    .request(Command::Inspect, move |_, _| {
                        if let Some(run) = apply.take() {
                            run();
                        }
                    })
                    .await;
            } else if let Some(run) = apply.take() {
                run();
            }
        }
    })
}

fn is_mutating_subscription_intent(intent: &SubscriptionOpsIntent) -> bool {
    matches!(
        intent,
        SubscriptionOpsIntent::CreateSubscription { .. }
            | SubscriptionOpsIntent::UpdateSubscription { .. }
            | SubscriptionOpsIntent::ToggleEnabled { .. }
            | SubscriptionOpsIntent::RunNow { .. }
            | SubscriptionOpsIntent::WithdrawPendingRunNow { .. }
            | SubscriptionOpsIntent::RequestPaidSyncPreview { .. }
            | SubscriptionOpsIntent::ConfirmApplyPaidSync { .. }
    )
}

fn is_mutating_route_intent(intent: &RouteOpsIntent) -> bool {
    matches!(
        intent,
        RouteOpsIntent::SubscribeRouteFeed { .. }
            | RouteOpsIntent::ImportRouteFeed { .. }
            | RouteOpsIntent::RefreshRouteFeed { .. }
            | RouteOpsIntent::EnableRouteNode { .. }
            | RouteOpsIntent::PutRoutePool { .. }
            | RouteOpsIntent::SetProviderOverride { .. }
            | RouteOpsIntent::ClearProviderOverride { .. }
    )
}

fn is_mutating_activity_intent(intent: &ActivityIntent) -> bool {
    matches!(
        intent,
        ActivityIntent::PauseJob { .. }
            | ActivityIntent::ResumeJob { .. }
            | ActivityIntent::CancelJob { .. }
    )
}

/// Portable management business coordinator usable identically by Apple, Electron, and Web.
///
/// Separates domain rules (`SubscriptionOps`, `RouteOps`, `ActivitySession`, capability
/// clamping, R3 sensitive claim vault, R2 `CloseBarrier`, R4 `ScopedCallHub` revocation)
/// cleanly from platform transports (`UDS` / `HTTPS` / `Worker` / `HostClaim`).
pub struct PortableManagementCore {
    instance_id: Arc<str>,
    node_id: Arc<Mutex<String>>,
    workspace_id: String,
    source_id: u64,
    transport_kind: ManagementTransportKind,
    route_generation: Arc<AtomicU64>,
    auth: Arc<Mutex<ManagementAuthState>>,
    auth_handle: Option<ManagementAuthHandle>,
    subscriptions: Arc<Engine<SubscriptionOps>>,
    routes: Arc<Engine<RouteOps>>,
    activity: Arc<Engine<ActivitySession>>,
    sub_authority: ClaimAuthority,
    route_authority: ClaimAuthority,
    activity_authority: ClaimAuthority,
    pub_state: Arc<Mutex<CorePublicationState>>,
    scoped_calls: ScopedCallHub<(), ()>,
    clock: PortableClockFn,
    bg_cancel: CancellationToken,
    bg_tasks: Mutex<Vec<TaskHandle<()>>>,
    in_flight_settlements: Arc<AtomicUsize>,
    settled_notify: Arc<Notify>,
    closed: Arc<AtomicBool>,
}

impl PortableManagementCore {
    /// Start a portable management core in **R3 host-claim mode** using the trusted
    /// portable wall clock (`web_time::SystemTime`).
    pub fn start_host_claim(
        node_id: impl Into<String>,
        workspace_id: impl Into<String>,
        capabilities: Capabilities,
    ) -> Result<Arc<Self>, UiError> {
        Self::start_host_claim_with_clock(
            node_id,
            workspace_id,
            capabilities,
            Arc::new(default_portable_unix_ms),
        )
    }

    /// Start a portable management core in **R3 host-claim mode** with an injected
    /// trusted portable clock (for deterministic paid-sync expiry tests across Native + WASM).
    pub fn start_host_claim_with_clock(
        node_id: impl Into<String>,
        workspace_id: impl Into<String>,
        capabilities: Capabilities,
        clock: PortableClockFn,
    ) -> Result<Arc<Self>, UiError> {
        let node_id = node_id.into();
        let workspace_id = workspace_id.into();
        let can_manage = capabilities.local_management || capabilities.remote_management;

        let sub_authority = ClaimAuthority::new();
        sub_authority.set_privileged(can_manage);
        let route_authority = ClaimAuthority::new();
        route_authority.set_privileged(can_manage);
        let activity_authority = ClaimAuthority::new();
        activity_authority.set_privileged(can_manage);

        let capacity = NonZeroUsize::new(PORTABLE_PENDING_CAPACITY).unwrap();
        let events = NonZeroUsize::new(PORTABLE_EVENT_CAPACITY).unwrap();

        let active_node_id = Arc::new(Mutex::new(node_id.clone()));
        let route_generation = Arc::new(AtomicU64::new(1));
        let auth = Arc::new(Mutex::new(ManagementAuthState::new(capabilities)));
        let closed = Arc::new(AtomicBool::new(false));

        let sub_builder =
            Engine::builder(SubscriptionOps::new(node_id.clone(), workspace_id.clone()))
                .events(events)
                .external(1, |_| Some(1), capacity)
                .classify_host_work(classify_subscription_work)
                .claim_authority(sub_authority.clone())
                .pending_log(capacity);
        let route_builder = Engine::builder(RouteOps::for_workspace(
            node_id.clone(),
            workspace_id.clone(),
        ))
        .events(events)
        .external(2, |_| Some(1), capacity)
        .classify_host_work(classify_route_work)
        .claim_authority(route_authority.clone())
        .pending_log(capacity);
        let act_builder = Engine::builder(
            ActivitySession::new(node_id.clone(), workspace_id.clone())
                .with_management_control(can_manage),
        )
        .events(events)
        .external(3, |_| Some(1), capacity)
        .classify_host_work(classify_activity_work)
        .claim_authority(activity_authority.clone())
        .pending_log(capacity)
        .reserve_host(ActivitySession::host_slots)
        .reserve_followups(ActivitySession::reply_slots, |_| 0);

        let pub_state = CorePublicationState::new(
            Arc::clone(&active_node_id),
            workspace_id.clone(),
            ManagementTransportKind::HostClaim,
            Arc::clone(&route_generation),
            Arc::clone(&auth),
            Arc::clone(&closed),
            sub_builder.view().clone(),
            route_builder.view().clone(),
            act_builder.view().clone(),
        );

        let sub_pub = Arc::clone(&pub_state);
        let subscriptions = Arc::new(
            sub_builder
                .observe_redacted(move |frame| {
                    sub_pub
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .record_commit(MgmtDomain::Subscriptions, &frame, |st, view| {
                            st.sub_view = view;
                        })
                })
                .start(|_, _, _| async { Err(ActorError::ExecutorStopped) })
                .map_err(|err| {
                    UiError::new(
                        UiErrorCode::Internal,
                        format!("start subscriptions: {err:?}"),
                    )
                })?,
        );

        let route_pub = Arc::clone(&pub_state);
        let routes = Arc::new(
            route_builder
                .observe_redacted(move |frame| {
                    route_pub
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .record_commit(MgmtDomain::Routes, &frame, |st, view| {
                            st.route_view = view;
                        })
                })
                .start(|_, _, _| async { Err(ActorError::ExecutorStopped) })
                .map_err(|err| {
                    UiError::new(UiErrorCode::Internal, format!("start routes: {err:?}"))
                })?,
        );

        let act_pub = Arc::clone(&pub_state);
        let activity = Arc::new(
            act_builder
                .observe_redacted(move |frame| {
                    act_pub
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .record_commit(MgmtDomain::Activity, &frame, |st, view| {
                            st.act_view = view;
                        })
                })
                .start(|_, _, _| async { Err(ActorError::ExecutorStopped) })
                .map_err(|err| {
                    UiError::new(UiErrorCode::Internal, format!("start activity: {err:?}"))
                })?,
        );

        let bg_cancel = CancellationToken::new();
        let bg_tasks = vec![
            spawn_domain_pending_observer(
                &subscriptions,
                Arc::clone(&pub_state),
                MgmtDomain::Subscriptions,
                bg_cancel.clone(),
            ),
            spawn_domain_pending_observer(
                &routes,
                Arc::clone(&pub_state),
                MgmtDomain::Routes,
                bg_cancel.clone(),
            ),
            spawn_domain_pending_observer(
                &activity,
                Arc::clone(&pub_state),
                MgmtDomain::Activity,
                bg_cancel.clone(),
            ),
        ];

        Ok(Arc::new(Self {
            instance_id: uuid::Uuid::now_v7().to_string().into(),
            source_id: scoped_source_id(&format!("mgmt:{node_id}:{workspace_id}")),
            node_id: active_node_id,
            workspace_id,
            transport_kind: ManagementTransportKind::HostClaim,
            route_generation,
            auth,
            auth_handle: None,
            subscriptions,
            routes,
            activity,
            sub_authority,
            route_authority,
            activity_authority,
            pub_state,
            scoped_calls: ScopedCallHub::new(),
            clock,
            bg_cancel,
            bg_tasks: Mutex::new(bg_tasks),
            in_flight_settlements: Arc::new(AtomicUsize::new(0)),
            settled_notify: Arc::new(Notify::new()),
            closed,
        }))
    }

    /// Start a portable management core driven by a platform [`ManagementTransportExecutor`]
    /// (Unix UDS, HTTPS Connect, or Web Worker bridge) using the trusted portable wall clock.
    pub fn start_with_transport(
        node_id: impl Into<String>,
        workspace_id: impl Into<String>,
        capabilities: Capabilities,
        executor: Arc<dyn ManagementTransportExecutor>,
    ) -> Result<Arc<Self>, UiError> {
        Self::start_with_transport_and_clock(
            node_id,
            workspace_id,
            capabilities,
            executor,
            Arc::new(default_portable_unix_ms),
        )
    }

    /// Start a portable management core driven by a platform [`ManagementTransportExecutor`]
    /// with an injected trusted portable clock.
    pub fn start_with_transport_and_clock(
        node_id: impl Into<String>,
        workspace_id: impl Into<String>,
        capabilities: Capabilities,
        executor: Arc<dyn ManagementTransportExecutor>,
        clock: PortableClockFn,
    ) -> Result<Arc<Self>, UiError> {
        let node_id = node_id.into();
        let workspace_id = workspace_id.into();
        let active_node_id = Arc::new(Mutex::new(node_id.clone()));
        let route_generation = Arc::new(AtomicU64::new(1));
        let auth = Arc::new(Mutex::new(ManagementAuthState::new(capabilities)));
        let closed = Arc::new(AtomicBool::new(false));
        let can_manage = capabilities.local_management || capabilities.remote_management;
        let transport_kind = executor.transport_kind();
        let events = NonZeroUsize::new(PORTABLE_EVENT_CAPACITY).unwrap();

        let sub_builder =
            Engine::builder(SubscriptionOps::new(node_id.clone(), workspace_id.clone()))
                .events(events)
                .classify_host_work(classify_subscription_work);
        let route_builder = Engine::builder(RouteOps::for_workspace(
            node_id.clone(),
            workspace_id.clone(),
        ))
        .events(events)
        .classify_host_work(classify_route_work);
        let act_builder = Engine::builder(
            ActivitySession::new(node_id.clone(), workspace_id.clone())
                .with_management_control(can_manage),
        )
        .events(events)
        .classify_host_work(classify_activity_work);

        let pub_state = CorePublicationState::new(
            Arc::clone(&active_node_id),
            workspace_id.clone(),
            transport_kind,
            Arc::clone(&route_generation),
            Arc::clone(&auth),
            Arc::clone(&closed),
            sub_builder.view().clone(),
            route_builder.view().clone(),
            act_builder.view().clone(),
        );

        let sub_exec = Arc::clone(&executor);
        let sub_node = node_id.clone();
        let sub_ws = workspace_id.clone();
        let sub_auth = Arc::clone(&auth);
        let sub_clock = Arc::clone(&clock);
        let sub_pub = Arc::clone(&pub_state);
        let subscriptions = Arc::new(
            sub_builder
                .observe_redacted(move |frame| {
                    sub_pub
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .record_commit(MgmtDomain::Subscriptions, &frame, |st, view| {
                            st.sub_view = view;
                        })
                })
                .start(move |_id, work, cancel| {
                    let exec = Arc::clone(&sub_exec);
                    let auth = Arc::clone(&sub_auth);
                    let clock = Arc::clone(&sub_clock);
                    let req = ManagementTransportRequest::Subscription {
                        node_id: sub_node.clone(),
                        workspace_id: sub_ws.clone(),
                        work: Box::new(work.clone()),
                    };
                    async move {
                        if classify_subscription_work(&work).privileged
                            && !auth.lock().unwrap_or_else(|e| e.into_inner()).can_manage()
                        {
                            let mut err =
                                UiError::permission_denied("management permission denied");
                            sanitize_management_error(&mut err);
                            return Ok(subscription_error_reply(&work, err));
                        }
                        if let SubscriptionOpsWork::ApplyPaidSync {
                            expires_at_ms,
                            ref command_id,
                            ref preview_id,
                            rule_version,
                            ..
                        } = work
                        {
                            let now = (clock)();
                            if now.is_none_or(|ms| ms >= expires_at_ms) {
                                return Ok(SubscriptionOpsReply::PaidSyncExpiredBeforeSend {
                                    command_id: command_id.clone(),
                                    preview_id: preview_id.clone(),
                                    expires_at_ms,
                                    rule_version,
                                    sampled_unix_ms: now,
                                });
                            }
                        }
                        let mut reply = match exec.execute(req, cancel).await {
                            Ok(ManagementTransportResponse::Subscription { reply }) => *reply,
                            Ok(_) => subscription_error_reply(
                                &work,
                                UiError::new(UiErrorCode::Internal, "management request failed"),
                            ),
                            Err(mut err) => {
                                sanitize_management_error(&mut err);
                                subscription_error_reply(&work, err)
                            }
                        };
                        sanitize_subscription_reply(&mut reply);
                        Ok(reply)
                    }
                })
                .map_err(|err| {
                    UiError::new(
                        UiErrorCode::Internal,
                        format!("start subscriptions: {err:?}"),
                    )
                })?,
        );

        let route_exec = Arc::clone(&executor);
        let route_node = node_id.clone();
        let route_auth = Arc::clone(&auth);
        let route_pub = Arc::clone(&pub_state);
        let routes = Arc::new(
            route_builder
                .observe_redacted(move |frame| {
                    route_pub
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .record_commit(MgmtDomain::Routes, &frame, |st, view| {
                            st.route_view = view;
                        })
                })
                .start(move |_id, work, cancel| {
                    let exec = Arc::clone(&route_exec);
                    let auth = Arc::clone(&route_auth);
                    let req = ManagementTransportRequest::Route {
                        node_id: route_node.clone(),
                        work: Box::new(work.clone()),
                    };
                    async move {
                        if classify_route_work(&work).privileged
                            && !auth.lock().unwrap_or_else(|e| e.into_inner()).can_manage()
                        {
                            let mut err =
                                UiError::permission_denied("management permission denied");
                            sanitize_management_error(&mut err);
                            return Ok(route_error_reply(&work, err));
                        }
                        let mut reply = match exec.execute(req, cancel).await {
                            Ok(ManagementTransportResponse::Route { reply }) => *reply,
                            Ok(_) => route_error_reply(
                                &work,
                                UiError::new(UiErrorCode::Internal, "management request failed"),
                            ),
                            Err(mut err) => {
                                sanitize_management_error(&mut err);
                                route_error_reply(&work, err)
                            }
                        };
                        sanitize_route_reply(&mut reply);
                        Ok(reply)
                    }
                })
                .map_err(|err| {
                    UiError::new(UiErrorCode::Internal, format!("start routes: {err:?}"))
                })?,
        );

        let act_exec = Arc::clone(&executor);
        let act_node = node_id.clone();
        let act_ws = workspace_id.clone();
        let act_auth = Arc::clone(&auth);
        let act_pub = Arc::clone(&pub_state);
        let activity = Arc::new(
            act_builder
                .observe_redacted(move |frame| {
                    act_pub
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .record_commit(MgmtDomain::Activity, &frame, |st, view| {
                            st.act_view = view;
                        })
                })
                .start(move |_id, work, cancel| {
                    let exec = Arc::clone(&act_exec);
                    let auth = Arc::clone(&act_auth);
                    let req = ManagementTransportRequest::Activity {
                        node_id: act_node.clone(),
                        workspace_id: act_ws.clone(),
                        work: Box::new(work.clone()),
                    };
                    async move {
                        if classify_activity_work(&work).privileged
                            && !auth.lock().unwrap_or_else(|e| e.into_inner()).can_manage()
                        {
                            let mut err =
                                UiError::permission_denied("management permission denied");
                            sanitize_management_error(&mut err);
                            return Ok(activity_error_reply(&work, err));
                        }
                        let mut reply = match exec.execute(req, cancel).await {
                            Ok(ManagementTransportResponse::Activity { reply }) => *reply,
                            Ok(_) => activity_error_reply(
                                &work,
                                UiError::new(UiErrorCode::Internal, "management request failed"),
                            ),
                            Err(mut err) => {
                                sanitize_management_error(&mut err);
                                activity_error_reply(&work, err)
                            }
                        };
                        sanitize_activity_reply(&mut reply);
                        Ok(reply)
                    }
                })
                .map_err(|err| {
                    UiError::new(UiErrorCode::Internal, format!("start activity: {err:?}"))
                })?,
        );

        let sub_authority = ClaimAuthority::new();
        sub_authority.set_privileged(can_manage);
        let route_authority = ClaimAuthority::new();
        route_authority.set_privileged(can_manage);
        let activity_authority = ClaimAuthority::new();
        activity_authority.set_privileged(can_manage);

        Ok(Arc::new(Self {
            instance_id: uuid::Uuid::now_v7().to_string().into(),
            source_id: scoped_source_id(&format!("mgmt:{node_id}:{workspace_id}")),
            node_id: active_node_id,
            workspace_id,
            transport_kind,
            route_generation,
            auth,
            auth_handle: None,
            subscriptions,
            routes,
            activity,
            sub_authority,
            route_authority,
            activity_authority,
            pub_state,
            scoped_calls: ScopedCallHub::new(),
            clock,
            bg_cancel: CancellationToken::new(),
            bg_tasks: Mutex::new(Vec::new()),
            in_flight_settlements: Arc::new(AtomicUsize::new(0)),
            settled_notify: Arc::new(Notify::new()),
            closed,
        }))
    }

    /// Start a portable management core directly backed by a `ManagementBackend`
    /// (`UnixUds`, paired `HttpsConnect`, or `wasm32` browser Fetch Connect), reusing the
    /// unified `PortableManagementCore` state machines, capability clamping, R2 `CloseBarrier`,
    /// R3 `MetadataOnly` classification, and R4 `ScopedCallHub`.
    #[allow(clippy::too_many_arguments)]
    pub fn start_with_backend<B: crate::driver::ManagementBackend>(
        node_id: impl Into<String>,
        workspace_id: impl Into<String>,
        capabilities: Capabilities,
        transport_kind: ManagementTransportKind,
        backend: Arc<B>,
        library: Option<Arc<trove_core::library::Library>>,
        clock: crate::driver::ClockFn,
    ) -> Result<Arc<Self>, UiError> {
        Self::start_with_backend_and_auth(
            node_id,
            workspace_id,
            capabilities,
            transport_kind,
            backend,
            library,
            clock,
            None,
        )
    }

    /// Start a portable management core backed by a `ManagementBackend` paired with a live
    /// [`ManagementAuthHandle`] so revoking authorization immediately aborts all in-flight
    /// ConnectRPC fetches and streaming watches.
    #[allow(clippy::too_many_arguments)]
    pub fn start_with_backend_and_auth<B: crate::driver::ManagementBackend>(
        node_id: impl Into<String>,
        workspace_id: impl Into<String>,
        capabilities: Capabilities,
        transport_kind: ManagementTransportKind,
        backend: Arc<B>,
        library: Option<Arc<trove_core::library::Library>>,
        clock: crate::driver::ClockFn,
        auth_handle: Option<ManagementAuthHandle>,
    ) -> Result<Arc<Self>, UiError> {
        let node_id = node_id.into();
        let workspace_id = workspace_id.into();
        let active_node_id = Arc::new(Mutex::new(node_id.clone()));
        let route_generation = Arc::new(AtomicU64::new(1));
        let auth = Arc::new(Mutex::new(ManagementAuthState::new(capabilities)));
        let closed = Arc::new(AtomicBool::new(false));
        let can_manage = capabilities.local_management || capabilities.remote_management;
        let events = NonZeroUsize::new(PORTABLE_EVENT_CAPACITY).unwrap();

        let sub_builder =
            Engine::builder(SubscriptionOps::new(node_id.clone(), workspace_id.clone()))
                .events(events)
                .classify_host_work(classify_subscription_work);
        let route_builder = Engine::builder(RouteOps::for_workspace(
            node_id.clone(),
            workspace_id.clone(),
        ))
        .events(events)
        .classify_host_work(classify_route_work);
        let act_builder = Engine::builder(
            ActivitySession::new(node_id.clone(), workspace_id.clone())
                .with_management_control(can_manage),
        )
        .events(events)
        .classify_host_work(classify_activity_work);

        let pub_state = CorePublicationState::new(
            Arc::clone(&active_node_id),
            workspace_id.clone(),
            transport_kind,
            Arc::clone(&route_generation),
            Arc::clone(&auth),
            Arc::clone(&closed),
            sub_builder.view().clone(),
            route_builder.view().clone(),
            act_builder.view().clone(),
        );

        let sub_backend = backend.clone();
        let sub_clock = clock.clone();
        let sub_auth = Arc::clone(&auth);
        let sub_pub = Arc::clone(&pub_state);
        let subscriptions = Arc::new(
            sub_builder
                .observe_redacted(move |frame| {
                    sub_pub
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .record_commit(MgmtDomain::Subscriptions, &frame, |st, view| {
                            st.sub_view = view;
                        })
                })
                .start(move |_id, work, _cancel| {
                    let b = sub_backend.clone();
                    let c = sub_clock.clone();
                    let auth = Arc::clone(&sub_auth);
                    async move {
                        if classify_subscription_work(&work).privileged
                            && !auth.lock().unwrap_or_else(|e| e.into_inner()).can_manage()
                        {
                            let mut err =
                                UiError::permission_denied("management permission denied");
                            sanitize_management_error(&mut err);
                            return Ok(subscription_error_reply(&work, err));
                        }
                        let mut reply =
                            crate::driver::execute_subscription_work(&*b, &c, work).await;
                        sanitize_subscription_reply(&mut reply);
                        Ok(reply)
                    }
                })
                .map_err(|err| {
                    UiError::new(
                        UiErrorCode::Internal,
                        format!("start subscriptions: {err:?}"),
                    )
                })?,
        );

        let route_backend = backend.clone();
        let route_auth = Arc::clone(&auth);
        let route_pub = Arc::clone(&pub_state);
        let routes = Arc::new(
            route_builder
                .observe_redacted(move |frame| {
                    route_pub
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .record_commit(MgmtDomain::Routes, &frame, |st, view| {
                            st.route_view = view;
                        })
                })
                .start(move |_id, work, _cancel| {
                    let b = route_backend.clone();
                    let auth = Arc::clone(&route_auth);
                    async move {
                        if classify_route_work(&work).privileged
                            && !auth.lock().unwrap_or_else(|e| e.into_inner()).can_manage()
                        {
                            let mut err =
                                UiError::permission_denied("management permission denied");
                            sanitize_management_error(&mut err);
                            return Ok(route_error_reply(&work, err));
                        }
                        let mut reply = crate::driver::execute_route_work(&*b, work).await;
                        sanitize_route_reply(&mut reply);
                        Ok(reply)
                    }
                })
                .map_err(|err| {
                    UiError::new(UiErrorCode::Internal, format!("start routes: {err:?}"))
                })?,
        );

        let act_backend = backend.clone();
        let act_library = library;
        let act_auth = Arc::clone(&auth);
        let act_pub = Arc::clone(&pub_state);
        let activity_slot = Arc::new(OnceLock::<rust_state::Inbox<ActivitySession>>::new());
        let activity_slot_driver = activity_slot.clone();
        let activity = Arc::new(
            act_builder
                .observe_redacted(move |frame| {
                    act_pub
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .record_commit(MgmtDomain::Activity, &frame, |st, view| {
                            st.act_view = view;
                        })
                })
                .start(move |_id, work, _cancel| {
                    let b = act_backend.clone();
                    let lib = act_library.clone();
                    let slot = activity_slot_driver.clone();
                    let auth = Arc::clone(&act_auth);
                    async move {
                        if classify_activity_work(&work).privileged
                            && !auth.lock().unwrap_or_else(|e| e.into_inner()).can_manage()
                        {
                            let mut err =
                                UiError::permission_denied("management permission denied");
                            sanitize_management_error(&mut err);
                            return Ok(activity_error_reply(&work, err));
                        }
                        let mut reply = crate::driver::execute_activity_work(
                            &*b,
                            lib.as_ref(),
                            slot.get(),
                            work,
                        )
                        .await;
                        sanitize_activity_reply(&mut reply);
                        Ok(reply)
                    }
                })
                .map_err(|err| {
                    UiError::new(UiErrorCode::Internal, format!("start activity: {err:?}"))
                })?,
        );
        let _ = activity_slot.set(activity.inbox());

        let bg_cancel = CancellationToken::new();
        let bg_tasks = crate::driver::management::spawn_backend_background_tasks(
            active_node_id.clone(),
            workspace_id.clone(),
            backend,
            clock.clone(),
            &subscriptions,
            &routes,
            &activity,
            bg_cancel.clone(),
        );

        let sub_authority = ClaimAuthority::new();
        sub_authority.set_privileged(can_manage);
        let route_authority = ClaimAuthority::new();
        route_authority.set_privileged(can_manage);
        let activity_authority = ClaimAuthority::new();
        activity_authority.set_privileged(can_manage);

        Ok(Arc::new(Self {
            instance_id: uuid::Uuid::now_v7().to_string().into(),
            source_id: scoped_source_id(&format!("mgmt:{node_id}:{workspace_id}")),
            node_id: active_node_id,
            workspace_id,
            transport_kind,
            route_generation,
            auth,
            auth_handle,
            subscriptions,
            routes,
            activity,
            sub_authority,
            route_authority,
            activity_authority,
            pub_state,
            scoped_calls: ScopedCallHub::new(),
            clock,
            bg_cancel,
            bg_tasks: Mutex::new(bg_tasks),
            in_flight_settlements: Arc::new(AtomicUsize::new(0)),
            settled_notify: Arc::new(Notify::new()),
            closed,
        }))
    }

    pub fn instance_id(&self) -> &str {
        &self.instance_id
    }

    pub fn node_id(&self) -> String {
        self.node_id
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    pub fn set_metrics_enabled(&self, enabled: bool) {
        self.subscriptions.enable_metrics(enabled);
        self.routes.enable_metrics(enabled);
        self.activity.enable_metrics(enabled);
    }

    pub fn drain_subscription_diagnostics(
        &self,
    ) -> (
        rust_state::Batch<crate::SubscriptionOpsMetric>,
        rust_state::RuntimeCounters,
    ) {
        self.subscriptions.drain_diagnostics()
    }

    pub fn drain_route_diagnostics(
        &self,
    ) -> (
        rust_state::Batch<crate::RouteOpsMetric>,
        rust_state::RuntimeCounters,
    ) {
        self.routes.drain_diagnostics()
    }

    pub fn drain_activity_diagnostics(
        &self,
    ) -> (
        rust_state::Batch<crate::ActivityMetric>,
        rust_state::RuntimeCounters,
    ) {
        self.activity.drain_diagnostics()
    }

    pub fn workspace_id(&self) -> &str {
        &self.workspace_id
    }

    pub fn transport_kind(&self) -> ManagementTransportKind {
        self.transport_kind
    }

    pub fn capabilities(&self) -> Capabilities {
        self.auth
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .effective()
    }

    pub fn capability_ceiling(&self) -> Capabilities {
        self.auth.lock().unwrap_or_else(|e| e.into_inner()).ceiling
    }

    pub fn is_revoked(&self) -> bool {
        self.auth.lock().unwrap_or_else(|e| e.into_inner()).revoked
    }

    pub fn can_manage(&self) -> bool {
        !self.closed.load(Ordering::Acquire)
            && self
                .auth
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .can_manage()
    }

    /// Update the authoritative policy ceiling (e.g. from `AppCoordinator` target auth or
    /// read-only ceiling) and revoke affected R3 claim privileges and R4 `Calls` scopes
    /// strictly outside locks (P0-2).
    pub fn set_capability_ceiling(&self, ceiling: Capabilities) {
        let (revoked_bits, changed) = {
            let mut guard = self.auth.lock().unwrap_or_else(|e| e.into_inner());
            let prev = guard.effective();
            if !guard.revoked {
                guard.ceiling = ceiling;
            }
            let next = guard.effective();
            let can_manage = guard.can_manage();
            if !guard.revoked {
                self.sub_authority.set_privileged(can_manage);
                self.route_authority.set_privileged(can_manage);
                self.activity_authority.set_privileged(can_manage);
            }
            (prev.revoked_bits(next), prev != next)
        };
        if revoked_bits != 0 {
            let _ = self.scoped_calls.revoke_capability(revoked_bits);
        }
        if changed {
            self.pub_state
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .publish_next();
        }
    }

    /// Update caller-requested capabilities, ALWAYS clamped to the authoritative ceiling
    /// and never overriding permanent revocation (P0-2).
    pub fn update_capabilities(&self, requested: Capabilities) {
        let (revoked_bits, changed) = {
            let mut guard = self.auth.lock().unwrap_or_else(|e| e.into_inner());
            let prev = guard.effective();
            if !guard.revoked {
                guard.requested = requested;
            }
            let next = guard.effective();
            let can_manage = guard.can_manage();
            if !guard.revoked {
                self.sub_authority.set_privileged(can_manage);
                self.route_authority.set_privileged(can_manage);
                self.activity_authority.set_privileged(can_manage);
            }
            (prev.revoked_bits(next), prev != next)
        };
        if revoked_bits != 0 {
            let _ = self.scoped_calls.revoke_capability(revoked_bits);
        }
        if changed {
            self.pub_state
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .publish_next();
        }
    }

    /// Permanently revoke management authorization (e.g. target retarget or de-auth),
    /// aborting all in-flight remote fetches/streams, cancelling background observers,
    /// revoking all R3 claim authorities, and dropping R4 `Calls` resources outside lock.
    pub fn revoke_authorization(&self) {
        self.route_generation.fetch_add(1, Ordering::AcqRel);
        if let Some(handle) = &self.auth_handle {
            handle.revoke();
        }
        self.bg_cancel.cancel();
        {
            let mut guard = self.auth.lock().unwrap_or_else(|e| e.into_inner());
            guard.revoked = true;
            guard.requested = Capabilities::none();
            guard.ceiling = Capabilities::none();
            self.sub_authority.revoke();
            self.route_authority.revoke();
            self.activity_authority.revoke();
        }
        let _ = self
            .scoped_calls
            .revoke_capability(CAP_LOCAL_MANAGEMENT | CAP_REMOTE_MANAGEMENT);
        let _ = self.scoped_calls.revoke_source(self.source_id);
        self.pub_state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .publish_next();
    }

    pub fn snapshot(&self) -> Result<PortableManagementSnapshot, UiError> {
        if self.is_closed() {
            return Err(UiError::new(UiErrorCode::Closed, "management closed"));
        }
        let subscriptions = self
            .subscriptions
            .snapshot()
            .ok_or_else(|| UiError::new(UiErrorCode::Closed, "subscriptions closed"))?
            .view;
        let routes = self
            .routes
            .snapshot()
            .ok_or_else(|| UiError::new(UiErrorCode::Closed, "routes closed"))?
            .view;
        let mut activity = self
            .activity
            .snapshot()
            .ok_or_else(|| UiError::new(UiErrorCode::Closed, "activity closed"))?
            .view;
        apply_live_auth_to_activity(&mut activity, self.can_manage());
        let node_id = self.node_id();
        Ok(PortableManagementSnapshot {
            node_id,
            workspace_id: self.workspace_id.clone(),
            transport_kind: self.transport_kind,
            route_generation: self.route_generation.load(Ordering::Acquire),
            capabilities: self.capabilities(),
            subscriptions,
            routes,
            activity,
            closed: self.is_closed(),
        })
    }

    /// Capture the current ordered publication frame from the single-writer publisher.
    pub fn published_snapshot(&self) -> Result<PortablePublishedSnapshot, UiError> {
        if self.is_closed() {
            return Err(UiError::new(UiErrorCode::Closed, "management closed"));
        }
        let st = self.pub_state.lock().unwrap_or_else(|e| e.into_inner());
        if st.stream_closed {
            return Err(UiError::new(UiErrorCode::Closed, "management closed"));
        }
        st.tx
            .borrow()
            .clone()
            .ok_or_else(|| UiError::new(UiErrorCode::Closed, "management closed"))
    }

    /// Atomic observation cut returning `(initial_frame, strictly_subsequent_stream, facts_stream)`
    /// from the single-writer publication lock (covering Store commits AND pure-pending updates).
    pub fn observe_published_with_facts(&self) -> Result<PortableObservedStreams, UiError> {
        if self.is_closed() {
            return Err(UiError::new(UiErrorCode::Closed, "management closed"));
        }
        let (initial, rx, facts) = {
            let st = self.pub_state.lock().unwrap_or_else(|e| e.into_inner());
            if st.stream_closed {
                return Err(UiError::new(UiErrorCode::Closed, "management closed"));
            }
            let mut rx = st.tx.subscribe();
            let mut initial = rx
                .borrow_and_update()
                .clone()
                .ok_or_else(|| UiError::new(UiErrorCode::Closed, "management closed"))?;
            let cursor = st.facts.cursor();
            initial.event_cursor = cursor;
            let facts = st.facts.after(cursor);
            (initial, rx, facts)
        };
        let initial_rev = initial.revision;
        let tail = Box::pin(stream::unfold(
            (rx, initial_rev),
            |(mut rx, last_rev)| async move {
                loop {
                    rx.changed().await.ok()?;
                    let frame = rx.borrow_and_update().clone()?;
                    if frame.revision <= last_rev {
                        continue;
                    }
                    let next_rev = frame.revision;
                    return Some((Ok(frame), (rx, next_rev)));
                }
            },
        ));
        Ok((initial, tail, facts))
    }

    /// Stream combined `PortableManagementSnapshot` updates across subscriptions, routes,
    /// and activity (portable across Native and `wasm32-unknown-unknown`).
    pub fn states(
        self: &Arc<Self>,
    ) -> BoxStream<'static, Result<PortableManagementSnapshot, UiError>> {
        match self.observe_published_with_facts() {
            Ok((initial, tail, _facts)) => {
                let first = Ok(initial.snapshot);
                let rest = tail.map(|item| item.map(|frame| frame.snapshot));
                Box::pin(stream::once(async move { first }).chain(rest))
            }
            Err(_) => Box::pin(stream::empty()),
        }
    }

    /// Export a sanitized R3 lifecycle proof recording monotonic sequence continuity,
    /// zero eviction, cursor alignment, revocation generation, and terminal receipt
    /// settlement WITHOUT ever faking `integrity_verified`.
    ///
    /// Safe to invoke both while open and after `close()` to verify terminal settlement.
    pub fn export_sanitized_lifecycle_proof(&self) -> PortableManagementLifecycleProof {
        let sub_meta = self.subscriptions.pending_meta();
        let route_meta = self.routes.pending_meta();
        let act_meta = self.activity.pending_meta();

        let sub_unack = self.subscriptions.unacknowledged().len();
        let route_unack = self.routes.unacknowledged().len();
        let act_unack = self.activity.unacknowledged().len();

        let count_unsettled = |snap: &PendingSnapshot| -> usize {
            snap.entries
                .iter()
                .filter(|m| {
                    matches!(
                        m.status,
                        rust_state::HostWorkStatus::Claimed
                            | rust_state::HostWorkStatus::CancelRequested
                    )
                })
                .count()
        };
        let sub_unsettled = count_unsettled(&sub_meta);
        let route_unsettled = count_unsettled(&route_meta);
        let act_unsettled = count_unsettled(&act_meta);

        let st = self.pub_state.lock().unwrap_or_else(|e| e.into_inner());
        let build_domain = |domain: &str,
                            d: &DomainPubState,
                            meta: &PendingSnapshot,
                            unsettled: usize,
                            unack: usize|
         -> DomainLifecycleProof {
            let zero_eviction = !d.eviction_detected;
            let cursor_aligned =
                d.pending_revision == meta.revision && d.pending_cursor <= meta.cursor;
            let terminal_receipts_settled = unsettled == 0 && unack == 0;
            DomainLifecycleProof {
                domain: domain.to_owned(),
                recording_class: "r3_metadata_only".into(),
                commit_count: d.commit_count,
                last_sequence: d.sequence,
                last_view_revision: d.view_revision,
                last_pending_revision: d.pending_revision,
                pending_cursor: meta.cursor,
                sequence_monotonic: d.sequence_monotonic,
                zero_eviction,
                cursor_aligned,
                unsettled_claimed_count: unsettled,
                unacknowledged_receipt_count: unack,
                terminal_receipts_settled,
            }
        };

        let domains = vec![
            build_domain(
                "subscriptions",
                &st.sub,
                &sub_meta,
                sub_unsettled,
                sub_unack,
            ),
            build_domain(
                "routes",
                &st.route,
                &route_meta,
                route_unsettled,
                route_unack,
            ),
            build_domain("activity", &st.act, &act_meta, act_unsettled, act_unack),
        ];
        let sequence_monotonic = domains.iter().all(|d| d.sequence_monotonic);
        let zero_eviction = domains.iter().all(|d| d.zero_eviction);
        let cursor_aligned = domains.iter().all(|d| d.cursor_aligned);
        let terminal_receipts_settled = domains.iter().all(|d| d.terminal_receipts_settled)
            && self.in_flight_settlements.load(Ordering::Acquire) == 0;

        let revoked = self.auth.lock().unwrap_or_else(|e| e.into_inner()).revoked;
        let node_id = self
            .node_id
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        PortableManagementLifecycleProof {
            proof_kind: "r3_sanitized_lifecycle_proof".into(),
            recording_policy: "metadata_only".into(),
            replay_integrity_verified: false,
            node_id,
            workspace_id: self.workspace_id.clone(),
            transport_kind: self.transport_kind,
            revocation_generation: self.route_generation.load(Ordering::Acquire),
            revoked,
            closed: self.closed.load(Ordering::Acquire),
            published_revision: st.revision,
            combined_sequence: st.combined_sequence(),
            combined_pending_revision: st.combined_pending_revision(),
            event_cursor: st.facts.cursor(),
            sequence_monotonic,
            zero_eviction,
            cursor_aligned,
            terminal_receipts_settled,
            domains,
        }
    }

    pub fn export_sanitized_lifecycle_proof_json(&self) -> Result<String, UiError> {
        serde_json::to_string(&self.export_sanitized_lifecycle_proof())
            .map_err(|_| UiError::new(UiErrorCode::Internal, "management request failed"))
    }

    // ---- Intents with centralized capability enforcement ----

    pub async fn dispatch_subscriptions(
        &self,
        mut intent: SubscriptionOpsIntent,
    ) -> Result<Decision<crate::management_ops::SubscriptionOpsFact>, UiError> {
        if self.is_closed() {
            return Err(UiError::new(UiErrorCode::Closed, "management closed"));
        }
        if matches!(intent, SubscriptionOpsIntent::SetNodeId { .. }) {
            return Err(UiError::permission_denied(
                "retargeting bound management node_id is forbidden",
            ));
        }
        if matches!(intent, SubscriptionOpsIntent::PreviewClock { .. }) {
            return Err(UiError::invalid_argument(
                "preview clock is owned by the management driver",
            ));
        }
        if is_mutating_subscription_intent(&intent) && !self.can_manage() {
            return Err(UiError::permission_denied(
                "subscription mutation blocked by management capability ceiling",
            ));
        }
        if let SubscriptionOpsIntent::ConfirmApplyPaidSync {
            sampled_unix_ms, ..
        } = &mut intent
        {
            if sampled_unix_ms.is_some() {
                return Err(UiError::invalid_argument(
                    "caller-provided paid-sync confirmation timestamp is forbidden",
                ));
            }
            *sampled_unix_ms = (self.clock)();
        }
        self.subscriptions
            .dispatch(intent)
            .await
            .map_err(|err| UiError::new(UiErrorCode::Closed, format!("subscriptions: {err:?}")))
    }

    pub async fn refresh_subscription_clock(
        &self,
    ) -> Result<Option<Decision<crate::management_ops::SubscriptionOpsFact>>, UiError> {
        if self.is_closed() {
            return Err(UiError::new(UiErrorCode::Closed, "management closed"));
        }
        let Some(preview) = self
            .subscriptions
            .snapshot()
            .ok_or_else(|| UiError::new(UiErrorCode::Closed, "subscriptions closed"))?
            .view
            .paid_sync_preview
        else {
            return Ok(None);
        };
        let sampled_unix_ms = (self.clock)();
        let decision = self
            .subscriptions
            .dispatch(SubscriptionOpsIntent::PreviewClock {
                preview_id: preview.preview_id,
                expires_at_ms: preview.expires_at_ms,
                sampled_unix_ms,
            })
            .await
            .map_err(|err| UiError::new(UiErrorCode::Closed, format!("subscriptions: {err:?}")))?;
        Ok(Some(decision))
    }

    pub async fn dispatch_routes(
        &self,
        intent: RouteOpsIntent,
    ) -> Result<Decision<crate::management_ops::RouteOpsFact>, UiError> {
        if self.is_closed() {
            return Err(UiError::new(UiErrorCode::Closed, "management closed"));
        }
        if matches!(intent, RouteOpsIntent::SetNodeId { .. }) {
            return Err(UiError::permission_denied(
                "retargeting bound route node_id is forbidden",
            ));
        }
        if is_mutating_route_intent(&intent) && !self.can_manage() {
            return Err(UiError::permission_denied(
                "route mutation blocked by management capability ceiling",
            ));
        }
        self.routes
            .dispatch(intent)
            .await
            .map_err(|err| UiError::new(UiErrorCode::Closed, format!("routes: {err:?}")))
    }

    pub async fn dispatch_activity(
        &self,
        intent: ActivityIntent,
    ) -> Result<Decision<crate::management_ops::ActivityFact>, UiError> {
        if self.is_closed() {
            return Err(UiError::new(UiErrorCode::Closed, "management closed"));
        }
        if is_mutating_activity_intent(&intent) && !self.can_manage() {
            return Err(UiError::permission_denied(
                "job control blocked by management capability ceiling",
            ));
        }
        self.activity
            .dispatch(intent)
            .await
            .map_err(|err| UiError::new(UiErrorCode::Closed, format!("activity: {err:?}")))
    }

    // ---- R3 Host-Claim Surface (sensitive vault, pending_updates, batch ack, complete_and_acknowledge) ----

    pub fn subscription_claim_token(&self) -> ClaimToken {
        if self.can_manage() {
            self.sub_authority.privileged_token()
        } else {
            self.sub_authority.token()
        }
    }

    pub fn route_claim_token(&self) -> ClaimToken {
        if self.can_manage() {
            self.route_authority.privileged_token()
        } else {
            self.route_authority.token()
        }
    }

    pub fn activity_claim_token(&self) -> ClaimToken {
        if self.can_manage() {
            self.activity_authority.privileged_token()
        } else {
            self.activity_authority.token()
        }
    }

    pub fn subscription_pending_meta(&self) -> PendingSnapshot {
        self.subscriptions.pending_meta()
    }

    pub fn route_pending_meta(&self) -> PendingSnapshot {
        self.routes.pending_meta()
    }

    pub fn activity_pending_meta(&self) -> PendingSnapshot {
        self.activity.pending_meta()
    }

    pub fn subscription_pending_updates(&self) -> BoxStream<'static, Event<PendingUpdate>> {
        self.subscriptions.pending_updates()
    }

    pub fn route_pending_updates(&self) -> BoxStream<'static, Event<PendingUpdate>> {
        self.routes.pending_updates()
    }

    pub fn activity_pending_updates(&self) -> BoxStream<'static, Event<PendingUpdate>> {
        self.activity.pending_updates()
    }

    pub fn claim_subscription_work(
        &self,
    ) -> Result<Vec<ClaimedTask<SubscriptionOpsWork>>, ClaimError> {
        let claimed = {
            let guard = self.auth.lock().unwrap_or_else(|e| e.into_inner());
            if guard.revoked {
                return Err(ClaimError::Unauthorized);
            }
            let can_manage = !self.closed.load(Ordering::Acquire) && guard.can_manage();
            let token = if can_manage && self.sub_authority.is_privileged() {
                self.sub_authority.privileged_token()
            } else {
                self.sub_authority.token()
            };
            self.subscriptions.claim_ready(&token)?
        };
        if claimed.is_empty() {
            return Ok(claimed);
        }
        let fresh_meta = self.subscriptions.pending_meta();
        self.pub_state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .sync_pending(MgmtDomain::Subscriptions, &fresh_meta);
        let mut live = Vec::with_capacity(claimed.len());
        let mut expired = Vec::new();
        for item in claimed {
            if let SubscriptionOpsWork::ApplyPaidSync {
                expires_at_ms,
                ref command_id,
                ref preview_id,
                rule_version,
                ..
            } = *item.payload()
            {
                let now = (self.clock)();
                if now.is_none_or(|ms| ms >= expires_at_ms) {
                    expired.push((
                        item.task,
                        SubscriptionOpsReply::PaidSyncExpiredBeforeSend {
                            command_id: command_id.clone(),
                            preview_id: preview_id.clone(),
                            expires_at_ms,
                            rule_version,
                            sampled_unix_ms: now,
                        },
                    ));
                    continue;
                }
            }
            live.push(item);
        }
        if !expired.is_empty() {
            let subs = Arc::clone(&self.subscriptions);
            let counter = Arc::clone(&self.in_flight_settlements);
            let notify = Arc::clone(&self.settled_notify);
            counter.fetch_add(1, Ordering::AcqRel);
            let handle = rust_runtime::spawn(async move {
                for (task, reply) in expired {
                    let _ = subs.complete_and_acknowledge(task, reply).await;
                }
                if counter.fetch_sub(1, Ordering::AcqRel) == 1 {
                    notify.notify_waiters();
                }
            });
            drop(handle);
        }
        Ok(live)
    }

    pub fn claim_route_work(&self) -> Result<Vec<ClaimedTask<RouteOpsWork>>, ClaimError> {
        let claimed = {
            let guard = self.auth.lock().unwrap_or_else(|e| e.into_inner());
            if guard.revoked {
                return Err(ClaimError::Unauthorized);
            }
            let can_manage = !self.closed.load(Ordering::Acquire) && guard.can_manage();
            let token = if can_manage && self.route_authority.is_privileged() {
                self.route_authority.privileged_token()
            } else {
                self.route_authority.token()
            };
            self.routes.claim_ready(&token)?
        };
        if !claimed.is_empty() {
            let fresh_meta = self.routes.pending_meta();
            self.pub_state
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .sync_pending(MgmtDomain::Routes, &fresh_meta);
        }
        Ok(claimed)
    }

    pub fn claim_activity_work(&self) -> Result<Vec<ClaimedTask<ActivityWork>>, ClaimError> {
        let claimed = {
            let guard = self.auth.lock().unwrap_or_else(|e| e.into_inner());
            if guard.revoked {
                return Err(ClaimError::Unauthorized);
            }
            let can_manage = !self.closed.load(Ordering::Acquire) && guard.can_manage();
            let token = if can_manage && self.activity_authority.is_privileged() {
                self.activity_authority.privileged_token()
            } else {
                self.activity_authority.token()
            };
            self.activity.claim_ready(&token)?
        };
        if !claimed.is_empty() {
            let fresh_meta = self.activity.pending_meta();
            self.pub_state
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .sync_pending(MgmtDomain::Activity, &fresh_meta);
        }
        Ok(claimed)
    }

    pub async fn complete_subscription_work(
        &self,
        task: TaskRef,
        mut reply: SubscriptionOpsReply,
    ) -> Result<Decision<crate::management_ops::SubscriptionOpsFact>, UiError> {
        sanitize_subscription_reply(&mut reply);
        self.in_flight_settlements.fetch_add(1, Ordering::AcqRel);
        let res = self
            .subscriptions
            .complete_and_acknowledge(task, reply)
            .await
            .map_err(|err| UiError::new(UiErrorCode::Closed, format!("complete sub: {err:?}")));
        self.in_flight_settlements.fetch_sub(1, Ordering::AcqRel);
        self.settled_notify.notify_waiters();
        res
    }

    pub async fn complete_route_work(
        &self,
        task: TaskRef,
        mut reply: RouteOpsReply,
    ) -> Result<Decision<crate::management_ops::RouteOpsFact>, UiError> {
        sanitize_route_reply(&mut reply);
        self.in_flight_settlements.fetch_add(1, Ordering::AcqRel);
        let res = self
            .routes
            .complete_and_acknowledge(task, reply)
            .await
            .map_err(|err| UiError::new(UiErrorCode::Closed, format!("complete route: {err:?}")));
        self.in_flight_settlements.fetch_sub(1, Ordering::AcqRel);
        self.settled_notify.notify_waiters();
        res
    }

    pub async fn complete_activity_work(
        &self,
        task: TaskRef,
        mut reply: ActivityReply,
    ) -> Result<Decision<crate::management_ops::ActivityFact>, UiError> {
        sanitize_activity_reply(&mut reply);
        self.in_flight_settlements.fetch_add(1, Ordering::AcqRel);
        let res = self
            .activity
            .complete_and_acknowledge(task, reply)
            .await
            .map_err(|err| {
                UiError::new(UiErrorCode::Closed, format!("complete activity: {err:?}"))
            });
        self.in_flight_settlements.fetch_sub(1, Ordering::AcqRel);
        self.settled_notify.notify_waiters();
        res
    }

    pub fn acknowledge_cancelled_subscriptions(&self, tasks: &[TaskRef]) -> usize {
        let n = self.subscriptions.acknowledge_cancelled_batch(tasks);
        if n > 0 {
            let fresh_meta = self.subscriptions.pending_meta();
            self.pub_state
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .sync_pending(MgmtDomain::Subscriptions, &fresh_meta);
        }
        self.settled_notify.notify_waiters();
        n
    }

    pub fn acknowledge_cancelled_routes(&self, tasks: &[TaskRef]) -> usize {
        let n = self.routes.acknowledge_cancelled_batch(tasks);
        if n > 0 {
            let fresh_meta = self.routes.pending_meta();
            self.pub_state
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .sync_pending(MgmtDomain::Routes, &fresh_meta);
        }
        self.settled_notify.notify_waiters();
        n
    }

    pub fn acknowledge_cancelled_activity(&self, tasks: &[TaskRef]) -> usize {
        let n = self.activity.acknowledge_cancelled_batch(tasks);
        if n > 0 {
            let fresh_meta = self.activity.pending_meta();
            self.pub_state
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .sync_pending(MgmtDomain::Activity, &fresh_meta);
        }
        self.settled_notify.notify_waiters();
        n
    }

    pub fn acknowledge_activity_batch(&self, tasks: &[TaskRef]) -> usize {
        let n = self.activity.acknowledge_batch(tasks);
        if n > 0 {
            self.pub_state
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .bump_ack_pending();
        }
        self.settled_notify.notify_waiters();
        n
    }

    /// Return all currently claimed or cancel-requested tasks awaiting settlement or
    /// cancellation acknowledgement across subscriptions, routes, and activity (P0-1).
    pub fn unsettled_claimed_tasks(&self) -> (Vec<TaskRef>, Vec<TaskRef>, Vec<TaskRef>) {
        let collect = |snap: PendingSnapshot| -> Vec<TaskRef> {
            snap.entries
                .into_iter()
                .filter(|m| {
                    matches!(
                        m.status,
                        rust_state::HostWorkStatus::Claimed
                            | rust_state::HostWorkStatus::CancelRequested
                    )
                })
                .map(|m| m.task)
                .collect()
        };
        (
            collect(self.subscriptions.pending_meta()),
            collect(self.routes.pending_meta()),
            collect(self.activity.pending_meta()),
        )
    }

    pub fn has_unsettled_claimed_tasks(&self) -> bool {
        let (s, r, a) = self.unsettled_claimed_tasks();
        !s.is_empty()
            || !r.is_empty()
            || !a.is_empty()
            || self.in_flight_settlements.load(Ordering::Acquire) > 0
    }

    pub fn settled_notify(&self) -> &Arc<Notify> {
        &self.settled_notify
    }

    /// Non-destructively initiate graceful close across all three engines without force-cancelling
    /// claimed tasks (transitions claimed tasks to `CancelRequested` so hosts can acknowledge).
    pub fn begin_close_engines(&self) {
        self.closed.store(true, Ordering::Release);
        let _ = self.subscriptions.begin_close();
        let _ = self.routes.begin_close();
        let _ = self.activity.begin_close();
        let sub_meta = self.subscriptions.pending_meta();
        let route_meta = self.routes.pending_meta();
        let act_meta = self.activity.pending_meta();
        let mut st = self.pub_state.lock().unwrap_or_else(|e| e.into_inner());
        st.sync_pending(MgmtDomain::Subscriptions, &sub_meta);
        st.sync_pending(MgmtDomain::Routes, &route_meta);
        st.sync_pending(MgmtDomain::Activity, &act_meta);
    }

    pub fn scoped_calls(&self) -> &ScopedCallHub<(), ()> {
        &self.scoped_calls
    }

    /// Gracefully close all three management engines in deterministic R2 `CloseBarrier`
    /// order and retire scoped calls strictly outside locks.
    pub async fn close(&self) -> BarrierReport {
        self.closed.store(true, Ordering::Release);
        if let Some(handle) = &self.auth_handle {
            handle.revoke();
        }
        self.pub_state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .mark_closed();
        self.bg_cancel.cancel();
        let bg_tasks =
            std::mem::take(&mut *self.bg_tasks.lock().unwrap_or_else(|e| e.into_inner()));
        for handle in bg_tasks {
            handle.cancel();
            let _ = handle.wait().await;
        }
        let _ = self
            .subscriptions
            .cleanup(SubscriptionOpsIntent::Close)
            .await;
        let _ = self.routes.cleanup(RouteOpsIntent::Close).await;
        let _ = self.activity.cleanup(ActivityIntent::Close).await;
        let mut barrier = CloseBarrier::new();
        barrier.add_session(0, "subscriptions", Arc::clone(&self.subscriptions));
        barrier.add_session(0, "routes", Arc::clone(&self.routes));
        barrier.add_session(1, "activity", Arc::clone(&self.activity));
        let report = barrier.drain().await;
        // Align final pending cursor metadata for post-close sanitized lifecycle proof export.
        let sub_meta = self.subscriptions.pending_meta();
        let route_meta = self.routes.pending_meta();
        let act_meta = self.activity.pending_meta();
        {
            let mut st = self.pub_state.lock().unwrap_or_else(|e| e.into_inner());
            st.sub.pending_revision = sub_meta.revision;
            st.sub.pending_cursor = sub_meta.cursor;
            st.route.pending_revision = route_meta.revision;
            st.route.pending_cursor = route_meta.cursor;
            st.act.pending_revision = act_meta.revision;
            st.act.pending_cursor = act_meta.cursor;
        }
        self.scoped_calls.retire();
        report
    }
}

impl Drop for PortableManagementCore {
    fn drop(&mut self) {
        self.bg_cancel.cancel();
        for task in self
            .bg_tasks
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .drain(..)
        {
            task.cancel();
        }
    }
}

fn subscription_error_reply(work: &SubscriptionOpsWork, error: UiError) -> SubscriptionOpsReply {
    match work {
        SubscriptionOpsWork::RunSubscriptionNow {
            subscription_id,
            request_id,
            ..
        } => SubscriptionOpsReply::RunNowFailed {
            subscription_id: subscription_id.clone(),
            request_id: request_id.clone(),
            error,
        },
        SubscriptionOpsWork::ApplyPaidSync {
            command_id,
            provider,
            ..
        } => SubscriptionOpsReply::PaidSyncApplyFailed {
            command_id: command_id.clone(),
            provider_id: provider.clone(),
            error,
        },
        SubscriptionOpsWork::ListGroupSubscriptions { provider_id, .. }
        | SubscriptionOpsWork::PreviewPaidSync { provider_id, .. }
        | SubscriptionOpsWork::RefreshSubscriptionStats { provider_id, .. } => {
            SubscriptionOpsReply::Failed {
                provider_id: Some(provider_id.clone()),
                error,
            }
        }
        SubscriptionOpsWork::EnsureSubscription { draft, .. } => SubscriptionOpsReply::Failed {
            provider_id: Some(draft.source_provider.clone()),
            error,
        },
        SubscriptionOpsWork::ListProviderGroups { .. }
        | SubscriptionOpsWork::UpdateSubscription { .. }
        | SubscriptionOpsWork::SetSubscriptionEnabled { .. }
        | SubscriptionOpsWork::ListSubscriptionRuns { .. } => SubscriptionOpsReply::Failed {
            provider_id: None,
            error,
        },
    }
}

fn route_error_reply(work: &RouteOpsWork, error: UiError) -> RouteOpsReply {
    let subscription_id = match work {
        RouteOpsWork::SubscribeFeed {
            subscription_id, ..
        }
        | RouteOpsWork::ImportFeed {
            subscription_id, ..
        }
        | RouteOpsWork::RefreshFeed {
            subscription_id, ..
        } => Some(subscription_id.clone()),
        _ => None,
    };
    RouteOpsReply::Failed {
        subscription_id,
        error,
    }
}

fn activity_error_reply(_work: &ActivityWork, error: UiError) -> ActivityReply {
    ActivityReply::Failed { error }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::management_ops::RouteCatalogSnapshot;

    struct FakeTransport {
        kind: ManagementTransportKind,
    }

    impl ManagementTransportExecutor for FakeTransport {
        fn transport_kind(&self) -> ManagementTransportKind {
            self.kind
        }

        fn execute(
            &self,
            request: ManagementTransportRequest,
            _cancel: CancellationToken,
        ) -> BoxFuture<'static, Result<ManagementTransportResponse, UiError>> {
            Box::pin(async move {
                match request {
                    ManagementTransportRequest::Route { work: box_work, .. } => match *box_work {
                        RouteOpsWork::ListRoutes { .. } => Ok(ManagementTransportResponse::Route {
                            reply: Box::new(RouteOpsReply::RoutesLoaded {
                                catalog: RouteCatalogSnapshot::default(),
                                provider_overrides: None,
                                frozen_active_routes: None,
                            }),
                        }),
                        other => Ok(ManagementTransportResponse::Route {
                            reply: Box::new(route_error_reply(
                                &other,
                                UiError::unsupported("stub"),
                            )),
                        }),
                    },
                    ManagementTransportRequest::Subscription { work, .. } => {
                        Ok(ManagementTransportResponse::Subscription {
                            reply: Box::new(subscription_error_reply(
                                &work,
                                UiError::unsupported("stub"),
                            )),
                        })
                    }
                    ManagementTransportRequest::Activity { work, .. } => {
                        Ok(ManagementTransportResponse::Activity {
                            reply: Box::new(activity_error_reply(
                                &work,
                                UiError::unsupported("stub"),
                            )),
                        })
                    }
                }
            })
        }
    }

    #[tokio::test]
    async fn portable_management_core_isolates_sensitive_route_vault_and_drains_via_close_barrier()
    {
        let core = PortableManagementCore::start_host_claim(
            "node-web",
            "ws-1",
            Capabilities {
                local_library: true,
                local_management: true,
                remote_media: false,
                remote_management: true,
                search_ready: true,
            },
        )
        .expect("start host claim core");

        // Enqueue sensitive subscribe feed containing a secret URL token.
        let secret_url = "https://example.invalid/feed?token=top-secret-r3-token";
        core.dispatch_routes(RouteOpsIntent::SubscribeRouteFeed {
            subscription_id: "sub-1".into(),
            url: secret_url.into(),
            first_port: 1080,
            fetch_route: crate::management_ops::RouteChoiceValue::Direct,
        })
        .await
        .expect("dispatch subscribe");

        // Redacted pending_meta MUST NOT expose the secret URL!
        let meta = core.route_pending_meta();
        let meta_dbg = format!("{meta:?}");
        assert!(!meta_dbg.contains("top-secret-r3-token"));
        assert_eq!(meta.entries.len(), 1);
        assert!(meta.entries[0].sensitive);
        assert!(meta.entries[0].privileged);

        // Claim strictly once with privileged token; second claim returns empty!
        let claimed = core.claim_route_work().expect("claim");
        assert_eq!(claimed.len(), 1);
        let task = claimed[0].task;
        assert!(format!("{:?}", claimed[0]).contains("<redacted>"));
        assert!(core.claim_route_work().expect("second claim").is_empty());

        // Complete + acknowledge in one R3 round-trip (non-lease work).
        let dec = core
            .complete_route_work(
                task,
                RouteOpsReply::MutationSucceeded {
                    subscription_id: Some("sub-1".into()),
                },
            )
            .await
            .expect("complete route");
        assert_eq!(dec.admission, rust_state::Admission::Applied);

        // Revoking management capability blocks subsequent writes!
        core.update_capabilities(Capabilities {
            local_library: true,
            local_management: false,
            remote_media: false,
            remote_management: false,
            search_ready: true,
        });
        let denied = core
            .dispatch_routes(RouteOpsIntent::EnableRouteNode {
                node_id: "rn-1".into(),
                enabled: false,
            })
            .await
            .expect_err("write blocked");
        assert_eq!(denied.code, UiErrorCode::PermissionDenied);

        let report = core.close().await;
        assert!(report.is_clean(), "close report: {report:?}");
    }

    #[tokio::test]
    async fn portable_management_core_runs_with_pluggable_transport_executor() {
        let core = PortableManagementCore::start_with_transport(
            "node-worker",
            "ws-worker",
            Capabilities::all(),
            Arc::new(FakeTransport {
                kind: ManagementTransportKind::WebWorkerBridge,
            }),
        )
        .expect("start transport core");
        assert_eq!(
            core.transport_kind(),
            ManagementTransportKind::WebWorkerBridge
        );
        core.dispatch_routes(RouteOpsIntent::LoadRoutes)
            .await
            .expect("load routes");
        let report = core.close().await;
        assert!(report.is_clean());
    }

    #[tokio::test]
    async fn p0_2_p0_4_p1_14_p1_15_portable_management_hardening() {
        use std::sync::atomic::AtomicU64;

        // 1. P0-2: capability ceiling cannot be escalated by update_capabilities, and
        //    revocation is permanent!
        let ro_caps = Capabilities {
            local_library: true,
            local_management: false,
            remote_media: false,
            remote_management: false,
            search_ready: true,
        };
        let core_ro = PortableManagementCore::start_host_claim("node-ro", "ws-ro", ro_caps)
            .expect("start ro core");
        // Caller attempts to widen capabilities above ceiling -> clamped to ro_caps!
        core_ro.update_capabilities(Capabilities::all());
        assert!(!core_ro.can_manage());
        assert!(!core_ro.capabilities().local_management);
        assert!(!core_ro.capabilities().remote_management);
        assert_eq!(
            core_ro
                .dispatch_routes(RouteOpsIntent::EnableRouteNode {
                    node_id: "rn-1".into(),
                    enabled: true,
                })
                .await
                .expect_err("write denied under ceiling")
                .code,
            UiErrorCode::PermissionDenied
        );
        assert!(core_ro.close().await.is_clean());

        // 2. P1-14: RouteOps preserves workspace_id in BOTH HostClaim and transport modes!
        let core_hc = PortableManagementCore::start_host_claim(
            "node-ws",
            "ws-preserved",
            Capabilities::all(),
        )
        .expect("start hc");
        core_hc
            .dispatch_routes(RouteOpsIntent::LoadRoutes)
            .await
            .expect("load routes");
        let claimed = core_hc.claim_route_work().expect("claim route");
        assert_eq!(claimed.len(), 1);
        match claimed[0].payload() {
            RouteOpsWork::ListRoutes { workspace_id, .. } => {
                assert_eq!(workspace_id, "ws-preserved");
            }
            other => panic!("unexpected route work: {other:?}"),
        }
        core_hc
            .complete_route_work(
                claimed[0].task,
                RouteOpsReply::RoutesLoaded {
                    catalog: RouteCatalogSnapshot::default(),
                    provider_overrides: None,
                    frozen_active_routes: None,
                },
            )
            .await
            .expect("complete route");
        // Revocation is permanent even if caller tries update_capabilities(Capabilities::all()).
        core_hc.revoke_authorization();
        core_hc.update_capabilities(Capabilities::all());
        assert!(!core_hc.can_manage());
        assert_eq!(
            core_hc.claim_route_work().expect_err("revoked claim"),
            ClaimError::Unauthorized
        );
        assert!(core_hc.close().await.is_clean());

        // 3. P0-4 & P1-15: Secret transport diagnostics are sanitized to allowlisted static text,
        //    caller-provided paid-sync timestamps are rejected, and expired paid-sync is blocked
        //    before transport execution!
        struct SecretLeakTransport {
            apply_called: Arc<AtomicBool>,
            provider_load_count: Arc<AtomicU64>,
        }
        impl ManagementTransportExecutor for SecretLeakTransport {
            fn transport_kind(&self) -> ManagementTransportKind {
                ManagementTransportKind::WebWorkerBridge
            }
            fn execute(
                &self,
                request: ManagementTransportRequest,
                _cancel: CancellationToken,
            ) -> BoxFuture<'static, Result<ManagementTransportResponse, UiError>> {
                let apply_called = Arc::clone(&self.apply_called);
                let load_count = Arc::clone(&self.provider_load_count);
                Box::pin(async move {
                    match request {
                        ManagementTransportRequest::Subscription { work, .. } => match *work {
                            SubscriptionOpsWork::ListProviderGroups { .. } => {
                                let attempt = load_count.fetch_add(1, Ordering::AcqRel);
                                if attempt == 0 {
                                    Err(UiError {
                                        code: UiErrorCode::Unavailable,
                                        message: "https://secret.example/feed?token=LEAK_ME_123"
                                            .into(),
                                        error_id: Some("token=LEAK_ID_456".into()),
                                        retryable: true,
                                    })
                                } else {
                                    Ok(ManagementTransportResponse::Subscription {
                                        reply: Box::new(
                                            SubscriptionOpsReply::ProviderGroupsLoaded {
                                                node_id: Some("node-tx".into()),
                                                groups: vec![crate::ProviderGroupState {
                                                    provider_id: "prov-1".into(),
                                                    label: "Provider 1".into(),
                                                    plugin_available: true,
                                                    authorized: true,
                                                    unavailable_reason: None,
                                                    total_subscription_count: 0,
                                                    supports_paid_sync: true,
                                                    provider_route_override: None,
                                                    route_ready: true,
                                                    route_unavailable_reason: None,
                                                    accounts: vec![crate::ProviderAccountOption {
                                                        provider: "prov-1".into(),
                                                        account_id: "acc-1".into(),
                                                        label: "Account 1".into(),
                                                        enabled: true,
                                                        credential_ready: true,
                                                    }],
                                                    manifest_metadata: None,
                                                    entries: Vec::new(),
                                                    next_cursor: None,
                                                    has_more: false,
                                                    loading_page: false,
                                                }],
                                            },
                                        ),
                                    })
                                }
                            }
                            SubscriptionOpsWork::PreviewPaidSync {
                                provider_id,
                                account_id,
                                ..
                            } => Ok(ManagementTransportResponse::Subscription {
                                reply: Box::new(SubscriptionOpsReply::PaidSyncPreviewLoaded {
                                    preview: Box::new(crate::PaidSyncPreviewState {
                                        preview_id: "prev-1".into(),
                                        node_id: "node-tx".into(),
                                        workspace_id: "ws-transport".into(),
                                        provider: provider_id,
                                        account_id,
                                        batch_id: "batch-1".into(),
                                        rule_version: 1,
                                        created_at_ms: 900,
                                        expires_at_ms: 2_000,
                                        complete: true,
                                        is_expired: false,
                                        can_apply_pause_missing: true,
                                        incomplete_reason: None,
                                        indeterminate_count: 0,
                                        warnings: Vec::new(),
                                        items: Vec::new(),
                                        added_count: 1,
                                        existing_count: 0,
                                        conflict_count: 0,
                                        may_pause_count: 0,
                                        last_receipt: None,
                                    }),
                                    sampled_unix_ms: Some(1_000),
                                }),
                            }),
                            SubscriptionOpsWork::ApplyPaidSync { .. } => {
                                apply_called.store(true, Ordering::Release);
                                Err(UiError::new(
                                    UiErrorCode::Internal,
                                    "should not execute expired apply",
                                ))
                            }
                            _ => Err(UiError::unsupported("unused")),
                        },
                        ManagementTransportRequest::Route { work, .. } => match *work {
                            RouteOpsWork::ListRoutes { workspace_id, .. } => {
                                assert_eq!(workspace_id, "ws-transport");
                                Ok(ManagementTransportResponse::Route {
                                    reply: Box::new(RouteOpsReply::RoutesLoaded {
                                        catalog: RouteCatalogSnapshot {
                                            failure: Some(
                                                "raw https://secret.invalid?token=ABC".into(),
                                            ),
                                            ..RouteCatalogSnapshot::default()
                                        },
                                        provider_overrides: None,
                                        frozen_active_routes: None,
                                    }),
                                })
                            }
                            _ => Err(UiError::unsupported("unused")),
                        },
                        ManagementTransportRequest::Activity { .. } => {
                            Err(UiError::unsupported("unused"))
                        }
                    }
                })
            }
        }

        let clock_ms = Arc::new(AtomicU64::new(1_000));
        let clock_ref = Arc::clone(&clock_ms);
        let apply_called = Arc::new(AtomicBool::new(false));
        let core_tx = PortableManagementCore::start_with_transport_and_clock(
            "node-tx",
            "ws-transport",
            Capabilities::all(),
            Arc::new(SecretLeakTransport {
                apply_called: Arc::clone(&apply_called),
                provider_load_count: Arc::new(AtomicU64::new(0)),
            }),
            Arc::new(move || Some(clock_ref.load(Ordering::Acquire))),
        )
        .expect("start transport core");

        // Trigger secret error on subscription load & verify ZERO secret leakage in snapshot!
        core_tx
            .dispatch_subscriptions(SubscriptionOpsIntent::LoadProviderGroups)
            .await
            .expect("load providers");
        core_tx
            .dispatch_routes(RouteOpsIntent::LoadRoutes)
            .await
            .expect("load routes");

        // Wait deterministically for both replies to appear in snapshot!
        let mut states = core_tx.states();
        let snap = weft_core::timeout(std::time::Duration::from_secs(2), async {
            while let Some(Ok(s)) = states.next().await {
                if s.subscriptions.last_error.is_some() && s.routes.catalog.failure.is_some() {
                    return s;
                }
            }
            panic!("states stream closed early");
        })
        .await
        .expect("wait sanitized errors");
        let snap_json = serde_json::to_string(&snap).unwrap();
        assert!(
            !snap_json.contains("LEAK_ME_123"),
            "leaked error message: {snap_json}"
        );
        assert!(
            !snap_json.contains("LEAK_ID_456"),
            "leaked error_id: {snap_json}"
        );
        assert!(
            !snap_json.contains("secret.invalid"),
            "leaked route failure: {snap_json}"
        );
        assert_eq!(
            snap.subscriptions.last_error.as_ref().unwrap().error_id,
            None
        );

        // Load provider group so paid-sync preview can be requested.
        core_tx
            .dispatch_subscriptions(SubscriptionOpsIntent::LoadProviderGroups)
            .await
            .expect("load provider groups");
        let mut states_groups = core_tx.states();
        weft_core::timeout(std::time::Duration::from_secs(2), async {
            while let Some(Ok(s)) = states_groups.next().await {
                if s.subscriptions
                    .groups
                    .iter()
                    .any(|g| g.provider_id == "prov-1")
                {
                    return;
                }
            }
        })
        .await
        .expect("groups loaded");

        // Request paid-sync preview (expires_at_ms = 2_000).
        core_tx
            .dispatch_subscriptions(SubscriptionOpsIntent::RequestPaidSyncPreview {
                provider_id: "prov-1".into(),
                account_id: "acc-1".into(),
                route: crate::management_ops::RouteChoiceValue::Direct,
            })
            .await
            .expect("preview");
        let mut states2 = core_tx.states();
        weft_core::timeout(std::time::Duration::from_secs(2), async {
            while let Some(Ok(s)) = states2.next().await {
                if s.subscriptions.paid_sync_preview.is_some() {
                    return;
                }
            }
        })
        .await
        .expect("preview ready");

        // Caller-provided `sampled_unix_ms: Some(1_000)` MUST be rejected (P1-15)!
        let forged_ts_err = core_tx
            .dispatch_subscriptions(SubscriptionOpsIntent::ConfirmApplyPaidSync {
                command_id: "cmd-forged".into(),
                preview_id: "prev-1".into(),
                account_id: "acc-1".into(),
                pause_missing: false,
                sampled_unix_ms: Some(1_000),
            })
            .await
            .expect_err("caller timestamp rejected");
        assert_eq!(forged_ts_err.code, UiErrorCode::InvalidArgument);

        // Advance trusted clock past expiry (2_500 >= 2_000) and dispatch with None ->
        // MUST NOT execute transport ApplyPaidSync!
        clock_ms.store(2_500, Ordering::Release);
        core_tx
            .dispatch_subscriptions(SubscriptionOpsIntent::ConfirmApplyPaidSync {
                command_id: "cmd-expired".into(),
                preview_id: "prev-1".into(),
                account_id: "acc-1".into(),
                pause_missing: false,
                sampled_unix_ms: None,
            })
            .await
            .expect("dispatch expired confirm");
        assert!(!apply_called.load(Ordering::Acquire));

        assert!(core_tx.close().await.is_clean());
    }
}
