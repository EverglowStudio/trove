//! `SubscriptionOps` state machine:
//! provider-grouped subscriptions (union of available plugins & existing sources),
//! per-group cursor pagination, capability-driven draft validation, inline schedule toggle,
//! `RunNow` (`request_id` vs `run_command_id` with Accepted/Reused/Deferred/Rejected/Cancelled
//! and strict separation of disable-schedule / withdraw-pending / cancel-running),
//! and `PaidSyncPreviewState` rejecting expired previews & forbidding disabling missing
//! items when `complete == false`.

use super::activity::JobObservationKey;
use super::routes::{EffectiveRouteDisplay, RouteChoiceValue};
use crate::error::UiError;
use rust_state::{Context, Feature, Input, TaskId};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use trove_core::library::{
    catalog::{SubscriptionConfig, SubscriptionDraft},
    views::ProviderManifestMetadata,
};

/// Canonical job observation namespace for Trove management jobs (Wave 3B P0 #5).
pub const CANONICAL_OBSERVATION_NAMESPACE: &str = "trove";

/// Account option scoped strictly to one provider group (C01: no cross-group leakage).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderAccountOption {
    pub account_id: String,
    pub provider: String,
    pub label: String,
    pub enabled: bool,
    pub credential_ready: bool,
}

/// Settled historical run summary retained even while a subsequent run is in progress (C01, C02, F04).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SettledRunSummary {
    pub command_id: String,
    pub started_at_ms: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_at_ms: Option<i64>,
    pub state: String,
    pub published: u64,
    pub failed: u64,
    pub skipped: u64,
    /// Per-run projection quarantine count (`KIND_SUBSCRIPTION_PROJECTION_QUARANTINE`),
    /// strictly distinct from discovery skips and subscription-level `settled_quarantine_count`.
    pub projection_quarantined: u64,
    /// Per-run discovery targets skipped because they were already quarantined (`SkipReason::Quarantined`).
    #[serde(default)]
    pub discovery_quarantined_skips: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub diagnostic_label: Option<String>,
}

/// Lightweight live progress mirrored from shared `ActivitySession` onto a subscription row
/// without ever writing back into persisted subscription config (F04).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubscriptionLiveProgress {
    pub run_command_id: String,
    pub phase: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub percent: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rate_per_sec: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub eta_seconds: Option<u64>,
    pub stale: bool,
}

/// Maximum bounded follow-up stats refresh attempts when projection lags behind run settlement (C01/F04).
const MAX_SETTLEMENT_REFRESH_ATTEMPTS: u32 = 8;

/// State of a `RunSubscriptionNow` request distinguishing `request_id` from `run_command_id` (C02).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case", deny_unknown_fields)]
pub enum RunNowState {
    Pending {
        request_id: String,
    },
    Accepted {
        request_id: String,
        run_command_id: String,
    },
    Reused {
        request_id: String,
        run_command_id: String,
    },
    Deferred {
        request_id: String,
        reason: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        blocking_run_id: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        earliest_at_ms: Option<i64>,
        pending_wakeup: bool,
        /// Server-returned original pending wakeup `command_id` when a duplicate RunNow click
        /// coalesces onto an already-pending deferred check (C02).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pending_request_id: Option<String>,
    },
    Rejected {
        request_id: String,
        reason: String,
    },
    Cancelled {
        request_id: String,
    },
    UnknownAwaitingReconcile {
        request_id: String,
    },
}

impl RunNowState {
    pub fn request_id(&self) -> &str {
        match self {
            Self::Pending { request_id }
            | Self::Accepted { request_id, .. }
            | Self::Reused { request_id, .. }
            | Self::Deferred { request_id, .. }
            | Self::Rejected { request_id, .. }
            | Self::Cancelled { request_id }
            | Self::UnknownAwaitingReconcile { request_id } => request_id,
        }
    }

    /// Authoritative pending wakeup request ID eligible for withdraw or auto-wakeup query (C02).
    pub fn pending_request_id(&self) -> Option<&str> {
        match self {
            Self::Pending { request_id } => Some(request_id.as_str()),
            Self::Deferred {
                request_id,
                pending_wakeup,
                pending_request_id,
                ..
            } => pending_request_id
                .as_deref()
                .filter(|id| !id.trim().is_empty())
                .or_else(|| pending_wakeup.then_some(request_id.as_str())),
            _ => None,
        }
    }

    /// Whether withdrawing this pending RunNow wakeup is permitted (C02).
    /// NEVER allowed once the run is already accepted/reused/running!
    pub fn can_withdraw_pending(&self) -> bool {
        self.pending_request_id().is_some()
    }

    pub fn run_command_id(&self) -> Option<&str> {
        match self {
            Self::Accepted { run_command_id, .. } | Self::Reused { run_command_id, .. } => {
                Some(run_command_id.as_str())
            }
            _ => None,
        }
    }
}

/// One subscription row combining the four §08 authoritative data planes cleanly.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubscriptionRowState {
    pub subscription_id: String,
    #[serde(with = "crate::u64_decimal_serde")]
    pub revision: u64,
    /// Plane 1: Persisted config (`SubscriptionDraft`), or local unsaved edits while `draft_dirty`.
    pub draft: SubscriptionDraft,
    /// True when local unsaved config edits are active on `draft` (OCC protection against refresh).
    #[serde(default)]
    pub draft_dirty: bool,
    /// Original server revision from which a dirty `draft` was forked for OCC.
    #[serde(
        default,
        with = "crate::opt_u64_decimal_serde",
        skip_serializing_if = "Option::is_none"
    )]
    pub draft_base_revision: Option<u64>,
    /// True when a newer server revision was observed while `draft_dirty` is true.
    #[serde(default)]
    pub draft_conflict: bool,
    /// Latest server revision observed on refreshes (may exceed `draft_base_revision` while dirty).
    #[serde(
        default,
        with = "crate::opt_u64_decimal_serde",
        skip_serializing_if = "Option::is_none"
    )]
    pub server_revision: Option<u64>,
    /// Plane 2: Server schedule & next-run effective route.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_check_at_ms: Option<i64>,
    /// Canonical next scheduled run timestamp (mirrors `next_check_at_ms` for UI callers).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_run_at_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blocked_reason: Option<String>,
    pub effective_route: EffectiveRouteDisplay,
    /// Plane 3: Live in-flight execution & frozen active route.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_run_command_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_route_choice: Option<RouteChoiceValue>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub live_progress: Option<SubscriptionLiveProgress>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_now: Option<RunNowState>,
    /// Rust-computed eligibility flag for withdrawing a pending RunNow wakeup (Wave 3B P0 #5).
    #[serde(default)]
    pub can_withdraw_pending: bool,
    /// Rust-computed eligibility flag for explicitly cancelling an active running job (Wave 3B P0 #5).
    #[serde(default)]
    pub can_cancel_active_job: bool,
    /// Authoritative shared observation key using canonical namespace `"trove"` when a run is active.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observation_key: Option<JobObservationKey>,
    /// Plane 4: Most recent settled run summary (`None` = "No runs yet"; preserved across active runs!).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_settled_run: Option<SettledRunSummary>,
    pub settled_quarantine_count: u64,
    /// Terminal run command ID still awaiting `summary.last_settled_run` catch-up (C01/F04).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub settlement_reconciliation_pending_run_id: Option<String>,
    /// True when bounded settlement follow-up retries exhausted while `summary.last_settled_run`
    /// still lagged behind `settlement_reconciliation_pending_run_id` (never falsely settles old batch).
    #[serde(default)]
    pub settlement_reconciliation_lagging: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub run_history: Vec<SettledRunSummary>,
}

/// One provider group combining available plugins and existing subscription sources (C01).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderGroupState {
    pub provider_id: String,
    pub label: String,
    pub plugin_available: bool,
    pub authorized: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unavailable_reason: Option<String>,
    pub total_subscription_count: u64,
    pub supports_paid_sync: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_route_override: Option<RouteChoiceValue>,
    pub route_ready: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub route_unavailable_reason: Option<String>,
    pub accounts: Vec<ProviderAccountOption>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub manifest_metadata: Option<ProviderManifestMetadata>,
    /// Per-group cursor-paginated subscriptions (never flattened into a single page!).
    pub entries: Vec<SubscriptionRowState>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
    pub has_more: bool,
    pub loading_page: bool,
}

impl ProviderGroupState {
    pub fn can_add_subscription(&self) -> bool {
        self.plugin_available && self.authorized
    }
}

/// Classification of one item inside a `PaidSyncPreviewState` (C03).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PaidSyncItemStatus {
    Added,
    Existing,
    Conflict,
    MayPause,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PaidSyncPreviewItemState {
    pub target_key: String,
    pub display_name: String,
    pub status: PaidSyncItemStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub existing_subscription_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub conflict_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at_ms: Option<i64>,
    pub paid: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan_label: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PaidSyncReconcileOutcome {
    Created,
    Reused,
    Paused,
    Conflict,
    SkippedIncomplete,
    SkippedPolicy,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PaidSyncReconcileItemState {
    pub target_key: String,
    pub outcome: PaidSyncReconcileOutcome,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subscription_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PaidSyncApplyReceiptState {
    pub command_id: String,
    pub preview_id: String,
    pub complete: bool,
    pub pause_missing: bool,
    pub duplicate: bool,
    pub created_count: u64,
    pub reused_count: u64,
    pub paused_count: u64,
    pub conflict_count: u64,
    pub items: Vec<PaidSyncReconcileItemState>,
}

/// Persisted read-only paid-subscription sync preview enforcing expiry & completeness safety (C03).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PaidSyncPreviewState {
    pub preview_id: String,
    pub node_id: String,
    pub workspace_id: String,
    pub provider: String,
    pub account_id: String,
    pub batch_id: String,
    pub rule_version: u64,
    pub created_at_ms: u64,
    pub expires_at_ms: u64,
    pub complete: bool,
    /// Rust-computed expiry flag evaluated against the authoritative Rust clock (Wave 3B P0 #5).
    #[serde(default)]
    pub is_expired: bool,
    /// Rust-computed eligibility for `pause_missing`: strictly `complete && indeterminate_count == 0 && !is_expired` (C03).
    #[serde(default)]
    pub can_apply_pause_missing: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub incomplete_reason: Option<String>,
    /// Number of remote inventory entries whose paid/ownership state could not be determined (C03).
    #[serde(default)]
    pub indeterminate_count: u64,
    /// Structured warnings reported by the paid-subscription preview analyzer (C03).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
    pub items: Vec<PaidSyncPreviewItemState>,
    pub added_count: u64,
    pub existing_count: u64,
    pub conflict_count: u64,
    pub may_pause_count: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_receipt: Option<PaidSyncApplyReceiptState>,
}

impl PaidSyncPreviewState {
    pub fn is_expired(&self, now_ms: u64) -> bool {
        now_ms >= self.expires_at_ms
    }

    /// Validate whether applying this preview with `pause_missing` is permitted at `now_ms` (C03).
    pub fn validate_apply(&self, now_ms: u64, pause_missing: bool) -> Result<(), UiError> {
        if self.is_expired(now_ms) {
            return Err(UiError::failed_precondition(
                "paid subscription preview expired; fetch a fresh preview",
            ));
        }
        if pause_missing && (!self.complete || self.indeterminate_count > 0) {
            return Err(UiError::failed_precondition(
                "cannot pause missing subscriptions from an incomplete or indeterminate paid-sync preview",
            ));
        }
        Ok(())
    }
}

/// Validate a capability-driven subscription draft strictly within its owning `ProviderGroupState`.
pub fn validate_subscription_draft(
    group: &ProviderGroupState,
    draft: &SubscriptionDraft,
) -> Result<(), UiError> {
    if !group.plugin_available {
        return Err(UiError::failed_precondition(format!(
            "provider `{}` plugin is unavailable",
            group.provider_id
        )));
    }
    if !group.authorized {
        return Err(UiError::permission_denied(format!(
            "provider `{}` is not authorized",
            group.provider_id
        )));
    }
    if draft.source_provider != group.provider_id {
        return Err(UiError::invalid_argument(format!(
            "draft provider `{}` does not match group `{}`",
            draft.source_provider, group.provider_id
        )));
    }
    draft.validate().map_err(UiError::from)?;

    if let Some(account_id) = &draft.config.account_ref {
        let Some(acct) = group.accounts.iter().find(|a| a.account_id == *account_id) else {
            return Err(UiError::invalid_argument(
                "selected account does not belong to this provider group",
            ));
        };
        if !acct.enabled {
            return Err(UiError::failed_precondition("selected account is disabled"));
        }
    }

    if let Some(meta) = &group.manifest_metadata {
        meta.validate_subscription_config(draft.kind, &draft.external_id.value, &draft.config)
            .map_err(UiError::from)?;
    }

    Ok(())
}

/// Snapshot emitted by `SubscriptionOps`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubscriptionOpsSnapshot {
    pub node_id: String,
    pub workspace_id: String,
    pub groups: Vec<ProviderGroupState>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub paid_sync_preview: Option<PaidSyncPreviewState>,
    /// Most recent paid-sync apply receipt, retained even if the preview dialog was dismissed (P1-21).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_paid_sync_receipt: Option<PaidSyncApplyReceiptState>,
    /// Active non-replaceable `ApplyPaidSync` command IDs currently in flight (P1-21).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub in_flight_paid_sync_applies: Vec<String>,
    pub loading_groups: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<UiError>,
    pub closed: bool,
}

/// Intents driving `SubscriptionOps`.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum SubscriptionOpsIntent {
    /// Update authoritative executor `node_id` resolved from connected management backend (Wave 3B P1 #7).
    SetNodeId {
        node_id: String,
    },
    LoadProviderGroups,
    LoadGroupPage {
        provider_id: String,
        reset: bool,
    },
    CreateSubscription {
        command_id: String,
        provider_id: String,
        draft: Box<SubscriptionDraft>,
    },
    /// Record local unsaved configuration edits against the row's current base revision.
    /// Prevents settlement or page refreshes from advancing `revision` and defeating OCC!
    EditSubscriptionDraft {
        subscription_id: String,
        draft: Box<SubscriptionDraft>,
    },
    /// Discard local unsaved configuration edits and restore the latest clean server draft/revision.
    DiscardSubscriptionDraft {
        subscription_id: String,
    },
    UpdateSubscription {
        command_id: String,
        provider_id: String,
        subscription_id: String,
        #[serde(with = "crate::u64_decimal_serde")]
        expected_revision: u64,
        config: Box<SubscriptionConfig>,
    },
    /// Inline enable/disable toggle: controls future scheduling ONLY (never cancels a running job!).
    ToggleEnabled {
        command_id: String,
        subscription_id: String,
        enabled: bool,
        clear_credential_pause: bool,
    },
    /// Trigger an explicit RunNow request, deduplicating pending clicks by `request_id` (C02).
    RunNow {
        request_id: String,
        subscription_id: String,
        #[serde(with = "crate::u64_decimal_serde")]
        expected_revision: u64,
        defer: bool,
    },
    /// Withdraw a STILL-PENDING RunNow wakeup request (NEVER cancels a running job!).
    WithdrawPendingRunNow {
        subscription_id: String,
        request_id: String,
        #[serde(with = "crate::u64_decimal_serde")]
        expected_revision: u64,
    },
    /// Reconcile any `Pending` / `UnknownAwaitingReconcile` RunNow requests after reconnect.
    ConnectionInterrupted {
        reason: String,
    },
    ReconcileRunNow,
    /// Mirror live progress from shared `ActivitySession` without modifying config or settled history (F04).
    /// When `settled == true`, clears transient active RunNow & cancel controls ONLY when
    /// `run_command_id` matches the subscription's current active run (ignoring late settlements
    /// for older superseded runs).
    SyncLiveProgress {
        subscription_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        run_command_id: Option<String>,
        progress: Option<SubscriptionLiveProgress>,
        #[serde(default)]
        settled: bool,
    },
    /// Request read-only paid-subscription inventory preview (C03).
    RequestPaidSyncPreview {
        provider_id: String,
        account_id: String,
        route: RouteChoiceValue,
    },
    /// Confirm applying the active `PaidSyncPreviewState` bound explicitly to
    /// `preview_id` and `account_id` (rejects mismatch, expired, or incomplete+pause_missing, P1-21).
    ConfirmApplyPaidSync {
        /// The SDK overwrites this with its own fresh sample before dispatch.
        #[serde(default)]
        sampled_unix_ms: Option<u64>,
        command_id: String,
        preview_id: String,
        account_id: String,
        pause_missing: bool,
    },
    /// Internal clock input for a particular preview. Hosts may not inject it.
    PreviewClock {
        preview_id: String,
        expires_at_ms: u64,
        sampled_unix_ms: Option<u64>,
    },
    CancelPaidSyncPreview,
    LoadSubscriptionRuns {
        subscription_id: String,
    },
    Close,
}

/// Asynchronous work emitted by `SubscriptionOps`.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum SubscriptionOpsWork {
    ListProviderGroups {
        node_id: String,
        workspace_id: String,
    },
    ListGroupSubscriptions {
        node_id: String,
        workspace_id: String,
        provider_id: String,
        after: String,
        limit: u32,
    },
    EnsureSubscription {
        command_id: String,
        workspace_id: String,
        draft: Box<SubscriptionDraft>,
    },
    UpdateSubscription {
        command_id: String,
        workspace_id: String,
        subscription_id: String,
        #[serde(with = "crate::u64_decimal_serde")]
        expected_revision: u64,
        config: Box<SubscriptionConfig>,
    },
    SetSubscriptionEnabled {
        command_id: String,
        workspace_id: String,
        subscription_id: String,
        enabled: bool,
        clear_credential_pause: bool,
    },
    RunSubscriptionNow {
        request_id: String,
        workspace_id: String,
        subscription_id: String,
        #[serde(with = "crate::u64_decimal_serde")]
        expected_revision: u64,
        defer: bool,
        query: bool,
        cancel: bool,
    },
    PreviewPaidSync {
        workspace_id: String,
        provider_id: String,
        account_id: String,
        route: RouteChoiceValue,
    },
    ApplyPaidSync {
        expires_at_ms: u64,
        command_id: String,
        preview_id: String,
        node_id: String,
        workspace_id: String,
        provider: String,
        account_id: String,
        batch_id: String,
        rule_version: u64,
        pause_missing: bool,
        expect_complete: bool,
    },
    ListSubscriptionRuns {
        workspace_id: String,
        subscription_id: String,
    },
    /// Targeted Plane 2/4 stats refresh triggered when a subscription's live run settles so
    /// final counts and next scheduled run update in place without overwriting Plane 1 config (F04).
    RefreshSubscriptionStats {
        node_id: String,
        workspace_id: String,
        provider_id: String,
        subscription_id: String,
        /// Terminal `run_command_id` whose durable projection/settlement is awaited (C01/F04).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        target_run_command_id: Option<String>,
        /// Zero-based follow-up attempt counter when durable projection lags behind live settlement.
        #[serde(default)]
        attempt: u32,
    },
}

impl std::fmt::Debug for SubscriptionOpsIntent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::SetNodeId { node_id } => f
                .debug_struct("SetNodeId")
                .field("node_id", node_id)
                .finish(),
            Self::LoadProviderGroups => f.write_str("LoadProviderGroups"),
            Self::LoadGroupPage { provider_id, reset } => f
                .debug_struct("LoadGroupPage")
                .field("provider_id", provider_id)
                .field("reset", reset)
                .finish(),
            Self::CreateSubscription {
                command_id,
                provider_id,
                ..
            } => f
                .debug_struct("CreateSubscription")
                .field("command_id", command_id)
                .field("provider_id", provider_id)
                .field("draft", &"<redacted>")
                .finish(),
            Self::EditSubscriptionDraft {
                subscription_id, ..
            } => f
                .debug_struct("EditSubscriptionDraft")
                .field("subscription_id", subscription_id)
                .field("draft", &"<redacted>")
                .finish(),
            Self::DiscardSubscriptionDraft { subscription_id } => f
                .debug_struct("DiscardSubscriptionDraft")
                .field("subscription_id", subscription_id)
                .finish(),
            Self::UpdateSubscription {
                command_id,
                provider_id,
                subscription_id,
                expected_revision,
                ..
            } => f
                .debug_struct("UpdateSubscription")
                .field("command_id", command_id)
                .field("provider_id", provider_id)
                .field("subscription_id", subscription_id)
                .field("expected_revision", expected_revision)
                .field("config", &"<redacted>")
                .finish(),
            Self::ToggleEnabled {
                command_id,
                subscription_id,
                enabled,
                clear_credential_pause,
            } => f
                .debug_struct("ToggleEnabled")
                .field("command_id", command_id)
                .field("subscription_id", subscription_id)
                .field("enabled", enabled)
                .field("clear_credential_pause", clear_credential_pause)
                .finish(),
            Self::RunNow {
                request_id,
                subscription_id,
                expected_revision,
                defer,
            } => f
                .debug_struct("RunNow")
                .field("request_id", request_id)
                .field("subscription_id", subscription_id)
                .field("expected_revision", expected_revision)
                .field("defer", defer)
                .finish(),
            Self::WithdrawPendingRunNow {
                subscription_id,
                request_id,
                expected_revision,
            } => f
                .debug_struct("WithdrawPendingRunNow")
                .field("subscription_id", subscription_id)
                .field("request_id", request_id)
                .field("expected_revision", expected_revision)
                .finish(),
            Self::ConnectionInterrupted { reason } => f
                .debug_struct("ConnectionInterrupted")
                .field("reason", reason)
                .finish(),
            Self::ReconcileRunNow => f.write_str("ReconcileRunNow"),
            Self::SyncLiveProgress {
                subscription_id,
                run_command_id,
                settled,
                ..
            } => f
                .debug_struct("SyncLiveProgress")
                .field("subscription_id", subscription_id)
                .field("run_command_id", run_command_id)
                .field("settled", settled)
                .finish(),
            Self::RequestPaidSyncPreview {
                provider_id,
                account_id,
                route,
            } => f
                .debug_struct("RequestPaidSyncPreview")
                .field("provider_id", provider_id)
                .field("account_id", account_id)
                .field("route", route)
                .finish(),
            Self::ConfirmApplyPaidSync {
                sampled_unix_ms,
                command_id,
                preview_id,
                account_id,
                pause_missing,
            } => f
                .debug_struct("ConfirmApplyPaidSync")
                .field("sampled_unix_ms", sampled_unix_ms)
                .field("command_id", command_id)
                .field("preview_id", preview_id)
                .field("account_id", account_id)
                .field("pause_missing", pause_missing)
                .finish(),
            Self::PreviewClock {
                preview_id,
                expires_at_ms,
                sampled_unix_ms,
            } => f
                .debug_struct("PreviewClock")
                .field("preview_id", preview_id)
                .field("expires_at_ms", expires_at_ms)
                .field("sampled_unix_ms", sampled_unix_ms)
                .finish(),
            Self::CancelPaidSyncPreview => f.write_str("CancelPaidSyncPreview"),
            Self::LoadSubscriptionRuns { subscription_id } => f
                .debug_struct("LoadSubscriptionRuns")
                .field("subscription_id", subscription_id)
                .finish(),
            Self::Close => f.write_str("Close"),
        }
    }
}

impl std::fmt::Debug for SubscriptionOpsWork {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ListProviderGroups {
                node_id,
                workspace_id,
            } => f
                .debug_struct("ListProviderGroups")
                .field("node_id", node_id)
                .field("workspace_id", workspace_id)
                .finish(),
            Self::ListGroupSubscriptions {
                node_id,
                workspace_id,
                provider_id,
                after,
                limit,
            } => f
                .debug_struct("ListGroupSubscriptions")
                .field("node_id", node_id)
                .field("workspace_id", workspace_id)
                .field("provider_id", provider_id)
                .field("after", after)
                .field("limit", limit)
                .finish(),
            Self::EnsureSubscription {
                command_id,
                workspace_id,
                draft,
            } => f
                .debug_struct("EnsureSubscription")
                .field("command_id", command_id)
                .field("workspace_id", workspace_id)
                .field("provider_id", &draft.source_provider)
                .field("draft", &"<redacted>")
                .finish(),
            Self::UpdateSubscription {
                command_id,
                workspace_id,
                subscription_id,
                expected_revision,
                ..
            } => f
                .debug_struct("UpdateSubscription")
                .field("command_id", command_id)
                .field("workspace_id", workspace_id)
                .field("subscription_id", subscription_id)
                .field("expected_revision", expected_revision)
                .field("config", &"<redacted>")
                .finish(),
            Self::SetSubscriptionEnabled {
                command_id,
                workspace_id,
                subscription_id,
                enabled,
                clear_credential_pause,
            } => f
                .debug_struct("SetSubscriptionEnabled")
                .field("command_id", command_id)
                .field("workspace_id", workspace_id)
                .field("subscription_id", subscription_id)
                .field("enabled", enabled)
                .field("clear_credential_pause", clear_credential_pause)
                .finish(),
            Self::RunSubscriptionNow {
                request_id,
                workspace_id,
                subscription_id,
                expected_revision,
                defer,
                query,
                cancel,
            } => f
                .debug_struct("RunSubscriptionNow")
                .field("request_id", request_id)
                .field("workspace_id", workspace_id)
                .field("subscription_id", subscription_id)
                .field("expected_revision", expected_revision)
                .field("defer", defer)
                .field("query", query)
                .field("cancel", cancel)
                .finish(),
            Self::PreviewPaidSync {
                workspace_id,
                provider_id,
                account_id,
                route,
            } => f
                .debug_struct("PreviewPaidSync")
                .field("workspace_id", workspace_id)
                .field("provider_id", provider_id)
                .field("account_id", account_id)
                .field("route", route)
                .finish(),
            Self::ApplyPaidSync {
                expires_at_ms,
                command_id,
                preview_id,
                node_id,
                workspace_id,
                provider,
                account_id,
                batch_id,
                rule_version,
                pause_missing,
                expect_complete,
            } => f
                .debug_struct("ApplyPaidSync")
                .field("expires_at_ms", expires_at_ms)
                .field("command_id", command_id)
                .field("preview_id", preview_id)
                .field("node_id", node_id)
                .field("workspace_id", workspace_id)
                .field("provider", provider)
                .field("account_id", account_id)
                .field("batch_id", batch_id)
                .field("rule_version", rule_version)
                .field("pause_missing", pause_missing)
                .field("expect_complete", expect_complete)
                .finish(),
            Self::ListSubscriptionRuns {
                workspace_id,
                subscription_id,
            } => f
                .debug_struct("ListSubscriptionRuns")
                .field("workspace_id", workspace_id)
                .field("subscription_id", subscription_id)
                .finish(),
            Self::RefreshSubscriptionStats {
                node_id,
                workspace_id,
                provider_id,
                subscription_id,
                target_run_command_id,
                attempt,
            } => f
                .debug_struct("RefreshSubscriptionStats")
                .field("node_id", node_id)
                .field("workspace_id", workspace_id)
                .field("provider_id", provider_id)
                .field("subscription_id", subscription_id)
                .field("target_run_command_id", target_run_command_id)
                .field("attempt", attempt)
                .finish(),
        }
    }
}

/// Replies returned to `SubscriptionOps`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum SubscriptionOpsReply {
    ProviderGroupsLoaded {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        node_id: Option<String>,
        groups: Vec<ProviderGroupState>,
    },
    GroupPageLoaded {
        provider_id: String,
        entries: Vec<SubscriptionRowState>,
        next_cursor: Option<String>,
        append: bool,
    },
    SubscriptionUpserted {
        entry: Box<SubscriptionRowState>,
    },
    RunNowReceipt {
        subscription_id: String,
        state: RunNowState,
    },
    RunNowUnknown {
        subscription_id: String,
        request_id: String,
    },
    RunNowFailed {
        subscription_id: String,
        request_id: String,
        error: UiError,
    },
    PaidSyncPreviewLoaded {
        sampled_unix_ms: Option<u64>,
        preview: Box<PaidSyncPreviewState>,
    },
    PaidSyncApplied {
        receipt: Box<PaidSyncApplyReceiptState>,
    },
    /// The driver sampled again immediately before starting the RPC.
    /// No external write was sent for this command.
    PaidSyncExpiredBeforeSend {
        command_id: String,
        preview_id: String,
        expires_at_ms: u64,
        rule_version: u64,
        sampled_unix_ms: Option<u64>,
    },
    PaidSyncApplyFailed {
        command_id: String,
        provider_id: String,
        error: UiError,
    },
    SubscriptionRunsLoaded {
        subscription_id: String,
        runs: Vec<SettledRunSummary>,
    },
    /// Targeted Plane 2/4 refresh result updating settled run summary, quarantine counts,
    /// history, and next run schedule in place without touching Plane 1 `draft` config (F04).
    SubscriptionStatsRefreshed {
        subscription_id: String,
        #[serde(
            default,
            with = "crate::opt_u64_decimal_serde",
            skip_serializing_if = "Option::is_none"
        )]
        revision: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        draft: Option<Box<SubscriptionDraft>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        next_check_at_ms: Option<i64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        blocked_reason: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        last_settled_run: Option<SettledRunSummary>,
        settled_quarantine_count: u64,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        run_history: Vec<SettledRunSummary>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        active_run_command_id: Option<String>,
    },
    Failed {
        provider_id: Option<String>,
        error: UiError,
    },
}

/// Business facts emitted by `SubscriptionOps`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum SubscriptionOpsFact {
    /// Emitted when `RunNow` returns `Accepted` or `Reused` with a concrete `run_command_id`
    /// so the UI can attach a shared `ActivitySession` observer!
    RunNowLinkedToJob {
        subscription_id: String,
        request_id: String,
        run_command_id: String,
        reused: bool,
    },
    RunNowPendingDeduplicated {
        subscription_id: String,
        existing_request_id: String,
    },
    ValidationRejected {
        reason: String,
    },
    PaidSyncRejected {
        reason: String,
    },
    /// Emitted when targeted final-stats refresh updates Plane 2/4 on a settled subscription row.
    SubscriptionStatsSettled {
        subscription_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        command_id: Option<String>,
    },
    /// Emitted when bounded follow-up retries exhaust while durable `summary.last_settled_run`
    /// still lags behind `expected_run_command_id` so UI never falsely displays an older batch as settled.
    SettlementReconciliationLagging {
        subscription_id: String,
        expected_run_command_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        observed_settled_command_id: Option<String>,
    },
    Closed,
}

/// Allowlisted metric categories for `SubscriptionOps`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SubscriptionOpsMetric {
    GroupsLoaded,
    SubscriptionMutated,
    RunNowDispatched,
    PaidSyncApplied,
}

/// Dedicated RunNow tracking entry stored independently of paginated subscription rows (P1-20).
#[derive(Clone, Debug, PartialEq, Eq)]
struct TrackedRunNow {
    request_id: String,
    expected_revision: u64,
    state: RunNowState,
    active_task: Option<TaskId>,
    withdraw_task: Option<TaskId>,
    /// Prior deferred pending wakeup preserved if a duplicate RunNow click errors/times out (C02).
    preserved_deferred: Option<RunNowState>,
}

impl TrackedRunNow {
    fn matches_reply(&self, task_id: TaskId, reply_request_id: &str) -> bool {
        let id_matches = self.request_id == reply_request_id
            || self
                .state
                .pending_request_id()
                .is_some_and(|pid| pid == reply_request_id);
        id_matches && (self.active_task == Some(task_id) || self.withdraw_task == Some(task_id))
    }

    fn is_unresolved(&self) -> bool {
        matches!(
            self.state,
            RunNowState::Pending { .. } | RunNowState::UnknownAwaitingReconcile { .. }
        )
    }
}

#[derive(Clone, Debug, PartialEq)]
struct DirtySubscriptionDraft {
    base_revision: u64,
    clean_draft: SubscriptionDraft,
    edited_draft: SubscriptionDraft,
    server_revision: u64,
    draft_conflict: bool,
}

/// Portable `rust-state` feature owning provider-grouped subscription management & paid-sync state.
#[derive(Clone, Debug, PartialEq)]
pub struct SubscriptionOps {
    node_id: String,
    workspace_id: String,
    groups: BTreeMap<String, ProviderGroupState>,
    paid_sync_preview: Option<PaidSyncPreviewState>,
    last_paid_sync_receipt: Option<PaidSyncApplyReceiptState>,
    groups_slot: Option<TaskId>,
    group_page_slots: BTreeMap<String, TaskId>,
    /// Replaceable read-only slot for `PreviewPaidSync` ONLY (NEVER shared with `ApplyPaidSync`, P1-21).
    paid_sync_preview_slot: Option<TaskId>,
    /// Separate non-replaceable in-flight command map for submitted `ApplyPaidSync` writes (P1-21).
    paid_sync_apply_tasks: BTreeMap<String, (String, TaskId)>,
    /// Coalesced per-subscription targeted final-stats refresh slots triggered on run settlement (F04).
    settlement_refresh_slots: BTreeMap<String, TaskId>,
    /// Awaited `(target_run_command_id, attempt)` per subscription when projection lags behind live settlement (C01/F04).
    pending_settlement_targets: BTreeMap<String, (String, u32)>,
    /// Dedicated per-subscription RunNow tracking independent of paginated rows (P1-20).
    run_now_tracker: BTreeMap<String, TrackedRunNow>,
    /// Local unsaved config drafts pinned to their original `base_revision` so settlement/page
    /// refreshes NEVER defeat OCC.
    dirty_drafts: BTreeMap<String, DirtySubscriptionDraft>,
    sampled_unix_ms: Option<u64>,
    loading_groups: bool,
    last_error: Option<UiError>,
    closed: bool,
}

impl SubscriptionOps {
    pub fn new(node_id: impl Into<String>, workspace_id: impl Into<String>) -> Self {
        Self {
            node_id: node_id.into(),
            workspace_id: workspace_id.into(),
            groups: BTreeMap::new(),
            paid_sync_preview: None,
            last_paid_sync_receipt: None,
            groups_slot: None,
            group_page_slots: BTreeMap::new(),
            paid_sync_preview_slot: None,
            paid_sync_apply_tasks: BTreeMap::new(),
            settlement_refresh_slots: BTreeMap::new(),
            pending_settlement_targets: BTreeMap::new(),
            run_now_tracker: BTreeMap::new(),
            dirty_drafts: BTreeMap::new(),
            sampled_unix_ms: None,
            loading_groups: false,
            last_error: None,
            closed: false,
        }
    }

    pub fn group(&self, provider_id: &str) -> Option<&ProviderGroupState> {
        self.groups.get(provider_id)
    }

    /// Inspect tracked RunNow state for a subscription even when its row is not currently paged in.
    pub fn tracked_run_now(&self, subscription_id: &str) -> Option<&RunNowState> {
        self.run_now_tracker.get(subscription_id).map(|t| &t.state)
    }

    /// An elapsed session duration cannot establish the validity of a paid preview.
    fn effective_clock_ms(&self) -> u64 {
        self.sampled_unix_ms.unwrap_or(u64::MAX)
    }

    fn observe_clock(&mut self, sample: Option<u64>) {
        // Never resurrect an expired preview on a wall clock adjustment.
        self.sampled_unix_ms = Some(
            self.sampled_unix_ms
                .unwrap_or_default()
                .max(sample.unwrap_or(u64::MAX)),
        );
    }

    fn apply_tracked_run_now_to_row(&self, row: &mut SubscriptionRowState) {
        if row.next_run_at_ms.is_none() && row.next_check_at_ms.is_some() {
            row.next_run_at_ms = row.next_check_at_ms;
        } else if row.next_check_at_ms.is_none() && row.next_run_at_ms.is_some() {
            row.next_check_at_ms = row.next_run_at_ms;
        }
        if let Some(dirty) = self.dirty_drafts.get(&row.subscription_id) {
            row.draft = dirty.edited_draft.clone();
            row.revision = dirty.base_revision;
            row.draft_dirty = true;
            row.draft_base_revision = Some(dirty.base_revision);
            row.draft_conflict = dirty.draft_conflict;
            row.server_revision = Some(dirty.server_revision);
        } else if row.server_revision.is_none() {
            row.server_revision = Some(row.revision);
        }
        if let Some(tracked) = self.run_now_tracker.get(&row.subscription_id) {
            row.run_now = Some(tracked.state.clone());
            if let Some(run_cmd) = tracked.state.run_command_id()
                && row.active_run_command_id.is_none()
            {
                row.active_run_command_id = Some(run_cmd.to_owned());
            }
        }
        row.can_withdraw_pending = row
            .run_now
            .as_ref()
            .is_some_and(RunNowState::can_withdraw_pending);
        let active_cmd = row
            .active_run_command_id
            .as_deref()
            .or_else(|| row.run_now.as_ref().and_then(RunNowState::run_command_id));
        row.can_cancel_active_job = active_cmd.is_some();
        row.observation_key = active_cmd.map(|cmd| JobObservationKey {
            node_id: self.node_id.clone(),
            workspace_id: self.workspace_id.clone(),
            namespace: CANONICAL_OBSERVATION_NAMESPACE.to_owned(),
            run_command_id: cmd.to_owned(),
        });
    }

    fn find_row_mut(&mut self, subscription_id: &str) -> Option<&mut SubscriptionRowState> {
        for group in self.groups.values_mut() {
            if let Some(row) = group
                .entries
                .iter_mut()
                .find(|r| r.subscription_id == subscription_id)
            {
                return Some(row);
            }
        }
        None
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum SubscriptionOpsExpected {
    Groups,
    GroupPage(String, bool),
    Create(String),
    Update(String),
    Run(String, String),
    Preview {
        workspace: String,
        provider: String,
        account: String,
    },
    Apply {
        expires_at_ms: u64,
        rule_version: u64,
        command: String,
        preview: String,
        provider: String,
        pause_missing: bool,
        complete: bool,
    },
    Runs(String),
    Stats(String, String),
}
impl Feature for SubscriptionOps {
    type ExpectedReply = SubscriptionOpsExpected;

    fn expected(work: &Self::Work) -> Self::ExpectedReply {
        use SubscriptionOpsExpected as E;
        use SubscriptionOpsWork as W;
        match work {
            W::ListProviderGroups { .. } => E::Groups,
            W::ListGroupSubscriptions {
                provider_id, after, ..
            } => E::GroupPage(provider_id.clone(), !after.is_empty()),
            W::EnsureSubscription { draft, .. } => E::Create(draft.source_provider.clone()),
            W::UpdateSubscription {
                subscription_id, ..
            }
            | W::SetSubscriptionEnabled {
                subscription_id, ..
            } => E::Update(subscription_id.clone()),
            W::RunSubscriptionNow {
                request_id,
                subscription_id,
                ..
            } => E::Run(subscription_id.clone(), request_id.clone()),
            W::PreviewPaidSync {
                workspace_id,
                provider_id,
                account_id,
                ..
            } => E::Preview {
                workspace: workspace_id.clone(),
                provider: provider_id.clone(),
                account: account_id.clone(),
            },
            W::ApplyPaidSync {
                expires_at_ms,
                rule_version,
                command_id,
                preview_id,
                provider,
                pause_missing,
                expect_complete,
                ..
            } => E::Apply {
                expires_at_ms: *expires_at_ms,
                rule_version: *rule_version,
                command: command_id.clone(),
                preview: preview_id.clone(),
                provider: provider.clone(),
                pause_missing: *pause_missing,
                complete: *expect_complete,
            },
            W::ListSubscriptionRuns {
                subscription_id, ..
            } => E::Runs(subscription_id.clone()),
            W::RefreshSubscriptionStats {
                subscription_id,
                provider_id,
                ..
            } => E::Stats(subscription_id.clone(), provider_id.clone()),
        }
    }
    fn accepts(
        &self,
        id: rust_state::TaskId,
        expected: &Self::ExpectedReply,
        reply: &Self::Reply,
    ) -> bool {
        use SubscriptionOpsExpected as E;
        use SubscriptionOpsReply as R;
        match (expected, reply) {
            (E::Groups, R::ProviderGroupsLoaded { .. }) => self.groups_slot == Some(id),
            (
                E::GroupPage(p, more),
                R::GroupPageLoaded {
                    provider_id,
                    append,
                    ..
                },
            ) => p == provider_id && more == append && self.group_page_slots.get(p) == Some(&id),
            (E::Create(provider), R::SubscriptionUpserted { entry }) => {
                entry.draft.source_provider == *provider
            }
            (E::Update(s), R::SubscriptionUpserted { entry }) => entry.subscription_id == *s,
            (
                E::Run(s, r),
                R::RunNowReceipt {
                    subscription_id,
                    state,
                },
            ) => s == subscription_id && state.request_id() == r,
            (
                E::Run(s, r),
                R::RunNowUnknown {
                    subscription_id,
                    request_id,
                }
                | R::RunNowFailed {
                    subscription_id,
                    request_id,
                    ..
                },
            ) => s == subscription_id && r == request_id,
            (
                E::Preview {
                    workspace,
                    provider,
                    account,
                },
                R::PaidSyncPreviewLoaded { preview, .. },
            ) => {
                self.paid_sync_preview_slot == Some(id)
                    && preview.workspace_id == *workspace
                    && preview.node_id == self.node_id
                    && preview.provider == *provider
                    && preview.account_id == *account
            }
            (
                E::Apply {
                    command,
                    preview,
                    expires_at_ms: deadline,
                    rule_version: version,
                    ..
                },
                R::PaidSyncExpiredBeforeSend {
                    command_id,
                    preview_id,
                    expires_at_ms,
                    rule_version,
                    sampled_unix_ms,
                },
            ) => {
                command == command_id
                    && preview == preview_id
                    && deadline == expires_at_ms
                    && version == rule_version
                    && sampled_unix_ms.is_none_or(|now| now >= *deadline)
            }
            (
                E::Apply {
                    command,
                    preview,
                    pause_missing,
                    complete,
                    ..
                },
                R::PaidSyncApplied { receipt },
            ) => {
                receipt.command_id == *command
                    && receipt.preview_id == *preview
                    && receipt.pause_missing == *pause_missing
                    && receipt.complete == *complete
            }
            (
                E::Apply {
                    command, provider, ..
                },
                R::PaidSyncApplyFailed {
                    command_id,
                    provider_id,
                    ..
                },
            ) => command == command_id && provider == provider_id,
            (
                E::Runs(s),
                R::SubscriptionRunsLoaded {
                    subscription_id, ..
                },
            )
            | (
                E::Stats(s, _),
                R::SubscriptionStatsRefreshed {
                    subscription_id, ..
                },
            ) => s == subscription_id,
            (
                E::Create(p) | E::GroupPage(p, _) | E::Preview { provider: p, .. } | E::Stats(_, p),
                R::Failed {
                    provider_id: Some(provider_id),
                    ..
                },
            ) => p == provider_id,
            (
                E::Groups | E::Update(_) | E::Runs(_),
                R::Failed {
                    provider_id: None, ..
                },
            ) => true,
            _ => false,
        }
    }

    const SCHEMA: &'static str = "trove.ui.subscription_ops/v4";

    type Intent = SubscriptionOpsIntent;
    type Reply = SubscriptionOpsReply;
    type Work = SubscriptionOpsWork;
    type Fact = SubscriptionOpsFact;
    type View = SubscriptionOpsSnapshot;
    type Metric = SubscriptionOpsMetric;

    fn view(&self) -> Self::View {
        let groups = self
            .groups
            .values()
            .cloned()
            .map(|mut g| {
                for row in &mut g.entries {
                    self.apply_tracked_run_now_to_row(row);
                }
                g
            })
            .collect();
        let paid_sync_preview = self.paid_sync_preview.clone().map(|mut pv| {
            let now_ms = self.effective_clock_ms();
            pv.is_expired = pv.is_expired(now_ms);
            pv.can_apply_pause_missing =
                pv.complete && pv.indeterminate_count == 0 && !pv.is_expired;
            pv
        });
        SubscriptionOpsSnapshot {
            node_id: self.node_id.clone(),
            workspace_id: self.workspace_id.clone(),
            groups,
            paid_sync_preview,
            last_paid_sync_receipt: self.last_paid_sync_receipt.clone(),
            in_flight_paid_sync_applies: self.paid_sync_apply_tasks.keys().cloned().collect(),
            loading_groups: self.loading_groups,
            last_error: self.last_error.clone(),
            closed: self.closed,
        }
    }

    fn metrics(
        &self,
        input: &Input<Self::Intent, Self::Reply>,
        step: &rust_state::Step<Self::Work, Self::Fact>,
    ) -> Vec<Self::Metric> {
        // Non-replaceable writes can still settle in the driver after
        // shutdown. The closed projection no longer consumes their results.
        if self.closed {
            return Vec::new();
        }
        match input {
            Input::Receive {
                reply: SubscriptionOpsReply::ProviderGroupsLoaded { .. },
                ..
            } => vec![SubscriptionOpsMetric::GroupsLoaded],
            Input::Receive {
                reply: SubscriptionOpsReply::SubscriptionUpserted { .. },
                ..
            } => vec![SubscriptionOpsMetric::SubscriptionMutated],
            Input::Send(SubscriptionOpsIntent::RunNow { .. })
                if step.effects.iter().any(|e| {
                    matches!(
                        e,
                        rust_state::Effect::Run {
                            work: SubscriptionOpsWork::RunSubscriptionNow { .. },
                            ..
                        }
                    )
                }) =>
            {
                vec![SubscriptionOpsMetric::RunNowDispatched]
            }
            Input::Receive {
                reply: SubscriptionOpsReply::PaidSyncApplied { .. },
                ..
            } => vec![SubscriptionOpsMetric::PaidSyncApplied],
            _ => Vec::new(),
        }
    }

    fn reduce(
        &mut self,
        input: &Input<Self::Intent, Self::Reply>,
        cx: &mut Context<Self::Work, Self::Fact>,
    ) {
        if self.closed {
            return;
        }
        match input {
            Input::Send(intent) => match intent {
                SubscriptionOpsIntent::SetNodeId { node_id } => {
                    let trimmed = node_id.trim();
                    if !trimmed.is_empty() {
                        self.node_id = trimmed.to_owned();
                    }
                }
                SubscriptionOpsIntent::LoadProviderGroups => {
                    self.loading_groups = true;
                    self.last_error = None;
                    cx.run_latest(
                        &mut self.groups_slot,
                        SubscriptionOpsWork::ListProviderGroups {
                            node_id: self.node_id.clone(),
                            workspace_id: self.workspace_id.clone(),
                        },
                    );
                }
                SubscriptionOpsIntent::LoadGroupPage { provider_id, reset } => {
                    let Some(group) = self.groups.get_mut(provider_id) else {
                        return;
                    };
                    if !*reset && !group.has_more && !group.entries.is_empty() {
                        return;
                    }
                    let after = if *reset {
                        group.next_cursor = None;
                        String::new()
                    } else {
                        group.next_cursor.clone().unwrap_or_default()
                    };
                    group.loading_page = true;
                    if let Some(prev) = self.group_page_slots.remove(provider_id) {
                        cx.cancel(prev);
                    }
                    let task = cx.run(SubscriptionOpsWork::ListGroupSubscriptions {
                        node_id: self.node_id.clone(),
                        workspace_id: self.workspace_id.clone(),
                        provider_id: provider_id.clone(),
                        after,
                        limit: 64,
                    });
                    self.group_page_slots.insert(provider_id.clone(), task);
                }
                SubscriptionOpsIntent::CreateSubscription {
                    command_id,
                    provider_id,
                    draft,
                } => {
                    let Some(group) = self.groups.get(provider_id) else {
                        let msg = format!("unknown provider group `{provider_id}`");
                        self.last_error = Some(UiError::not_found(msg.clone()));
                        cx.fact(SubscriptionOpsFact::ValidationRejected { reason: msg });
                        return;
                    };
                    let mut effective_draft = draft.clone();
                    if !effective_draft.config.manual_only
                        && group
                            .manifest_metadata
                            .as_ref()
                            .and_then(|meta| {
                                meta.subscription_capabilities(
                                    effective_draft.kind,
                                    &effective_draft.external_id.value,
                                )
                            })
                            .is_some_and(|caps| caps.manual_only)
                    {
                        effective_draft.config.manual_only = true;
                    }
                    if let Err(err) = validate_subscription_draft(group, &effective_draft) {
                        self.last_error = Some(err.clone());
                        cx.fact(SubscriptionOpsFact::ValidationRejected {
                            reason: err.message,
                        });
                        return;
                    }
                    self.last_error = None;
                    cx.run(SubscriptionOpsWork::EnsureSubscription {
                        command_id: command_id.clone(),
                        workspace_id: self.workspace_id.clone(),
                        draft: effective_draft,
                    });
                }
                SubscriptionOpsIntent::EditSubscriptionDraft {
                    subscription_id,
                    draft,
                } => {
                    if let Some(dirty) = self.dirty_drafts.get_mut(subscription_id) {
                        dirty.edited_draft = (**draft).clone();
                        let base_rev = dirty.base_revision;
                        let server_rev = dirty.server_revision;
                        let conflict = dirty.draft_conflict;
                        if let Some(row) = self.find_row_mut(subscription_id) {
                            row.draft = (**draft).clone();
                            row.revision = base_rev;
                            row.draft_dirty = true;
                            row.draft_base_revision = Some(base_rev);
                            row.draft_conflict = conflict;
                            row.server_revision = Some(server_rev);
                        }
                    } else if let Some(row) = self.find_row_mut(subscription_id) {
                        let base_rev = row.draft_base_revision.unwrap_or(row.revision);
                        let server_rev = row.server_revision.unwrap_or(row.revision).max(base_rev);
                        let conflict = row.draft_conflict || server_rev > base_rev;
                        let clean_draft = row.draft.clone();
                        row.draft = (**draft).clone();
                        row.revision = base_rev;
                        row.draft_dirty = true;
                        row.draft_base_revision = Some(base_rev);
                        row.draft_conflict = conflict;
                        row.server_revision = Some(server_rev);
                        self.dirty_drafts.insert(
                            subscription_id.clone(),
                            DirtySubscriptionDraft {
                                base_revision: base_rev,
                                clean_draft,
                                edited_draft: (**draft).clone(),
                                server_revision: server_rev,
                                draft_conflict: conflict,
                            },
                        );
                    }
                }
                SubscriptionOpsIntent::DiscardSubscriptionDraft { subscription_id } => {
                    if let Some(dirty) = self.dirty_drafts.remove(subscription_id) {
                        if let Some(row) = self.find_row_mut(subscription_id) {
                            row.draft = dirty.clean_draft;
                            row.revision = dirty.server_revision;
                            row.draft_dirty = false;
                            row.draft_base_revision = None;
                            row.draft_conflict = false;
                            row.server_revision = Some(dirty.server_revision);
                        }
                    } else if let Some(row) = self.find_row_mut(subscription_id) {
                        if let Some(srv) = row.server_revision {
                            row.revision = srv;
                        }
                        row.draft_dirty = false;
                        row.draft_base_revision = None;
                        row.draft_conflict = false;
                    }
                }
                SubscriptionOpsIntent::UpdateSubscription {
                    command_id,
                    provider_id,
                    subscription_id,
                    expected_revision,
                    config,
                } => {
                    let Some(group) = self.groups.get(provider_id) else {
                        let msg = format!("unknown provider group `{provider_id}`");
                        self.last_error = Some(UiError::not_found(msg.clone()));
                        cx.fact(SubscriptionOpsFact::ValidationRejected { reason: msg });
                        return;
                    };
                    let mut pinned_base_revision = self
                        .dirty_drafts
                        .get(subscription_id)
                        .map(|d| d.base_revision);
                    if let Some(row) = group
                        .entries
                        .iter()
                        .find(|r| r.subscription_id == *subscription_id)
                    {
                        if pinned_base_revision.is_none() && row.draft_dirty {
                            pinned_base_revision =
                                Some(row.draft_base_revision.unwrap_or(row.revision));
                        }
                        let mut candidate = row.draft.clone();
                        candidate.config = (**config).clone();
                        if let Err(err) = validate_subscription_draft(group, &candidate) {
                            self.last_error = Some(err.clone());
                            cx.fact(SubscriptionOpsFact::ValidationRejected {
                                reason: err.message,
                            });
                            return;
                        }
                    } else if let Err(err) = config.validate() {
                        let ui_err = UiError::from(err);
                        self.last_error = Some(ui_err.clone());
                        cx.fact(SubscriptionOpsFact::ValidationRejected {
                            reason: ui_err.message,
                        });
                        return;
                    }
                    // When editing a dirty draft, ALWAYS submit the draft's original
                    // `base_revision` so server OCC catches concurrent config edits!
                    let effective_expected_revision =
                        pinned_base_revision.unwrap_or(*expected_revision);
                    self.last_error = None;
                    cx.run(SubscriptionOpsWork::UpdateSubscription {
                        command_id: command_id.clone(),
                        workspace_id: self.workspace_id.clone(),
                        subscription_id: subscription_id.clone(),
                        expected_revision: effective_expected_revision,
                        config: config.clone(),
                    });
                }
                SubscriptionOpsIntent::ToggleEnabled {
                    command_id,
                    subscription_id,
                    enabled,
                    clear_credential_pause,
                } => {
                    // Only toggles future scheduling; NEVER emits job cancellation!
                    self.last_error = None;
                    cx.run(SubscriptionOpsWork::SetSubscriptionEnabled {
                        command_id: command_id.clone(),
                        workspace_id: self.workspace_id.clone(),
                        subscription_id: subscription_id.clone(),
                        enabled: *enabled,
                        clear_credential_pause: *clear_credential_pause,
                    });
                }
                SubscriptionOpsIntent::RunNow {
                    request_id,
                    subscription_id,
                    expected_revision,
                    defer,
                } => {
                    // Deduplicate rapid double-clicks while a RunNow request is unresolved (C02, P1-20)!
                    if let Some(tracked) = self.run_now_tracker.get(subscription_id)
                        && tracked.is_unresolved()
                    {
                        cx.fact(SubscriptionOpsFact::RunNowPendingDeduplicated {
                            subscription_id: subscription_id.clone(),
                            existing_request_id: tracked.request_id.clone(),
                        });
                        return;
                    }
                    let preserved_deferred = self
                        .run_now_tracker
                        .get(subscription_id)
                        .filter(|t| t.state.can_withdraw_pending())
                        .map(|t| t.state.clone());
                    let pending_state = RunNowState::Pending {
                        request_id: request_id.clone(),
                    };
                    if let Some(row) = self.find_row_mut(subscription_id) {
                        row.run_now = Some(pending_state.clone());
                    }
                    let task = cx.run(SubscriptionOpsWork::RunSubscriptionNow {
                        request_id: request_id.clone(),
                        workspace_id: self.workspace_id.clone(),
                        subscription_id: subscription_id.clone(),
                        expected_revision: *expected_revision,
                        defer: *defer,
                        query: false,
                        cancel: false,
                    });
                    self.run_now_tracker.insert(
                        subscription_id.clone(),
                        TrackedRunNow {
                            request_id: request_id.clone(),
                            expected_revision: *expected_revision,
                            state: pending_state,
                            active_task: Some(task),
                            withdraw_task: None,
                            preserved_deferred,
                        },
                    );
                }
                SubscriptionOpsIntent::WithdrawPendingRunNow {
                    subscription_id,
                    request_id,
                    expected_revision,
                } => {
                    let effective_withdraw_id =
                        self.run_now_tracker.get(subscription_id).and_then(|t| {
                            if !t.state.can_withdraw_pending() {
                                return None;
                            }
                            let target_id = t
                                .state
                                .pending_request_id()
                                .unwrap_or(t.request_id.as_str());
                            if t.request_id == *request_id || target_id == *request_id {
                                Some(target_id.to_owned())
                            } else {
                                None
                            }
                        });
                    let Some(withdraw_request_id) = effective_withdraw_id else {
                        let reason =
                            "only pending RunNow wakeup requests may be withdrawn; running jobs must be cancelled explicitly"
                                .to_owned();
                        self.last_error = Some(UiError::failed_precondition(reason.clone()));
                        cx.fact(SubscriptionOpsFact::ValidationRejected { reason });
                        return;
                    };
                    let frozen_revision = self
                        .run_now_tracker
                        .get(subscription_id)
                        .map_or(*expected_revision, |t| t.expected_revision);
                    let task = cx.run(SubscriptionOpsWork::RunSubscriptionNow {
                        request_id: withdraw_request_id,
                        workspace_id: self.workspace_id.clone(),
                        subscription_id: subscription_id.clone(),
                        expected_revision: frozen_revision,
                        defer: false,
                        query: false,
                        cancel: true,
                    });
                    if let Some(tracked) = self.run_now_tracker.get_mut(subscription_id) {
                        tracked.withdraw_task = Some(task);
                    }
                }
                SubscriptionOpsIntent::ConnectionInterrupted { .. } => {
                    let mut interrupted_updates = Vec::new();
                    for (sub_id, tracked) in &mut self.run_now_tracker {
                        let had_in_flight =
                            tracked.active_task.is_some() || tracked.withdraw_task.is_some();
                        if let Some(tid) = tracked.active_task.take() {
                            cx.cancel(tid);
                        }
                        if let Some(wtid) = tracked.withdraw_task.take() {
                            cx.cancel(wtid);
                        }
                        if had_in_flight || matches!(tracked.state, RunNowState::Pending { .. }) {
                            if let Some(prev) = tracked.preserved_deferred.take() {
                                if let Some(pid) = prev.pending_request_id() {
                                    tracked.request_id = pid.to_owned();
                                }
                                tracked.state = prev;
                            } else {
                                tracked.state = RunNowState::UnknownAwaitingReconcile {
                                    request_id: tracked.request_id.clone(),
                                };
                            }
                            interrupted_updates.push((sub_id.clone(), tracked.state.clone()));
                        }
                    }
                    for (sub_id, state) in interrupted_updates {
                        if let Some(row) = self.find_row_mut(&sub_id) {
                            row.run_now = Some(state);
                        }
                    }
                }
                SubscriptionOpsIntent::ReconcileRunNow => {
                    // Reconcile both UnknownAwaitingReconcile AND Deferred pending wakeups from the
                    // dedicated tracker map using FROZEN `expected_revision` (C02, P1-20)!
                    let to_query: Vec<(String, String, u64)> = self
                        .run_now_tracker
                        .iter()
                        .filter_map(|(sub_id, tracked)| {
                            let needs_query = matches!(
                                tracked.state,
                                RunNowState::UnknownAwaitingReconcile { .. }
                                    | RunNowState::Deferred {
                                        pending_wakeup: true,
                                        ..
                                    }
                            ) || matches!(
                                tracked.state,
                                RunNowState::Deferred {
                                    pending_request_id: Some(_),
                                    ..
                                }
                            );
                            if tracked.active_task.is_none()
                                && tracked.withdraw_task.is_none()
                                && needs_query
                            {
                                let req_id = tracked
                                    .state
                                    .pending_request_id()
                                    .unwrap_or(tracked.request_id.as_str())
                                    .to_owned();
                                Some((sub_id.clone(), req_id, tracked.expected_revision))
                            } else {
                                None
                            }
                        })
                        .collect();
                    for (sub_id, req_id, frozen_rev) in to_query {
                        let task = cx.run(SubscriptionOpsWork::RunSubscriptionNow {
                            request_id: req_id,
                            workspace_id: self.workspace_id.clone(),
                            subscription_id: sub_id.clone(),
                            expected_revision: frozen_rev,
                            defer: false,
                            query: true,
                            cancel: false,
                        });
                        if let Some(tracked) = self.run_now_tracker.get_mut(&sub_id) {
                            tracked.active_task = Some(task);
                        }
                    }
                }
                SubscriptionOpsIntent::SyncLiveProgress {
                    subscription_id,
                    run_command_id,
                    progress,
                    settled,
                } => {
                    // Updates ONLY transient live progress on the matching row —
                    // NEVER writes back into `draft` and NEVER erases `last_settled_run` (F04)!
                    // On run settlement, ONLY clear Plane 3 active values when `run_command_id`
                    // matches the subscription's CURRENT active run (ignoring late terminal events
                    // for superseded older runs!).
                    let incoming_run_id = run_command_id
                        .as_deref()
                        .or_else(|| progress.as_ref().map(|p| p.run_command_id.as_str()));
                    if *settled {
                        let current_active_run = self
                            .groups
                            .values()
                            .flat_map(|g| g.entries.iter())
                            .find(|r| r.subscription_id == *subscription_id)
                            .and_then(|r| {
                                r.active_run_command_id
                                    .as_deref()
                                    .or_else(|| {
                                        r.live_progress.as_ref().map(|p| p.run_command_id.as_str())
                                    })
                                    .or_else(|| {
                                        r.run_now.as_ref().and_then(RunNowState::run_command_id)
                                    })
                            })
                            .or_else(|| {
                                self.run_now_tracker
                                    .get(subscription_id)
                                    .and_then(|t| t.state.run_command_id())
                            });
                        if let (Some(settled_id), Some(active_id)) =
                            (incoming_run_id, current_active_run)
                            && settled_id != active_id
                        {
                            // Late settlement for a superseded older run — NEVER erase newer run!
                            return;
                        }
                        let target_run_command_id = incoming_run_id
                            .map(str::to_owned)
                            .or_else(|| current_active_run.map(str::to_owned));
                        if let Some(tracked) = self.run_now_tracker.get(subscription_id)
                            && let Some(tracked_run) = tracked.state.run_command_id()
                            && incoming_run_id.is_none_or(|sid| sid == tracked_run)
                        {
                            self.run_now_tracker.remove(subscription_id);
                        }
                        let mut provider_id_for_refresh = None;
                        if let Some(row) = self.find_row_mut(subscription_id) {
                            provider_id_for_refresh = Some(row.draft.source_provider.clone());
                            row.live_progress = None;
                            row.active_run_command_id = None;
                            row.active_route_choice = None;
                            row.settlement_reconciliation_pending_run_id =
                                target_run_command_id.clone();
                            row.settlement_reconciliation_lagging = false;
                            if row.run_now.as_ref().is_some_and(|st| {
                                st.run_command_id()
                                    .is_some_and(|rid| incoming_run_id.is_none_or(|sid| sid == rid))
                            }) {
                                row.run_now = None;
                            }
                        }
                        if let Some(provider_id) = provider_id_for_refresh {
                            if let Some(old_slot) =
                                self.settlement_refresh_slots.remove(subscription_id)
                            {
                                cx.cancel(old_slot);
                            }
                            if let Some(ref target_cmd) = target_run_command_id {
                                self.pending_settlement_targets
                                    .insert(subscription_id.clone(), (target_cmd.clone(), 0));
                            } else {
                                self.pending_settlement_targets.remove(subscription_id);
                            }
                            let task = cx.run(SubscriptionOpsWork::RefreshSubscriptionStats {
                                node_id: self.node_id.clone(),
                                workspace_id: self.workspace_id.clone(),
                                provider_id,
                                subscription_id: subscription_id.clone(),
                                target_run_command_id,
                                attempt: 0,
                            });
                            self.settlement_refresh_slots
                                .insert(subscription_id.clone(), task);
                        }
                    } else if let Some(row) = self.find_row_mut(subscription_id) {
                        if let Some(live) = progress {
                            row.active_run_command_id = Some(live.run_command_id.clone());
                            row.live_progress = Some(live.clone());
                        } else if incoming_run_id.is_none_or(|rid| {
                            row.active_run_command_id
                                .as_deref()
                                .is_none_or(|active| active == rid)
                        }) {
                            row.live_progress = None;
                        }
                    }
                }
                SubscriptionOpsIntent::RequestPaidSyncPreview {
                    provider_id,
                    account_id,
                    route,
                } => {
                    let Some(group) = self.groups.get(provider_id) else {
                        let reason = format!("provider group `{provider_id}` not found");
                        self.last_error = Some(UiError::not_found(reason.clone()));
                        cx.fact(SubscriptionOpsFact::PaidSyncRejected { reason });
                        return;
                    };
                    if !group.supports_paid_sync {
                        let reason = format!("provider `{provider_id}` does not support paid sync");
                        self.last_error = Some(UiError::unsupported(reason.clone()));
                        cx.fact(SubscriptionOpsFact::PaidSyncRejected { reason });
                        return;
                    }
                    if !group.accounts.iter().any(|a| a.account_id == *account_id) {
                        let reason = "account does not belong to provider group".to_owned();
                        self.last_error = Some(UiError::invalid_argument(reason.clone()));
                        cx.fact(SubscriptionOpsFact::PaidSyncRejected { reason });
                        return;
                    }
                    self.last_error = None;
                    // Immediately invalidate the previous preview when starting a new preview (P1-21)
                    // WITHOUT cancelling any already-submitted `ApplyPaidSync` command!
                    self.paid_sync_preview = None;
                    cx.run_latest(
                        &mut self.paid_sync_preview_slot,
                        SubscriptionOpsWork::PreviewPaidSync {
                            workspace_id: self.workspace_id.clone(),
                            provider_id: provider_id.clone(),
                            account_id: account_id.clone(),
                            route: route.clone(),
                        },
                    );
                }
                SubscriptionOpsIntent::PreviewClock {
                    preview_id,
                    expires_at_ms,
                    sampled_unix_ms,
                } => {
                    if self.paid_sync_preview.as_ref().is_some_and(|preview| {
                        preview.preview_id == *preview_id && preview.expires_at_ms == *expires_at_ms
                    }) {
                        self.observe_clock(*sampled_unix_ms);
                    }
                }
                SubscriptionOpsIntent::ConfirmApplyPaidSync {
                    sampled_unix_ms,
                    command_id,
                    preview_id,
                    account_id,
                    pause_missing,
                } => {
                    let Some(preview) = &self.paid_sync_preview else {
                        let reason = "no active paid-sync preview".to_owned();
                        self.last_error = Some(UiError::failed_precondition(reason.clone()));
                        cx.fact(SubscriptionOpsFact::PaidSyncRejected { reason });
                        return;
                    };
                    if preview.preview_id != *preview_id || preview.account_id != *account_id {
                        let reason = "paid-sync confirmation does not match displayed preview_id or account_id"
                            .to_owned();
                        self.last_error = Some(UiError::failed_precondition(reason.clone()));
                        cx.fact(SubscriptionOpsFact::PaidSyncRejected { reason });
                        return;
                    }
                    if preview.node_id != self.node_id || preview.workspace_id != self.workspace_id
                    {
                        let reason = "paid-sync preview node or workspace mismatch".to_owned();
                        self.last_error = Some(UiError::failed_precondition(reason.clone()));
                        cx.fact(SubscriptionOpsFact::PaidSyncRejected { reason });
                        return;
                    }
                    self.observe_clock(*sampled_unix_ms);
                    let Some(preview) = self.paid_sync_preview.as_ref() else {
                        return;
                    };
                    let effective_now = self.effective_clock_ms();
                    if let Err(err) = preview.validate_apply(effective_now, *pause_missing) {
                        self.last_error = Some(err.clone());
                        cx.fact(SubscriptionOpsFact::PaidSyncRejected {
                            reason: err.message,
                        });
                        return;
                    }
                    if self.paid_sync_apply_tasks.contains_key(command_id) {
                        return;
                    }
                    self.last_error = None;
                    // Run submitted `ApplyPaidSync` in its own non-replaceable command map so
                    // dismissing or replacing the preview NEVER cancels an in-flight write (P1-21)!
                    let task = cx.run(SubscriptionOpsWork::ApplyPaidSync {
                        expires_at_ms: preview.expires_at_ms,
                        command_id: command_id.clone(),
                        preview_id: preview.preview_id.clone(),
                        node_id: preview.node_id.clone(),
                        workspace_id: preview.workspace_id.clone(),
                        provider: preview.provider.clone(),
                        account_id: preview.account_id.clone(),
                        batch_id: preview.batch_id.clone(),
                        rule_version: preview.rule_version,
                        pause_missing: *pause_missing,
                        expect_complete: preview.complete,
                    });
                    self.paid_sync_apply_tasks
                        .insert(command_id.clone(), (preview.preview_id.clone(), task));
                }
                SubscriptionOpsIntent::CancelPaidSyncPreview => {
                    // Cancels ONLY the read-only preview slot; NEVER cancels in-flight ApplyPaidSync (P1-21)!
                    cx.cancel_slot(&mut self.paid_sync_preview_slot);
                    self.paid_sync_preview = None;
                }
                SubscriptionOpsIntent::LoadSubscriptionRuns { subscription_id } => {
                    cx.run(SubscriptionOpsWork::ListSubscriptionRuns {
                        workspace_id: self.workspace_id.clone(),
                        subscription_id: subscription_id.clone(),
                    });
                }
                SubscriptionOpsIntent::Close => {
                    self.closed = true;
                    cx.cancel_slot(&mut self.groups_slot);
                    cx.cancel_slot(&mut self.paid_sync_preview_slot);
                    for task in std::mem::take(&mut self.group_page_slots).into_values() {
                        cx.cancel(task);
                    }
                    for (_, task) in std::mem::take(&mut self.paid_sync_apply_tasks).into_values() {
                        cx.cancel(task);
                    }
                    for task in std::mem::take(&mut self.settlement_refresh_slots).into_values() {
                        cx.cancel(task);
                    }
                    self.pending_settlement_targets.clear();
                    for tracked in std::mem::take(&mut self.run_now_tracker).into_values() {
                        if let Some(tid) = tracked.active_task {
                            cx.cancel(tid);
                        }
                        if let Some(wtid) = tracked.withdraw_task {
                            cx.cancel(wtid);
                        }
                    }
                    cx.fact(SubscriptionOpsFact::Closed);
                }
            },
            Input::Receive { id, reply } => match reply {
                SubscriptionOpsReply::ProviderGroupsLoaded { node_id, groups } => {
                    if self.groups_slot == Some(*id) {
                        self.groups_slot = None;
                    }
                    if let Some(nid) = node_id
                        && !nid.trim().is_empty()
                    {
                        self.node_id = nid.trim().to_owned();
                    }
                    self.loading_groups = false;
                    self.last_error = None;
                    let mut next_map = BTreeMap::new();
                    for mut g in groups.iter().cloned() {
                        // Preserve already-paginated entries when refreshing group metadata!
                        if let Some(existing) = self.groups.get(&g.provider_id)
                            && g.entries.is_empty()
                            && !existing.entries.is_empty()
                        {
                            g.entries = existing.entries.clone();
                            g.next_cursor = existing.next_cursor.clone();
                            g.has_more = existing.has_more;
                        }
                        next_map.insert(g.provider_id.clone(), g);
                    }
                    self.groups = next_map;
                }
                SubscriptionOpsReply::GroupPageLoaded {
                    provider_id,
                    entries,
                    next_cursor,
                    append,
                } => {
                    if self.group_page_slots.get(provider_id) == Some(id) {
                        self.group_page_slots.remove(provider_id);
                    }
                    if let Some(group) = self.groups.get_mut(provider_id) {
                        group.loading_page = false;
                        if *append {
                            for entry in entries {
                                if let Some(slot) = group
                                    .entries
                                    .iter_mut()
                                    .find(|e| e.subscription_id == entry.subscription_id)
                                {
                                    let prev_live = slot.live_progress.clone();
                                    *slot = entry.clone();
                                    if slot.live_progress.is_none() {
                                        slot.live_progress = prev_live;
                                    }
                                } else {
                                    group.entries.push(entry.clone());
                                }
                            }
                        } else {
                            let prev_live_map: BTreeMap<String, SubscriptionLiveProgress> = group
                                .entries
                                .iter()
                                .filter_map(|e| {
                                    e.live_progress
                                        .clone()
                                        .map(|p| (e.subscription_id.clone(), p))
                                })
                                .collect();
                            group.entries = entries
                                .iter()
                                .cloned()
                                .map(|mut row| {
                                    if row.live_progress.is_none()
                                        && let Some(prev_live) =
                                            prev_live_map.get(&row.subscription_id)
                                    {
                                        row.live_progress = Some(prev_live.clone());
                                    }
                                    row
                                })
                                .collect();
                        }
                        for row in &mut group.entries {
                            let incoming_rev = row.revision;
                            let incoming_draft = row.draft.clone();
                            row.server_revision = Some(incoming_rev);
                            if let Some(dirty) = self.dirty_drafts.get_mut(&row.subscription_id) {
                                dirty.clean_draft = incoming_draft;
                                dirty.server_revision = dirty.server_revision.max(incoming_rev);
                                if incoming_rev > dirty.base_revision {
                                    dirty.draft_conflict = true;
                                }
                                row.draft = dirty.edited_draft.clone();
                                row.revision = dirty.base_revision;
                                row.draft_dirty = true;
                                row.draft_base_revision = Some(dirty.base_revision);
                                row.draft_conflict = dirty.draft_conflict;
                                row.server_revision = Some(dirty.server_revision);
                            }
                            if let Some(tracked) = self.run_now_tracker.get(&row.subscription_id) {
                                row.run_now = Some(tracked.state.clone());
                            }
                        }
                        group.next_cursor = next_cursor.clone();
                        group.has_more = next_cursor.as_ref().is_some_and(|c| !c.is_empty());
                    }
                }
                SubscriptionOpsReply::SubscriptionUpserted { entry } => {
                    self.dirty_drafts.remove(&entry.subscription_id);
                    let provider_id = entry.draft.source_provider.clone();
                    let tracked_state = self
                        .run_now_tracker
                        .get(&entry.subscription_id)
                        .map(|t| t.state.clone());
                    if let Some(group) = self.groups.get_mut(&provider_id) {
                        if let Some(slot) = group
                            .entries
                            .iter_mut()
                            .find(|e| e.subscription_id == entry.subscription_id)
                        {
                            // Preserve transient live_progress, tracked RunNow, and prior settled summary!
                            let prev_live = slot.live_progress.clone();
                            let prev_settled = slot.last_settled_run.clone();
                            *slot = (**entry).clone();
                            if slot.live_progress.is_none() {
                                slot.live_progress = prev_live;
                            }
                            if slot.last_settled_run.is_none() {
                                slot.last_settled_run = prev_settled;
                            }
                            if let Some(rn) = tracked_state {
                                slot.run_now = Some(rn);
                            }
                        } else {
                            let mut next_entry = (**entry).clone();
                            if let Some(rn) = tracked_state {
                                next_entry.run_now = Some(rn);
                            }
                            group.entries.push(next_entry);
                            group.total_subscription_count =
                                group.total_subscription_count.saturating_add(1);
                        }
                    }
                }
                SubscriptionOpsReply::RunNowReceipt {
                    subscription_id,
                    state,
                } => {
                    // Settle/update ONLY when task ID and request_id match the active tracked request (P1-20)!
                    // When a duplicate RunNow click while busy receives a server-returned original
                    // `pending_request_id`, adopt that authoritative ID so withdraw and auto-wakeup
                    // reconciliation ALWAYS target the true server-queued request (C02)!
                    let mut normalized_state = state.clone();
                    if let RunNowState::Deferred {
                        ref mut request_id,
                        ref mut pending_wakeup,
                        ref mut pending_request_id,
                        ..
                    } = normalized_state
                        && let Some(orig_id) = pending_request_id
                            .as_deref()
                            .filter(|id| !id.trim().is_empty())
                            .map(str::to_owned)
                    {
                        *request_id = orig_id.clone();
                        *pending_wakeup = true;
                        *pending_request_id = Some(orig_id);
                    }
                    let matched = if let Some(tracked) =
                        self.run_now_tracker.get_mut(subscription_id)
                        && tracked.matches_reply(*id, state.request_id())
                    {
                        if tracked.active_task == Some(*id) {
                            tracked.active_task = None;
                        }
                        if tracked.withdraw_task == Some(*id) {
                            tracked.withdraw_task = None;
                        }
                        if matches!(
                            normalized_state,
                            RunNowState::Accepted { .. }
                                | RunNowState::Reused { .. }
                                | RunNowState::Rejected { .. }
                                | RunNowState::Cancelled { .. }
                        ) {
                            if let Some(tid) = tracked.active_task.take() {
                                cx.cancel(tid);
                            }
                            if let Some(wtid) = tracked.withdraw_task.take() {
                                cx.cancel(wtid);
                            }
                        }
                        tracked.preserved_deferred = None;
                        tracked.request_id = normalized_state.request_id().to_owned();
                        tracked.state = normalized_state.clone();
                        true
                    } else {
                        false
                    };
                    if !matched {
                        return;
                    }
                    if let Some(row) = self.find_row_mut(subscription_id) {
                        if let Some(run_cmd) = normalized_state.run_command_id() {
                            row.active_run_command_id = Some(run_cmd.to_owned());
                        }
                        row.run_now = Some(normalized_state.clone());
                    }
                    match &normalized_state {
                        RunNowState::Accepted {
                            request_id,
                            run_command_id,
                        } => cx.fact(SubscriptionOpsFact::RunNowLinkedToJob {
                            subscription_id: subscription_id.clone(),
                            request_id: request_id.clone(),
                            run_command_id: run_command_id.clone(),
                            reused: false,
                        }),
                        RunNowState::Reused {
                            request_id,
                            run_command_id,
                        } => cx.fact(SubscriptionOpsFact::RunNowLinkedToJob {
                            subscription_id: subscription_id.clone(),
                            request_id: request_id.clone(),
                            run_command_id: run_command_id.clone(),
                            reused: true,
                        }),
                        _ => {}
                    }
                }
                SubscriptionOpsReply::RunNowUnknown {
                    subscription_id,
                    request_id,
                } => {
                    let restored_state = if let Some(tracked) =
                        self.run_now_tracker.get_mut(subscription_id)
                        && tracked.matches_reply(*id, request_id)
                    {
                        if tracked.active_task == Some(*id) {
                            tracked.active_task = None;
                        }
                        if tracked.withdraw_task == Some(*id) {
                            tracked.withdraw_task = None;
                        }
                        if let Some(prev) = tracked.preserved_deferred.take() {
                            if let Some(pid) = prev.pending_request_id() {
                                tracked.request_id = pid.to_owned();
                            }
                            tracked.state = prev.clone();
                            Some(prev)
                        } else {
                            let next = RunNowState::UnknownAwaitingReconcile {
                                request_id: request_id.clone(),
                            };
                            tracked.state = next.clone();
                            Some(next)
                        }
                    } else {
                        None
                    };
                    let Some(next_state) = restored_state else {
                        return;
                    };
                    if let Some(row) = self.find_row_mut(subscription_id) {
                        row.run_now = Some(next_state);
                    }
                }
                SubscriptionOpsReply::RunNowFailed {
                    subscription_id,
                    request_id,
                    error,
                } => {
                    let Some(tracked) = self.run_now_tracker.get_mut(subscription_id) else {
                        return;
                    };
                    if !tracked.matches_reply(*id, request_id) {
                        return;
                    }
                    let clear_pending = tracked.active_task == Some(*id)
                        || (tracked.withdraw_task == Some(*id) && tracked.active_task.is_none());
                    if tracked.active_task == Some(*id) {
                        tracked.active_task = None;
                    }
                    if tracked.withdraw_task == Some(*id) {
                        tracked.withdraw_task = None;
                    }
                    if clear_pending {
                        if let Some(prev) = tracked.preserved_deferred.take() {
                            if let Some(pid) = prev.pending_request_id() {
                                tracked.request_id = pid.to_owned();
                            }
                            tracked.state = prev.clone();
                            if let Some(row) = self.find_row_mut(subscription_id) {
                                row.run_now = Some(prev);
                            }
                        } else {
                            self.run_now_tracker.remove(subscription_id);
                            if let Some(row) = self.find_row_mut(subscription_id)
                                && row
                                    .run_now
                                    .as_ref()
                                    .is_some_and(|st| st.request_id() == request_id)
                            {
                                row.run_now = None;
                            }
                        }
                    }
                    self.last_error = Some(error.clone());
                }
                SubscriptionOpsReply::PaidSyncPreviewLoaded {
                    preview,
                    sampled_unix_ms,
                } => {
                    if self.paid_sync_preview_slot != Some(*id) {
                        return;
                    }
                    self.paid_sync_preview_slot = None;
                    self.sampled_unix_ms = Some(sampled_unix_ms.unwrap_or(u64::MAX));
                    self.paid_sync_preview = Some((**preview).clone());
                }
                SubscriptionOpsReply::PaidSyncApplied { receipt } => {
                    self.paid_sync_apply_tasks
                        .retain(|cmd_id, (_, tid)| cmd_id != &receipt.command_id && tid != id);
                    self.last_paid_sync_receipt = Some((**receipt).clone());
                    if let Some(preview) = &mut self.paid_sync_preview
                        && preview.preview_id == receipt.preview_id
                    {
                        preview.last_receipt = Some((**receipt).clone());
                    }
                }
                SubscriptionOpsReply::PaidSyncExpiredBeforeSend {
                    command_id,
                    preview_id,
                    expires_at_ms,
                    rule_version,
                    sampled_unix_ms,
                } => {
                    self.paid_sync_apply_tasks.remove(command_id);
                    let reason = "paid subscription preview expired before dispatch".to_owned();
                    if self.paid_sync_preview.as_ref().is_some_and(|preview| {
                        preview.preview_id == *preview_id
                            && preview.expires_at_ms == *expires_at_ms
                            && preview.rule_version == *rule_version
                    }) {
                        self.observe_clock(*sampled_unix_ms);
                        self.last_error = Some(UiError::failed_precondition(reason.clone()));
                    }
                    cx.fact(SubscriptionOpsFact::PaidSyncRejected { reason });
                }
                SubscriptionOpsReply::PaidSyncApplyFailed {
                    command_id,
                    provider_id: _,
                    error,
                } => {
                    self.paid_sync_apply_tasks
                        .retain(|cmd_id, (_, tid)| cmd_id != command_id && tid != id);
                    self.last_error = Some(error.clone());
                }
                SubscriptionOpsReply::SubscriptionRunsLoaded {
                    subscription_id,
                    runs,
                } => {
                    if let Some(row) = self.find_row_mut(subscription_id) {
                        row.run_history = runs.clone();
                    }
                }
                SubscriptionOpsReply::SubscriptionStatsRefreshed {
                    subscription_id,
                    revision,
                    draft,
                    next_check_at_ms,
                    blocked_reason,
                    last_settled_run,
                    settled_quarantine_count,
                    run_history,
                    active_run_command_id,
                } => {
                    if self.settlement_refresh_slots.get(subscription_id) == Some(id) {
                        self.settlement_refresh_slots.remove(subscription_id);
                    }
                    let dirty_entry = self.dirty_drafts.get_mut(subscription_id);
                    let tracked_dirty_state = if let Some(dirty) = dirty_entry {
                        if let Some(fresh_draft) = draft {
                            dirty.clean_draft = (**fresh_draft).clone();
                        }
                        if let Some(rev) = revision {
                            dirty.server_revision = dirty.server_revision.max(*rev);
                            if *rev > dirty.base_revision {
                                dirty.draft_conflict = true;
                            }
                        }
                        Some((
                            dirty.base_revision,
                            dirty.server_revision,
                            dirty.draft_conflict,
                        ))
                    } else {
                        None
                    };
                    let settled_target_id = self
                        .pending_settlement_targets
                        .get(subscription_id)
                        .map(|(cmd, _)| cmd.clone());
                    let mut provider_id_for_retry = None;
                    if let Some(row) = self.find_row_mut(subscription_id) {
                        provider_id_for_retry = Some(row.draft.source_provider.clone());
                        if let Some((base_rev, srv_rev, conflict)) = tracked_dirty_state {
                            // Dirty draft active: NEVER advance `row.revision` or overwrite
                            // local unsaved `draft` — pin to `base_revision` and flag conflict!
                            row.revision = base_rev;
                            row.draft_dirty = true;
                            row.draft_base_revision = Some(base_rev);
                            row.server_revision = Some(srv_rev);
                            row.draft_conflict = conflict;
                        } else if row.draft_dirty {
                            let base_rev = row.draft_base_revision.unwrap_or(row.revision);
                            row.revision = base_rev;
                            row.draft_base_revision = Some(base_rev);
                            if let Some(rev) = revision {
                                let srv_rev = row.server_revision.unwrap_or(base_rev).max(*rev);
                                row.server_revision = Some(srv_rev);
                                if *rev > base_rev {
                                    row.draft_conflict = true;
                                }
                            }
                        } else {
                            // Row is clean: safe to advance revision (and sync fresh config if supplied).
                            if let Some(fresh_draft) = draft {
                                row.draft = (**fresh_draft).clone();
                            }
                            if let Some(rev) = revision {
                                row.revision = row.revision.max(*rev);
                                row.server_revision = Some(row.revision);
                            }
                        }
                        // Update Plane 2 & Plane 4 stats in place!
                        row.next_check_at_ms = *next_check_at_ms;
                        row.next_run_at_ms = *next_check_at_ms;
                        row.blocked_reason = blocked_reason.clone();
                        if let Some(settled) = last_settled_run {
                            row.last_settled_run = Some(settled.clone());
                        }
                        row.settled_quarantine_count = *settled_quarantine_count;
                        if !run_history.is_empty() {
                            row.run_history = run_history.clone();
                        }
                        // NEVER resurrect the just-settled `target_run_command_id` as active if
                        // server list projection lags behind live terminal completion (C01/F04)!
                        if row.live_progress.is_none() {
                            let is_lagging_settled_run = active_run_command_id
                                .as_deref()
                                .is_some_and(|aid| settled_target_id.as_deref() == Some(aid));
                            if !is_lagging_settled_run {
                                row.active_run_command_id = active_run_command_id.clone();
                            }
                        }
                    }

                    // Require authoritative `summary.last_settled_run` (NOT just `run_history`)
                    // to reflect `target_run_command_id` before declaring settled and emitting
                    // `SubscriptionStatsSettled` (C01/F04)!
                    if let Some((target_cmd, attempt)) = self
                        .pending_settlement_targets
                        .get(subscription_id)
                        .cloned()
                    {
                        let caught_up = last_settled_run
                            .as_ref()
                            .is_some_and(|r| r.command_id == target_cmd);
                        if !caught_up {
                            if attempt < MAX_SETTLEMENT_REFRESH_ATTEMPTS
                                && let Some(provider_id) = provider_id_for_retry
                            {
                                let next_attempt = attempt.saturating_add(1);
                                self.pending_settlement_targets.insert(
                                    subscription_id.clone(),
                                    (target_cmd.clone(), next_attempt),
                                );
                                if let Some(row) = self.find_row_mut(subscription_id) {
                                    row.settlement_reconciliation_pending_run_id =
                                        Some(target_cmd.clone());
                                    row.settlement_reconciliation_lagging = false;
                                }
                                let task = cx.run(SubscriptionOpsWork::RefreshSubscriptionStats {
                                    node_id: self.node_id.clone(),
                                    workspace_id: self.workspace_id.clone(),
                                    provider_id,
                                    subscription_id: subscription_id.clone(),
                                    target_run_command_id: Some(target_cmd),
                                    attempt: next_attempt,
                                });
                                self.settlement_refresh_slots
                                    .insert(subscription_id.clone(), task);
                                return;
                            }
                            // Bounded retries exhausted while summary STILL lags on an older batch:
                            // retain the pending target, surface explicit lag state, and NEVER
                            // emit `SubscriptionStatsSettled` for the stale batch!
                            if let Some(row) = self.find_row_mut(subscription_id) {
                                row.settlement_reconciliation_pending_run_id =
                                    Some(target_cmd.clone());
                                row.settlement_reconciliation_lagging = true;
                            }
                            cx.fact(SubscriptionOpsFact::SettlementReconciliationLagging {
                                subscription_id: subscription_id.clone(),
                                expected_run_command_id: target_cmd,
                                observed_settled_command_id: last_settled_run
                                    .as_ref()
                                    .map(|r| r.command_id.clone()),
                            });
                            return;
                        }
                        self.pending_settlement_targets.remove(subscription_id);
                        if let Some(row) = self.find_row_mut(subscription_id) {
                            row.settlement_reconciliation_pending_run_id = None;
                            row.settlement_reconciliation_lagging = false;
                        }
                    }

                    cx.fact(SubscriptionOpsFact::SubscriptionStatsSettled {
                        subscription_id: subscription_id.clone(),
                        command_id: last_settled_run.as_ref().map(|r| r.command_id.clone()),
                    });
                }
                SubscriptionOpsReply::Failed { provider_id, error } => {
                    if self.groups_slot == Some(*id) {
                        self.groups_slot = None;
                        self.loading_groups = false;
                    }
                    if self.paid_sync_preview_slot == Some(*id) {
                        self.paid_sync_preview_slot = None;
                    }
                    if let Some(pid) = provider_id {
                        if self.group_page_slots.get(pid) == Some(id) {
                            self.group_page_slots.remove(pid);
                        }
                        if let Some(group) = self.groups.get_mut(pid) {
                            group.loading_page = false;
                        }
                    }
                    self.last_error = Some(error.clone());
                }
            },
        }
    }
}
