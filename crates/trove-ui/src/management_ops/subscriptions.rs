//! `SubscriptionOps` state machine:
//! provider-grouped subscriptions (union of available plugins & existing sources),
//! per-group cursor pagination, capability-driven draft validation, inline schedule toggle,
//! `RunNow` (`request_id` vs `run_command_id` with Accepted/Reused/Deferred/Rejected/Cancelled
//! and strict separation of disable-schedule / withdraw-pending / cancel-running),
//! and `PaidSyncPreviewState` rejecting expired previews & forbidding disabling missing
//! items when `complete == false`.

use super::routes::{EffectiveRouteDisplay, RouteChoiceValue};
use crate::error::UiError;
use rust_state::{Context, Feature, Input, TaskId};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use trove_core::library::{
    catalog::{SubscriptionConfig, SubscriptionDraft},
    views::ProviderManifestMetadata,
};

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
    pub projection_quarantined: u64,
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

    /// Whether withdrawing this pending RunNow wakeup is permitted (C02).
    /// NEVER allowed once the run is already accepted/reused/running!
    pub fn can_withdraw_pending(&self) -> bool {
        matches!(
            self,
            Self::Pending { .. }
                | Self::Deferred {
                    pending_wakeup: true,
                    ..
                }
        )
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
    pub revision: u64,
    /// Plane 1: Persisted config (`SubscriptionDraft`).
    pub draft: SubscriptionDraft,
    /// Plane 2: Server schedule & next-run effective route.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_check_at_ms: Option<i64>,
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
    /// Plane 4: Most recent settled run summary (`None` = "No runs yet"; preserved across active runs!).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_settled_run: Option<SettledRunSummary>,
    pub settled_quarantine_count: u64,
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub incomplete_reason: Option<String>,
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
        if pause_missing && !self.complete {
            return Err(UiError::failed_precondition(
                "cannot pause missing subscriptions from an incomplete paid-sync preview",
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
    pub loading_groups: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<UiError>,
    pub closed: bool,
}

/// Intents driving `SubscriptionOps`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum SubscriptionOpsIntent {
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
    UpdateSubscription {
        command_id: String,
        provider_id: String,
        subscription_id: String,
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
        expected_revision: u64,
        defer: bool,
    },
    /// Withdraw a STILL-PENDING RunNow wakeup request (NEVER cancels a running job!).
    WithdrawPendingRunNow {
        subscription_id: String,
        request_id: String,
        expected_revision: u64,
    },
    /// Reconcile any `Pending` / `UnknownAwaitingReconcile` RunNow requests after reconnect.
    ConnectionInterrupted {
        reason: String,
    },
    ReconcileRunNow,
    /// Mirror live progress from shared `ActivitySession` without modifying config or settled history (F04).
    SyncLiveProgress {
        subscription_id: String,
        progress: Option<SubscriptionLiveProgress>,
    },
    /// Request read-only paid-subscription inventory preview (C03).
    RequestPaidSyncPreview {
        provider_id: String,
        account_id: String,
        route: RouteChoiceValue,
    },
    /// Confirm applying the active `PaidSyncPreviewState` (rejects expired or incomplete+pause_missing!).
    ConfirmApplyPaidSync {
        command_id: String,
        pause_missing: bool,
    },
    CancelPaidSyncPreview,
    LoadSubscriptionRuns {
        subscription_id: String,
    },
    Close,
}

/// Asynchronous work emitted by `SubscriptionOps`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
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
}

/// Replies returned to `SubscriptionOps`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum SubscriptionOpsReply {
    ProviderGroupsLoaded {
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
    PaidSyncPreviewLoaded {
        preview: Box<PaidSyncPreviewState>,
    },
    PaidSyncApplied {
        receipt: Box<PaidSyncApplyReceiptState>,
    },
    SubscriptionRunsLoaded {
        subscription_id: String,
        runs: Vec<SettledRunSummary>,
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

/// Portable `rust-state` feature owning provider-grouped subscription management & paid-sync state.
#[derive(Clone, Debug, PartialEq)]
pub struct SubscriptionOps {
    node_id: String,
    workspace_id: String,
    groups: BTreeMap<String, ProviderGroupState>,
    paid_sync_preview: Option<PaidSyncPreviewState>,
    groups_slot: Option<TaskId>,
    group_page_slots: BTreeMap<String, TaskId>,
    paid_sync_slot: Option<TaskId>,
    run_now_tasks: BTreeMap<String, (String, u64, TaskId)>,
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
            groups_slot: None,
            group_page_slots: BTreeMap::new(),
            paid_sync_slot: None,
            run_now_tasks: BTreeMap::new(),
            loading_groups: false,
            last_error: None,
            closed: false,
        }
    }

    pub fn group(&self, provider_id: &str) -> Option<&ProviderGroupState> {
        self.groups.get(provider_id)
    }

    fn find_row(&self, subscription_id: &str) -> Option<&SubscriptionRowState> {
        for group in self.groups.values() {
            if let Some(row) = group
                .entries
                .iter()
                .find(|r| r.subscription_id == subscription_id)
            {
                return Some(row);
            }
        }
        None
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

impl Feature for SubscriptionOps {
    const SCHEMA: &'static str = "trove.ui.subscription_ops/v1";

    type Intent = SubscriptionOpsIntent;
    type Reply = SubscriptionOpsReply;
    type Work = SubscriptionOpsWork;
    type Fact = SubscriptionOpsFact;
    type View = SubscriptionOpsSnapshot;
    type Metric = SubscriptionOpsMetric;

    fn view(&self) -> Self::View {
        SubscriptionOpsSnapshot {
            node_id: self.node_id.clone(),
            workspace_id: self.workspace_id.clone(),
            groups: self.groups.values().cloned().collect(),
            paid_sync_preview: self.paid_sync_preview.clone(),
            loading_groups: self.loading_groups,
            last_error: self.last_error.clone(),
            closed: self.closed,
        }
    }

    fn metrics(
        &self,
        input: &Input<Self::Intent, Self::Reply>,
        _step: &rust_state::Step<Self::Work, Self::Fact>,
    ) -> Vec<Self::Metric> {
        match input {
            Input::Receive {
                reply: SubscriptionOpsReply::ProviderGroupsLoaded { .. },
                ..
            } => vec![SubscriptionOpsMetric::GroupsLoaded],
            Input::Receive {
                reply: SubscriptionOpsReply::SubscriptionUpserted { .. },
                ..
            } => vec![SubscriptionOpsMetric::SubscriptionMutated],
            Input::Send(SubscriptionOpsIntent::RunNow { .. }) => {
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
                    if let Err(err) = validate_subscription_draft(group, draft) {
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
                        draft: draft.clone(),
                    });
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
                    if let Some(row) = group
                        .entries
                        .iter()
                        .find(|r| r.subscription_id == *subscription_id)
                    {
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
                    self.last_error = None;
                    cx.run(SubscriptionOpsWork::UpdateSubscription {
                        command_id: command_id.clone(),
                        workspace_id: self.workspace_id.clone(),
                        subscription_id: subscription_id.clone(),
                        expected_revision: *expected_revision,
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
                    // Deduplicate rapid double-clicks while a RunNow request is still Pending (C02)!
                    if let Some(row) = self.find_row(subscription_id)
                        && let Some(RunNowState::Pending {
                            request_id: existing,
                        }) = &row.run_now
                    {
                        cx.fact(SubscriptionOpsFact::RunNowPendingDeduplicated {
                            subscription_id: subscription_id.clone(),
                            existing_request_id: existing.clone(),
                        });
                        return;
                    }
                    if let Some(row) = self.find_row_mut(subscription_id) {
                        row.run_now = Some(RunNowState::Pending {
                            request_id: request_id.clone(),
                        });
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
                    self.run_now_tasks.insert(
                        subscription_id.clone(),
                        (request_id.clone(), *expected_revision, task),
                    );
                }
                SubscriptionOpsIntent::WithdrawPendingRunNow {
                    subscription_id,
                    request_id,
                    expected_revision,
                } => {
                    let allowed = self
                        .find_row(subscription_id)
                        .and_then(|r| r.run_now.as_ref())
                        .is_some_and(|st| {
                            st.can_withdraw_pending() && st.request_id() == request_id
                        });
                    if !allowed {
                        let reason =
                            "only pending RunNow wakeup requests may be withdrawn; running jobs must be cancelled explicitly"
                                .to_owned();
                        self.last_error = Some(UiError::failed_precondition(reason.clone()));
                        cx.fact(SubscriptionOpsFact::ValidationRejected { reason });
                        return;
                    }
                    cx.run(SubscriptionOpsWork::RunSubscriptionNow {
                        request_id: request_id.clone(),
                        workspace_id: self.workspace_id.clone(),
                        subscription_id: subscription_id.clone(),
                        expected_revision: *expected_revision,
                        defer: false,
                        query: false,
                        cancel: true,
                    });
                }
                SubscriptionOpsIntent::ConnectionInterrupted { .. } => {
                    let interrupted: Vec<(String, String, u64, TaskId)> =
                        std::mem::take(&mut self.run_now_tasks)
                            .into_iter()
                            .map(|(sub_id, (req_id, rev, tid))| (sub_id, req_id, rev, tid))
                            .collect();
                    for (sub_id, req_id, _rev, tid) in interrupted {
                        cx.cancel(tid);
                        if let Some(row) = self.find_row_mut(&sub_id) {
                            row.run_now = Some(RunNowState::UnknownAwaitingReconcile {
                                request_id: req_id,
                            });
                        }
                    }
                }
                SubscriptionOpsIntent::ReconcileRunNow => {
                    let to_query: Vec<(String, String, u64)> = self
                        .groups
                        .values()
                        .flat_map(|g| g.entries.iter())
                        .filter_map(|row| match &row.run_now {
                            Some(RunNowState::UnknownAwaitingReconcile { request_id }) => {
                                Some((row.subscription_id.clone(), request_id.clone(), row.revision))
                            }
                            _ => None,
                        })
                        .collect();
                    for (sub_id, req_id, rev) in to_query {
                        let task = cx.run(SubscriptionOpsWork::RunSubscriptionNow {
                            request_id: req_id.clone(),
                            workspace_id: self.workspace_id.clone(),
                            subscription_id: sub_id.clone(),
                            expected_revision: rev,
                            defer: false,
                            query: true,
                            cancel: false,
                        });
                        self.run_now_tasks.insert(sub_id, (req_id, rev, task));
                    }
                }
                SubscriptionOpsIntent::SyncLiveProgress {
                    subscription_id,
                    progress,
                } => {
                    // Updates ONLY transient live progress on the matching row —
                    // NEVER writes back into `draft` and NEVER erases `last_settled_run` (F04)!
                    if let Some(row) = self.find_row_mut(subscription_id) {
                        row.live_progress = progress.clone();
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
                    cx.run_latest(
                        &mut self.paid_sync_slot,
                        SubscriptionOpsWork::PreviewPaidSync {
                            workspace_id: self.workspace_id.clone(),
                            provider_id: provider_id.clone(),
                            account_id: account_id.clone(),
                            route: route.clone(),
                        },
                    );
                }
                SubscriptionOpsIntent::ConfirmApplyPaidSync {
                    command_id,
                    pause_missing,
                } => {
                    let Some(preview) = &self.paid_sync_preview else {
                        let reason = "no active paid-sync preview".to_owned();
                        self.last_error = Some(UiError::failed_precondition(reason.clone()));
                        cx.fact(SubscriptionOpsFact::PaidSyncRejected { reason });
                        return;
                    };
                    if preview.node_id != self.node_id || preview.workspace_id != self.workspace_id {
                        let reason = "paid-sync preview node or workspace mismatch".to_owned();
                        self.last_error = Some(UiError::failed_precondition(reason.clone()));
                        cx.fact(SubscriptionOpsFact::PaidSyncRejected { reason });
                        return;
                    }
                    if let Err(err) = preview.validate_apply(cx.now_ms(), *pause_missing) {
                        self.last_error = Some(err.clone());
                        cx.fact(SubscriptionOpsFact::PaidSyncRejected {
                            reason: err.message,
                        });
                        return;
                    }
                    self.last_error = None;
                    cx.run_latest(
                        &mut self.paid_sync_slot,
                        SubscriptionOpsWork::ApplyPaidSync {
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
                        },
                    );
                }
                SubscriptionOpsIntent::CancelPaidSyncPreview => {
                    cx.cancel_slot(&mut self.paid_sync_slot);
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
                    cx.cancel_slot(&mut self.paid_sync_slot);
                    for task in std::mem::take(&mut self.group_page_slots).into_values() {
                        cx.cancel(task);
                    }
                    for (_, _, task) in std::mem::take(&mut self.run_now_tasks).into_values() {
                        cx.cancel(task);
                    }
                    cx.fact(SubscriptionOpsFact::Closed);
                }
            },
            Input::Receive { id, reply } => match reply {
                SubscriptionOpsReply::ProviderGroupsLoaded { groups } => {
                    if self.groups_slot == Some(*id) {
                        self.groups_slot = None;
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
                                    *slot = entry.clone();
                                } else {
                                    group.entries.push(entry.clone());
                                }
                            }
                        } else {
                            group.entries = entries.clone();
                        }
                        group.next_cursor = next_cursor.clone();
                        group.has_more = next_cursor.as_ref().is_some_and(|c| !c.is_empty());
                    }
                }
                SubscriptionOpsReply::SubscriptionUpserted { entry } => {
                    let provider_id = entry.draft.source_provider.clone();
                    if let Some(group) = self.groups.get_mut(&provider_id) {
                        if let Some(slot) = group
                            .entries
                            .iter_mut()
                            .find(|e| e.subscription_id == entry.subscription_id)
                        {
                            // Preserve transient live_progress and prior settled summary if absent on upsert!
                            let prev_live = slot.live_progress.clone();
                            let prev_settled = slot.last_settled_run.clone();
                            *slot = (**entry).clone();
                            if slot.live_progress.is_none() {
                                slot.live_progress = prev_live;
                            }
                            if slot.last_settled_run.is_none() {
                                slot.last_settled_run = prev_settled;
                            }
                        } else {
                            group.entries.push((**entry).clone());
                            group.total_subscription_count =
                                group.total_subscription_count.saturating_add(1);
                        }
                    }
                }
                SubscriptionOpsReply::RunNowReceipt {
                    subscription_id,
                    state,
                } => {
                    if self
                        .run_now_tasks
                        .get(subscription_id)
                        .is_some_and(|(_, _, tid)| tid == id)
                    {
                        self.run_now_tasks.remove(subscription_id);
                    }
                    if let Some(row) = self.find_row_mut(subscription_id) {
                        if let Some(run_cmd) = state.run_command_id() {
                            row.active_run_command_id = Some(run_cmd.to_owned());
                        }
                        row.run_now = Some(state.clone());
                    }
                    match state {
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
                    if self
                        .run_now_tasks
                        .get(subscription_id)
                        .is_some_and(|(_, _, tid)| tid == id)
                    {
                        self.run_now_tasks.remove(subscription_id);
                    }
                    if let Some(row) = self.find_row_mut(subscription_id) {
                        row.run_now = Some(RunNowState::UnknownAwaitingReconcile {
                            request_id: request_id.clone(),
                        });
                    }
                }
                SubscriptionOpsReply::PaidSyncPreviewLoaded { preview } => {
                    if self.paid_sync_slot == Some(*id) {
                        self.paid_sync_slot = None;
                    }
                    self.paid_sync_preview = Some((**preview).clone());
                }
                SubscriptionOpsReply::PaidSyncApplied { receipt } => {
                    if self.paid_sync_slot == Some(*id) {
                        self.paid_sync_slot = None;
                    }
                    if let Some(preview) = &mut self.paid_sync_preview {
                        preview.last_receipt = Some((**receipt).clone());
                    }
                }
                SubscriptionOpsReply::SubscriptionRunsLoaded {
                    subscription_id,
                    runs,
                } => {
                    if let Some(row) = self.find_row_mut(subscription_id) {
                        row.run_history = runs.clone();
                    }
                }
                SubscriptionOpsReply::Failed { provider_id, error } => {
                    if self.groups_slot == Some(*id) {
                        self.groups_slot = None;
                        self.loading_groups = false;
                    }
                    if self.paid_sync_slot == Some(*id) {
                        self.paid_sync_slot = None;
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
