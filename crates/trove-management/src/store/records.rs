//! Schema v17 zero-DDL extension records persisted in `trove_management_record`.
//!
//! All internal record kinds reuse the existing `trove_management_identity`
//! unique index `(kind, workspace, provider, remote_key)` and commit in the
//! same SQL transaction as their primary subscription/inventory tables.
mod provider_hold;

pub(crate) use provider_hold::{
    ProviderWindow, extend_provider_hold, list_active_provider_holds, provider_hold_until,
    provider_window, remote_key as provider_hold_key, save_provider_window,
};

use super::{
    entities::{record as rows, subscription_runtime as states},
    *,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use trove_core::library::catalog::{
    SubscriptionFilters, SubscriptionInitialWindow, canonical_rfc3339_utc,
    identity::{self, LocalMemberIdentity, LocalPromotionEvidence},
    projection::LocalTargetMetadata,
};

pub(super) const KIND_RUN_SKIPS: &str = "subscription-run-skips";
const KIND_PROVIDER_HOLD: &str = "provider-hold";
const KIND_PROVIDER_WINDOW: &str = "provider-window";
pub const KIND_SUBSCRIPTION_RUNTIME_EXT: &str = "subscription-runtime-ext";
pub const KIND_INVENTORY_ASSOCIATION_META: &str = "inventory-association-meta";
pub const KIND_INVENTORY_AUTO_CANCEL: &str = "inventory-auto-cancel";
pub(crate) const KIND_INVENTORY_AUTO_CANCEL_CMD: &str = "inventory-auto-cancel-cmd";
pub(crate) const KIND_INVENTORY_PENDING_EFFECT: &str = "inventory-pending-effect";
pub(crate) const KIND_INVENTORY_RULE_REVISION_FLOOR: &str = "inventory-rule-revision-floor";
pub(crate) const KIND_ACCOUNT_IDENTITY_STATE: &str = "account-identity-state";
pub const KIND_LOCAL_MEMBER_IDENTITY: &str = "local-member-identity";
pub const KIND_SUBSCRIPTION_PROJECTION_QUARANTINE: &str = "subscription-projection-quarantine";
pub const KIND_TARGET_PROJECTION_BODY_STATE: &str = "target-projection-body-state";
pub const KIND_WORK_BODY_CONFLICT_FENCE: &str = "work-body-conflict-fence";
const WORK_BODY_CONFLICT_FENCE_PROVIDER: &str = "work-body-conflict";
pub const KIND_WORK_PROMOTION_PLAN: &str = "work-promotion-plan";
pub(crate) const KIND_SUBSCRIPTION_ENABLED_CMD: &str = "subscription-enabled-cmd";
pub(crate) const KIND_PAID_SYNC_PREVIEW: &str = "paid-sync-preview";
pub(crate) const KIND_PAID_SYNC_RECEIPT: &str = "paid-sync-receipt";
pub(crate) const KIND_PAID_SYNC_MANAGED: &str = "paid-sync-managed";

const MAX_EXT_RECORD_BYTES: usize = 64 * 1024;
const EXT_VERSION: u32 = 1;
pub(crate) const PAID_SYNC_PREVIEW_VERSION: u32 = 2;
const MAX_RETAINED_RUN_PROOFS: usize = 16;
const MAX_COMPLETED_TARGETS: usize = 512;
const MAX_QUARANTINED_TARGETS: usize = 512;
const MAX_COMPLETED_TARGETS_EXT_BYTES: usize = 48 * 1024;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PendingFilterRebind {
    pub command_id: String,
    pub target_revision: u64,
    pub previous_filters: SubscriptionFilters,
    pub next_filters: SubscriptionFilters,
    #[serde(default)]
    pub catalog_committed: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ActiveRunCredentialProof {
    pub command_id: String,
    pub account_id: String,
    pub credential_revision: u64,
    pub remote_account_key: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LastRunExecutionProof {
    pub command_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub credential_revision: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub remote_account_key: Option<String>,
    pub execution_node_id: String,
    pub ordinary: bool,
    pub head_only: bool,
    pub succeeded: bool,
    pub all_expected_published_and_projected: bool,
    pub checkpoint_settled: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QuarantinedTarget {
    pub version: String,
    pub error_code: i32,
    pub diagnostic_label: String,
    pub command_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PersistedWorkPromotionMember {
    pub source_artifact_id: String,
    pub target_media_external_id: String,
    pub metadata_json: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PersistedWorkPromotionPlan {
    pub version: u32,
    pub workspace_id: String,
    pub source_work_id: String,
    pub target_provider: String,
    pub target_work_external_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account_scope: Option<String>,
    pub command_digest: String,
    pub members: Vec<PersistedWorkPromotionMember>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub canonical_work_id: Option<String>,
    #[serde(default)]
    pub retired_source_work: bool,
    #[serde(default)]
    pub metadata_landed: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub metadata_applied_fields: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub metadata_skipped_locked_fields: Vec<String>,
}

impl PersistedWorkPromotionPlan {
    pub fn validate(&self) -> Result<()> {
        if self.version != EXT_VERSION {
            return Err(Error::Schema);
        }
        text(&self.workspace_id, 256)?;
        uuid(&self.source_work_id)?;
        text(&self.target_provider, 128)?;
        text(&self.target_work_external_id, 2048)?;
        text(&self.command_digest, 128)?;
        if let Some(scope) = self.account_scope.as_deref() {
            text(scope, 256)?;
        }
        if let Some(canon_id) = self.canonical_work_id.as_deref() {
            uuid(canon_id)?;
        }
        if self.members.is_empty() || self.members.len() > 256 {
            return Err(Error::Schema);
        }
        for member in &self.members {
            uuid(&member.source_artifact_id)?;
            text(&member.target_media_external_id, 2048)?;
            if member.metadata_json.is_empty() {
                return Err(Error::Schema);
            }
        }
        Ok(())
    }
}

pub(crate) const WORK_PROMOTION_PLAN_PROVIDER_SCOPE: &str = "__work_promotion__";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PersistedLocalMember {
    pub version: u32,
    pub workspace_id: String,
    pub provider_id: String,
    pub slot_key: String,
    pub metadata: LocalTargetMetadata,
}

impl PersistedLocalMember {
    pub fn validate(&self) -> Result<()> {
        if self.version != EXT_VERSION {
            return Err(Error::Schema);
        }
        text(&self.workspace_id, 256)?;
        text(&self.provider_id, 128)?;
        if !identity::is_local_provider(&self.provider_id) {
            return Err(Error::Schema);
        }
        text(&self.slot_key, 2048)?;
        self.metadata
            .local_member
            .external_id()
            .map_err(|_| Error::Schema)?;
        if let Some(work_ext) = &self.metadata.work_external_id {
            work_ext.key().map_err(|_| Error::Schema)?;
            identity::validate_authorized_namespace(
                identity::LOCAL_PUBLICATION_PROVIDER,
                &identity::AccountScope::Shared,
                &work_ext.namespace,
            )
            .map_err(|_| Error::Schema)?;
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TargetProjectionBodyState {
    pub version: u32,
    pub workspace_id: String,
    pub command_id: String,
    pub target_key: String,
    pub work_key: String,
    pub baseline: trove_core::library::catalog::projection::ObservedWorkBodyBaseline,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub conflicted: bool,
}

impl TargetProjectionBodyState {
    pub fn validate(&self) -> Result<()> {
        if self.version != EXT_VERSION {
            return Err(Error::Schema);
        }
        text(&self.workspace_id, 256)?;
        uuid(&self.command_id)?;
        text(&self.target_key, 256)?;
        text(&self.work_key, 4096)?;
        Ok(())
    }
}

const MAX_FENCE_BLOCKED_COMMANDS: usize = 256;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkBodyConflictFence {
    pub version: u32,
    pub conflict_id: String,
    pub workspace_id: String,
    pub work_key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub work_item_id: Option<String>,
    pub command_id: String,
    pub target_key: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub blocked_commands: Vec<String>,
}

impl WorkBodyConflictFence {
    pub fn validate(&self) -> Result<()> {
        if self.version != EXT_VERSION {
            return Err(Error::Schema);
        }
        uuid(&self.conflict_id)?;
        text(&self.workspace_id, 256)?;
        text(&self.work_key, 4096)?;
        if let Some(work_item_id) = self.work_item_id.as_deref() {
            uuid(work_item_id)?;
        }
        uuid(&self.command_id)?;
        text(&self.target_key, 256)?;
        if self.blocked_commands.len() > MAX_FENCE_BLOCKED_COMMANDS {
            return Err(Error::Schema);
        }
        for cmd in &self.blocked_commands {
            uuid(cmd)?;
        }
        Ok(())
    }
}

#[cfg(test)]
pub(crate) type BodyConflictHook = std::sync::Arc<
    dyn Fn() -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + Send>>
        + Send
        + Sync,
>;

#[cfg(test)]
#[derive(Default)]
pub(crate) struct BodyConflictWriteHooks {
    pub(crate) before_write: Option<BodyConflictHook>,
    pub(crate) mid_tx: Option<BodyConflictHook>,
    pub(crate) after_commit: Option<BodyConflictHook>,
}

fn work_body_conflict_fence_remote_key(work_key: &str) -> String {
    blake3::hash(work_key.as_bytes()).to_hex().to_string()
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubscriptionProjectionQuarantine {
    pub version: u32,
    pub workspace_id: String,
    pub provider_id: String,
    pub command_id: String,
    pub target_key: String,
    pub source_id: String,
    pub source_version: String,
    pub error_code: i32,
    pub diagnostic_label: String,
    pub quarantined_at_ms: i64,
}

impl SubscriptionProjectionQuarantine {
    pub fn validate(&self) -> Result<()> {
        if self.version != EXT_VERSION {
            return Err(Error::Schema);
        }
        text(&self.workspace_id, 256)?;
        text(&self.provider_id, 128)?;
        uuid(&self.command_id)?;
        text(&self.target_key, 256)?;
        if self.source_id.is_empty()
            || self.source_id.len() > 4096
            || self.source_id.contains('\0')
            || self.source_version.len() > 4096
            || self.source_version.contains('\0')
        {
            return Err(Error::Schema);
        }
        text(&self.diagnostic_label, 256)?;
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResumableRetryState {
    pub command_id: String,
    pub attempts: u32,
    pub zero_progress_attempts: u32,
    pub progress_bytes: u64,
    pub published_files: u64,
    pub last_failed_attempt: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider_wait_until_ms: Option<i64>,
}

impl ResumableRetryState {
    pub(crate) fn validate(&self) -> Result<()> {
        uuid(&self.command_id)?;
        if self.attempts == 0 || self.attempts >= super::retry::MAX_RESUMABLE_ATTEMPTS {
            return Err(Error::Schema);
        }
        if self.zero_progress_attempts > super::retry::MAX_RESUMABLE_ZERO_PROGRESS_ATTEMPTS {
            return Err(Error::Schema);
        }
        if self.last_failed_attempt == 0 {
            return Err(Error::Schema);
        }
        if self.provider_wait_until_ms.is_some_and(|ms| ms < 0) {
            return Err(Error::Schema);
        }
        Ok(())
    }
}

/// Subscription config fields frozen at live-run admission that are not
/// independently recoverable from the resolved `RouteChoice` or `SubmitJob`
/// (e.g. explicit `route_policy` under a provider override, and `initial_window`
/// on uncheckpointed ordinary runs).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ActiveRunConfigSnapshot {
    pub command_id: String,
    pub route_policy: trove_core::library::catalog::SubscriptionRoute,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub initial_window: Option<SubscriptionInitialWindow>,
}

impl ActiveRunConfigSnapshot {
    pub(crate) fn validate(&self) -> Result<()> {
        uuid(&self.command_id)?;
        if let Some(window) = &self.initial_window {
            window.validate().map_err(|_| Error::Schema)?;
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SubscriptionRuntimeExt {
    pub version: u32,
    pub subscription_item_id: String,
    pub workspace_id: String,
    pub provider_id: String,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub initial_window_frozen: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub frozen_initial_window: Option<SubscriptionInitialWindow>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub initial_after: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub head_only: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub committed_filters: Option<SubscriptionFilters>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_filter_rebind: Option<PendingFilterRebind>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_run_proof: Option<ActiveRunCredentialProof>,
    /// A retry can pause again on the same command. Previews have no active command.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_credential_pause_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_run_proof: Option<LastRunExecutionProof>,
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub retained_run_proofs: std::collections::BTreeMap<String, LastRunExecutionProof>,
    /// Targets already published and projected in an incomplete ordinary run
    /// (`source_id -> source_version`). Prevents hourly re-processing of already-published
    /// items when a sibling target hits a terminal item-level failure while preserving
    /// strict checkpoint and `skip_keys` invariants. Cleared on clean ordinary completion
    /// or committed filter rebind.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub completed_targets: std::collections::BTreeMap<String, String>,
    /// Targets quarantined due to a terminal per-target projection failure
    /// (`source_id -> QuarantinedTarget`). Prevents endless re-processing loops on the
    /// same broken `(source_id, source_version)` while allowing genuine newer versions
    /// of the same target to project cleanly.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub quarantined_targets: std::collections::BTreeMap<String, QuarantinedTarget>,
    /// Progress-gated bounded retry state for an active rate-limited resumable job
    /// currently held in `retry_wait` / `retrying`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resumable_retry: Option<ResumableRetryState>,
    /// Frozen subscription route policy and initial window captured at live-run
    /// admission for fail-closed binding validation across retries.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_run_config: Option<ActiveRunConfigSnapshot>,
}

impl SubscriptionRuntimeExt {
    pub(crate) fn empty(workspace_id: &str, provider_id: &str, subscription_item_id: &str) -> Self {
        Self {
            version: EXT_VERSION,
            subscription_item_id: subscription_item_id.into(),
            workspace_id: workspace_id.into(),
            provider_id: provider_id.into(),
            initial_window_frozen: false,
            frozen_initial_window: None,
            initial_after: None,
            head_only: false,
            committed_filters: None,
            pending_filter_rebind: None,
            active_run_proof: None,
            last_credential_pause_id: None,
            last_run_proof: None,
            retained_run_proofs: std::collections::BTreeMap::new(),
            completed_targets: std::collections::BTreeMap::new(),
            quarantined_targets: std::collections::BTreeMap::new(),
            resumable_retry: None,
            active_run_config: None,
        }
    }

    pub(crate) fn validate(&self) -> Result<()> {
        if self.version != EXT_VERSION {
            return Err(Error::Schema);
        }
        uuid(&self.subscription_item_id)?;
        text(&self.workspace_id, 256)?;
        text(&self.provider_id, 128)?;
        if self.head_only && self.initial_after.is_some() {
            return Err(Error::Schema);
        }
        if (self.head_only || self.initial_after.is_some() || self.frozen_initial_window.is_some())
            && !self.initial_window_frozen
        {
            return Err(Error::Schema);
        }
        if let Some(window) = &self.frozen_initial_window {
            window.validate().map_err(|_| Error::Schema)?;
        }
        if let Some(after) = &self.initial_after {
            let canonical = canonical_rfc3339_utc(after).map_err(|_| Error::Schema)?;
            if canonical != *after {
                return Err(Error::Schema);
            }
        }
        if let Some(rebind) = &self.pending_filter_rebind {
            uuid(&rebind.command_id)?;
            if rebind.target_revision == 0 {
                return Err(Error::Schema);
            }
        }
        if let Some(id) = &self.last_credential_pause_id {
            uuid(id)?;
        }
        if let Some(active) = &self.active_run_proof {
            uuid(&active.command_id)?;
            uuid(&active.account_id)?;
            if active.credential_revision == 0 {
                return Err(Error::Schema);
            }
            text(&active.remote_account_key, 1024)?;
        }
        if let Some(last) = &self.last_run_proof {
            validate_run_proof(last)?;
        }
        if self.retained_run_proofs.len() > MAX_RETAINED_RUN_PROOFS {
            return Err(Error::Schema);
        }
        for (cmd, proof) in &self.retained_run_proofs {
            if *cmd != proof.command_id {
                return Err(Error::Schema);
            }
            validate_run_proof(proof)?;
        }
        if self.completed_targets.len() > MAX_COMPLETED_TARGETS {
            return Err(Error::Schema);
        }
        for (target_id, version) in &self.completed_targets {
            if target_id.is_empty()
                || target_id.len() > 4096
                || target_id.contains('\0')
                || version.len() > 4096
                || version.contains('\0')
            {
                return Err(Error::Schema);
            }
        }
        if self.quarantined_targets.len() > MAX_QUARANTINED_TARGETS {
            return Err(Error::Schema);
        }
        for (target_id, quarantined) in &self.quarantined_targets {
            if target_id.is_empty()
                || target_id.len() > 4096
                || target_id.contains('\0')
                || quarantined.version.len() > 4096
                || quarantined.version.contains('\0')
            {
                return Err(Error::Schema);
            }
            text(&quarantined.diagnostic_label, 256)?;
            uuid(&quarantined.command_id)?;
        }
        if let Some(retry) = &self.resumable_retry {
            retry.validate()?;
        }
        if let Some(cfg) = &self.active_run_config {
            cfg.validate()?;
        }
        Ok(())
    }

    /// Merge newly published and projected targets into the bounded `completed_targets` map,
    /// guaranteeing serialized record size stays safely below `MAX_EXT_RECORD_BYTES`.
    pub(crate) fn record_completed_targets(
        &mut self,
        published: &std::collections::BTreeMap<String, String>,
    ) {
        for (target_id, version) in published {
            if target_id.is_empty()
                || target_id.len() > 4096
                || target_id.contains('\0')
                || version.len() > 4096
                || version.contains('\0')
            {
                continue;
            }
            if !self.completed_targets.contains_key(target_id)
                && self.completed_targets.len() >= MAX_COMPLETED_TARGETS
            {
                break;
            }
            self.completed_targets
                .insert(target_id.clone(), version.clone());
        }
        while !self.completed_targets.is_empty() {
            match serde_json::to_vec(self) {
                Ok(bytes) if bytes.len() <= MAX_COMPLETED_TARGETS_EXT_BYTES => break,
                _ => {
                    self.completed_targets.pop_last();
                }
            }
        }
    }

    /// Merge terminally failed targets into the bounded `quarantined_targets` map,
    /// guaranteeing serialized record size stays safely below `MAX_EXT_RECORD_BYTES`.
    pub(crate) fn record_quarantined_targets(
        &mut self,
        quarantined: &std::collections::BTreeMap<String, QuarantinedTarget>,
    ) {
        for (target_id, entry) in quarantined {
            if target_id.is_empty()
                || target_id.len() > 4096
                || target_id.contains('\0')
                || entry.version.len() > 4096
                || entry.version.contains('\0')
                || text(&entry.diagnostic_label, 256).is_err()
                || uuid(&entry.command_id).is_err()
            {
                continue;
            }
            if !self.quarantined_targets.contains_key(target_id)
                && self.quarantined_targets.len() >= MAX_QUARANTINED_TARGETS
            {
                self.quarantined_targets.pop_first();
            }
            self.quarantined_targets
                .insert(target_id.clone(), entry.clone());
        }
        while !self.quarantined_targets.is_empty() {
            match serde_json::to_vec(self) {
                Ok(bytes) if bytes.len() <= MAX_COMPLETED_TARGETS_EXT_BYTES => break,
                _ => {
                    if self.completed_targets.pop_last().is_none() {
                        self.quarantined_targets.pop_first();
                    }
                }
            }
        }
    }

    pub(crate) fn proof_for_command(&self, command_id: &str) -> Option<&LastRunExecutionProof> {
        self.retained_run_proofs.get(command_id).or_else(|| {
            self.last_run_proof
                .as_ref()
                .filter(|p| p.command_id == command_id)
        })
    }
}

fn validate_run_proof(last: &LastRunExecutionProof) -> Result<()> {
    uuid(&last.command_id)?;
    if let Some(account_id) = &last.account_id {
        uuid(account_id)?;
    }
    if last.credential_revision == Some(0) {
        return Err(Error::Schema);
    }
    if let Some(remote) = &last.remote_account_key {
        text(remote, 1024)?;
    }
    node_id(&last.execution_node_id)?;
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InventoryAssociationOwnership {
    RuleCreated,
    Reused,
    AccountConflict,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InventoryAssociationMeta {
    pub version: u32,
    pub workspace_id: String,
    pub provider_id: String,
    pub account_id: String,
    pub collection: String,
    pub rule_revision: u64,
    pub target: String,
    pub target_key: String,
    pub item_id: String,
    pub created_config_revision: u64,
    pub created_config_fingerprint: String,
    pub ownership: InventoryAssociationOwnership,
    pub conflict: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub conflicting_account_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub author_username: Option<String>,
}

fn validate_blake3_hex(value: &str) -> Result<()> {
    if value.len() != 64
        || !value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        || blake3::Hash::from_hex(value).is_err()
    {
        return Err(Error::Schema);
    }
    Ok(())
}

impl InventoryAssociationMeta {
    pub fn validate(&self) -> Result<()> {
        if self.version != EXT_VERSION {
            return Err(Error::Schema);
        }
        text(&self.workspace_id, 256)?;
        text(&self.provider_id, 128)?;
        uuid(&self.account_id)?;
        crate::account_inventory::collection_id(&self.collection)?;
        text(&self.target, 128)?;
        text(&self.target_key, 2048)?;
        uuid(&self.item_id)?;
        if self.created_config_revision == 0 {
            return Err(Error::Schema);
        }
        validate_blake3_hex(&self.created_config_fingerprint)?;
        if self.ownership == InventoryAssociationOwnership::AccountConflict && !self.conflict {
            return Err(Error::Schema);
        }
        if let Some(conflict_account) = &self.conflicting_account_id {
            uuid(conflict_account)?;
        }
        if let Some(name) = &self.display_name {
            text(name, 512)?;
        }
        if let Some(username) = &self.author_username {
            text(username, 256)?;
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AutoCancelState {
    Scheduled,
    Pulling,
    Reviewing,
    PendingVerification,
    Completed,
    Revoked,
    Alerted,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AutoCancelTermsSummary {
    pub label: String,
    pub effect: trove_integration_protocol::CancellationEffect,
    pub provider_revision_hex: String,
    pub renews_at_ms: Option<i64>,
    pub expires_at_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub expires_at_is_charge_time: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InventoryAutoCancelReservation {
    pub version: u32,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub workspace_id: String,
    pub account_id: String,
    pub provider_id: String,
    pub artifact: String,
    pub remote_account_key: String,
    pub target_key: String,
    pub plan_key: String,
    pub billing_cycle_at_ms: i64,
    pub credential_revision: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub account_revision: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub collection: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub membership_key: Option<trove_integration_protocol::MembershipKey>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub route: Option<RouteChoice>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subscription_item_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_config_fingerprint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub frozen_execution_node_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cancellation_effect: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub terms_summary: Option<AutoCancelTermsSummary>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason_id: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub anti_renewal_priority: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pull_started_at_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pull_last_progress_at_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pull_last_progress_signature: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pull_command_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub pull_settled: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pull_finished_at_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review_preview_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub confirm_command_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub alert: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub incomplete_items: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revoked_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verified_outcome: Option<String>,
    pub state: AutoCancelState,
}

impl Default for InventoryAutoCancelReservation {
    fn default() -> Self {
        Self {
            version: EXT_VERSION,
            workspace_id: String::new(),
            account_id: String::new(),
            provider_id: String::new(),
            artifact: String::new(),
            remote_account_key: String::new(),
            target_key: String::new(),
            plan_key: String::new(),
            billing_cycle_at_ms: 0,
            credential_revision: 0,
            account_revision: None,
            collection: None,
            membership_key: None,
            route: None,
            subscription_item_id: None,
            expected_config_fingerprint: None,
            frozen_execution_node_id: None,
            cancellation_effect: None,
            terms_summary: None,
            reason_id: None,
            anti_renewal_priority: false,
            pull_started_at_ms: None,
            pull_last_progress_at_ms: None,
            pull_last_progress_signature: None,
            pull_command_ids: Vec::new(),
            pull_settled: false,
            pull_finished_at_ms: None,
            review_preview_id: None,
            confirm_command_id: None,
            alert: None,
            incomplete_items: Vec::new(),
            revoked_reason: None,
            verified_outcome: None,
            state: AutoCancelState::Scheduled,
        }
    }
}

impl InventoryAutoCancelReservation {
    pub fn validate(&self) -> Result<()> {
        if self.version != EXT_VERSION {
            return Err(Error::Schema);
        }
        if !self.workspace_id.is_empty() {
            text(&self.workspace_id, 256)?;
        }
        uuid(&self.account_id)?;
        text(&self.provider_id, 128)?;
        text(&self.artifact, 256)?;
        text(&self.remote_account_key, 1024)?;
        text(&self.target_key, 2048)?;
        text(&self.plan_key, 2048)?;
        if self.billing_cycle_at_ms <= 0 || self.credential_revision == 0 {
            return Err(Error::Schema);
        }
        if self.account_revision == Some(0) {
            return Err(Error::Schema);
        }
        if let Some(collection) = &self.collection {
            crate::account_inventory::collection_id(collection)?;
        }
        if let Some(key) = &self.membership_key
            && (key.target.key != self.target_key || key.plan.key != self.plan_key)
        {
            return Err(Error::Schema);
        }
        if let Some(item_id) = &self.subscription_item_id {
            uuid(item_id)?;
        }
        if let Some(fp) = &self.expected_config_fingerprint {
            validate_blake3_hex(fp)?;
        }
        if let Some(node) = &self.frozen_execution_node_id {
            node_id(node)?;
        }
        if let Some(effect) = &self.cancellation_effect {
            text(effect, 64)?;
        }
        if let Some(summary) = &self.terms_summary {
            text(&summary.label, 512)?;
            trove_integration_protocol::Digest::from_hex(&summary.provider_revision_hex)
                .map_err(|_| Error::Schema)?;
            if summary.expires_at_is_charge_time && summary.expires_at_ms.is_none() {
                return Err(Error::Schema);
            }
        }
        if let Some(reason) = &self.reason_id {
            text(reason, 128)?;
        }
        if self.pull_command_ids.len() > 256 {
            return Err(Error::Schema);
        }
        for cmd in &self.pull_command_ids {
            uuid(cmd)?;
        }
        if self.pull_finished_at_ms.is_some_and(|ms| ms <= 0) {
            return Err(Error::Schema);
        }
        if let Some(preview_id) = &self.review_preview_id {
            uuid(preview_id)?;
        }
        if let Some(command_id) = &self.confirm_command_id {
            uuid(command_id)?;
        }
        if let Some(alert) = &self.alert {
            text(alert, 512)?;
        }
        if self.incomplete_items.len() > 256 {
            return Err(Error::Schema);
        }
        for item in &self.incomplete_items {
            text(item, 1024)?;
        }
        if let Some(reason) = &self.revoked_reason {
            text(reason, 256)?;
        }
        if let Some(outcome) = &self.verified_outcome {
            text(outcome, 64)?;
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct AutoCancelCommandReceipt {
    pub version: u32,
    pub command_id: String,
    pub fingerprint_hex: String,
    pub receipt: InventoryAutoCancelReservation,
}

impl AutoCancelCommandReceipt {
    pub(crate) fn validate(&self) -> Result<()> {
        if self.version != EXT_VERSION {
            return Err(Error::Schema);
        }
        uuid(&self.command_id)?;
        trove_integration_protocol::Digest::from_hex(&self.fingerprint_hex)
            .map_err(|_| Error::Schema)?;
        self.receipt.validate()
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
#[allow(clippy::large_enum_variant)]
pub(crate) enum PendingInventoryEffectPayload {
    MirrorPause {
        workspace_id: String,
        provider_id: String,
        account_id: String,
        item_id: String,
        expected_config_revision: u64,
    },
    AutoCancelCandidate {
        workspace_id: String,
        provider_id: String,
        artifact: String,
        account_id: String,
        collection: String,
        membership: trove_integration_protocol::Membership,
        billing_cycle_at_ms: i64,
        route: RouteChoice,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reason_id: Option<String>,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PendingInventoryEffect {
    pub version: u32,
    pub effect_key: String,
    pub payload: PendingInventoryEffectPayload,
}

impl PendingInventoryEffect {
    pub(crate) fn validate(&self) -> Result<()> {
        if self.version != EXT_VERSION {
            return Err(Error::Schema);
        }
        text(&self.effect_key, 128)?;
        match &self.payload {
            PendingInventoryEffectPayload::MirrorPause {
                workspace_id,
                provider_id,
                account_id,
                item_id,
                expected_config_revision,
            } => {
                text(workspace_id, 256)?;
                text(provider_id, 128)?;
                uuid(account_id)?;
                uuid(item_id)?;
                if *expected_config_revision == 0 {
                    return Err(Error::Schema);
                }
            }
            PendingInventoryEffectPayload::AutoCancelCandidate {
                workspace_id,
                provider_id,
                artifact,
                account_id,
                collection,
                membership,
                billing_cycle_at_ms,
                route,
                reason_id,
            } => {
                text(workspace_id, 256)?;
                text(provider_id, 128)?;
                text(artifact, 256)?;
                uuid(account_id)?;
                crate::account_inventory::collection_id(collection)?;
                text(&membership.key.target.key, 2048)?;
                text(&membership.key.plan.key, 2048)?;
                if *billing_cycle_at_ms <= 0 || route.selection.is_none() {
                    return Err(Error::Schema);
                }
                if let Some(reason) = reason_id {
                    text(reason, 128)?;
                }
            }
        }
        Ok(())
    }

    pub(crate) fn provider_id(&self) -> &str {
        match &self.payload {
            PendingInventoryEffectPayload::MirrorPause { provider_id, .. }
            | PendingInventoryEffectPayload::AutoCancelCandidate { provider_id, .. } => provider_id,
        }
    }

    pub(crate) fn account_id(&self) -> &str {
        match &self.payload {
            PendingInventoryEffectPayload::MirrorPause { account_id, .. }
            | PendingInventoryEffectPayload::AutoCancelCandidate { account_id, .. } => account_id,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct AccountIdentityState {
    pub version: u32,
    pub account_id: String,
    pub provider_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bound_remote_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mismatched_credential_revision: Option<u64>,
    #[serde(default)]
    pub wake_credential_revision: u64,
}

impl AccountIdentityState {
    pub(crate) fn empty(account_id: &str, provider_id: &str) -> Self {
        Self {
            version: EXT_VERSION,
            account_id: account_id.into(),
            provider_id: provider_id.into(),
            bound_remote_id: None,
            mismatched_credential_revision: None,
            wake_credential_revision: 0,
        }
    }

    pub(crate) fn validate(&self) -> Result<()> {
        if self.version != EXT_VERSION {
            return Err(Error::Schema);
        }
        uuid(&self.account_id)?;
        text(&self.provider_id, 128)?;
        if let Some(remote) = &self.bound_remote_id {
            text(remote, 1024)?;
        }
        if self.mismatched_credential_revision == Some(0) {
            return Err(Error::Schema);
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SubscriptionEnabledCommandReceipt {
    pub version: u32,
    pub command_id: String,
    pub workspace_id: String,
    pub item_id: String,
    pub enabled: bool,
    pub clear_credential_pause: bool,
    pub target_pause_id: Option<String>,
    pub applied: bool,
}

impl SubscriptionEnabledCommandReceipt {
    pub fn new(
        command_id: String,
        workspace_id: String,
        item_id: String,
        enabled: bool,
        clear_credential_pause: bool,
        target_pause_id: Option<String>,
    ) -> Self {
        Self {
            version: EXT_VERSION,
            command_id,
            workspace_id,
            item_id,
            enabled,
            clear_credential_pause,
            target_pause_id,
            applied: false,
        }
    }

    pub fn validate(&self) -> Result<()> {
        if self.version != EXT_VERSION {
            return Err(Error::Schema);
        }
        uuid(&self.command_id)?;
        text(&self.workspace_id, 256)?;
        uuid(&self.item_id)?;
        if self.clear_credential_pause && !self.enabled {
            return Err(Error::Schema);
        }
        if let Some(id) = &self.target_pause_id {
            if !self.clear_credential_pause {
                return Err(Error::Schema);
            }
            uuid(id)?;
        }
        Ok(())
    }

    pub fn matches_intent(
        &self,
        workspace_id: &str,
        item_id: &str,
        enabled: bool,
        clear_credential_pause: bool,
    ) -> bool {
        self.workspace_id == workspace_id
            && self.item_id == item_id
            && self.enabled == enabled
            && self.clear_credential_pause == clear_credential_pause
    }
}

const KIND_JOB_ERROR: &str = "job-error";

pub(crate) async fn job_error_id(
    db: &impl ConnectionTrait,
    command: &str,
) -> Result<Option<String>> {
    let id: Option<String> = read_ext_in(db, KIND_JOB_ERROR, "", "", command).await?;
    if let Some(value) = id.as_deref() {
        uuid(value).map_err(|_| Error::Schema)?;
    }
    Ok(id)
}

pub(crate) async fn record_job_error(
    tx: &DatabaseTransaction,
    command: &str,
    id: Option<&str>,
) -> Result<()> {
    uuid(command)?;
    match id {
        Some(value) => {
            uuid(value)?;
            upsert_ext_in(tx, KIND_JOB_ERROR, "", "", command, &value).await
        }
        None => delete_ext_in(tx, KIND_JOB_ERROR, "", "", command).await,
    }
}

const KIND_ATTACHMENT_REUSE: &str = "attachment-reuse";

/// Publication owners alone do not attest the quality revision. Only an
/// explicit proof from the publication transaction can authorize lending.
pub(crate) async fn record_attachment_reuse(
    tx: &DatabaseTransaction,
    workspace: &str,
    provider: &str,
    slot: &str,
    key: Option<&str>,
) -> Result<()> {
    match key {
        Some(key) => {
            upsert_ext_in(tx, KIND_ATTACHMENT_REUSE, workspace, provider, slot, &key).await
        }
        None => delete_ext_in(tx, KIND_ATTACHMENT_REUSE, workspace, provider, slot).await,
    }
}

pub(crate) async fn verified_attachment_slots(
    tx: &DatabaseTransaction,
    workspace: &str,
    provider: &str,
    slots: &[String],
    key: &str,
) -> Result<BTreeSet<String>> {
    if slots.is_empty() {
        return Ok(BTreeSet::new());
    }
    let rows = rows::Entity::find()
        .filter(rows::Column::Kind.eq(KIND_ATTACHMENT_REUSE))
        .filter(rows::Column::Workspace.eq(workspace))
        .filter(rows::Column::Provider.eq(provider))
        .filter(rows::Column::RemoteKey.is_in(slots.iter().cloned()))
        .filter(rows::Column::Payload.eq(encode_ext(&key)?))
        .all(tx)
        .await?;
    Ok(rows.into_iter().map(|row| row.remote_key).collect())
}

pub(crate) const KIND_JOB_RESULTS: &str = "job-results";
pub(crate) const KIND_JOB_RESULT_PAGE: &str = "job-result-page";

pub(crate) fn is_internal_kind(kind: &str) -> bool {
    matches!(
        kind,
        KIND_JOB_ERROR
            | super::quality::QUEUE
            | super::quality::TASK
            | KIND_PROVIDER_HOLD
            | KIND_ATTACHMENT_REUSE
            | KIND_PROVIDER_WINDOW
            | KIND_JOB_RESULTS
            | KIND_JOB_RESULT_PAGE
            | super::subscriptions::manual::RECEIPT
            | super::subscriptions::manual::PENDING
            | KIND_RUN_SKIPS
            | KIND_SUBSCRIPTION_RUNTIME_EXT
            | KIND_INVENTORY_ASSOCIATION_META
            | KIND_INVENTORY_AUTO_CANCEL
            | KIND_INVENTORY_AUTO_CANCEL_CMD
            | KIND_INVENTORY_PENDING_EFFECT
            | KIND_INVENTORY_RULE_REVISION_FLOOR
            | KIND_ACCOUNT_IDENTITY_STATE
            | KIND_LOCAL_MEMBER_IDENTITY
            | KIND_SUBSCRIPTION_PROJECTION_QUARANTINE
            | KIND_TARGET_PROJECTION_BODY_STATE
            | KIND_WORK_BODY_CONFLICT_FENCE
            | KIND_WORK_PROMOTION_PLAN
            | KIND_SUBSCRIPTION_ENABLED_CMD
            | KIND_PAID_SYNC_PREVIEW
            | KIND_PAID_SYNC_RECEIPT
            | KIND_PAID_SYNC_MANAGED
    )
}

pub(crate) fn row_id(kind: &str, workspace: &str, provider: &str, remote_key: &str) -> String {
    let encoded =
        serde_json::to_vec(&(kind, workspace, provider, remote_key)).expect("ext row key");
    format!("ext:{kind}:{}", blake3::hash(&encoded).to_hex())
}

pub(crate) fn json_field(db: &impl ConnectionTrait, bytes: Expr, name: &'static str) -> Expr {
    use sea_orm::sea_query::{Alias, Func};
    if db.get_database_backend() == DbBackend::Sqlite {
        Expr::from(
            Func::cust(Alias::new("json_extract"))
                .arg(bytes.cast_as(Alias::new("text")))
                .arg(Expr::val(format!("$.{name}"))),
        )
    } else {
        let text = Func::cust(Alias::new("convert_from"))
            .arg(bytes)
            .arg(Expr::val("UTF8"));
        Expr::from(
            Func::cust(Alias::new("json_extract_path_text"))
                .arg(Expr::from(text).cast_as(Alias::new("json")))
                .arg(Expr::val(name)),
        )
    }
}

pub(crate) fn encode_ext<T: Serialize>(value: &T) -> Result<Vec<u8>> {
    let bytes = serde_json::to_vec(value).map_err(|_| Error::Schema)?;
    if bytes.len() > MAX_EXT_RECORD_BYTES {
        return Err(Error::Capacity);
    }
    Ok(bytes)
}

pub(crate) fn decode_ext<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    if bytes.len() > MAX_EXT_RECORD_BYTES {
        return Err(Error::Schema);
    }
    serde_json::from_slice(bytes).map_err(|_| Error::Schema)
}

pub(super) async fn upsert_ext_in<T: Serialize>(
    tx: &DatabaseTransaction,
    kind: &str,
    workspace: &str,
    provider: &str,
    remote_key: &str,
    value: &T,
) -> Result<()> {
    let id = row_id(kind, workspace, provider, remote_key);
    let existing = rows::Entity::find_by_id(&id).one(tx).await?;
    let next_revision = existing
        .as_ref()
        .map_or(0i64, |row| row.revision)
        .checked_add(1)
        .ok_or(Error::Capacity)?;
    let model = rows::ActiveModel {
        id: Set(id),
        kind: Set(kind.into()),
        workspace: Set(workspace.into()),
        provider: Set(provider.into()),
        remote_key: Set(remote_key.into()),
        revision: Set(next_revision),
        payload: Set(encode_ext(value)?),
    };
    rows::Entity::insert(model)
        .on_conflict(
            OnConflict::column(rows::Column::Id)
                .update_columns([rows::Column::Revision, rows::Column::Payload])
                .to_owned(),
        )
        .exec_without_returning(tx)
        .await?;
    Ok(())
}

pub(super) async fn read_ext_in<T: serde::de::DeserializeOwned>(
    db: &impl ConnectionTrait,
    kind: &str,
    workspace: &str,
    provider: &str,
    remote_key: &str,
) -> Result<Option<T>> {
    let id = row_id(kind, workspace, provider, remote_key);
    let Some(row) = rows::Entity::find_by_id(&id).one(db).await? else {
        return Ok(None);
    };
    if row.kind != kind
        || row.workspace != workspace
        || row.provider != provider
        || row.remote_key != remote_key
        || row.revision <= 0
    {
        return Err(Error::Schema);
    }
    Ok(Some(decode_ext(&row.payload)?))
}

async fn delete_ext_in(
    tx: &DatabaseTransaction,
    kind: &str,
    workspace: &str,
    provider: &str,
    remote_key: &str,
) -> Result<()> {
    let id = row_id(kind, workspace, provider, remote_key);
    rows::Entity::delete_by_id(id).exec(tx).await?;
    Ok(())
}

pub(super) async fn save_run_skips(
    tx: &DatabaseTransaction,
    workspace: &str,
    provider: &str,
    command_id: &str,
    total: u64,
    counts: &weft_plugin_sdk::SkipCounts,
) -> Result<()> {
    counts.validate(total).map_err(|_| Error::Schema)?;
    if total == 0 {
        return Ok(());
    }
    upsert_ext_in(tx, KIND_RUN_SKIPS, workspace, provider, command_id, counts).await
}

pub(super) fn run_skips(total: u64, payload: Option<&[u8]>) -> Result<Vec<DiscoverySkip>> {
    let counts = match payload {
        Some(bytes) => decode_ext(bytes)?,
        None => weft_plugin_sdk::SkipCounts::unknown(total),
    };
    counts.validate(total).map_err(|_| Error::Schema)?;
    Ok(crate::skips::wire(&counts))
}

pub(super) fn settled_quarantine_count(payload: &[u8]) -> Result<u64> {
    let ext: SubscriptionRuntimeExt = decode_ext(payload)?;
    ext.validate()?;
    Ok(ext.quarantined_targets.len() as u64)
}

pub(crate) async fn read_subscription_ext_in(
    db: &impl ConnectionTrait,
    workspace: &str,
    provider: &str,
    subscription_item_id: &str,
) -> Result<Option<SubscriptionRuntimeExt>> {
    let value: Option<SubscriptionRuntimeExt> = read_ext_in(
        db,
        KIND_SUBSCRIPTION_RUNTIME_EXT,
        workspace,
        provider,
        subscription_item_id,
    )
    .await?;
    if let Some(ext) = &value {
        ext.validate()?;
    }
    Ok(value)
}

pub(crate) async fn upsert_subscription_ext_in(
    tx: &DatabaseTransaction,
    ext: &SubscriptionRuntimeExt,
) -> Result<()> {
    ext.validate()?;
    upsert_ext_in(
        tx,
        KIND_SUBSCRIPTION_RUNTIME_EXT,
        &ext.workspace_id,
        &ext.provider_id,
        &ext.subscription_item_id,
        ext,
    )
    .await
}

pub(crate) fn inventory_association_remote_key(
    account_id: &str,
    collection: &str,
    target: &str,
) -> String {
    let encoded = serde_json::to_vec(&(
        "inventory-association-meta.v1",
        account_id,
        collection,
        target,
    ))
    .expect("association remote key");
    blake3::hash(&encoded).to_hex().to_string()
}

pub(crate) async fn read_inventory_association_meta_in(
    db: &impl ConnectionTrait,
    workspace: &str,
    provider: &str,
    account_id: &str,
    collection: &str,
    target: &str,
) -> Result<Option<InventoryAssociationMeta>> {
    let remote_key = inventory_association_remote_key(account_id, collection, target);
    let value: Option<InventoryAssociationMeta> = read_ext_in(
        db,
        KIND_INVENTORY_ASSOCIATION_META,
        workspace,
        provider,
        &remote_key,
    )
    .await?;
    if let Some(meta) = &value {
        meta.validate()?;
    }
    Ok(value)
}

pub(crate) async fn upsert_inventory_association_meta_in(
    tx: &DatabaseTransaction,
    meta: &InventoryAssociationMeta,
) -> Result<()> {
    meta.validate()?;
    let remote_key =
        inventory_association_remote_key(&meta.account_id, &meta.collection, &meta.target);
    upsert_ext_in(
        tx,
        KIND_INVENTORY_ASSOCIATION_META,
        &meta.workspace_id,
        &meta.provider_id,
        &remote_key,
        meta,
    )
    .await
}

pub(crate) async fn delete_inventory_association_meta_in(
    tx: &DatabaseTransaction,
    workspace: &str,
    provider: &str,
    account_id: &str,
    collection: &str,
    target: &str,
) -> Result<()> {
    let remote_key = inventory_association_remote_key(account_id, collection, target);
    delete_ext_in(
        tx,
        KIND_INVENTORY_ASSOCIATION_META,
        workspace,
        provider,
        &remote_key,
    )
    .await
}

pub(crate) async fn list_inventory_association_meta_for_account_in(
    db: &impl ConnectionTrait,
    account_id: &str,
    collection: Option<&str>,
) -> Result<Vec<InventoryAssociationMeta>> {
    let rows = rows::Entity::find()
        .filter(rows::Column::Kind.eq(KIND_INVENTORY_ASSOCIATION_META))
        .order_by_asc(rows::Column::Id)
        .all(db)
        .await?;
    let mut output = Vec::new();
    for row in rows {
        let meta: InventoryAssociationMeta = decode_ext(&row.payload)?;
        meta.validate()?;
        if meta.account_id == account_id
            && collection.is_none_or(|expected| meta.collection == expected)
        {
            output.push(meta);
        }
    }
    Ok(output)
}

pub(crate) async fn has_association_conflict_for_rule_in(
    db: &impl ConnectionTrait,
    account_id: &str,
    collection: &str,
) -> Result<bool> {
    Ok(
        list_inventory_association_meta_for_account_in(db, account_id, Some(collection))
            .await?
            .into_iter()
            .any(|meta| meta.conflict),
    )
}

pub(crate) async fn has_association_conflict_for_target_in(
    db: &impl ConnectionTrait,
    account_id: &str,
    provider_id: &str,
    target_key: &str,
) -> Result<bool> {
    let rows = rows::Entity::find()
        .filter(rows::Column::Kind.eq(KIND_INVENTORY_ASSOCIATION_META))
        .filter(rows::Column::Provider.eq(provider_id))
        .order_by_asc(rows::Column::Id)
        .all(db)
        .await?;
    for row in rows {
        let meta: InventoryAssociationMeta = decode_ext(&row.payload)?;
        meta.validate()?;
        if meta.account_id == account_id && meta.target_key == target_key && meta.conflict {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Look up a verified `author_username` for a subscription from non-conflicting
/// inventory association metadata owned by the subscription's exact account.
pub(crate) async fn find_verified_author_username_in(
    db: &impl ConnectionTrait,
    workspace_id: &str,
    provider_id: &str,
    item_id: &str,
    account_id: &str,
) -> Result<Option<String>> {
    let rows = rows::Entity::find()
        .filter(rows::Column::Kind.eq(KIND_INVENTORY_ASSOCIATION_META))
        .filter(rows::Column::Workspace.eq(workspace_id))
        .filter(rows::Column::Provider.eq(provider_id))
        .order_by_asc(rows::Column::Id)
        .all(db)
        .await?;
    for row in rows {
        let meta: InventoryAssociationMeta = decode_ext(&row.payload)?;
        meta.validate()?;
        if meta.item_id == item_id
            && meta.account_id == account_id
            && !meta.conflict
            && let Some(username) = meta.author_username
        {
            return Ok(Some(username));
        }
    }
    Ok(None)
}

pub(crate) async fn find_valid_association_for_target_in(
    db: &impl ConnectionTrait,
    workspace_id: &str,
    provider_id: &str,
    account_id: &str,
    collection: Option<&str>,
    target_key: &str,
) -> Result<Option<InventoryAssociationMeta>> {
    let rows = rows::Entity::find()
        .filter(rows::Column::Kind.eq(KIND_INVENTORY_ASSOCIATION_META))
        .filter(rows::Column::Workspace.eq(workspace_id))
        .filter(rows::Column::Provider.eq(provider_id))
        .order_by_asc(rows::Column::Id)
        .all(db)
        .await?;
    for row in rows {
        let meta: InventoryAssociationMeta = decode_ext(&row.payload)?;
        meta.validate()?;
        if meta.account_id == account_id
            && meta.target_key == target_key
            && !meta.conflict
            && collection.is_none_or(|expected| meta.collection == expected)
        {
            return Ok(Some(meta));
        }
    }
    Ok(None)
}

pub(crate) async fn list_valid_associations_for_target_in(
    db: &impl ConnectionTrait,
    workspace_id: &str,
    provider_id: &str,
    account_id: &str,
    target_key: &str,
) -> Result<Vec<InventoryAssociationMeta>> {
    let rows = rows::Entity::find()
        .filter(rows::Column::Kind.eq(KIND_INVENTORY_ASSOCIATION_META))
        .filter(rows::Column::Workspace.eq(workspace_id))
        .filter(rows::Column::Provider.eq(provider_id))
        .order_by_asc(rows::Column::Id)
        .all(db)
        .await?;
    let mut out = Vec::new();
    for row in rows {
        let meta: InventoryAssociationMeta = decode_ext(&row.payload)?;
        meta.validate()?;
        if meta.account_id == account_id && meta.target_key == target_key && !meta.conflict {
            out.push(meta);
        }
    }
    Ok(out)
}

pub(crate) async fn has_other_valid_association_for_item_in(
    db: &impl ConnectionTrait,
    workspace_id: &str,
    provider_id: &str,
    item_id: &str,
    excluding: Option<(&str, &str, &str)>,
) -> Result<bool> {
    use crate::account_inventory::schema::association;
    let assoc_rows = association::Entity::find()
        .filter(association::Column::WorkspaceId.eq(workspace_id))
        .filter(association::Column::ItemId.eq(item_id))
        .all(db)
        .await?;
    for assoc in assoc_rows {
        if let Some((excl_account, excl_collection, excl_target)) = excluding
            && assoc.account_id == excl_account
            && assoc.collection == excl_collection
            && assoc.target == excl_target
        {
            continue;
        }
        let meta = read_inventory_association_meta_in(
            db,
            workspace_id,
            provider_id,
            &assoc.account_id,
            &assoc.collection,
            &assoc.target,
        )
        .await?;
        // A legacy association without meta or any non-conflicting meta still holds this item.
        if meta.is_none_or(|m| !m.conflict) {
            return Ok(true);
        }
    }
    Ok(false)
}

pub(crate) async fn list_inventory_auto_cancels_in(
    db: &impl ConnectionTrait,
    account_id: Option<&str>,
    workspace: Option<&str>,
) -> Result<Vec<(String, InventoryAutoCancelReservation)>> {
    let rows = rows::Entity::find()
        .filter(rows::Column::Kind.eq(KIND_INVENTORY_AUTO_CANCEL))
        .order_by_asc(rows::Column::Id)
        .all(db)
        .await?;
    let mut out = Vec::new();
    for row in rows {
        let reservation: InventoryAutoCancelReservation = decode_ext(&row.payload)?;
        reservation.validate()?;
        let effective_ws = if reservation.workspace_id.is_empty() {
            row.workspace.clone()
        } else {
            reservation.workspace_id.clone()
        };
        if account_id.is_none_or(|expected| reservation.account_id == expected)
            && workspace.is_none_or(|expected| effective_ws == expected)
        {
            out.push((effective_ws, reservation));
        }
    }
    Ok(out)
}

pub(crate) async fn has_any_auto_cancel_for_account_in(
    db: &impl ConnectionTrait,
    account_id: &str,
) -> Result<bool> {
    Ok(!list_inventory_auto_cancels_in(db, Some(account_id), None)
        .await?
        .is_empty())
}

pub(crate) fn inventory_auto_cancel_remote_key(
    account_id: &str,
    target_key: &str,
    plan_key: &str,
    billing_cycle_at_ms: i64,
) -> String {
    let encoded = serde_json::to_vec(&(
        "inventory-auto-cancel.v1",
        account_id,
        target_key,
        plan_key,
        billing_cycle_at_ms,
    ))
    .expect("auto-cancel remote key");
    blake3::hash(&encoded).to_hex().to_string()
}

/// Auto-cancel reservations are uniquely keyed across ALL workspaces by
/// `(account_id, target_key, plan_key, billing_cycle_at_ms)`, storing the
/// owning `workspace_id` inside the payload rather than the unique index key.
pub(crate) async fn read_inventory_auto_cancel_in(
    db: &impl ConnectionTrait,
    _workspace: &str,
    provider: &str,
    account_id: &str,
    target_key: &str,
    plan_key: &str,
    billing_cycle_at_ms: i64,
) -> Result<Option<InventoryAutoCancelReservation>> {
    let remote_key =
        inventory_auto_cancel_remote_key(account_id, target_key, plan_key, billing_cycle_at_ms);
    let value: Option<InventoryAutoCancelReservation> =
        read_ext_in(db, KIND_INVENTORY_AUTO_CANCEL, "", provider, &remote_key).await?;
    if let Some(reservation) = &value {
        reservation.validate()?;
    }
    Ok(value)
}

pub(crate) async fn upsert_inventory_auto_cancel_in(
    tx: &DatabaseTransaction,
    _workspace: &str,
    reservation: &InventoryAutoCancelReservation,
) -> Result<()> {
    reservation.validate()?;
    let remote_key = inventory_auto_cancel_remote_key(
        &reservation.account_id,
        &reservation.target_key,
        &reservation.plan_key,
        reservation.billing_cycle_at_ms,
    );
    upsert_ext_in(
        tx,
        KIND_INVENTORY_AUTO_CANCEL,
        "",
        &reservation.provider_id,
        &remote_key,
        reservation,
    )
    .await
}

pub(crate) async fn delete_inventory_auto_cancel_in(
    tx: &DatabaseTransaction,
    _workspace: &str,
    provider: &str,
    account_id: &str,
    target_key: &str,
    plan_key: &str,
    billing_cycle_at_ms: i64,
) -> Result<()> {
    let remote_key =
        inventory_auto_cancel_remote_key(account_id, target_key, plan_key, billing_cycle_at_ms);
    delete_ext_in(tx, KIND_INVENTORY_AUTO_CANCEL, "", provider, &remote_key).await
}

pub(crate) async fn read_auto_cancel_cmd_in(
    db: &impl ConnectionTrait,
    command_id: &str,
) -> Result<Option<AutoCancelCommandReceipt>> {
    let value: Option<AutoCancelCommandReceipt> =
        read_ext_in(db, KIND_INVENTORY_AUTO_CANCEL_CMD, "", "", command_id).await?;
    if let Some(rec) = &value {
        rec.validate()?;
    }
    Ok(value)
}

pub(crate) async fn upsert_auto_cancel_cmd_in(
    tx: &DatabaseTransaction,
    receipt: &AutoCancelCommandReceipt,
) -> Result<()> {
    receipt.validate()?;
    upsert_ext_in(
        tx,
        KIND_INVENTORY_AUTO_CANCEL_CMD,
        "",
        "",
        &receipt.command_id,
        receipt,
    )
    .await
}

pub(crate) async fn read_subscription_enabled_cmd_in(
    db: &impl ConnectionTrait,
    command_id: &str,
) -> Result<Option<SubscriptionEnabledCommandReceipt>> {
    let value: Option<SubscriptionEnabledCommandReceipt> =
        read_ext_in(db, KIND_SUBSCRIPTION_ENABLED_CMD, "", "", command_id).await?;
    if let Some(rec) = &value {
        rec.validate()?;
    }
    Ok(value)
}

pub(crate) async fn upsert_subscription_enabled_cmd_in(
    tx: &DatabaseTransaction,
    receipt: &SubscriptionEnabledCommandReceipt,
) -> Result<()> {
    receipt.validate()?;
    upsert_ext_in(
        tx,
        KIND_SUBSCRIPTION_ENABLED_CMD,
        "",
        "",
        &receipt.command_id,
        receipt,
    )
    .await
}

pub(crate) fn pending_mirror_pause_key(
    workspace_id: &str,
    item_id: &str,
    expected_config_revision: u64,
) -> String {
    let encoded = serde_json::to_vec(&(
        "pending-mirror-pause.v1",
        workspace_id,
        item_id,
        expected_config_revision,
    ))
    .expect("mirror pause key");
    blake3::hash(&encoded).to_hex().to_string()
}

pub(crate) fn pending_auto_cancel_candidate_key(
    account_id: &str,
    target_key: &str,
    plan_key: &str,
    billing_cycle_at_ms: i64,
) -> String {
    let encoded = serde_json::to_vec(&(
        "pending-auto-cancel-candidate.v1",
        account_id,
        target_key,
        plan_key,
        billing_cycle_at_ms,
    ))
    .expect("auto cancel candidate key");
    blake3::hash(&encoded).to_hex().to_string()
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct InventoryRuleRevisionFloor {
    pub version: u32,
    pub account_id: String,
    pub collection: String,
    pub revision_floor: u64,
}

impl InventoryRuleRevisionFloor {
    pub(crate) fn validate(&self) -> Result<()> {
        if self.version != EXT_VERSION {
            return Err(Error::Schema);
        }
        uuid(&self.account_id).map_err(|_| Error::Schema)?;
        crate::account_inventory::collection_id(&self.collection).map_err(|_| Error::Schema)?;
        if self.revision_floor == 0 || i64::try_from(self.revision_floor).is_err() {
            return Err(Error::Schema);
        }
        Ok(())
    }
}

pub(crate) fn inventory_rule_revision_floor_remote_key(
    account_id: &str,
    collection: &str,
) -> String {
    let encoded = serde_json::to_vec(&("inventory-rule-revision-floor.v1", account_id, collection))
        .expect("rule revision floor remote key");
    blake3::hash(&encoded).to_hex().to_string()
}

pub(crate) async fn read_inventory_rule_revision_floor_in(
    db: &impl ConnectionTrait,
    account_id: &str,
    collection: &str,
) -> Result<u64> {
    let remote_key = inventory_rule_revision_floor_remote_key(account_id, collection);
    let value: Option<InventoryRuleRevisionFloor> =
        read_ext_in(db, KIND_INVENTORY_RULE_REVISION_FLOOR, "", "", &remote_key).await?;
    match value {
        Some(record) => {
            record.validate()?;
            if record.account_id != account_id || record.collection != collection {
                return Err(Error::Schema);
            }
            Ok(record.revision_floor)
        }
        None => Ok(0),
    }
}

pub(crate) async fn bump_inventory_rule_revision_floor_in(
    tx: &DatabaseTransaction,
    account_id: &str,
    collection: &str,
    deleted_revision: u64,
) -> Result<u64> {
    let existing = read_inventory_rule_revision_floor_in(tx, account_id, collection).await?;
    let floor = std::cmp::max(existing, deleted_revision);
    let record = InventoryRuleRevisionFloor {
        version: EXT_VERSION,
        account_id: account_id.to_owned(),
        collection: collection.to_owned(),
        revision_floor: floor,
    };
    record.validate()?;
    let remote_key = inventory_rule_revision_floor_remote_key(account_id, collection);
    upsert_ext_in(
        tx,
        KIND_INVENTORY_RULE_REVISION_FLOOR,
        "",
        "",
        &remote_key,
        &record,
    )
    .await?;
    Ok(floor)
}

pub(crate) async fn read_pending_effect_in(
    db: &impl ConnectionTrait,
    provider_id: &str,
    effect_key: &str,
) -> Result<Option<PendingInventoryEffect>> {
    let value: Option<PendingInventoryEffect> = read_ext_in(
        db,
        KIND_INVENTORY_PENDING_EFFECT,
        "",
        provider_id,
        effect_key,
    )
    .await?;
    if let Some(effect) = &value {
        effect.validate()?;
    }
    Ok(value)
}

pub(crate) async fn upsert_pending_effect_in(
    tx: &DatabaseTransaction,
    effect: &PendingInventoryEffect,
) -> Result<()> {
    effect.validate()?;
    upsert_ext_in(
        tx,
        KIND_INVENTORY_PENDING_EFFECT,
        "",
        effect.provider_id(),
        &effect.effect_key,
        effect,
    )
    .await
}

pub(crate) async fn delete_pending_effect_in(
    tx: &DatabaseTransaction,
    provider_id: &str,
    effect_key: &str,
) -> Result<()> {
    delete_ext_in(
        tx,
        KIND_INVENTORY_PENDING_EFFECT,
        "",
        provider_id,
        effect_key,
    )
    .await
}

pub(crate) async fn list_pending_effects_in(
    db: &impl ConnectionTrait,
    account_id: Option<&str>,
) -> Result<Vec<PendingInventoryEffect>> {
    let rows = rows::Entity::find()
        .filter(rows::Column::Kind.eq(KIND_INVENTORY_PENDING_EFFECT))
        .order_by_asc(rows::Column::Id)
        .all(db)
        .await?;
    let mut out = Vec::new();
    for row in rows {
        let effect: PendingInventoryEffect = decode_ext(&row.payload)?;
        effect.validate()?;
        if account_id.is_none_or(|expected| effect.account_id() == expected) {
            out.push(effect);
        }
    }
    Ok(out)
}

pub(crate) async fn has_any_pending_effect_for_account_in(
    db: &impl ConnectionTrait,
    account_id: &str,
) -> Result<bool> {
    Ok(!list_pending_effects_in(db, Some(account_id))
        .await?
        .is_empty())
}

pub(crate) async fn read_account_identity_state_in(
    db: &impl ConnectionTrait,
    account_id: &str,
) -> Result<Option<AccountIdentityState>> {
    let value: Option<AccountIdentityState> =
        read_ext_in(db, KIND_ACCOUNT_IDENTITY_STATE, "", "", account_id).await?;
    if let Some(state) = &value {
        state.validate()?;
    }
    Ok(value)
}

pub(crate) async fn upsert_account_identity_state_in(
    tx: &DatabaseTransaction,
    state: &AccountIdentityState,
) -> Result<()> {
    state.validate()?;
    upsert_ext_in(
        tx,
        KIND_ACCOUNT_IDENTITY_STATE,
        "",
        "",
        &state.account_id,
        state,
    )
    .await
}

pub(crate) async fn check_login_owner_in(
    tx: &DatabaseTransaction,
    id: &str,
    provider: &str,
    login: &str,
) -> Result<()> {
    if let Some(owner) = read_remote(tx, "account", "", provider, login).await?
        && !matches!(owner.value, Some(record::Value::Account(a)) if a.id == id)
    {
        return Err(Error::Conflict);
    }
    for row in rows::Entity::find()
        .filter(rows::Column::Kind.eq(KIND_ACCOUNT_IDENTITY_STATE))
        .all(tx)
        .await?
    {
        let state: AccountIdentityState = decode_ext(&row.payload)?;
        if state.account_id != id
            && state.provider_id == provider
            && state.bound_remote_id.as_deref() == Some(login)
        {
            return Err(Error::Conflict);
        }
    }
    Ok(())
}

pub(crate) async fn has_any_subscription_ext_proof_for_account_in(
    db: &impl ConnectionTrait,
    account_id: &str,
) -> Result<bool> {
    let rows = rows::Entity::find()
        .filter(rows::Column::Kind.eq(KIND_SUBSCRIPTION_RUNTIME_EXT))
        .order_by_asc(rows::Column::Id)
        .all(db)
        .await?;
    for row in rows {
        let ext: SubscriptionRuntimeExt = decode_ext(&row.payload)?;
        ext.validate()?;
        if ext
            .active_run_proof
            .as_ref()
            .is_some_and(|p| p.account_id == account_id)
            || ext
                .last_run_proof
                .as_ref()
                .is_some_and(|p| p.account_id.as_deref() == Some(account_id))
            || ext
                .retained_run_proofs
                .values()
                .any(|p| p.account_id.as_deref() == Some(account_id))
        {
            return Ok(true);
        }
    }
    Ok(false)
}

pub(crate) fn local_member_slot_remote_key(slot_key: &str) -> String {
    let encoded = serde_json::to_vec(&("local-member-identity.v1", slot_key))
        .expect("local member remote key");
    blake3::hash(&encoded).to_hex().to_string()
}

pub(crate) fn subscription_projection_quarantine_remote_key(
    command_id: &str,
    target_key: &str,
) -> String {
    let encoded = serde_json::to_vec(&(
        "subscription-projection-quarantine.v1",
        command_id,
        target_key,
    ))
    .expect("projection quarantine remote key");
    blake3::hash(&encoded).to_hex().to_string()
}

pub(crate) async fn read_local_member_metadata_in(
    db: &impl ConnectionTrait,
    workspace_id: &str,
    provider_id: &str,
    slot_key: &str,
) -> Result<Option<PersistedLocalMember>> {
    let remote_key = local_member_slot_remote_key(slot_key);
    let value: Option<PersistedLocalMember> = read_ext_in(
        db,
        KIND_LOCAL_MEMBER_IDENTITY,
        workspace_id,
        provider_id,
        &remote_key,
    )
    .await?;
    if let Some(entry) = &value {
        entry.validate()?;
        if entry.workspace_id != workspace_id
            || entry.provider_id != provider_id
            || entry.slot_key != slot_key
        {
            return Err(Error::Schema);
        }
    }
    Ok(value)
}

pub(crate) async fn list_local_members_for_provider_in(
    db: &impl ConnectionTrait,
    workspace_id: &str,
    provider_id: &str,
) -> Result<Vec<PersistedLocalMember>> {
    let rows = rows::Entity::find()
        .filter(rows::Column::Kind.eq(KIND_LOCAL_MEMBER_IDENTITY))
        .filter(rows::Column::Workspace.eq(workspace_id))
        .filter(rows::Column::Provider.eq(provider_id))
        .order_by_asc(rows::Column::Id)
        .all(db)
        .await?;
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        if row.revision <= 0 {
            return Err(Error::Schema);
        }
        let entry: PersistedLocalMember = decode_ext(&row.payload)?;
        entry.validate()?;
        if entry.workspace_id != workspace_id || entry.provider_id != provider_id {
            return Err(Error::Schema);
        }
        out.push(entry);
    }
    Ok(out)
}

async fn insert_local_member_if_absent_in(
    tx: &DatabaseTransaction,
    entry: &PersistedLocalMember,
) -> Result<()> {
    entry.validate()?;
    let remote_key = local_member_slot_remote_key(&entry.slot_key);
    let id = row_id(
        KIND_LOCAL_MEMBER_IDENTITY,
        &entry.workspace_id,
        &entry.provider_id,
        &remote_key,
    );
    let model = rows::ActiveModel {
        id: Set(id),
        kind: Set(KIND_LOCAL_MEMBER_IDENTITY.into()),
        workspace: Set(entry.workspace_id.clone()),
        provider: Set(entry.provider_id.clone()),
        remote_key: Set(remote_key),
        revision: Set(1),
        payload: Set(encode_ext(entry)?),
    };
    rows::Entity::insert(model)
        .on_conflict(OnConflict::column(rows::Column::Id).do_nothing().to_owned())
        .exec_without_returning(tx)
        .await?;
    Ok(())
}

/// Atomically resolve or mint+persist `LocalTargetMetadata` (`local-member:<uuid>`)
/// inside an existing write transaction using `ON CONFLICT DO NOTHING` + re-read.
pub(crate) async fn resolve_or_persist_local_member_metadata_in(
    tx: &DatabaseTransaction,
    workspace_id: &str,
    provider_id: &str,
    slot_key: &str,
    evidence: LocalPromotionEvidence,
) -> Result<LocalTargetMetadata> {
    text(workspace_id, 256)?;
    text(provider_id, 128)?;
    if !identity::is_local_provider(provider_id) {
        return Err(Error::Invalid(
            "local member identity requires a local provider",
        ));
    }
    text(slot_key, 2048)?;
    if let Some(existing) =
        read_local_member_metadata_in(tx, workspace_id, provider_id, slot_key).await?
    {
        return Ok(existing.metadata);
    }
    let local_member = LocalMemberIdentity::new_v7(evidence)
        .map_err(|_| Error::Invalid("invalid local member promotion evidence"))?;
    let metadata = LocalTargetMetadata::new(local_member)
        .map_err(|_| Error::Invalid("invalid local member metadata"))?;
    let entry = PersistedLocalMember {
        version: EXT_VERSION,
        workspace_id: workspace_id.into(),
        provider_id: provider_id.into(),
        slot_key: slot_key.into(),
        metadata,
    };
    insert_local_member_if_absent_in(tx, &entry).await?;
    let current = read_local_member_metadata_in(tx, workspace_id, provider_id, slot_key)
        .await?
        .ok_or(Error::Schema)?;
    Ok(current.metadata)
}

/// Atomically bind an explicit `LocalTargetMetadata` to `(workspace_id, provider_id, slot_key)`
/// inside an existing write transaction, rejecting a conflicting UUID with `Error::Conflict`.
pub(crate) async fn persist_local_member_metadata_in(
    tx: &DatabaseTransaction,
    workspace_id: &str,
    provider_id: &str,
    slot_key: &str,
    metadata: &LocalTargetMetadata,
) -> Result<LocalTargetMetadata> {
    text(workspace_id, 256)?;
    text(provider_id, 128)?;
    if !identity::is_local_provider(provider_id) {
        return Err(Error::Invalid(
            "local member identity requires a local provider",
        ));
    }
    text(slot_key, 2048)?;
    let entry = PersistedLocalMember {
        version: EXT_VERSION,
        workspace_id: workspace_id.into(),
        provider_id: provider_id.into(),
        slot_key: slot_key.into(),
        metadata: metadata.clone(),
    };
    entry
        .validate()
        .map_err(|_| Error::Invalid("invalid local member metadata"))?;
    insert_local_member_if_absent_in(tx, &entry).await?;
    let current = read_local_member_metadata_in(tx, workspace_id, provider_id, slot_key)
        .await?
        .ok_or(Error::Schema)?;
    if current.metadata.local_member.member_uuid != metadata.local_member.member_uuid {
        return Err(Error::Conflict);
    }
    Ok(current.metadata)
}

pub(crate) async fn upsert_local_member_metadata_in(
    tx: &DatabaseTransaction,
    entry: &PersistedLocalMember,
) -> Result<()> {
    entry.validate()?;
    let remote_key = local_member_slot_remote_key(&entry.slot_key);
    upsert_ext_in(
        tx,
        KIND_LOCAL_MEMBER_IDENTITY,
        &entry.workspace_id,
        &entry.provider_id,
        &remote_key,
        entry,
    )
    .await
}

pub(crate) async fn upsert_projection_quarantine_in(
    tx: &DatabaseTransaction,
    record: &SubscriptionProjectionQuarantine,
) -> Result<()> {
    record.validate()?;
    let remote_key =
        subscription_projection_quarantine_remote_key(&record.command_id, &record.target_key);
    upsert_ext_in(
        tx,
        KIND_SUBSCRIPTION_PROJECTION_QUARANTINE,
        &record.workspace_id,
        &record.provider_id,
        &remote_key,
        record,
    )
    .await
}

pub(crate) async fn read_work_promotion_plan_in(
    db: &impl ConnectionTrait,
    workspace_id: &str,
    source_work_id: &str,
) -> Result<Option<PersistedWorkPromotionPlan>> {
    let value: Option<PersistedWorkPromotionPlan> = read_ext_in(
        db,
        KIND_WORK_PROMOTION_PLAN,
        workspace_id,
        WORK_PROMOTION_PLAN_PROVIDER_SCOPE,
        source_work_id,
    )
    .await?;
    if let Some(plan) = &value {
        plan.validate()?;
        if plan.workspace_id != workspace_id || plan.source_work_id != source_work_id {
            return Err(Error::Schema);
        }
    }
    Ok(value)
}

pub(crate) async fn admit_work_promotion_plan_in(
    tx: &DatabaseTransaction,
    plan: &PersistedWorkPromotionPlan,
) -> Result<PersistedWorkPromotionPlan> {
    plan.validate()?;
    let id = row_id(
        KIND_WORK_PROMOTION_PLAN,
        &plan.workspace_id,
        WORK_PROMOTION_PLAN_PROVIDER_SCOPE,
        &plan.source_work_id,
    );
    let model = rows::ActiveModel {
        id: Set(id),
        kind: Set(KIND_WORK_PROMOTION_PLAN.into()),
        workspace: Set(plan.workspace_id.clone()),
        provider: Set(WORK_PROMOTION_PLAN_PROVIDER_SCOPE.into()),
        remote_key: Set(plan.source_work_id.clone()),
        revision: Set(1),
        payload: Set(encode_ext(plan)?),
    };
    rows::Entity::insert(model)
        .on_conflict(OnConflict::column(rows::Column::Id).do_nothing().to_owned())
        .exec_without_returning(tx)
        .await?;
    read_work_promotion_plan_in(tx, &plan.workspace_id, &plan.source_work_id)
        .await?
        .ok_or(Error::Schema)
}

pub(crate) async fn upsert_work_promotion_plan_in(
    tx: &DatabaseTransaction,
    plan: &PersistedWorkPromotionPlan,
) -> Result<()> {
    plan.validate()?;
    upsert_ext_in(
        tx,
        KIND_WORK_PROMOTION_PLAN,
        &plan.workspace_id,
        WORK_PROMOTION_PLAN_PROVIDER_SCOPE,
        &plan.source_work_id,
        plan,
    )
    .await
}

// The remote key hashes (command, target). Use the identity index's
// kind/workspace/provider prefix once per page and group the matching commands in SQL.
pub(super) async fn projection_quarantine_counts_in<'a>(
    db: &impl ConnectionTrait,
    workspace: &str,
    commands: impl Iterator<Item = &'a (String, String)>,
) -> Result<BTreeMap<(String, String), u64>> {
    use sea_orm::sea_query::{Asterisk, Func, Query};
    let (providers, ids): (BTreeSet<_>, Vec<_>) = commands.cloned().unzip();
    let mut counts = BTreeMap::new();
    if ids.is_empty() {
        return Ok(counts);
    }
    let scoped = Query::select()
        .column(rows::Column::Provider)
        .expr_as(
            json_field(db, Expr::col(rows::Column::Payload), "command_id"),
            "command_id",
        )
        .from(rows::Entity)
        .and_where(rows::Column::Kind.eq(KIND_SUBSCRIPTION_PROJECTION_QUARANTINE))
        .and_where(rows::Column::Workspace.eq(workspace))
        .and_where(rows::Column::Provider.is_in(providers))
        .to_owned();
    let query = Query::select()
        .columns(["provider", "command_id"])
        .expr_as(Func::count(Expr::col(Asterisk)), "total")
        .from_subquery(scoped, "q")
        .and_where(Expr::col("command_id").is_in(ids))
        .group_by_columns(["provider", "command_id"])
        .to_owned();
    for row in db.query_all(&query).await? {
        let key = (row.try_get("", "provider")?, row.try_get("", "command_id")?);
        let total = row
            .try_get::<i64>("", "total")?
            .try_into()
            .map_err(|_| Error::Schema)?;
        counts.insert(key, total);
    }
    Ok(counts)
}

pub(crate) async fn list_projection_quarantines_for_command_in(
    db: &impl ConnectionTrait,
    workspace_id: &str,
    provider_id: &str,
    command_id: &str,
) -> Result<Vec<SubscriptionProjectionQuarantine>> {
    let rows = rows::Entity::find()
        .filter(rows::Column::Kind.eq(KIND_SUBSCRIPTION_PROJECTION_QUARANTINE))
        .filter(rows::Column::Workspace.eq(workspace_id))
        .filter(rows::Column::Provider.eq(provider_id))
        .order_by_asc(rows::Column::Id)
        .all(db)
        .await?;
    let mut out = Vec::new();
    for row in rows {
        let entry: SubscriptionProjectionQuarantine = decode_ext(&row.payload)?;
        entry.validate()?;
        if entry.command_id == command_id {
            out.push(entry);
        }
    }
    Ok(out)
}

impl ManagementStore {
    /// Resolve an already persisted `LocalTargetMetadata` (`local-member:<uuid>`) for
    /// `(workspace_id, provider_id, slot_key)`, or atomically mint and persist a new UUIDv7
    /// identity before publication so subsequent renames/re-imports share the exact same
    /// Artifact and deletion suppression key.
    pub async fn resolve_or_persist_local_member_metadata(
        &self,
        workspace_id: &str,
        provider_id: &str,
        slot_key: &str,
        evidence: LocalPromotionEvidence,
    ) -> Result<LocalTargetMetadata> {
        text(workspace_id, 256)?;
        text(provider_id, 128)?;
        if !identity::is_local_provider(provider_id) {
            return Err(Error::Invalid(
                "local member identity requires a local provider",
            ));
        }
        text(slot_key, 2048)?;
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            if let Some(existing) =
                read_local_member_metadata_in(&tx, workspace_id, provider_id, slot_key).await?
            {
                return Ok(existing.metadata);
            }
            let local_member = LocalMemberIdentity::new_v7(evidence)
                .map_err(|_| Error::Invalid("invalid local member promotion evidence"))?;
            let metadata = LocalTargetMetadata::new(local_member)
                .map_err(|_| Error::Invalid("invalid local member metadata"))?;
            let entry = PersistedLocalMember {
                version: EXT_VERSION,
                workspace_id: workspace_id.into(),
                provider_id: provider_id.into(),
                slot_key: slot_key.into(),
                metadata: metadata.clone(),
            };
            upsert_local_member_metadata_in(&tx, &entry).await?;
            Ok(metadata)
        }
        .await;
        finish(tx, result).await
    }

    /// Persist an explicit `LocalTargetMetadata` under `(workspace_id, provider_id, slot_key)`,
    /// succeeding idempotently if the same `member_uuid` is already bound and rejecting a
    /// conflicting UUID with `Error::Conflict`.
    pub async fn persist_local_member_metadata(
        &self,
        workspace_id: &str,
        provider_id: &str,
        slot_key: &str,
        metadata: &LocalTargetMetadata,
    ) -> Result<LocalTargetMetadata> {
        text(workspace_id, 256)?;
        text(provider_id, 128)?;
        if !identity::is_local_provider(provider_id) {
            return Err(Error::Invalid(
                "local member identity requires a local provider",
            ));
        }
        text(slot_key, 2048)?;
        let entry = PersistedLocalMember {
            version: EXT_VERSION,
            workspace_id: workspace_id.into(),
            provider_id: provider_id.into(),
            slot_key: slot_key.into(),
            metadata: metadata.clone(),
        };
        entry
            .validate()
            .map_err(|_| Error::Invalid("invalid local member metadata"))?;
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            if let Some(existing) =
                read_local_member_metadata_in(&tx, workspace_id, provider_id, slot_key).await?
            {
                if existing.metadata.local_member.member_uuid != metadata.local_member.member_uuid {
                    return Err(Error::Conflict);
                }
                return Ok(existing.metadata);
            }
            upsert_local_member_metadata_in(&tx, &entry).await?;
            Ok(entry.metadata)
        }
        .await;
        finish(tx, result).await
    }

    pub async fn read_local_member_metadata(
        &self,
        workspace_id: &str,
        provider_id: &str,
        slot_key: &str,
    ) -> Result<Option<LocalTargetMetadata>> {
        text(workspace_id, 256)?;
        text(provider_id, 128)?;
        if !identity::is_local_provider(provider_id) {
            return Err(Error::Invalid(
                "local member identity requires a local provider",
            ));
        }
        text(slot_key, 2048)?;
        Ok(
            read_local_member_metadata_in(&self.connection, workspace_id, provider_id, slot_key)
                .await?
                .map(|entry| entry.metadata),
        )
    }

    pub(crate) async fn target_projection_body_state(
        &self,
        workspace_id: &str,
        command_id: &str,
        target_key: &str,
    ) -> Result<Option<TargetProjectionBodyState>> {
        text(workspace_id, 256)?;
        uuid(command_id)?;
        text(target_key, 256)?;
        let record: Option<TargetProjectionBodyState> = read_ext_in(
            &self.connection,
            KIND_TARGET_PROJECTION_BODY_STATE,
            workspace_id,
            command_id,
            target_key,
        )
        .await?;
        if let Some(ref state) = record {
            state.validate()?;
        }
        Ok(record)
    }

    pub(crate) async fn save_target_projection_body_state(
        &self,
        state: &TargetProjectionBodyState,
    ) -> Result<()> {
        state.validate()?;
        if state.conflicted {
            return Err(Error::Invalid(
                "conflicted target body state must be persisted atomically with its work fence",
            ));
        }
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            upsert_ext_in(
                &tx,
                KIND_TARGET_PROJECTION_BODY_STATE,
                &state.workspace_id,
                &state.command_id,
                &state.target_key,
                state,
            )
            .await
        }
        .await;
        finish(tx, result).await
    }

    pub(crate) async fn save_target_body_conflict_atomically(
        &self,
        state: &TargetProjectionBodyState,
        fence: &WorkBodyConflictFence,
    ) -> Result<()> {
        state.validate()?;
        fence.validate()?;
        if !state.conflicted
            || state.workspace_id != fence.workspace_id
            || state.command_id != fence.command_id
            || state.target_key != fence.target_key
            || state.work_key != fence.work_key
        {
            return Err(Error::Invalid("inconsistent body conflict state and fence"));
        }
        #[cfg(test)]
        let (before_write, mid_tx, after_commit) = {
            let mut hooks = self
                .body_conflict_write_hooks
                .lock()
                .expect("body_conflict_write_hooks");
            (
                hooks.before_write.take(),
                hooks.mid_tx.take(),
                hooks.after_commit.take(),
            )
        };
        #[cfg(test)]
        if let Some(hook) = before_write {
            hook().await?;
        }
        let remote_key = work_body_conflict_fence_remote_key(&fence.work_key);
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            upsert_ext_in(
                &tx,
                KIND_TARGET_PROJECTION_BODY_STATE,
                &state.workspace_id,
                &state.command_id,
                &state.target_key,
                state,
            )
            .await?;
            #[cfg(test)]
            if let Some(hook) = mid_tx {
                hook().await?;
            }
            let mut merged_fence = fence.clone();
            if let Some(existing) = read_ext_in::<WorkBodyConflictFence>(
                &tx,
                KIND_WORK_BODY_CONFLICT_FENCE,
                &fence.workspace_id,
                WORK_BODY_CONFLICT_FENCE_PROVIDER,
                &remote_key,
            )
            .await?
            {
                existing.validate()?;
                if existing.work_key == fence.work_key {
                    merged_fence.conflict_id = existing.conflict_id;
                    if merged_fence.work_item_id.is_none() {
                        merged_fence.work_item_id = existing.work_item_id;
                    }
                    let mut blocked: std::collections::BTreeSet<String> =
                        existing.blocked_commands.into_iter().collect();
                    blocked.extend(merged_fence.blocked_commands);
                    if existing.command_id != merged_fence.command_id {
                        blocked.insert(existing.command_id);
                    }
                    blocked.remove(&merged_fence.command_id);
                    merged_fence.blocked_commands = blocked
                        .into_iter()
                        .take(MAX_FENCE_BLOCKED_COMMANDS)
                        .collect();
                }
            }
            upsert_ext_in(
                &tx,
                KIND_WORK_BODY_CONFLICT_FENCE,
                &merged_fence.workspace_id,
                WORK_BODY_CONFLICT_FENCE_PROVIDER,
                &remote_key,
                &merged_fence,
            )
            .await
        }
        .await;
        finish(tx, result).await?;
        #[cfg(test)]
        if let Some(hook) = after_commit {
            hook().await?;
        }
        Ok(())
    }

    pub(crate) async fn list_target_projection_body_states_for_command(
        &self,
        workspace_id: &str,
        command_id: &str,
    ) -> Result<Vec<TargetProjectionBodyState>> {
        text(workspace_id, 256)?;
        uuid(command_id)?;
        let entries = rows::Entity::find()
            .filter(rows::Column::Kind.eq(KIND_TARGET_PROJECTION_BODY_STATE))
            .filter(rows::Column::Workspace.eq(workspace_id))
            .filter(rows::Column::Provider.eq(command_id))
            .order_by_asc(rows::Column::RemoteKey)
            .all(&self.connection)
            .await?;
        let mut states = Vec::with_capacity(entries.len());
        for row in entries {
            let state: TargetProjectionBodyState = decode_ext(&row.payload)?;
            state.validate()?;
            if state.workspace_id != workspace_id
                || state.command_id != command_id
                || state.target_key != row.remote_key
            {
                return Err(Error::Schema);
            }
            states.push(state);
        }
        Ok(states)
    }

    /// List ALL persisted target body states across ALL commands in `workspace_id`
    /// targeting `work_key`, so a second command cannot capture a fresh post-edit
    /// baseline while an earlier command still holds a pre-edit baseline or an
    /// orphaned conflict for the same Work.
    pub(crate) async fn list_target_projection_body_states_for_work(
        &self,
        workspace_id: &str,
        work_key: &str,
    ) -> Result<Vec<TargetProjectionBodyState>> {
        text(workspace_id, 256)?;
        text(work_key, 4096)?;
        let entries = rows::Entity::find()
            .filter(rows::Column::Kind.eq(KIND_TARGET_PROJECTION_BODY_STATE))
            .filter(rows::Column::Workspace.eq(workspace_id))
            .order_by_asc(rows::Column::Provider)
            .order_by_asc(rows::Column::RemoteKey)
            .all(&self.connection)
            .await?;
        let mut states = Vec::new();
        for row in entries {
            let state: TargetProjectionBodyState = decode_ext(&row.payload)?;
            state.validate()?;
            if state.workspace_id != workspace_id
                || state.command_id != row.provider
                || state.target_key != row.remote_key
            {
                return Err(Error::Schema);
            }
            if state.work_key == work_key {
                states.push(state);
            }
        }
        Ok(states)
    }

    pub(crate) async fn record_blocked_command_on_work_fence(
        &self,
        workspace_id: &str,
        work_key: &str,
        command_id: &str,
    ) -> Result<()> {
        text(workspace_id, 256)?;
        text(work_key, 4096)?;
        uuid(command_id)?;
        let remote_key = work_body_conflict_fence_remote_key(work_key);
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let Some(mut fence) = read_ext_in::<WorkBodyConflictFence>(
                &tx,
                KIND_WORK_BODY_CONFLICT_FENCE,
                workspace_id,
                WORK_BODY_CONFLICT_FENCE_PROVIDER,
                &remote_key,
            )
            .await?
            else {
                return Ok(());
            };
            fence.validate()?;
            if fence.work_key != work_key
                || fence.command_id == command_id
                || fence.blocked_commands.iter().any(|c| c == command_id)
                || fence.blocked_commands.len() >= MAX_FENCE_BLOCKED_COMMANDS
            {
                return Ok(());
            }
            fence.blocked_commands.push(command_id.to_owned());
            fence.blocked_commands.sort();
            fence.blocked_commands.dedup();
            upsert_ext_in(
                &tx,
                KIND_WORK_BODY_CONFLICT_FENCE,
                workspace_id,
                WORK_BODY_CONFLICT_FENCE_PROVIDER,
                &remote_key,
                &fence,
            )
            .await
        }
        .await;
        finish(tx, result).await
    }

    pub(crate) async fn clear_target_projection_body_state(
        &self,
        workspace_id: &str,
        command_id: &str,
        target_key: &str,
    ) -> Result<()> {
        text(workspace_id, 256)?;
        uuid(command_id)?;
        text(target_key, 256)?;
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            delete_ext_in(
                &tx,
                KIND_TARGET_PROJECTION_BODY_STATE,
                workspace_id,
                command_id,
                target_key,
            )
            .await
        }
        .await;
        finish(tx, result).await
    }

    pub(crate) async fn work_body_conflict_fence(
        &self,
        workspace_id: &str,
        work_key: &str,
    ) -> Result<Option<WorkBodyConflictFence>> {
        text(workspace_id, 256)?;
        text(work_key, 4096)?;
        let remote_key = work_body_conflict_fence_remote_key(work_key);
        let record: Option<WorkBodyConflictFence> = read_ext_in(
            &self.connection,
            KIND_WORK_BODY_CONFLICT_FENCE,
            workspace_id,
            WORK_BODY_CONFLICT_FENCE_PROVIDER,
            &remote_key,
        )
        .await?;
        if let Some(ref fence) = record {
            fence.validate()?;
            if fence.work_key != work_key {
                return Err(Error::Schema);
            }
        }
        Ok(record)
    }

    pub(crate) async fn work_body_conflict_fences_for_work_item_or_key(
        &self,
        workspace_id: &str,
        work_item_id: &str,
        work_key: Option<&str>,
    ) -> Result<Vec<WorkBodyConflictFence>> {
        text(workspace_id, 256)?;
        uuid(work_item_id)?;
        if let Some(key) = work_key {
            text(key, 4096)?;
        }
        let entries = rows::Entity::find()
            .filter(rows::Column::Kind.eq(KIND_WORK_BODY_CONFLICT_FENCE))
            .filter(rows::Column::Workspace.eq(workspace_id))
            .filter(rows::Column::Provider.eq(WORK_BODY_CONFLICT_FENCE_PROVIDER))
            .order_by_asc(rows::Column::RemoteKey)
            .all(&self.connection)
            .await?;
        let mut fences = Vec::new();
        for row in entries {
            let fence: WorkBodyConflictFence = decode_ext(&row.payload)?;
            fence.validate()?;
            if fence.workspace_id != workspace_id
                || work_body_conflict_fence_remote_key(&fence.work_key) != row.remote_key
            {
                return Err(Error::Schema);
            }
            if fence.work_item_id.as_deref() == Some(work_item_id)
                || work_key.is_some_and(|key| fence.work_key == key)
            {
                fences.push(fence);
            }
        }
        Ok(fences)
    }

    /// Conditionally and atomically clear a Work's body-conflict fence and
    /// matching target body states for `(workspace_id, work_key)` in a single
    /// transaction ONLY when an active fence exists with matching
    /// `expected_conflict_id`. Returns `Ok(None)` without modifying any target
    /// states if the fence is missing or its `conflict_id` does not match (so a
    /// stale resolution request can never erase a newer unconflicted baseline).
    pub(crate) async fn clear_work_body_conflict_atomically(
        &self,
        workspace_id: &str,
        work_key: &str,
        expected_conflict_id: &str,
    ) -> Result<Option<Vec<String>>> {
        text(workspace_id, 256)?;
        text(work_key, 4096)?;
        uuid(expected_conflict_id)?;
        let remote_key = work_body_conflict_fence_remote_key(work_key);
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let Some(fence) = read_ext_in::<WorkBodyConflictFence>(
                &tx,
                KIND_WORK_BODY_CONFLICT_FENCE,
                workspace_id,
                WORK_BODY_CONFLICT_FENCE_PROVIDER,
                &remote_key,
            )
            .await?
            else {
                return Ok(None);
            };
            fence.validate()?;
            if fence.work_key != work_key || fence.conflict_id != expected_conflict_id {
                return Ok(None);
            }
            let mut affected_commands = std::collections::BTreeSet::new();
            affected_commands.insert(fence.command_id);
            affected_commands.extend(fence.blocked_commands);
            delete_ext_in(
                &tx,
                KIND_WORK_BODY_CONFLICT_FENCE,
                workspace_id,
                WORK_BODY_CONFLICT_FENCE_PROVIDER,
                &remote_key,
            )
            .await?;
            let entries = rows::Entity::find()
                .filter(rows::Column::Kind.eq(KIND_TARGET_PROJECTION_BODY_STATE))
                .filter(rows::Column::Workspace.eq(workspace_id))
                .all(&tx)
                .await?;
            for row in entries {
                let state: TargetProjectionBodyState = decode_ext(&row.payload)?;
                state.validate()?;
                if state.work_key == work_key {
                    affected_commands.insert(state.command_id.clone());
                    delete_ext_in(
                        &tx,
                        KIND_TARGET_PROJECTION_BODY_STATE,
                        workspace_id,
                        &state.command_id,
                        &state.target_key,
                    )
                    .await?;
                }
            }
            Ok(Some(affected_commands.into_iter().collect::<Vec<_>>()))
        }
        .await;
        let cleared = finish(tx, result).await?;
        if cleared.is_some() {
            self.body_conflict_resolution_epoch
                .fetch_add(1, std::sync::atomic::Ordering::Release);
        }
        Ok(cleared)
    }

    /// Clear ONLY `conflicted == true` target body states (and any matching fence)
    /// for `(workspace_id, work_key)` once a Work is proven lock-protected on
    /// replay. Never deletes unconflicted baselines belonging to other targets
    /// when no fence exists.
    pub(crate) async fn clear_lock_resolved_work_body_conflict(
        &self,
        workspace_id: &str,
        work_key: &str,
    ) -> Result<Vec<String>> {
        text(workspace_id, 256)?;
        text(work_key, 4096)?;
        let remote_key = work_body_conflict_fence_remote_key(work_key);
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let mut affected_commands = std::collections::BTreeSet::new();
            let has_fence = if let Some(fence) = read_ext_in::<WorkBodyConflictFence>(
                &tx,
                KIND_WORK_BODY_CONFLICT_FENCE,
                workspace_id,
                WORK_BODY_CONFLICT_FENCE_PROVIDER,
                &remote_key,
            )
            .await?
            {
                fence.validate()?;
                if fence.work_key == work_key {
                    affected_commands.insert(fence.command_id);
                    affected_commands.extend(fence.blocked_commands);
                    delete_ext_in(
                        &tx,
                        KIND_WORK_BODY_CONFLICT_FENCE,
                        workspace_id,
                        WORK_BODY_CONFLICT_FENCE_PROVIDER,
                        &remote_key,
                    )
                    .await?;
                    true
                } else {
                    false
                }
            } else {
                false
            };
            let entries = rows::Entity::find()
                .filter(rows::Column::Kind.eq(KIND_TARGET_PROJECTION_BODY_STATE))
                .filter(rows::Column::Workspace.eq(workspace_id))
                .all(&tx)
                .await?;
            for row in entries {
                let state: TargetProjectionBodyState = decode_ext(&row.payload)?;
                state.validate()?;
                if state.work_key == work_key && (has_fence || state.conflicted) {
                    affected_commands.insert(state.command_id.clone());
                    delete_ext_in(
                        &tx,
                        KIND_TARGET_PROJECTION_BODY_STATE,
                        workspace_id,
                        &state.command_id,
                        &state.target_key,
                    )
                    .await?;
                }
            }
            Ok(affected_commands.into_iter().collect::<Vec<_>>())
        }
        .await;
        let commands = finish(tx, result).await?;
        if !commands.is_empty() {
            self.body_conflict_resolution_epoch
                .fetch_add(1, std::sync::atomic::Ordering::Release);
        }
        Ok(commands)
    }

    #[cfg(test)]
    pub(crate) async fn test_delete_work_body_conflict_fence_only(
        &self,
        workspace_id: &str,
        work_key: &str,
    ) -> Result<()> {
        let remote_key = work_body_conflict_fence_remote_key(work_key);
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            delete_ext_in(
                &tx,
                KIND_WORK_BODY_CONFLICT_FENCE,
                workspace_id,
                WORK_BODY_CONFLICT_FENCE_PROVIDER,
                &remote_key,
            )
            .await
        }
        .await;
        finish(tx, result).await
    }

    pub(crate) async fn record_projection_quarantine(
        &self,
        record: &SubscriptionProjectionQuarantine,
    ) -> Result<()> {
        record.validate()?;
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            upsert_projection_quarantine_in(&tx, record).await
        }
        .await;
        finish(tx, result).await
    }

    pub async fn list_projection_quarantines_for_command(
        &self,
        workspace_id: &str,
        provider_id: &str,
        command_id: &str,
    ) -> Result<Vec<SubscriptionProjectionQuarantine>> {
        text(workspace_id, 256)?;
        text(provider_id, 128)?;
        uuid(command_id)?;
        list_projection_quarantines_for_command_in(
            &self.connection,
            workspace_id,
            provider_id,
            command_id,
        )
        .await
    }

    /// Persist a reserved auto-cancel schedule entry (Schema v17 zero-DDL helper for W3-A).
    pub async fn upsert_inventory_auto_cancel(
        &self,
        workspace: &str,
        reservation: &InventoryAutoCancelReservation,
    ) -> Result<()> {
        if !workspace.is_empty() {
            text(workspace, 256)?;
        }
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            upsert_inventory_auto_cancel_in(&tx, workspace, reservation).await
        }
        .await;
        finish(tx, result).await
    }

    pub async fn read_inventory_auto_cancel(
        &self,
        workspace: &str,
        provider: &str,
        account_id: &str,
        target_key: &str,
        plan_key: &str,
        billing_cycle_at_ms: i64,
    ) -> Result<Option<InventoryAutoCancelReservation>> {
        read_inventory_auto_cancel_in(
            &self.connection,
            workspace,
            provider,
            account_id,
            target_key,
            plan_key,
            billing_cycle_at_ms,
        )
        .await
    }

    pub async fn delete_inventory_auto_cancel(
        &self,
        workspace: &str,
        provider: &str,
        account_id: &str,
        target_key: &str,
        plan_key: &str,
        billing_cycle_at_ms: i64,
    ) -> Result<()> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            delete_inventory_auto_cancel_in(
                &tx,
                workspace,
                provider,
                account_id,
                target_key,
                plan_key,
                billing_cycle_at_ms,
            )
            .await
        }
        .await;
        finish(tx, result).await
    }

    pub async fn list_inventory_association_meta(
        &self,
        account_id: &str,
        collection: Option<&str>,
    ) -> Result<Vec<InventoryAssociationMeta>> {
        uuid(account_id)?;
        if let Some(collection) = collection {
            crate::account_inventory::collection_id(collection)?;
        }
        list_inventory_association_meta_for_account_in(&self.connection, account_id, collection)
            .await
    }
}

pub(super) async fn validate_offline_row(
    connection: &impl ConnectionTrait,
    row: &rows::Model,
) -> Result<()> {
    if row.revision <= 0 {
        return Err(Error::Schema);
    }
    // Quality tasks keep a stable primary key while their indexed deadline moves.
    if row.kind == super::quality::TASK {
        return super::quality::validate_task(connection, row).await;
    }
    let expected_id = row_id(&row.kind, &row.workspace, &row.provider, &row.remote_key);
    if row.id != expected_id {
        return Err(Error::Schema);
    }
    match row.kind.as_str() {
        super::quality::QUEUE => super::quality::validate_queue(connection, row).await,
        KIND_PROVIDER_HOLD | KIND_PROVIDER_WINDOW => provider_hold::validate_row(row),
        KIND_ATTACHMENT_REUSE => {
            let key: String = decode_ext(&row.payload)?;
            for digest in [&row.remote_key, &key] {
                blake3::Hash::from_hex(digest).map_err(|_| Error::Schema)?;
            }
            Ok(())
        }
        KIND_JOB_ERROR => {
            if !row.workspace.is_empty() || !row.provider.is_empty() {
                return Err(Error::Schema);
            }
            uuid(&row.remote_key).map_err(|_| Error::Schema)?;
            uuid(&decode_ext::<String>(&row.payload)?).map_err(|_| Error::Schema)
        }
        KIND_JOB_RESULTS | KIND_JOB_RESULT_PAGE => {
            crate::runtime::operations::results::validate_row(row)
        }
        super::subscriptions::manual::RECEIPT | super::subscriptions::manual::PENDING => {
            super::subscriptions::manual::validate_row(row)
        }
        KIND_RUN_SKIPS => {
            let run = entities::subscription_run::Entity::find_by_id(&row.remote_key)
                .one(connection)
                .await?
                .ok_or(Error::Schema)?;
            let state = states::Entity::find_by_id(&run.subscription_item_id)
                .one(connection)
                .await?
                .ok_or(Error::Schema)?;
            if state.workspace_id != row.workspace
                || state.provider_id != row.provider
                || run.skipped <= 0
            {
                return Err(Error::Schema);
            }
            run_skips(run.skipped as u64, Some(&row.payload)).map(|_| ())
        }
        KIND_SUBSCRIPTION_RUNTIME_EXT => {
            let ext: SubscriptionRuntimeExt = decode_ext(&row.payload)?;
            ext.validate()?;
            if ext.workspace_id != row.workspace
                || ext.provider_id != row.provider
                || ext.subscription_item_id != row.remote_key
            {
                return Err(Error::Schema);
            }
            let runtime = states::Entity::find_by_id(&ext.subscription_item_id)
                .one(connection)
                .await?
                .ok_or(Error::Schema)?;
            if runtime.workspace_id != ext.workspace_id || runtime.provider_id != ext.provider_id {
                return Err(Error::Schema);
            }
            if let Some(meta) = &ext.resumable_retry {
                if runtime.active_command_id.as_deref() != Some(meta.command_id.as_str()) {
                    return Err(Error::Schema);
                }
                let run = entities::subscription_run::Entity::find_by_id(&meta.command_id)
                    .one(connection)
                    .await?
                    .ok_or(Error::Schema)?;
                if run.subscription_item_id != ext.subscription_item_id
                    || run.dry_request.is_some()
                    || run.finished_at_ms.is_some()
                {
                    return Err(Error::Schema);
                }
                match run.state.as_str() {
                    "retry_wait" => {
                        if runtime.paused_reason.is_some()
                            || runtime.paused_credential_revision.is_some()
                        {
                            return Err(Error::Schema);
                        }
                    }
                    "failed" => {
                        if runtime.paused_reason.as_deref() != Some("credentials") {
                            return Err(Error::Schema);
                        }
                    }
                    "retrying" | "paused" | "projecting" => {}
                    _ => return Err(Error::Schema),
                }
                let weft_ingest::jobs::JobRecord::Full(job) =
                    weft_ingest::jobs::JobStore::query_connection(
                        connection,
                        &job_key(&meta.command_id)?,
                    )
                    .await
                    .map_err(|_| Error::Schema)?
                else {
                    return Err(Error::Schema);
                };
                if job.attempt < meta.last_failed_attempt {
                    return Err(Error::Schema);
                }
                if run.state == "retry_wait"
                    && (job.state != weft_ingest::JobState::Failed
                        || job.paused_by_user
                        || job.attempt != meta.last_failed_attempt)
                {
                    return Err(Error::Schema);
                }
            }
            if let Some(cfg) = &ext.active_run_config {
                if runtime.active_command_id.as_deref() != Some(cfg.command_id.as_str()) {
                    return Err(Error::Schema);
                }
                let run = entities::subscription_run::Entity::find_by_id(&cfg.command_id)
                    .one(connection)
                    .await?
                    .ok_or(Error::Schema)?;
                if run.subscription_item_id != ext.subscription_item_id
                    || run.dry_request.is_some()
                    || run.finished_at_ms.is_some()
                {
                    return Err(Error::Schema);
                }
            }
            Ok(())
        }
        KIND_INVENTORY_ASSOCIATION_META => {
            let meta: InventoryAssociationMeta = decode_ext(&row.payload)?;
            meta.validate()?;
            let expected_remote =
                inventory_association_remote_key(&meta.account_id, &meta.collection, &meta.target);
            if meta.workspace_id != row.workspace
                || meta.provider_id != row.provider
                || expected_remote != row.remote_key
            {
                return Err(Error::Schema);
            }
            let assoc = crate::account_inventory::schema::association::Entity::find_by_id((
                meta.account_id.clone(),
                meta.collection.clone(),
                meta.target.clone(),
            ))
            .one(connection)
            .await?
            .ok_or(Error::Schema)?;
            if assoc.workspace_id != meta.workspace_id || assoc.item_id != meta.item_id {
                return Err(Error::Schema);
            }
            Ok(())
        }
        KIND_INVENTORY_AUTO_CANCEL => {
            let reservation: InventoryAutoCancelReservation = decode_ext(&row.payload)?;
            reservation.validate()?;
            let expected_remote = inventory_auto_cancel_remote_key(
                &reservation.account_id,
                &reservation.target_key,
                &reservation.plan_key,
                reservation.billing_cycle_at_ms,
            );
            if !row.workspace.is_empty()
                || reservation.provider_id != row.provider
                || expected_remote != row.remote_key
            {
                return Err(Error::Schema);
            }
            Ok(())
        }
        KIND_INVENTORY_AUTO_CANCEL_CMD => {
            let receipt: AutoCancelCommandReceipt = decode_ext(&row.payload)?;
            receipt.validate()?;
            if !row.workspace.is_empty()
                || !row.provider.is_empty()
                || receipt.command_id != row.remote_key
            {
                return Err(Error::Schema);
            }
            Ok(())
        }
        KIND_INVENTORY_PENDING_EFFECT => {
            let effect: PendingInventoryEffect = decode_ext(&row.payload)?;
            effect.validate()?;
            if !row.workspace.is_empty()
                || effect.provider_id() != row.provider
                || effect.effect_key != row.remote_key
            {
                return Err(Error::Schema);
            }
            Ok(())
        }
        KIND_INVENTORY_RULE_REVISION_FLOOR => {
            let floor: InventoryRuleRevisionFloor = decode_ext(&row.payload)?;
            floor.validate()?;
            let expected_remote =
                inventory_rule_revision_floor_remote_key(&floor.account_id, &floor.collection);
            if !row.workspace.is_empty()
                || !row.provider.is_empty()
                || expected_remote != row.remote_key
            {
                return Err(Error::Schema);
            }
            Ok(())
        }
        KIND_ACCOUNT_IDENTITY_STATE => {
            let state: AccountIdentityState = decode_ext(&row.payload)?;
            state.validate()?;
            if !row.workspace.is_empty()
                || !row.provider.is_empty()
                || state.account_id != row.remote_key
            {
                return Err(Error::Schema);
            }
            Ok(())
        }
        KIND_LOCAL_MEMBER_IDENTITY => {
            let entry: PersistedLocalMember = decode_ext(&row.payload)?;
            entry.validate()?;
            let expected_remote = local_member_slot_remote_key(&entry.slot_key);
            if entry.workspace_id != row.workspace
                || entry.provider_id != row.provider
                || expected_remote != row.remote_key
            {
                return Err(Error::Schema);
            }
            Ok(())
        }
        KIND_SUBSCRIPTION_PROJECTION_QUARANTINE => {
            let record: SubscriptionProjectionQuarantine = decode_ext(&row.payload)?;
            record.validate()?;
            let expected_remote = subscription_projection_quarantine_remote_key(
                &record.command_id,
                &record.target_key,
            );
            if record.workspace_id != row.workspace
                || record.provider_id != row.provider
                || expected_remote != row.remote_key
            {
                return Err(Error::Schema);
            }
            Ok(())
        }
        KIND_TARGET_PROJECTION_BODY_STATE => {
            let state: TargetProjectionBodyState = decode_ext(&row.payload)?;
            state.validate()?;
            if state.workspace_id != row.workspace
                || state.command_id != row.provider
                || state.target_key != row.remote_key
            {
                return Err(Error::Schema);
            }
            Ok(())
        }
        KIND_WORK_BODY_CONFLICT_FENCE => {
            let fence: WorkBodyConflictFence = decode_ext(&row.payload)?;
            fence.validate()?;
            if fence.workspace_id != row.workspace
                || row.provider != WORK_BODY_CONFLICT_FENCE_PROVIDER
                || work_body_conflict_fence_remote_key(&fence.work_key) != row.remote_key
            {
                return Err(Error::Schema);
            }
            Ok(())
        }
        KIND_WORK_PROMOTION_PLAN => {
            let plan: PersistedWorkPromotionPlan = decode_ext(&row.payload)?;
            plan.validate()?;
            if plan.workspace_id != row.workspace
                || row.provider != WORK_PROMOTION_PLAN_PROVIDER_SCOPE
                || plan.source_work_id != row.remote_key
            {
                return Err(Error::Schema);
            }
            Ok(())
        }
        KIND_SUBSCRIPTION_ENABLED_CMD => {
            let receipt: SubscriptionEnabledCommandReceipt = decode_ext(&row.payload)?;
            receipt.validate()?;
            if !row.workspace.is_empty()
                || !row.provider.is_empty()
                || receipt.command_id != row.remote_key
            {
                return Err(Error::Schema);
            }
            Ok(())
        }
        KIND_PAID_SYNC_PREVIEW => {
            let preview: PersistedPaidSyncPreview = decode_ext(&row.payload)?;
            preview.validate()?;
            if preview.workspace_id != row.workspace
                || preview.provider != row.provider
                || preview.preview_id != row.remote_key
            {
                return Err(Error::Schema);
            }
            Ok(())
        }
        KIND_PAID_SYNC_RECEIPT => {
            let receipt: PersistedPaidSyncReceipt = decode_ext(&row.payload)?;
            receipt.validate()?;
            if !row.workspace.is_empty()
                || !row.provider.is_empty()
                || receipt.command_id != row.remote_key
            {
                return Err(Error::Schema);
            }
            Ok(())
        }
        KIND_PAID_SYNC_MANAGED => {
            let managed: PersistedPaidSyncManaged = decode_ext(&row.payload)?;
            managed.validate()?;
            let expected_remote = paid_sync_managed_remote_key(
                &managed.account_id,
                &managed.collection,
                &managed.identity_namespace,
                managed.subscription_kind,
                &managed.target_key,
            );
            if managed.workspace_id != row.workspace
                || managed.provider != row.provider
                || expected_remote != row.remote_key
            {
                return Err(Error::Schema);
            }
            Ok(())
        }
        _ => Err(Error::Schema),
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PersistedPaidSyncPreviewItem {
    pub target_key: String,
    pub display_name: String,
    pub status: i32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub existing_subscription_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub conflict_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub conflicting_account_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at_ms: Option<i64>,
    pub paid: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plan_label: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PersistedPaidSyncPreview {
    pub version: u32,
    pub preview_id: String,
    pub node_id: String,
    pub workspace_id: String,
    pub provider: String,
    pub account_id: String,
    pub collection: String,
    pub batch_id: String,
    pub rule_version: u64,
    pub account_revision: u64,
    pub credential_revision: u64,
    pub identity_namespace: String,
    pub subscription_kind: trove_core::library::catalog::SubscriptionKind,
    pub interval_secs: u32,
    pub route_policy: trove_core::library::catalog::SubscriptionRoute,
    pub created_at_ms: i64,
    pub expires_at_ms: i64,
    pub complete: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub incomplete_reason: Option<String>,
    pub indeterminate_count: u64,
    pub protected_target_keys: BTreeSet<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
    pub items: Vec<PersistedPaidSyncPreviewItem>,
}

impl PersistedPaidSyncPreview {
    pub(crate) fn validate(&self) -> Result<()> {
        if self.version != PAID_SYNC_PREVIEW_VERSION {
            return Err(Error::Schema);
        }
        uuid(&self.preview_id)?;
        text(&self.node_id, 256)?;
        text(&self.workspace_id, 256)?;
        text(&self.provider, 128)?;
        uuid(&self.account_id)?;
        text(&self.collection, 64)?;
        uuid(&self.batch_id)?;
        text(&self.identity_namespace, 1024)?;
        if self.expires_at_ms <= self.created_at_ms {
            return Err(Error::Schema);
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PersistedPaidSyncManaged {
    pub version: u32,
    pub workspace_id: String,
    pub provider: String,
    pub account_id: String,
    pub collection: String,
    pub identity_namespace: String,
    pub subscription_kind: trove_core::library::catalog::SubscriptionKind,
    pub target_key: String,
    pub subscription_id: String,
}

impl PersistedPaidSyncManaged {
    pub(crate) fn validate(&self) -> Result<()> {
        if self.version != EXT_VERSION {
            return Err(Error::Schema);
        }
        text(&self.workspace_id, 256)?;
        text(&self.provider, 128)?;
        uuid(&self.account_id)?;
        text(&self.collection, 64)?;
        text(&self.identity_namespace, 1024)?;
        text(&self.target_key, 2048)?;
        uuid(&self.subscription_id)?;
        Ok(())
    }
}

pub(crate) fn paid_sync_managed_remote_key(
    account_id: &str,
    collection: &str,
    identity_namespace: &str,
    subscription_kind: trove_core::library::catalog::SubscriptionKind,
    target_key: &str,
) -> String {
    let encoded = serde_json::to_vec(&(
        "paid-sync-managed.v1",
        account_id,
        collection,
        identity_namespace,
        subscription_kind,
        target_key,
    ))
    .expect("paid sync managed remote key");
    blake3::hash(&encoded).to_hex().to_string()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum PaidSyncCommandState {
    Reserved,
    Finalized,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PersistedPaidSyncReceipt {
    pub version: u32,
    pub command_id: String,
    pub request_digest: String,
    pub workspace_id: String,
    pub provider: String,
    pub state: PaidSyncCommandState,
    #[serde(default)]
    pub completed_items: Vec<PaidSyncReconcileItem>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub receipt: Option<ApplyPaidSubscriptionSyncReceipt>,
}

impl PersistedPaidSyncReceipt {
    pub(crate) fn validate(&self) -> Result<()> {
        if self.version != EXT_VERSION {
            return Err(Error::Schema);
        }
        uuid(&self.command_id)?;
        text(&self.request_digest, 128)?;
        text(&self.workspace_id, 256)?;
        text(&self.provider, 128)?;
        match self.state {
            PaidSyncCommandState::Reserved => {
                if self.receipt.is_some() {
                    return Err(Error::Schema);
                }
            }
            PaidSyncCommandState::Finalized => {
                let Some(receipt) = &self.receipt else {
                    return Err(Error::Schema);
                };
                if receipt.command_id != self.command_id
                    || receipt.workspace_id != self.workspace_id
                    || receipt.provider != self.provider
                {
                    return Err(Error::Schema);
                }
            }
        }
        Ok(())
    }
}

#[derive(Debug)]
pub(crate) enum PaidSyncReserveOutcome {
    ReservedNew,
    Resumed(Vec<PaidSyncReconcileItem>),
    Finalized(Box<ApplyPaidSubscriptionSyncReceipt>),
}

impl ManagementStore {
    pub(crate) async fn read_subscription_enabled_command(
        &self,
        command_id: &str,
    ) -> Result<Option<SubscriptionEnabledCommandReceipt>> {
        uuid(command_id)?;
        read_subscription_enabled_cmd_in(&self.connection, command_id).await
    }

    pub(crate) async fn save_paid_sync_managed(
        &self,
        managed: &PersistedPaidSyncManaged,
    ) -> Result<()> {
        managed.validate()?;
        let remote_key = paid_sync_managed_remote_key(
            &managed.account_id,
            &managed.collection,
            &managed.identity_namespace,
            managed.subscription_kind,
            &managed.target_key,
        );
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            upsert_ext_in(
                &tx,
                KIND_PAID_SYNC_MANAGED,
                &managed.workspace_id,
                &managed.provider,
                &remote_key,
                managed,
            )
            .await
        }
        .await;
        finish(tx, result).await
    }

    pub(crate) async fn list_paid_sync_managed(
        &self,
        workspace_id: &str,
        provider: &str,
        account_id: &str,
        collection: &str,
        identity_namespace: &str,
        subscription_kind: trove_core::library::catalog::SubscriptionKind,
    ) -> Result<Vec<PersistedPaidSyncManaged>> {
        text(workspace_id, 256)?;
        text(provider, 128)?;
        uuid(account_id)?;
        text(collection, 64)?;
        text(identity_namespace, 1024)?;
        let rows = rows::Entity::find()
            .filter(rows::Column::Kind.eq(KIND_PAID_SYNC_MANAGED))
            .filter(rows::Column::Workspace.eq(workspace_id))
            .filter(rows::Column::Provider.eq(provider))
            .order_by_asc(rows::Column::Id)
            .all(&self.connection)
            .await?;
        let mut out = Vec::new();
        for row in rows {
            let entry: PersistedPaidSyncManaged = decode_ext(&row.payload)?;
            entry.validate()?;
            if entry.account_id == account_id
                && entry.collection == collection
                && entry.identity_namespace == identity_namespace
                && entry.subscription_kind == subscription_kind
            {
                out.push(entry);
            }
        }
        Ok(out)
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn is_paid_sync_managed(
        &self,
        workspace_id: &str,
        provider: &str,
        account_id: &str,
        collection: &str,
        identity_namespace: &str,
        subscription_kind: trove_core::library::catalog::SubscriptionKind,
        target_key: &str,
        subscription_id: &str,
    ) -> Result<bool> {
        let remote_key = paid_sync_managed_remote_key(
            account_id,
            collection,
            identity_namespace,
            subscription_kind,
            target_key,
        );
        let entry: Option<PersistedPaidSyncManaged> = read_ext_in(
            &self.connection,
            KIND_PAID_SYNC_MANAGED,
            workspace_id,
            provider,
            &remote_key,
        )
        .await?;
        if let Some(entry) = entry {
            entry.validate()?;
            return Ok(entry.subscription_id == subscription_id
                && entry.account_id == account_id
                && entry.collection == collection
                && entry.identity_namespace == identity_namespace
                && entry.subscription_kind == subscription_kind
                && entry.target_key == target_key);
        }
        Ok(false)
    }

    pub(crate) async fn save_paid_sync_preview(
        &self,
        preview: &PersistedPaidSyncPreview,
    ) -> Result<()> {
        use sea_orm::sea_query::OnConflict;
        preview.validate()?;
        let payload = encode_ext(preview)?;
        let id = row_id(
            KIND_PAID_SYNC_PREVIEW,
            &preview.workspace_id,
            &preview.provider,
            &preview.preview_id,
        );
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            rows::Entity::insert(rows::ActiveModel {
                id: Set(id),
                kind: Set(KIND_PAID_SYNC_PREVIEW.into()),
                workspace: Set(preview.workspace_id.clone()),
                provider: Set(preview.provider.clone()),
                remote_key: Set(preview.preview_id.clone()),
                revision: Set(1),
                payload: Set(payload),
            })
            .on_conflict(
                OnConflict::column(rows::Column::Id)
                    .update_column(rows::Column::Payload)
                    .to_owned(),
            )
            .exec_without_returning(&tx)
            .await?;
            Ok(())
        }
        .await;
        finish(tx, result).await
    }

    pub(crate) async fn read_paid_sync_preview(
        &self,
        preview_id: &str,
    ) -> Result<Option<PersistedPaidSyncPreview>> {
        uuid(preview_id)?;
        let Some(row) = rows::Entity::find()
            .filter(rows::Column::Kind.eq(KIND_PAID_SYNC_PREVIEW))
            .filter(rows::Column::RemoteKey.eq(preview_id))
            .one(&self.connection)
            .await?
        else {
            return Ok(None);
        };
        let preview: PersistedPaidSyncPreview = decode_ext(&row.payload)?;
        preview.validate()?;
        Ok(Some(preview))
    }

    /// Atomically reserve `(command_id, request_digest)` under the management write lock
    /// BEFORE any side effects execute. Conflicting digests are rejected with `Error::Conflict`;
    /// already-finalized commands return their immutable receipt; already-reserved commands
    /// return persisted reconciliation progress for idempotent resume.
    pub(crate) async fn reserve_paid_sync_command(
        &self,
        command_id: &str,
        request_digest: &str,
        workspace_id: &str,
        provider: &str,
    ) -> Result<PaidSyncReserveOutcome> {
        uuid(command_id)?;
        text(request_digest, 128)?;
        text(workspace_id, 256)?;
        text(provider, 128)?;
        let id = row_id(KIND_PAID_SYNC_RECEIPT, "", "", command_id);
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            if let Some(existing_row) = rows::Entity::find_by_id(&id).one(&tx).await? {
                let existing: PersistedPaidSyncReceipt = decode_ext(&existing_row.payload)?;
                existing.validate()?;
                if existing.request_digest != request_digest {
                    return Err(Error::Conflict);
                }
                return match existing.state {
                    PaidSyncCommandState::Finalized => Ok(PaidSyncReserveOutcome::Finalized(
                        Box::new(existing.receipt.ok_or(Error::Schema)?),
                    )),
                    PaidSyncCommandState::Reserved => {
                        Ok(PaidSyncReserveOutcome::Resumed(existing.completed_items))
                    }
                };
            }
            let reserved = PersistedPaidSyncReceipt {
                version: EXT_VERSION,
                command_id: command_id.to_owned(),
                request_digest: request_digest.to_owned(),
                workspace_id: workspace_id.to_owned(),
                provider: provider.to_owned(),
                state: PaidSyncCommandState::Reserved,
                completed_items: Vec::new(),
                receipt: None,
            };
            reserved.validate()?;
            rows::Entity::insert(rows::ActiveModel {
                id: Set(id),
                kind: Set(KIND_PAID_SYNC_RECEIPT.into()),
                workspace: Set(String::new()),
                provider: Set(String::new()),
                remote_key: Set(command_id.to_owned()),
                revision: Set(1),
                payload: Set(encode_ext(&reserved)?),
            })
            .exec_without_returning(&tx)
            .await?;
            Ok(PaidSyncReserveOutcome::ReservedNew)
        }
        .await;
        finish(tx, result).await
    }

    /// Persist incremental per-item reconciliation progress for an active `Reserved` command.
    /// Rejects conflicting digests or attempts to mutate an already `Finalized` receipt.
    pub(crate) async fn update_paid_sync_progress(
        &self,
        command_id: &str,
        request_digest: &str,
        completed_items: &[PaidSyncReconcileItem],
    ) -> Result<()> {
        uuid(command_id)?;
        text(request_digest, 128)?;
        let id = row_id(KIND_PAID_SYNC_RECEIPT, "", "", command_id);
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let existing_row = rows::Entity::find_by_id(&id)
                .one(&tx)
                .await?
                .ok_or(Error::NotFound)?;
            let mut existing: PersistedPaidSyncReceipt = decode_ext(&existing_row.payload)?;
            existing.validate()?;
            if existing.request_digest != request_digest
                || existing.state == PaidSyncCommandState::Finalized
            {
                return Err(Error::Conflict);
            }
            if completed_items.len() <= existing.completed_items.len() {
                return Ok(());
            }
            existing.completed_items = completed_items.to_vec();
            existing.validate()?;
            let next_revision = existing_row
                .revision
                .checked_add(1)
                .ok_or(Error::Capacity)?;
            rows::Entity::update(rows::ActiveModel {
                id: Set(id),
                kind: Set(KIND_PAID_SYNC_RECEIPT.into()),
                workspace: Set(String::new()),
                provider: Set(String::new()),
                remote_key: Set(command_id.to_owned()),
                revision: Set(next_revision),
                payload: Set(encode_ext(&existing)?),
            })
            .exec(&tx)
            .await?;
            Ok(())
        }
        .await;
        finish(tx, result).await
    }

    /// Atomically transition a `Reserved` command into an immutable `Finalized` receipt.
    /// If already finalized with the same digest, returns `(existing_receipt, true)` without
    /// modifying the stored row. Conflicting digests are rejected with `Error::Conflict`.
    pub(crate) async fn finalize_paid_sync_receipt(
        &self,
        command_id: &str,
        request_digest: &str,
        receipt: &ApplyPaidSubscriptionSyncReceipt,
    ) -> Result<(ApplyPaidSubscriptionSyncReceipt, bool)> {
        uuid(command_id)?;
        text(request_digest, 128)?;
        let id = row_id(KIND_PAID_SYNC_RECEIPT, "", "", command_id);
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let existing_row = rows::Entity::find_by_id(&id)
                .one(&tx)
                .await?
                .ok_or(Error::NotFound)?;
            let mut existing: PersistedPaidSyncReceipt = decode_ext(&existing_row.payload)?;
            existing.validate()?;
            if existing.request_digest != request_digest {
                return Err(Error::Conflict);
            }
            if existing.state == PaidSyncCommandState::Finalized {
                return Ok((existing.receipt.ok_or(Error::Schema)?, true));
            }
            existing.state = PaidSyncCommandState::Finalized;
            existing.completed_items = receipt.items.clone();
            existing.receipt = Some(receipt.clone());
            existing.validate()?;
            let next_revision = existing_row
                .revision
                .checked_add(1)
                .ok_or(Error::Capacity)?;
            rows::Entity::update(rows::ActiveModel {
                id: Set(id),
                kind: Set(KIND_PAID_SYNC_RECEIPT.into()),
                workspace: Set(String::new()),
                provider: Set(String::new()),
                remote_key: Set(command_id.to_owned()),
                revision: Set(next_revision),
                payload: Set(encode_ext(&existing)?),
            })
            .exec(&tx)
            .await?;
            Ok((receipt.clone(), false))
        }
        .await;
        finish(tx, result).await
    }

    pub(crate) async fn read_paid_sync_receipt(
        &self,
        command_id: &str,
    ) -> Result<Option<PersistedPaidSyncReceipt>> {
        uuid(command_id)?;
        read_ext_in(&self.connection, KIND_PAID_SYNC_RECEIPT, "", "", command_id).await
    }
}
