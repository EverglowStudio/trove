//! §3.4 T-2h Auto-Import & Auto-Cancel durable state machine (Schema v17 zero-DDL).
//!
//! All reservations live in `trove_management_record` (`kind = "inventory-auto-cancel"`),
//! uniquely keyed across ALL workspaces by `(account_id, target_key, plan_key, billing_cycle_at_ms)`,
//! and share the existing `trove_management_inventory_cancel` membership fence + unique confirm
//! command ledger with manual cancellation so concurrent manual/auto triggers can send at most
//! one external cancellation per billing cycle.
use super::{
    schema::{cancellation, observation},
    store::{
        account as load_account_in, active_fence, billing_model, membership_id, save_review,
        verify_access,
    },
    *,
};
use crate::{
    AutoCancelState, AutoCancelTermsSummary, InventoryAutoCancelReservation, ManagementStore,
    api::RouteChoice,
    store::{
        entities::subscription_run as runs,
        finish, records,
        subscriptions::{retry_queue, state_in},
    },
};
use sea_orm::{ColumnTrait, DatabaseTransaction, EntityTrait, QueryFilter, Set};
use std::collections::{BTreeMap, BTreeSet};
use trove_core::library::{
    catalog::{SubscriptionInitialWindow, SubscriptionItem},
    views::SubscriptionTargetCapabilities,
};
use trove_integration_protocol as p;
use uuid::Uuid;

/// Trigger targeted incremental pull 2 hours before the billing charge timestamp.
pub const AUTO_CANCEL_LEAD_MS: i64 = 2 * 60 * 60 * 1000;
/// Stop (or apply explicit per-contract anti_renewal_priority override) 15 minutes before charge.
pub const AUTO_CANCEL_TIMEOUT_MARGIN_MS: i64 = 15 * 60 * 1000;

/// Strict audit-evidence bounds keeping `incomplete_items` well under the 64 KiB record limit
/// and 1 KiB per-entry validation cap.
const MAX_INCOMPLETE_ITEMS_COUNT: usize = 64;
const MAX_INCOMPLETE_ITEM_BYTES: usize = 256;
const MAX_INCOMPLETE_ITEMS_TOTAL_BYTES: usize = 16 * 1024;

pub(crate) fn effect_name(effect: p::CancellationEffect) -> &'static str {
    match effect {
        p::CancellationEffect::KeepAccessUntilExpiry => "keep_access_until_expiry",
        p::CancellationEffect::EndAccessImmediately => "end_access_immediately",
    }
}

pub(crate) fn terms_summary(terms: &p::CancellationTerms) -> AutoCancelTermsSummary {
    AutoCancelTermsSummary {
        label: terms.membership.label.clone(),
        effect: terms.effect,
        provider_revision_hex: terms.provider_revision.to_hex(),
        renews_at_ms: terms.membership.renews_at_ms,
        expires_at_ms: terms.membership.expires_at_ms,
        expires_at_is_charge_time: terms.membership.expires_at_is_charge_time,
    }
}

#[derive(Clone, Debug)]
pub(crate) struct AutoCancelCandidate {
    pub workspace_id: String,
    pub account_id: Uuid,
    pub collection: String,
    pub membership: p::Membership,
    pub billing_cycle_at_ms: i64,
    pub route: RouteChoice,
    pub reason_id: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum PullEvaluation {
    InFlight,
    Settled { finished_at_ms: i64 },
    NeedsNextRetryBatch,
    NoProgress { remaining_retry_keys: Vec<String> },
    Failed { reason: String },
    Invalidated { reason: String },
}

#[derive(Clone, Debug)]
#[allow(clippy::large_enum_variant)]
pub(crate) enum AutoCancelFenceOutcome {
    /// This caller won the atomic SQL fence and MUST issue the single external `Cancel` call.
    Send {
        reservation: InventoryAutoCancelReservation,
        review: BillingReview,
        reason: Option<String>,
    },
    /// Already fenced for this exact billing cycle; caller runs `Verify` ONLY.
    VerifyOnly {
        reservation: InventoryAutoCancelReservation,
    },
    /// Already settled (`Completed`, `Revoked`, `Alerted`, or fence already verified terminal).
    AlreadyTerminal(InventoryAutoCancelReservation),
}

pub(crate) fn validate_policy(policy: &AutoCancelPolicy) -> Result<()> {
    if policy.route.selection.is_none() {
        return Err(Error::Invalid("auto_cancel requires an explicit route"));
    }
    if policy.anti_renewal_priority {
        return Err(Error::Invalid(
            "anti_renewal_priority requires explicit per-contract opt-in",
        ));
    }
    if let Some(reason) = &policy.reason_id
        && (reason.is_empty() || reason.len() > 128 || reason.chars().any(char::is_control))
    {
        return Err(Error::Invalid("invalid auto_cancel reason_id"));
    }
    Ok(())
}

const TARGET_DISABLED: &str = "auto_cancel_target_disabled";

impl AutoCancelPolicy {
    fn enabled_for(&self, target_key: &str) -> bool {
        self.target_overrides
            .get(target_key)
            .copied()
            .unwrap_or(self.enabled)
    }

    fn explicitly_disabled(&self, target_key: &str) -> bool {
        self.target_overrides.get(target_key) == Some(&false)
    }
}

/// A target opt-out applies to all scheduled sends, including manually scheduled ones.
/// Explicit billing confirmations use a separate path. Never discard a verification fence.
pub(super) async fn apply_target_overrides_in(
    tx: &DatabaseTransaction,
    account_id: &str,
    provider_id: &str,
    collection: &str,
    policy: &AutoCancelPolicy,
) -> Result<()> {
    if !policy.target_overrides.values().any(|enabled| !enabled) {
        return Ok(());
    }
    for effect in records::list_pending_effects_in(tx, Some(account_id)).await? {
        if let records::PendingInventoryEffectPayload::AutoCancelCandidate {
            provider_id: provider,
            collection: source,
            membership,
            ..
        } = &effect.payload
            && provider == provider_id
            && source == collection
            && policy.explicitly_disabled(&membership.key.target.key)
        {
            records::delete_pending_effect_in(tx, provider_id, &effect.effect_key).await?;
        }
    }
    for (workspace, mut res) in
        records::list_inventory_auto_cancels_in(tx, Some(account_id), None).await?
    {
        if res.provider_id == provider_id
            && res.collection.as_deref() == Some(collection)
            && policy.explicitly_disabled(&res.target_key)
            && matches!(
                res.state,
                AutoCancelState::Scheduled | AutoCancelState::Pulling | AutoCancelState::Reviewing
            )
        {
            res.state = AutoCancelState::Revoked;
            res.revoked_reason = Some(TARGET_DISABLED.into());
            records::upsert_inventory_auto_cancel_in(tx, &workspace, &res).await?;
        }
    }
    Ok(())
}

enum RuleOptOutState {
    Allowed,
    ExplicitlyDisabled,
    MissingRule,
}

async fn target_opt_out_state_in(
    tx: &DatabaseTransaction,
    account_id: Uuid,
    collection: &str,
    target_key: &str,
) -> Result<RuleOptOutState> {
    let Some(receipt) = super::publication::read_rule(tx, account_id, collection).await? else {
        // Fail closed: without the originating rule row we cannot prove an explicit target
        // opt-out was absent.
        return Ok(RuleOptOutState::MissingRule);
    };
    if receipt
        .rule
        .auto_cancel
        .is_some_and(|policy| policy.explicitly_disabled(target_key))
    {
        Ok(RuleOptOutState::ExplicitlyDisabled)
    } else {
        Ok(RuleOptOutState::Allowed)
    }
}

fn membership_eligible_charge_ms(membership: &p::Membership, now_ms: i64) -> Option<i64> {
    if membership.state != p::MembershipState::Active
        || membership.paid != Some(true)
        || membership.renews != Some(true)
    {
        return None;
    }
    let charge = membership.billing_charge_at_ms()?;
    (charge > now_ms).then_some(charge)
}

/// Incomplete observations cannot invalidate a reservation. Sending still requires
/// positive evidence from a fresh review and the transactional terms check.
pub(crate) fn membership_revocation_reason(
    membership: &p::Membership,
    cycle: i64,
) -> Option<&'static str> {
    if membership.state == p::MembershipState::Ended {
        Some("membership_ended")
    } else if membership.renews == Some(false) {
        Some("renewal_disabled")
    } else if membership.paid == Some(false) {
        Some("membership_unpaid")
    } else if membership
        .billing_charge_at_ms()
        .is_some_and(|charge| charge != cycle)
    {
        Some("billing_cycle_rolled_over")
    } else {
        None
    }
}

/// Called inside `apply_inventory_with_metadata`'s SQL transaction.
///
/// 1. Revokes non-fenced reservations (and deletes obsolete pending candidates) whose membership
///    ended, turned off renewal, became unpaid, disappeared in a complete snapshot, or rolled over
///    to a different billing cycle.
/// 2. When auto-cancel is enabled for the target, collects newly observed eligible memberships
///    that do not yet have a reservation across ANY workspace for
///    `(account_id, target_key, plan_key, billing_cycle_at_ms)`.
///    Rule-created candidates ALWAYS start with `anti_renewal_priority = false`.
pub(super) async fn reconcile_on_apply_in(
    tx: &DatabaseTransaction,
    batch: &BatchReceipt,
    provider_id: &str,
    rule: Option<&PublicationRule>,
    old: &BTreeMap<String, Observation>,
    staged: &BTreeMap<String, p::InventoryObservation>,
    now_ms: i64,
) -> Result<Vec<AutoCancelCandidate>> {
    let account_id = batch.account_id.to_string();
    let existing = records::list_inventory_auto_cancels_in(tx, Some(&account_id), None).await?;

    // Map observed memberships by (target_key, plan_key) for fast revocation checks.
    let mut staged_memberships: BTreeMap<(&str, &str), &p::Membership> = BTreeMap::new();
    for obs in staged.values() {
        if let p::InventoryObservation::Membership { membership } = obs {
            staged_memberships.insert(
                (&membership.key.target.key, &membership.key.plan.key),
                membership,
            );
        }
    }

    // Deduplicate across ALL workspaces by (target_key, plan_key, billing_cycle_at_ms).
    let mut existing_keys: BTreeSet<(String, String, i64)> = BTreeSet::new();
    for (workspace, mut res) in existing {
        existing_keys.insert((
            res.target_key.clone(),
            res.plan_key.clone(),
            res.billing_cycle_at_ms,
        ));
        if res.provider_id != provider_id {
            continue;
        }
        if matches!(
            res.state,
            AutoCancelState::PendingVerification
                | AutoCancelState::Completed
                | AutoCancelState::Revoked
        ) {
            continue;
        }
        if res.collection.as_deref() != Some(batch.collection.as_str()) {
            continue;
        }
        let key = (res.target_key.as_str(), res.plan_key.as_str());
        let revoke_reason = match staged_memberships.get(&key) {
            Some(membership) => membership_revocation_reason(membership, res.billing_cycle_at_ms),
            None if batch.complete => Some("membership_removed"),
            None => None,
        };
        if let Some(reason) = revoke_reason {
            res.state = AutoCancelState::Revoked;
            res.revoked_reason = Some(reason.into());
            records::upsert_inventory_auto_cancel_in(tx, &workspace, &res).await?;
        }
    }

    // Clean up obsolete pending auto-cancel candidates for this account/collection and track
    // active pending keys so we never duplicate across workspaces.
    let pending_effects = records::list_pending_effects_in(tx, Some(&account_id)).await?;
    for effect in pending_effects {
        if let records::PendingInventoryEffectPayload::AutoCancelCandidate {
            provider_id: eff_provider,
            collection: eff_col,
            membership: eff_mem,
            billing_cycle_at_ms,
            ..
        } = &effect.payload
        {
            if eff_provider != provider_id {
                continue;
            }
            let key = (
                eff_mem.key.target.key.as_str(),
                eff_mem.key.plan.key.as_str(),
            );
            let obsolete = eff_col == &batch.collection
                && match staged_memberships.get(&key) {
                    Some(m) => membership_revocation_reason(m, *billing_cycle_at_ms).is_some(),
                    None => batch.complete,
                };
            if obsolete {
                records::delete_pending_effect_in(tx, provider_id, &effect.effect_key).await?;
            } else {
                existing_keys.insert((
                    eff_mem.key.target.key.clone(),
                    eff_mem.key.plan.key.clone(),
                    *billing_cycle_at_ms,
                ));
            }
        }
    }

    let Some(rule) = rule.filter(|r| r.enabled) else {
        return Ok(Vec::new());
    };
    let Some(policy) = rule.auto_cancel.as_ref() else {
        return Ok(Vec::new());
    };

    let mut candidates = Vec::new();
    for (identity, obs) in staged {
        let p::InventoryObservation::Membership { membership } = obs else {
            continue;
        };
        let target_key = &membership.key.target.key;
        let selected = (rule.include_targets.is_empty()
            || rule.include_targets.contains(target_key))
            && !rule.exclude_targets.contains(target_key);
        if !selected || !policy.enabled_for(target_key) {
            continue;
        }
        let Some(charge_ms) = membership_eligible_charge_ms(membership, now_ms) else {
            continue;
        };
        let already_present_same_cycle = old.get(identity).is_some_and(|prev| {
            prev.present
                && matches!(
                    &prev.value,
                    p::InventoryObservation::Membership { membership: prior }
                        if prior.state == p::MembershipState::Active
                            && prior.paid == Some(true)
                            && prior.renews == Some(true)
                            && prior.billing_charge_at_ms() == Some(charge_ms)
                )
        });
        if already_present_same_cycle {
            continue;
        }
        let dedup_key = (
            membership.key.target.key.clone(),
            membership.key.plan.key.clone(),
            charge_ms,
        );
        if existing_keys.contains(&dedup_key) {
            continue;
        }
        if records::has_association_conflict_for_target_in(tx, &account_id, provider_id, target_key)
            .await?
        {
            continue;
        }
        existing_keys.insert(dedup_key);
        candidates.push(AutoCancelCandidate {
            workspace_id: rule.workspace_id.clone(),
            account_id: batch.account_id,
            collection: batch.collection.clone(),
            membership: membership.clone(),
            billing_cycle_at_ms: charge_ms,
            route: policy.route.clone(),
            reason_id: policy.reason_id.clone(),
        });
    }
    Ok(candidates)
}

async fn resolve_authoritative_collection_in(
    tx: &DatabaseTransaction,
    workspace_id: &str,
    provider_id: &str,
    account_id: &str,
    requested_collection: Option<&str>,
    membership: &p::Membership,
) -> Result<String> {
    if let Some(col) = requested_collection {
        collection_id(col)?;
        return Ok(col.to_owned());
    }
    let identity = p::InventoryObservation::Membership {
        membership: membership.clone(),
    }
    .identity()?
    .to_hex();
    let observed_cols: BTreeSet<String> = observation::Entity::find()
        .filter(observation::Column::AccountId.eq(account_id))
        .filter(observation::Column::Identity.eq(&identity))
        .filter(observation::Column::Present.eq(true))
        .all(tx)
        .await?
        .into_iter()
        .map(|row| row.collection)
        .collect();
    let valid_assocs = records::list_valid_associations_for_target_in(
        tx,
        workspace_id,
        provider_id,
        account_id,
        &membership.key.target.key,
    )
    .await?;
    let assoc_cols: BTreeSet<String> = valid_assocs.into_iter().map(|a| a.collection).collect();
    let both: Vec<String> = assoc_cols.intersection(&observed_cols).cloned().collect();
    if both.len() == 1 {
        return Ok(both.into_iter().next().unwrap());
    }
    if assoc_cols.len() == 1 {
        return Ok(assoc_cols.into_iter().next().unwrap());
    }
    if observed_cols.len() == 1 {
        return Ok(observed_cols.into_iter().next().unwrap());
    }
    if assoc_cols.len() > 1 || observed_cols.len() > 1 {
        return Err(Error::Conflict);
    }
    Err(Error::Invalid(
        "authoritative inventory collection required for auto_cancel reservation",
    ))
}

impl ManagementStore {
    pub(crate) async fn auto_cancel_command_replay(
        &self,
        command_id: Uuid,
        fingerprint: &p::Digest,
    ) -> Result<Option<InventoryAutoCancelReservation>> {
        let Some(existing) =
            records::read_auto_cancel_cmd_in(&self.connection, &command_id.to_string()).await?
        else {
            return Ok(None);
        };
        if existing.fingerprint_hex != fingerprint.to_hex() {
            return Err(Error::Conflict);
        }
        Ok(Some(existing.receipt))
    }

    pub(crate) async fn list_pending_inventory_effects(
        &self,
        account_id: Option<Uuid>,
    ) -> Result<Vec<records::PendingInventoryEffect>> {
        let acc = account_id.map(|id| id.to_string());
        records::list_pending_effects_in(&self.connection, acc.as_deref()).await
    }

    pub(crate) async fn delete_pending_inventory_effect(
        &self,
        provider_id: &str,
        effect_key: &str,
    ) -> Result<()> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            records::delete_pending_effect_in(&tx, provider_id, effect_key).await
        }
        .await;
        finish(tx, result).await
    }

    /// Persist a new auto-cancel reservation atomically if one does not already exist across ANY
    /// workspace for `(account_id, target_key, plan_key, billing_cycle_at_ms)`.
    ///
    /// When `command_id` + `fingerprint` are provided (manual `ReserveAutoCancel`), enforces
    /// replay safety via `KIND_INVENTORY_AUTO_CANCEL_CMD` inside the same SQL transaction.
    /// When `pending_effect_key` is provided (durable rule candidate drain), deletes the pending
    /// effect atomically in the same SQL transaction.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn save_auto_cancel_reservation(
        &self,
        command_id: Option<(Uuid, p::Digest)>,
        pending_effect_key: Option<&str>,
        access: &p::AccountAccess,
        workspace_id: &str,
        collection: Option<&str>,
        terms: &p::CancellationTerms,
        route: RouteChoice,
        reason_id: Option<String>,
        anti_renewal_priority: bool,
    ) -> Result<InventoryAutoCancelReservation> {
        crate::store::text(workspace_id, 256)?;
        if route.selection.is_none() {
            return Err(Error::Invalid("auto_cancel requires an explicit route"));
        }
        let now = self.now_ms();
        let charge_ms = membership_eligible_charge_ms(&terms.membership, now)
            .ok_or(Error::Invalid("membership is not eligible for auto_cancel"))?;
        if !terms.accepts_reason(reason_id.as_deref()) {
            return Err(Error::Invalid("cancellation reason rejected by terms"));
        }
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            if let Some((cmd_id, fp)) = &command_id
                && let Some(replayed) =
                    records::read_auto_cancel_cmd_in(&tx, &cmd_id.to_string()).await?
            {
                if replayed.fingerprint_hex != fp.to_hex() {
                    return Err(Error::Conflict);
                }
                return Ok(replayed.receipt);
            }
            verify_access(self, &tx, access).await?;
            let account_id = access.account.id.to_string();
            let target_key = &terms.membership.key.target.key;
            let plan_key = &terms.membership.key.plan.key;
            if records::has_association_conflict_for_target_in(
                &tx,
                &account_id,
                &access.provider.provider_id,
                target_key,
            )
            .await?
            {
                return Err(Error::Conflict);
            }
            let authoritative_collection = resolve_authoritative_collection_in(
                &tx,
                workspace_id,
                &access.provider.provider_id,
                &account_id,
                collection,
                &terms.membership,
            )
            .await?;
            // A worker may have fetched the pending effect before SetRule disabled the target
            // or before the rule was deleted. Fail closed when the rule is missing, the target
            // is opted out, or the pending candidate effect no longer exists.
            match target_opt_out_state_in(
                &tx,
                access.account.id,
                &authoritative_collection,
                target_key,
            )
            .await?
            {
                RuleOptOutState::Allowed => {}
                RuleOptOutState::ExplicitlyDisabled => {
                    return Err(Error::Invalid(TARGET_DISABLED));
                }
                RuleOptOutState::MissingRule => {
                    return Err(Error::Invalid("missing_inventory_rule"));
                }
            }
            if let Some(effect_key) = pending_effect_key {
                let Some(effect) =
                    records::read_pending_effect_in(&tx, &access.provider.provider_id, effect_key)
                        .await?
                else {
                    return Err(Error::Invalid("stale_auto_cancel_candidate"));
                };
                let matches_candidate = matches!(
                    &effect.payload,
                    records::PendingInventoryEffectPayload::AutoCancelCandidate {
                        workspace_id: eff_ws,
                        provider_id: eff_provider,
                        account_id: eff_account,
                        collection: eff_collection,
                        membership: eff_membership,
                        billing_cycle_at_ms: eff_cycle,
                        ..
                    } if eff_ws == workspace_id
                        && eff_provider == &access.provider.provider_id
                        && eff_account == &account_id
                        && eff_collection == &authoritative_collection
                        && eff_membership.key.target.key == *target_key
                        && eff_membership.key.plan.key == *plan_key
                        && *eff_cycle == charge_ms
                );
                if !matches_candidate {
                    return Err(Error::Invalid("stale_auto_cancel_candidate"));
                }
            }
            if let Some(existing) = records::read_inventory_auto_cancel_in(
                &tx,
                workspace_id,
                &access.provider.provider_id,
                &account_id,
                target_key,
                plan_key,
                charge_ms,
            )
            .await?
            {
                if existing.workspace_id != workspace_id {
                    return Err(Error::Conflict);
                }
                if let Some(effect_key) = pending_effect_key {
                    records::delete_pending_effect_in(
                        &tx,
                        &access.provider.provider_id,
                        effect_key,
                    )
                    .await?;
                }
                if let Some((cmd_id, fp)) = &command_id {
                    records::upsert_auto_cancel_cmd_in(
                        &tx,
                        &records::AutoCancelCommandReceipt {
                            version: 1,
                            command_id: cmd_id.to_string(),
                            fingerprint_hex: fp.to_hex(),
                            receipt: existing.clone(),
                        },
                    )
                    .await?;
                }
                return Ok(existing);
            }
            let reservation = InventoryAutoCancelReservation {
                version: 1,
                workspace_id: workspace_id.into(),
                account_id,
                provider_id: access.provider.provider_id.clone(),
                artifact: access.provider.artifact.clone(),
                remote_account_key: access.remote_account.key.clone(),
                target_key: target_key.clone(),
                plan_key: plan_key.clone(),
                billing_cycle_at_ms: charge_ms,
                credential_revision: access.credential_revision,
                account_revision: Some(access.account.revision),
                collection: Some(authoritative_collection),
                membership_key: Some(terms.membership.key.clone()),
                route: Some(route),
                subscription_item_id: None,
                expected_config_fingerprint: None,
                frozen_execution_node_id: None,
                cancellation_effect: Some(effect_name(terms.effect).into()),
                terms_summary: Some(terms_summary(terms)),
                reason_id,
                anti_renewal_priority,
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
            };
            records::upsert_inventory_auto_cancel_in(&tx, workspace_id, &reservation).await?;
            if let Some(effect_key) = pending_effect_key {
                records::delete_pending_effect_in(&tx, &access.provider.provider_id, effect_key)
                    .await?;
            }
            if let Some((cmd_id, fp)) = &command_id {
                records::upsert_auto_cancel_cmd_in(
                    &tx,
                    &records::AutoCancelCommandReceipt {
                        version: 1,
                        command_id: cmd_id.to_string(),
                        fingerprint_hex: fp.to_hex(),
                        receipt: reservation.clone(),
                    },
                )
                .await?;
            }
            Ok(reservation)
        }
        .await;
        finish(tx, result).await
    }

    /// Replay-safe per-contract configuration update (explicit `anti_renewal_priority` opt-in,
    /// `reason_id`, `route`) before the reservation reaches `PendingVerification` or terminal states.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn configure_auto_cancel_reservation(
        &self,
        command_id: Uuid,
        fingerprint: p::Digest,
        workspace_id: &str,
        provider_id: &str,
        account_id: Uuid,
        target_key: &str,
        plan_key: &str,
        billing_cycle_at_ms: i64,
        reason_id: Option<String>,
        route: Option<RouteChoice>,
        anti_renewal_priority: bool,
    ) -> Result<InventoryAutoCancelReservation> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            if let Some(replayed) =
                records::read_auto_cancel_cmd_in(&tx, &command_id.to_string()).await?
            {
                if replayed.fingerprint_hex != fingerprint.to_hex() {
                    return Err(Error::Conflict);
                }
                return Ok(replayed.receipt);
            }
            let account = account_id.to_string();
            let mut res = records::read_inventory_auto_cancel_in(
                &tx,
                workspace_id,
                provider_id,
                &account,
                target_key,
                plan_key,
                billing_cycle_at_ms,
            )
            .await?
            .ok_or(Error::NotFound)?;
            if res.workspace_id != workspace_id {
                return Err(Error::Conflict);
            }
            if matches!(
                res.state,
                AutoCancelState::PendingVerification
                    | AutoCancelState::Completed
                    | AutoCancelState::Revoked
            ) {
                return Err(Error::Conflict);
            }
            if let Some(route) = route {
                if route.selection.is_none() {
                    return Err(Error::Invalid("explicit route required"));
                }
                res.route = Some(route);
            }
            if reason_id.is_some() {
                res.reason_id = reason_id;
            }
            res.anti_renewal_priority = anti_renewal_priority;
            records::upsert_inventory_auto_cancel_in(&tx, workspace_id, &res).await?;
            records::upsert_auto_cancel_cmd_in(
                &tx,
                &records::AutoCancelCommandReceipt {
                    version: 1,
                    command_id: command_id.to_string(),
                    fingerprint_hex: fingerprint.to_hex(),
                    receipt: res.clone(),
                },
            )
            .await?;
            Ok(res)
        }
        .await;
        finish(tx, result).await
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn revoke_auto_cancel_reservation(
        &self,
        workspace_id: &str,
        provider_id: &str,
        account_id: &str,
        target_key: &str,
        plan_key: &str,
        billing_cycle_at_ms: i64,
        reason: &str,
    ) -> Result<InventoryAutoCancelReservation> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let mut res = records::read_inventory_auto_cancel_in(
                &tx,
                workspace_id,
                provider_id,
                account_id,
                target_key,
                plan_key,
                billing_cycle_at_ms,
            )
            .await?
            .ok_or(Error::NotFound)?;
            if matches!(
                res.state,
                AutoCancelState::PendingVerification | AutoCancelState::Completed
            ) {
                return Err(Error::Conflict);
            }
            res.state = AutoCancelState::Revoked;
            res.revoked_reason = Some(reason.into());
            records::upsert_inventory_auto_cancel_in(&tx, workspace_id, &res).await?;
            Ok(res)
        }
        .await;
        finish(tx, result).await
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn alert_auto_cancel_reservation(
        &self,
        workspace_id: &str,
        provider_id: &str,
        account_id: &str,
        target_key: &str,
        plan_key: &str,
        billing_cycle_at_ms: i64,
        alert: &str,
    ) -> Result<InventoryAutoCancelReservation> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let mut res = records::read_inventory_auto_cancel_in(
                &tx,
                workspace_id,
                provider_id,
                account_id,
                target_key,
                plan_key,
                billing_cycle_at_ms,
            )
            .await?
            .ok_or(Error::NotFound)?;
            if res.state == AutoCancelState::Completed {
                return Ok(res);
            }
            // PendingVerification NEVER drops its dedup fence; keep state and raise alert.
            if res.state != AutoCancelState::PendingVerification {
                res.state = AutoCancelState::Alerted;
            }
            res.alert = Some(alert.into());
            records::upsert_inventory_auto_cancel_in(&tx, workspace_id, &res).await?;
            Ok(res)
        }
        .await;
        finish(tx, result).await
    }

    pub(crate) async fn list_auto_cancels(
        &self,
        account_id: Option<Uuid>,
        workspace_id: Option<&str>,
    ) -> Result<Vec<InventoryAutoCancelReservation>> {
        let account_str = account_id.map(|id| id.to_string());
        let rows = records::list_inventory_auto_cancels_in(
            &self.connection,
            account_str.as_deref(),
            workspace_id,
        )
        .await?;
        Ok(rows.into_iter().map(|(_, r)| r).collect())
    }

    pub(crate) async fn auto_cancel_poll_is_idle(&self) -> Result<bool> {
        Ok(
            records::list_pending_effects_in(&self.poll_connection, None)
                .await?
                .is_empty()
                && Self::due_auto_cancel_reservations_in(
                    &self.poll_connection,
                    None,
                    self.now_ms(),
                )
                .await?
                .is_empty(),
        )
    }

    pub(crate) async fn due_auto_cancel_reservations(
        &self,
        account_id: Option<Uuid>,
        now_ms: i64,
    ) -> Result<Vec<(String, InventoryAutoCancelReservation)>> {
        Self::due_auto_cancel_reservations_in(&self.connection, account_id, now_ms).await
    }

    async fn due_auto_cancel_reservations_in(
        db: &sea_orm::DatabaseConnection,
        account_id: Option<Uuid>,
        now_ms: i64,
    ) -> Result<Vec<(String, InventoryAutoCancelReservation)>> {
        let account_str = account_id.map(|id| id.to_string());
        let rows =
            records::list_inventory_auto_cancels_in(db, account_str.as_deref(), None).await?;
        Ok(rows
            .into_iter()
            .filter(|(_, res)| match res.state {
                AutoCancelState::Scheduled => {
                    now_ms >= res.billing_cycle_at_ms.saturating_sub(AUTO_CANCEL_LEAD_MS)
                }
                AutoCancelState::Pulling
                | AutoCancelState::Reviewing
                | AutoCancelState::PendingVerification => true,
                AutoCancelState::Completed
                | AutoCancelState::Revoked
                | AutoCancelState::Alerted => false,
            })
            .collect())
    }

    /// Look up the latest observed membership state for a reservation's pinned collection.
    pub(crate) async fn latest_observed_membership(
        &self,
        account_id: &str,
        collection: Option<&str>,
        key: &p::MembershipKey,
    ) -> Result<Option<(bool, p::Membership)>> {
        let Some(col) = collection else {
            return Ok(None);
        };
        let identity = p::InventoryObservation::Membership {
            membership: p::Membership {
                key: key.clone(),
                label: "lookup".into(),
                target_display_name: None,
                target_handle: None,
                paid: None,
                renews: None,
                renews_at_ms: None,
                expires_at_ms: None,
                expires_at_is_charge_time: false,
                state: p::MembershipState::Unknown,
            },
        }
        .identity()?
        .to_hex();
        let Some(row) =
            observation::Entity::find_by_id((account_id.to_owned(), col.to_owned(), identity))
                .one(&self.connection)
                .await?
        else {
            return Ok(None);
        };
        let decoded = super::attributes::observations(&self.connection, vec![row]).await?;
        for obs in decoded.into_values() {
            if let p::InventoryObservation::Membership { membership } = obs.value {
                return Ok(Some((obs.present, membership)));
            }
        }
        Ok(None)
    }

    pub(crate) async fn find_valid_auto_cancel_association(
        &self,
        workspace_id: &str,
        provider_id: &str,
        account_id: &str,
        collection: Option<&str>,
        target_key: &str,
    ) -> Result<Option<crate::InventoryAssociationMeta>> {
        records::find_valid_association_for_target_in(
            &self.connection,
            workspace_id,
            provider_id,
            account_id,
            collection,
            target_key,
        )
        .await
    }

    /// Freeze subscription binding when `Scheduled` enters after T-15min with `anti_renewal_priority`.
    /// Enforces ALL auth, account revision, credential revision, originating collection association,
    /// `created_config_fingerprint`, live Catalog ownership/enabled, and unpaused checks — NEVER
    /// waiving authorization or paused state!
    pub(crate) async fn freeze_auto_cancel_for_timeout_override(
        &self,
        workspace_id: &str,
        reservation: &InventoryAutoCancelReservation,
        item: &SubscriptionItem,
    ) -> Result<InventoryAutoCancelReservation> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let mut current = records::read_inventory_auto_cancel_in(
                &tx,
                workspace_id,
                &reservation.provider_id,
                &reservation.account_id,
                &reservation.target_key,
                &reservation.plan_key,
                reservation.billing_cycle_at_ms,
            )
            .await?
            .ok_or(Error::NotFound)?;
            if current.state != AutoCancelState::Scheduled {
                return Ok(current);
            }
            let account_uuid = Uuid::parse_str(&current.account_id).map_err(|_| Error::Schema)?;
            let (acc, acc_rev) = load_account_in(&tx, account_uuid).await?;
            let cred = self
                .credential_snapshot_in(&tx, &acc.id, &acc.provider)
                .await?;
            if current.account_revision != Some(acc_rev)
                || cred.credential_revision != current.credential_revision
                || acc.remote_id != current.remote_account_key
                || acc.provider != current.provider_id
            {
                current.state = AutoCancelState::Alerted;
                current.alert = Some("account_or_credential_revision_changed".into());
                records::upsert_inventory_auto_cancel_in(&tx, workspace_id, &current).await?;
                return Ok(current);
            }
            if records::has_association_conflict_for_target_in(
                &tx,
                &current.account_id,
                &current.provider_id,
                &current.target_key,
            )
            .await?
            {
                current.state = AutoCancelState::Alerted;
                current.alert = Some("association_conflict".into());
                records::upsert_inventory_auto_cancel_in(&tx, workspace_id, &current).await?;
                return Ok(current);
            }
            let Some(assoc) = records::find_valid_association_for_target_in(
                &tx,
                workspace_id,
                &current.provider_id,
                &current.account_id,
                current.collection.as_deref(),
                &current.target_key,
            )
            .await?
            else {
                current.state = AutoCancelState::Alerted;
                current.alert = Some("missing_valid_subscription_association".into());
                records::upsert_inventory_auto_cancel_in(&tx, workspace_id, &current).await?;
                return Ok(current);
            };
            let config = &item.subscription.config;
            if item.item_id != assoc.item_id
                || item.subscription.source_provider != current.provider_id
                || item.subscription.external_id.value != current.target_key
                || config.account_ref.as_deref() != Some(current.account_id.as_str())
                || config.execution_node_id != self.node_id
            {
                current.state = AutoCancelState::Alerted;
                current.alert = Some("subscription_ownership_mismatch".into());
                records::upsert_inventory_auto_cancel_in(&tx, workspace_id, &current).await?;
                return Ok(current);
            }
            let live_fp = subscription_security_fingerprint(item)?;
            if live_fp != assoc.created_config_fingerprint {
                current.state = AutoCancelState::Alerted;
                current.alert = Some("subscription_config_fingerprint_changed".into());
                records::upsert_inventory_auto_cancel_in(&tx, workspace_id, &current).await?;
                return Ok(current);
            }
            if !config.enabled {
                current.state = AutoCancelState::Alerted;
                current.alert = Some("subscription_disabled".into());
                records::upsert_inventory_auto_cancel_in(&tx, workspace_id, &current).await?;
                return Ok(current);
            }
            let key = crate::api::SubscriptionKey {
                workspace_id: workspace_id.into(),
                item_id: item.item_id.clone(),
                ..Default::default()
            };
            let runtime = state_in(&tx, &key).await?;
            if let Some(reason) = &runtime.paused_reason {
                current.state = AutoCancelState::Alerted;
                current.alert = Some(format!("subscription_paused:{reason}"));
                records::upsert_inventory_auto_cancel_in(&tx, workspace_id, &current).await?;
                return Ok(current);
            }
            current.subscription_item_id = Some(item.item_id.clone());
            current.expected_config_fingerprint = Some(assoc.created_config_fingerprint.clone());
            current.frozen_execution_node_id = Some(config.execution_node_id.clone());
            records::upsert_inventory_auto_cancel_in(&tx, workspace_id, &current).await?;
            Ok(current)
        }
        .await;
        finish(tx, result).await
    }

    /// Atomically freeze `(execution_node_id, subscription_item_id, expected_config_fingerprint)`
    /// bound to the originating association's `collection` + `created_config_fingerprint`, verify
    /// live account/credential revisions, and admit a FRESH ordinary incremental pull.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn trigger_auto_cancel_pull(
        &self,
        workspace_id: &str,
        reservation: &InventoryAutoCancelReservation,
        item: &SubscriptionItem,
        artifact: &str,
        view: Option<&trove_core::library::views::ProviderViewSpec>,
        target_caps: Option<&SubscriptionTargetCapabilities>,
        now_ms: i64,
    ) -> Result<(InventoryAutoCancelReservation, Option<String>)> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let mut current = records::read_inventory_auto_cancel_in(
                &tx,
                workspace_id,
                &reservation.provider_id,
                &reservation.account_id,
                &reservation.target_key,
                &reservation.plan_key,
                reservation.billing_cycle_at_ms,
            )
            .await?
            .ok_or(Error::NotFound)?;
            if !matches!(
                current.state,
                AutoCancelState::Scheduled | AutoCancelState::Pulling
            ) {
                return Ok((current, None));
            }
            if current.artifact != artifact {
                return Err(Error::Conflict);
            }
            let account_uuid = Uuid::parse_str(&current.account_id).map_err(|_| Error::Schema)?;
            let (acc, acc_rev) = match load_account_in(&tx, account_uuid).await {
                Ok(found) => found,
                Err(_) => {
                    current.state = AutoCancelState::Alerted;
                    current.alert = Some("account_unavailable".into());
                    records::upsert_inventory_auto_cancel_in(&tx, workspace_id, &current).await?;
                    return Ok((current, None));
                }
            };
            let cred = match self
                .credential_snapshot_in(&tx, &acc.id, &acc.provider)
                .await
            {
                Ok(snap) => snap,
                Err(_) => {
                    current.state = AutoCancelState::Alerted;
                    current.alert = Some("credential_unavailable".into());
                    records::upsert_inventory_auto_cancel_in(&tx, workspace_id, &current).await?;
                    return Ok((current, None));
                }
            };
            if current.account_revision != Some(acc_rev)
                || cred.credential_revision != current.credential_revision
                || acc.remote_id != current.remote_account_key
                || acc.provider != current.provider_id
            {
                current.state = AutoCancelState::Alerted;
                current.alert = Some("account_or_credential_revision_changed".into());
                records::upsert_inventory_auto_cancel_in(&tx, workspace_id, &current).await?;
                return Ok((current, None));
            }
            if records::has_association_conflict_for_target_in(
                &tx,
                &current.account_id,
                &current.provider_id,
                &current.target_key,
            )
            .await?
            {
                current.state = AutoCancelState::Alerted;
                current.alert = Some("association_conflict".into());
                records::upsert_inventory_auto_cancel_in(&tx, workspace_id, &current).await?;
                return Ok((current, None));
            }
            // Bind to originating association's collection AND created_config_fingerprint.
            let Some(assoc) = records::find_valid_association_for_target_in(
                &tx,
                workspace_id,
                &current.provider_id,
                &current.account_id,
                current.collection.as_deref(),
                &current.target_key,
            )
            .await?
            else {
                current.state = AutoCancelState::Alerted;
                current.alert = Some("missing_valid_subscription_association".into());
                records::upsert_inventory_auto_cancel_in(&tx, workspace_id, &current).await?;
                return Ok((current, None));
            };
            // Verify live subscription ownership & originating/frozen security config fingerprint.
            let config = &item.subscription.config;
            if item.item_id != assoc.item_id
                || item.subscription.source_provider != current.provider_id
                || item.subscription.external_id.value != current.target_key
                || config.account_ref.as_deref() != Some(current.account_id.as_str())
                || config.execution_node_id != self.node_id
            {
                current.state = AutoCancelState::Alerted;
                current.alert = Some("subscription_ownership_mismatch".into());
                records::upsert_inventory_auto_cancel_in(&tx, workspace_id, &current).await?;
                return Ok((current, None));
            }
            let live_fp = subscription_security_fingerprint(item)?;
            if live_fp != assoc.created_config_fingerprint {
                current.state = AutoCancelState::Alerted;
                current.alert = Some("subscription_config_fingerprint_changed".into());
                records::upsert_inventory_auto_cancel_in(&tx, workspace_id, &current).await?;
                return Ok((current, None));
            }
            if let Some(frozen_item) = &current.subscription_item_id
                && frozen_item != &item.item_id
            {
                current.state = AutoCancelState::Alerted;
                current.alert = Some("subscription_item_changed".into());
                records::upsert_inventory_auto_cancel_in(&tx, workspace_id, &current).await?;
                return Ok((current, None));
            }
            if let Some(frozen_fp) = &current.expected_config_fingerprint
                && frozen_fp != &live_fp
            {
                current.state = AutoCancelState::Alerted;
                current.alert = Some("subscription_config_fingerprint_changed".into());
                records::upsert_inventory_auto_cancel_in(&tx, workspace_id, &current).await?;
                return Ok((current, None));
            }
            if let Some(frozen_node) = &current.frozen_execution_node_id
                && frozen_node != &config.execution_node_id
            {
                current.state = AutoCancelState::Alerted;
                current.alert = Some("subscription_execution_node_changed".into());
                records::upsert_inventory_auto_cancel_in(&tx, workspace_id, &current).await?;
                return Ok((current, None));
            }
            if !config.enabled {
                current.state = AutoCancelState::Alerted;
                current.alert = Some("subscription_disabled".into());
                records::upsert_inventory_auto_cancel_in(&tx, workspace_id, &current).await?;
                return Ok((current, None));
            }
            let key = crate::api::SubscriptionKey {
                workspace_id: workspace_id.into(),
                item_id: item.item_id.clone(),
                ..Default::default()
            };
            let runtime = state_in(&tx, &key).await?;
            if runtime.paused_reason.is_some() {
                current.state = AutoCancelState::Alerted;
                current.alert = Some(format!(
                    "subscription_paused:{}",
                    runtime.paused_reason.as_deref().unwrap_or("unknown")
                ));
                records::upsert_inventory_auto_cancel_in(&tx, workspace_id, &current).await?;
                return Ok((current, None));
            }
            // Reject head_only initial window before admitting.
            if runtime.checkpoint_bytes.is_empty()
                && config.initial_window == Some(SubscriptionInitialWindow::HeadOnly)
            {
                current.state = AutoCancelState::Alerted;
                current.alert = Some("head_only_cannot_prove_completion".into());
                records::upsert_inventory_auto_cancel_in(&tx, workspace_id, &current).await?;
                return Ok((current, None));
            }
            // Freeze binding on first pull entry.
            current.subscription_item_id = Some(item.item_id.clone());
            current.expected_config_fingerprint = Some(assoc.created_config_fingerprint.clone());
            current.frozen_execution_node_id = Some(config.execution_node_id.clone());
            current.state = AutoCancelState::Pulling;
            if current.pull_started_at_ms.is_none() {
                current.pull_started_at_ms = Some(now_ms);
            }
            // If an unrelated job is currently in-flight, wait for it to finish before admitting
            // our fresh run (old/in-flight jobs NEVER count as completion proof).
            if runtime.active_command_id.is_some() {
                records::upsert_inventory_auto_cancel_in(&tx, workspace_id, &current).await?;
                return Ok((current, None));
            }
            let admitted = match self
                .admit_subscription_in(
                    &tx,
                    &key,
                    workspace_id,
                    item,
                    artifact,
                    view,
                    target_caps,
                    now_ms,
                    crate::store::subscriptions::Admission::AutoCancelPull,
                    None,
                )
                .await
            {
                Ok(Some(run)) => run,
                Ok(None) => {
                    records::upsert_inventory_auto_cancel_in(&tx, workspace_id, &current).await?;
                    return Ok((current, None));
                }
                Err(Error::Invalid(reason)) => {
                    current.state = AutoCancelState::Alerted;
                    current.alert = Some(reason.into());
                    records::upsert_inventory_auto_cancel_in(&tx, workspace_id, &current).await?;
                    return Ok((current, None));
                }
                Err(error) => return Err(error),
            };
            let cmd = admitted.command_id;
            if !current.pull_command_ids.contains(&cmd) {
                current.pull_command_ids.push(cmd.clone());
            }
            // Keep the baseline with its command so a blocked retry can re-evaluate the last batch.
            let sig = progress_signature(&runtime.checkpoint_bytes, &retry_queue(&runtime)?);
            current.pull_last_progress_signature = Some(sig);
            current.pull_last_progress_at_ms = Some(now_ms);
            records::upsert_inventory_auto_cancel_in(&tx, workspace_id, &current).await?;
            Ok((current, Some(cmd)))
        }
        .await;
        let out = finish(tx, result).await?;
        if out.1.is_some() {
            self.schedule_changed.notify_one();
        }
        Ok(out)
    }

    /// Evaluate the latest pull batch for a reservation in `AutoCancelState::Pulling`.
    pub(crate) async fn evaluate_auto_cancel_pull(
        &self,
        jobs: &weft_ingest::jobs::JobStore,
        workspace_id: &str,
        reservation: &InventoryAutoCancelReservation,
        live_item: &SubscriptionItem,
    ) -> Result<PullEvaluation> {
        let Some(item_id) = reservation.subscription_item_id.as_deref() else {
            return Ok(PullEvaluation::Invalidated {
                reason: "missing_frozen_subscription".into(),
            });
        };
        let Some(assoc) = records::find_valid_association_for_target_in(
            &self.connection,
            workspace_id,
            &reservation.provider_id,
            &reservation.account_id,
            reservation.collection.as_deref(),
            &reservation.target_key,
        )
        .await?
        else {
            return Ok(PullEvaluation::Invalidated {
                reason: "missing_valid_subscription_association".into(),
            });
        };
        let live_fp = subscription_security_fingerprint(live_item)?;
        if live_item.item_id != item_id
            || assoc.item_id != item_id
            || reservation.expected_config_fingerprint.as_deref() != Some(live_fp.as_str())
            || live_fp != assoc.created_config_fingerprint
            || live_item.subscription.source_provider != reservation.provider_id
            || live_item.subscription.external_id.value != reservation.target_key
            || live_item.subscription.config.account_ref.as_deref()
                != Some(reservation.account_id.as_str())
            || Some(live_item.subscription.config.execution_node_id.as_str())
                != reservation.frozen_execution_node_id.as_deref()
        {
            return Ok(PullEvaluation::Invalidated {
                reason: "subscription_binding_or_fingerprint_changed".into(),
            });
        }
        let key = crate::api::SubscriptionKey {
            workspace_id: workspace_id.into(),
            item_id: item_id.into(),
            ..Default::default()
        };
        let runtime = state_in(&self.connection, &key).await?;
        if let Some(reason) = &runtime.paused_reason {
            return Ok(PullEvaluation::Failed {
                reason: format!("paused:{reason}"),
            });
        }
        if runtime.active_command_id.is_some() {
            return Ok(PullEvaluation::InFlight);
        }
        let Some(last_cmd) = reservation.pull_command_ids.last() else {
            return Ok(PullEvaluation::InFlight);
        };
        let Some(run) = runs::Entity::find_by_id(last_cmd)
            .one(&self.connection)
            .await?
        else {
            return Ok(PullEvaluation::Invalidated {
                reason: "missing_pull_run_history".into(),
            });
        };
        let Some(finished_at_ms) = run.finished_at_ms else {
            return Ok(PullEvaluation::InFlight);
        };
        if run.state == "running" || run.state == "projecting" {
            return Ok(PullEvaluation::InFlight);
        }
        if run.state != "completed" || run.error.is_some() || run.failed > 0 {
            let reason = match run.error {
                Some(code)
                    if code == connectrpc::ErrorCode::ResourceExhausted.grpc_code() as i32 =>
                {
                    "rate_limited".to_owned()
                }
                Some(code) if code == connectrpc::ErrorCode::Unauthenticated.grpc_code() as i32 => {
                    "unauthenticated".to_owned()
                }
                Some(code) => format!("sync_failed:code_{code}"),
                None => format!("sync_failed:{}", run.state),
            };
            return Ok(PullEvaluation::Failed { reason });
        }
        if run.window_id.is_some() || run.dry_request.is_some() {
            return Ok(PullEvaluation::Invalidated {
                reason: "non_ordinary_run_rejected".into(),
            });
        }
        let job_key = crate::store::job_key(last_cmd)?;
        match jobs.pending_projections(&job_key, "", 1).await {
            Ok(pending) if !pending.is_empty() => return Ok(PullEvaluation::InFlight),
            Ok(_) | Err(weft_ingest::jobs::JobError::NotFound) => {}
            Err(error) => return Err(error.into()),
        }
        // Look up the retained execution proof keyed by `last_cmd` so intervening previews or
        // backfills cannot overwrite our targeted pull's proof.
        let Some(ext) = records::read_subscription_ext_in(
            &self.connection,
            workspace_id,
            &reservation.provider_id,
            item_id,
        )
        .await?
        else {
            return Ok(PullEvaluation::Invalidated {
                reason: "missing_execution_proof".into(),
            });
        };
        let Some(proof) = ext.proof_for_command(last_cmd) else {
            return Ok(PullEvaluation::Invalidated {
                reason: "missing_execution_proof".into(),
            });
        };
        if proof.command_id != *last_cmd
            || !proof.ordinary
            || proof.head_only
            || !proof.succeeded
            || !proof.all_expected_published_and_projected
            || !proof.checkpoint_settled
            || proof.account_id.as_deref() != Some(reservation.account_id.as_str())
            || proof.credential_revision != Some(reservation.credential_revision)
            || proof.remote_account_key.as_deref() != Some(reservation.remote_account_key.as_str())
            || Some(proof.execution_node_id.as_str())
                != reservation.frozen_execution_node_id.as_deref()
        {
            return Ok(PullEvaluation::Invalidated {
                reason: "execution_proof_mismatch".into(),
            });
        }
        if runtime.checkpoint_bytes.is_empty() {
            return Ok(PullEvaluation::Invalidated {
                reason: "checkpoint_unsettled".into(),
            });
        }
        let remaining = retry_queue(&runtime)?;
        if remaining.is_empty() {
            return Ok(PullEvaluation::Settled { finished_at_ms });
        }
        let after_sig = progress_signature(&runtime.checkpoint_bytes, &remaining);
        let same_as_before_batch =
            reservation.pull_last_progress_signature.as_deref() == Some(after_sig.as_str());
        if same_as_before_batch
            && run.published == 0
            && run.previous_checkpoint == run.committed_checkpoint
        {
            return Ok(PullEvaluation::NoProgress {
                remaining_retry_keys: remaining,
            });
        }
        Ok(PullEvaluation::NeedsNextRetryBatch)
    }

    pub(crate) async fn advance_auto_cancel_pull_progress(
        &self,
        workspace_id: &str,
        reservation: &InventoryAutoCancelReservation,
        settled_finished_at_ms: Option<i64>,
        incomplete_items: Vec<String>,
    ) -> Result<InventoryAutoCancelReservation> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let mut res = records::read_inventory_auto_cancel_in(
                &tx,
                workspace_id,
                &reservation.provider_id,
                &reservation.account_id,
                &reservation.target_key,
                &reservation.plan_key,
                reservation.billing_cycle_at_ms,
            )
            .await?
            .ok_or(Error::NotFound)?;
            if !matches!(
                res.state,
                AutoCancelState::Pulling | AutoCancelState::Scheduled
            ) {
                return Ok(res);
            }
            if res.state == AutoCancelState::Scheduled
                && (settled_finished_at_ms.is_some()
                    || incomplete_items.is_empty()
                    || !res.anti_renewal_priority)
            {
                return Ok(res);
            }
            if !incomplete_items.is_empty() {
                res.incomplete_items = bound_incomplete_items(incomplete_items);
            }
            if let Some(finished_at_ms) = settled_finished_at_ms {
                res.pull_settled = true;
                res.pull_finished_at_ms = Some(finished_at_ms);
                res.state = AutoCancelState::Reviewing;
            } else if !res.incomplete_items.is_empty() && res.anti_renewal_priority {
                res.state = AutoCancelState::Reviewing;
            }
            records::upsert_inventory_auto_cancel_in(&tx, workspace_id, &res).await?;
            Ok(res)
        }
        .await;
        finish(tx, result).await
    }

    /// Collect strictly size-bounded incomplete settlement markers for an explicit
    /// `anti_renewal_priority` timeout override so persistence can NEVER exceed record caps.
    pub(crate) async fn collect_auto_cancel_incomplete_items(
        &self,
        workspace_id: &str,
        reservation: &InventoryAutoCancelReservation,
        extra_note: Option<&str>,
    ) -> Result<Vec<String>> {
        let mut raw = Vec::new();
        if let Some(note) = extra_note {
            raw.push(note.to_owned());
        }
        if let Some(item_id) = &reservation.subscription_item_id {
            let key = crate::api::SubscriptionKey {
                workspace_id: workspace_id.into(),
                item_id: item_id.clone(),
                ..Default::default()
            };
            if let Ok(runtime) = state_in(&self.connection, &key).await {
                if runtime.active_command_id.is_some() {
                    raw.push("in_flight_job".into());
                }
                if runtime.checkpoint_bytes.is_empty() {
                    raw.push("unsettled_checkpoint".into());
                }
                for retry_key in retry_queue(&runtime)? {
                    raw.push(format!("retry:{retry_key}"));
                }
            }
        }
        if raw.is_empty() {
            raw.push("timeout_before_settlement".into());
        }
        Ok(bound_incomplete_items(raw))
    }

    /// §3.4.4 Atomic single-send SQL transaction.
    ///
    /// Computes `now_ms` and re-reads live Catalog subscription INSIDE the SQL transaction lock,
    /// unconditionally verifying authorization, account revision, credential revision, remote
    /// identity, originating `collection` association + `created_config_fingerprint`, live Catalog
    /// ownership/enabled/security fingerprint, unpaused runtime, charge deadline, and terms match
    /// EVEN when explicit per-contract `anti_renewal_priority` timeout override is active.
    ///
    /// Acquires the shared membership billing fence in `trove_management_inventory_cancel` +
    /// `PendingVerification` in ONE SQL transaction, matching billing cycle before adopting any
    /// existing fence. ONLY the single winner receiving `AutoCancelFenceOutcome::Send` may invoke
    /// external `Cancel`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn fence_auto_cancel_for_send(
        &self,
        workspace_id: &str,
        reservation: &InventoryAutoCancelReservation,
        access: &p::AccountAccess,
        reviewed_terms: &p::CancellationTerms,
        route: &RouteChoice,
        timeout_override: bool,
        incomplete_items: Vec<String>,
    ) -> Result<AutoCancelFenceOutcome> {
        const MAX_CATALOG_FENCE_ATTEMPTS: usize = 8;
        let mut target_item_id = reservation.subscription_item_id.clone();

        for _attempt in 0..MAX_CATALOG_FENCE_ATTEMPTS {
            // Read the Catalog space head BEFORE loading the live subscription outside the SQL
            // write transaction so SQLite `max_connections = 1` never inverts locks between
            // ManagementStore and Owner/weft_route. Inside the SQL transaction lock below we
            // re-verify `Store::item_state_in_transaction(&tx, &space)` to guarantee serializable
            // equality with zero TOCTOU window!
            let pre_catalog = if let Some(item_id) = target_item_id.as_deref() {
                match self.library(workspace_id) {
                    Ok(library) => {
                        let space = library.space();
                        let before_version = {
                            let read_tx = self.begin().await?;
                            let version =
                                weft_storage::Store::item_state_in_transaction(&read_tx, &space)
                                    .await
                                    .ok()
                                    .map(|s| (s.epoch, s.change_head));
                            let _ = read_tx.rollback().await;
                            version
                        };
                        let live_item = library
                            .catalog()
                            .subscription(item_id.to_owned())
                            .await
                            .ok();
                        Some(Ok((space, before_version, live_item)))
                    }
                    Err(_) => Some(Err(())),
                }
            } else {
                None
            };

            let tx = self.begin().await?;
            #[allow(clippy::large_enum_variant)]
            enum AttemptOutcome {
                Done(AutoCancelFenceOutcome),
                RetryCatalog(Option<String>),
            }
            let result: Result<AttemptOutcome> = Box::pin(async {
                Self::lock(&tx).await?;
                // Capture `now_ms` STRICTLY INSIDE the SQL transaction lock.
                let now_ms = self.now_ms();
                let mut res = records::read_inventory_auto_cancel_in(
                    &tx,
                    workspace_id,
                    &reservation.provider_id,
                    &reservation.account_id,
                    &reservation.target_key,
                    &reservation.plan_key,
                    reservation.billing_cycle_at_ms,
                )
                .await?
                .ok_or(Error::NotFound)?;

                match res.state {
                    AutoCancelState::Completed
                    | AutoCancelState::Revoked
                    | AutoCancelState::Alerted => {
                        return Ok(AttemptOutcome::Done(
                            AutoCancelFenceOutcome::AlreadyTerminal(res),
                        ));
                    }
                    AutoCancelState::PendingVerification => {
                        if let Some(preview_str) = &res.review_preview_id
                            && let Ok(preview_id) = Uuid::parse_str(preview_str)
                            && cancellation::Entity::find_by_id(preview_id.to_string())
                                .one(&tx)
                                .await?
                                .is_some()
                        {
                            return Ok(AttemptOutcome::Done(AutoCancelFenceOutcome::VerifyOnly {
                                reservation: res,
                            }));
                        }
                        return Ok(AttemptOutcome::Done(
                            AutoCancelFenceOutcome::AlreadyTerminal(res),
                        ));
                    }
                    AutoCancelState::Scheduled => {
                        return Err(Error::Conflict);
                    }
                    AutoCancelState::Pulling | AutoCancelState::Reviewing => {}
                }

                // 1. Always-enforced identity, auth, account/credential revision, cycle, conflict, and terms.
                if now_ms >= res.billing_cycle_at_ms {
                    res.state = AutoCancelState::Revoked;
                    res.revoked_reason = Some("billing_cycle_passed".into());
                    res.alert = Some("billing_cycle_passed".into());
                    records::upsert_inventory_auto_cancel_in(&tx, workspace_id, &res).await?;
                    return Ok(AttemptOutcome::Done(
                        AutoCancelFenceOutcome::AlreadyTerminal(res),
                    ));
                }
                verify_access(self, &tx, access).await?;
                if access.provider.artifact != res.artifact {
                    return Err(Error::Conflict);
                }
                if access.account.id.to_string() != res.account_id
                    || res.account_revision != Some(access.account.revision)
                    || access.provider.provider_id != res.provider_id
                    || access.credential_revision != res.credential_revision
                    || access.remote_account.key != res.remote_account_key
                {
                    res.state = AutoCancelState::Alerted;
                    res.alert = Some("account_or_credential_revision_changed".into());
                    records::upsert_inventory_auto_cancel_in(&tx, workspace_id, &res).await?;
                    return Ok(AttemptOutcome::Done(
                        AutoCancelFenceOutcome::AlreadyTerminal(res),
                    ));
                }
                if records::has_association_conflict_for_target_in(
                    &tx,
                    &res.account_id,
                    &res.provider_id,
                    &res.target_key,
                )
                .await?
                {
                    res.state = AutoCancelState::Alerted;
                    res.alert = Some("association_conflict".into());
                    records::upsert_inventory_auto_cancel_in(&tx, workspace_id, &res).await?;
                    return Ok(AttemptOutcome::Done(
                        AutoCancelFenceOutcome::AlreadyTerminal(res),
                    ));
                }
                if !terms_match_reservation(&res, reviewed_terms)? {
                    res.state = AutoCancelState::Alerted;
                    res.alert = Some("terms_changed_before_fence".into());
                    records::upsert_inventory_auto_cancel_in(&tx, workspace_id, &res).await?;
                    return Ok(AttemptOutcome::Done(
                        AutoCancelFenceOutcome::AlreadyTerminal(res),
                    ));
                }

                // 2. Always-enforced subscription binding, originating association, live Catalog
                //    security fingerprint, enabled state, and unpaused runtime (NEVER waived by timeout override!).
                let Some(item_id) = res.subscription_item_id.as_deref() else {
                    res.state = AutoCancelState::Alerted;
                    res.alert = Some("missing_frozen_subscription".into());
                    records::upsert_inventory_auto_cancel_in(&tx, workspace_id, &res).await?;
                    return Ok(AttemptOutcome::Done(
                        AutoCancelFenceOutcome::AlreadyTerminal(res),
                    ));
                };
                if target_item_id.as_deref() != Some(item_id) {
                    return Ok(AttemptOutcome::RetryCatalog(Some(item_id.to_owned())));
                }
                let Some(expected_fp) = res.expected_config_fingerprint.clone() else {
                    res.state = AutoCancelState::Alerted;
                    res.alert = Some("missing_expected_config_fingerprint".into());
                    records::upsert_inventory_auto_cancel_in(&tx, workspace_id, &res).await?;
                    return Ok(AttemptOutcome::Done(
                        AutoCancelFenceOutcome::AlreadyTerminal(res),
                    ));
                };
                let Some(frozen_node) = res.frozen_execution_node_id.as_deref() else {
                    res.state = AutoCancelState::Alerted;
                    res.alert = Some("missing_frozen_execution_node".into());
                    records::upsert_inventory_auto_cancel_in(&tx, workspace_id, &res).await?;
                    return Ok(AttemptOutcome::Done(
                        AutoCancelFenceOutcome::AlreadyTerminal(res),
                    ));
                };
                let Some(assoc) = records::find_valid_association_for_target_in(
                    &tx,
                    workspace_id,
                    &res.provider_id,
                    &res.account_id,
                    res.collection.as_deref(),
                    &res.target_key,
                )
                .await?
                else {
                    res.state = AutoCancelState::Alerted;
                    res.alert = Some("missing_valid_subscription_association".into());
                    records::upsert_inventory_auto_cancel_in(&tx, workspace_id, &res).await?;
                    return Ok(AttemptOutcome::Done(
                        AutoCancelFenceOutcome::AlreadyTerminal(res),
                    ));
                };
                match target_opt_out_state_in(
                    &tx,
                    access.account.id,
                    &assoc.collection,
                    &res.target_key,
                )
                .await?
                {
                    RuleOptOutState::Allowed => {}
                    RuleOptOutState::ExplicitlyDisabled => {
                        res.state = AutoCancelState::Revoked;
                        res.revoked_reason = Some(TARGET_DISABLED.into());
                        records::upsert_inventory_auto_cancel_in(&tx, workspace_id, &res).await?;
                        return Ok(AttemptOutcome::Done(
                            AutoCancelFenceOutcome::AlreadyTerminal(res),
                        ));
                    }
                    RuleOptOutState::MissingRule => {
                        res.state = AutoCancelState::Alerted;
                        res.alert = Some("missing_inventory_rule".into());
                        records::upsert_inventory_auto_cancel_in(&tx, workspace_id, &res).await?;
                        return Ok(AttemptOutcome::Done(
                            AutoCancelFenceOutcome::AlreadyTerminal(res),
                        ));
                    }
                }
                if assoc.item_id != item_id || assoc.created_config_fingerprint != expected_fp {
                    res.state = AutoCancelState::Alerted;
                    res.alert = Some("subscription_config_fingerprint_changed".into());
                    records::upsert_inventory_auto_cancel_in(&tx, workspace_id, &res).await?;
                    return Ok(AttemptOutcome::Done(
                        AutoCancelFenceOutcome::AlreadyTerminal(res),
                    ));
                }
                // Re-verify live Catalog space head INSIDE the SQL transaction lock!
                let live_item = match &pre_catalog {
                    Some(Ok((space, before_version, maybe_item))) => {
                        let tx_version = weft_storage::Store::item_state_in_transaction(&tx, space)
                            .await
                            .ok()
                            .map(|s| (s.epoch, s.change_head));
                        if tx_version != *before_version {
                            return Ok(AttemptOutcome::RetryCatalog(Some(item_id.to_owned())));
                        }
                        match maybe_item {
                            Some(item) => item,
                            None => {
                                res.state = AutoCancelState::Alerted;
                                res.alert = Some("subscription_not_found".into());
                                records::upsert_inventory_auto_cancel_in(&tx, workspace_id, &res)
                                    .await?;
                                return Ok(AttemptOutcome::Done(
                                    AutoCancelFenceOutcome::AlreadyTerminal(res),
                                ));
                            }
                        }
                    }
                    Some(Err(())) | None => {
                        res.state = AutoCancelState::Alerted;
                        res.alert = Some("workspace_unavailable".into());
                        records::upsert_inventory_auto_cancel_in(&tx, workspace_id, &res).await?;
                        return Ok(AttemptOutcome::Done(
                            AutoCancelFenceOutcome::AlreadyTerminal(res),
                        ));
                    }
                };
                let live_cfg = &live_item.subscription.config;
                let live_fp = subscription_security_fingerprint(live_item)?;
                if live_fp != expected_fp
                    || live_item.subscription.source_provider != res.provider_id
                    || live_item.subscription.external_id.value != res.target_key
                    || live_cfg.account_ref.as_deref() != Some(res.account_id.as_str())
                    || live_cfg.execution_node_id != frozen_node
                    || live_cfg.execution_node_id != self.node_id
                {
                    res.state = AutoCancelState::Alerted;
                    res.alert = Some("subscription_config_fingerprint_changed".into());
                    records::upsert_inventory_auto_cancel_in(&tx, workspace_id, &res).await?;
                    return Ok(AttemptOutcome::Done(
                        AutoCancelFenceOutcome::AlreadyTerminal(res),
                    ));
                }
                if !live_cfg.enabled {
                    res.state = AutoCancelState::Alerted;
                    res.alert = Some("subscription_disabled".into());
                    records::upsert_inventory_auto_cancel_in(&tx, workspace_id, &res).await?;
                    return Ok(AttemptOutcome::Done(
                        AutoCancelFenceOutcome::AlreadyTerminal(res),
                    ));
                }
                let key = crate::api::SubscriptionKey {
                    workspace_id: workspace_id.into(),
                    item_id: item_id.into(),
                    ..Default::default()
                };
                let runtime = state_in(&tx, &key).await?;
                if let Some(paused) = &runtime.paused_reason {
                    res.state = AutoCancelState::Alerted;
                    res.alert = Some(format!("subscription_paused:{paused}"));
                    records::upsert_inventory_auto_cancel_in(&tx, workspace_id, &res).await?;
                    return Ok(AttemptOutcome::Done(
                        AutoCancelFenceOutcome::AlreadyTerminal(res),
                    ));
                }

                // 3. Verify download settlement & T-15min cutoff (waivable ONLY by explicit
                //    per-contract `anti_renewal_priority == true` at/after T-15min).
                let cutoff = res
                    .billing_cycle_at_ms
                    .saturating_sub(AUTO_CANCEL_TIMEOUT_MARGIN_MS);
                let allow_override =
                    timeout_override && res.anti_renewal_priority && now_ms >= cutoff;
                if !allow_override {
                    let ext = records::read_subscription_ext_in(
                        &tx,
                        workspace_id,
                        &res.provider_id,
                        item_id,
                    )
                    .await?;
                    let last_cmd = res.pull_command_ids.last();
                    let run_finished_before_cutoff = match last_cmd {
                        Some(cmd) => runs::Entity::find_by_id(cmd)
                            .one(&tx)
                            .await?
                            .and_then(|r| r.finished_at_ms)
                            .is_some_and(|fin| fin < cutoff),
                        None => false,
                    };
                    let proof_ok = last_cmd.is_some_and(|cmd| {
                        ext.as_ref()
                            .and_then(|e| e.proof_for_command(cmd))
                            .is_some_and(|proof| {
                                proof.command_id == *cmd
                                    && proof.ordinary
                                    && !proof.head_only
                                    && proof.succeeded
                                    && proof.all_expected_published_and_projected
                                    && proof.checkpoint_settled
                                    && proof.account_id.as_deref() == Some(res.account_id.as_str())
                                    && proof.credential_revision == Some(res.credential_revision)
                                    && proof.remote_account_key.as_deref()
                                        == Some(res.remote_account_key.as_str())
                                    && proof.execution_node_id == frozen_node
                            })
                    });
                    let settled_ok = runtime.active_command_id.is_none()
                        && retry_queue(&runtime)?.is_empty()
                        && !runtime.checkpoint_bytes.is_empty()
                        && run_finished_before_cutoff
                        && proof_ok;
                    if !settled_ok {
                        res.state = AutoCancelState::Alerted;
                        res.alert = Some(if !run_finished_before_cutoff {
                            "timeout_before_settlement".into()
                        } else {
                            "settlement_recheck_failed".into()
                        });
                        records::upsert_inventory_auto_cancel_in(&tx, workspace_id, &res).await?;
                        return Ok(AttemptOutcome::Done(
                            AutoCancelFenceOutcome::AlreadyTerminal(res),
                        ));
                    }
                } else if !incomplete_items.is_empty() {
                    res.incomplete_items = bound_incomplete_items(incomplete_items.clone());
                }

                // 4. Acquire the shared membership billing fence in `trove_management_inventory_cancel`.
                let preview_id = Uuid::now_v7();
                let confirm_command_id = Uuid::now_v7();
                let mut review = BillingReview {
                    access: access.clone(),
                    route: route.clone(),
                    confirm: None,
                    receipt: CancellationReceipt {
                        preview_id,
                        account_id: access.account.id,
                        digest: String::new(),
                        terms: reviewed_terms.clone(),
                        confirmed_at_ms: None,
                        state: CancellationState::Reviewed,
                        verified: None,
                    },
                };
                review.receipt.digest = review.terms_digest()?;
                let member = membership_id(&review)?;

                if active_fence(&tx, &member).await? {
                    let existing_row = cancellation::Entity::find()
                        .filter(cancellation::Column::Member.eq(&member))
                        .filter(cancellation::Column::Fenced.eq(true))
                        .one(&tx)
                        .await?
                        .ok_or(Error::Schema)?;
                    let existing_review = billing_model(&existing_row)?;
                    // Verify billing cycle matches BEFORE adopting an existing cancel fence/receipt!
                    if existing_review
                        .receipt
                        .terms
                        .membership
                        .billing_charge_at_ms()
                        != Some(res.billing_cycle_at_ms)
                    {
                        res.state = AutoCancelState::Alerted;
                        res.alert = Some("prior_cycle_fence_active".into());
                        records::upsert_inventory_auto_cancel_in(&tx, workspace_id, &res).await?;
                        return Ok(AttemptOutcome::Done(
                            AutoCancelFenceOutcome::AlreadyTerminal(res),
                        ));
                    }
                    res.review_preview_id = Some(existing_review.receipt.preview_id.to_string());
                    res.confirm_command_id =
                        existing_review.confirm.map(|(cmd, _)| cmd.to_string());
                    return match existing_review.receipt.state {
                        CancellationState::RenewalOff => {
                            res.state = AutoCancelState::Completed;
                            res.verified_outcome = Some("renewal_off".into());
                            records::upsert_inventory_auto_cancel_in(&tx, workspace_id, &res)
                                .await?;
                            Ok(AttemptOutcome::Done(
                                AutoCancelFenceOutcome::AlreadyTerminal(res),
                            ))
                        }
                        CancellationState::Ended => {
                            res.state = AutoCancelState::Completed;
                            res.verified_outcome = Some("ended".into());
                            records::upsert_inventory_auto_cancel_in(&tx, workspace_id, &res)
                                .await?;
                            Ok(AttemptOutcome::Done(
                                AutoCancelFenceOutcome::AlreadyTerminal(res),
                            ))
                        }
                        _ => {
                            res.state = AutoCancelState::PendingVerification;
                            records::upsert_inventory_auto_cancel_in(&tx, workspace_id, &res)
                                .await?;
                            Ok(AttemptOutcome::Done(AutoCancelFenceOutcome::VerifyOnly {
                                reservation: res,
                            }))
                        }
                    };
                }

                let confirm_fingerprint = p::digest(&(
                    "auto_cancel_confirm_v1",
                    preview_id,
                    confirm_command_id,
                    &review.receipt.digest,
                    &res.reason_id,
                ))?;
                review.confirm = Some((confirm_command_id, confirm_fingerprint));
                review.receipt.state = CancellationState::PendingVerification;
                review.receipt.confirmed_at_ms = Some(now_ms);
                cancellation::Entity::insert(cancellation::ActiveModel {
                    id: Set(preview_id.to_string()),
                    member: Set(member),
                    fenced: Set(true),
                    preview_digest: Set(review.receipt.digest.clone()),
                    confirm_command: Set(Some(confirm_command_id.to_string())),
                    payload: Set(encode(&review)?),
                })
                .exec_without_returning(&tx)
                .await?;

                res.review_preview_id = Some(preview_id.to_string());
                res.confirm_command_id = Some(confirm_command_id.to_string());
                res.state = AutoCancelState::PendingVerification;
                res.alert = None;
                records::upsert_inventory_auto_cancel_in(&tx, workspace_id, &res).await?;
                let reason = res.reason_id.clone();
                Ok(AttemptOutcome::Done(AutoCancelFenceOutcome::Send {
                    reservation: res,
                    review,
                    reason,
                }))
            })
            .await;

            match result {
                Ok(AttemptOutcome::RetryCatalog(next_item_id)) => {
                    let _ = tx.rollback().await;
                    target_item_id = next_item_id;
                    continue;
                }
                Ok(AttemptOutcome::Done(outcome)) => {
                    return finish(tx, Ok(outcome)).await;
                }
                Err(error) => {
                    return finish(tx, Err(error)).await;
                }
            }
        }
        Err(Error::Conflict)
    }

    pub(crate) async fn record_auto_cancel_terms_changed_before_send(
        &self,
        workspace_id: &str,
        reservation: &InventoryAutoCancelReservation,
        preview_id: Uuid,
        access: &p::AccountAccess,
    ) -> Result<InventoryAutoCancelReservation> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            if let Some(row) = cancellation::Entity::find_by_id(preview_id.to_string())
                .one(&tx)
                .await?
            {
                let mut review = billing_model(&row)?;
                if review.access != *access {
                    return Err(Error::Conflict);
                }
                if review.receipt.state == CancellationState::PendingVerification {
                    review.receipt.state = CancellationState::TermsChanged;
                    save_review(&tx, row, &review, false).await?;
                }
            }
            let mut res = records::read_inventory_auto_cancel_in(
                &tx,
                workspace_id,
                &reservation.provider_id,
                &reservation.account_id,
                &reservation.target_key,
                &reservation.plan_key,
                reservation.billing_cycle_at_ms,
            )
            .await?
            .ok_or(Error::NotFound)?;
            res.state = AutoCancelState::Alerted;
            res.alert = Some("terms_changed_before_send".into());
            records::upsert_inventory_auto_cancel_in(&tx, workspace_id, &res).await?;
            Ok(res)
        }
        .await;
        finish(tx, result).await
    }

    pub(crate) async fn record_auto_cancel_verified(
        &self,
        workspace_id: &str,
        reservation: &InventoryAutoCancelReservation,
        preview_id: Uuid,
        access: &p::AccountAccess,
        outcome: p::CancellationVerification,
    ) -> Result<InventoryAutoCancelReservation> {
        let receipt = self
            .update_billing(preview_id, access, BillingUpdate::Verified(outcome.clone()))
            .await?;
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let mut res = records::read_inventory_auto_cancel_in(
                &tx,
                workspace_id,
                &reservation.provider_id,
                &reservation.account_id,
                &reservation.target_key,
                &reservation.plan_key,
                reservation.billing_cycle_at_ms,
            )
            .await?
            .ok_or(Error::NotFound)?;
            // A late Pending result cannot undo another verifier's committed completion.
            if res.state == AutoCancelState::Completed {
                return Ok(res);
            }
            match receipt.state {
                CancellationState::RenewalOff => {
                    res.state = AutoCancelState::Completed;
                    res.verified_outcome = Some("renewal_off".into());
                    res.alert = None;
                }
                CancellationState::Ended => {
                    res.state = AutoCancelState::Completed;
                    res.verified_outcome = Some("ended".into());
                    res.alert = None;
                }
                CancellationState::PendingVerification => {
                    res.state = AutoCancelState::PendingVerification;
                    res.alert = Some("verification_pending".into());
                }
                CancellationState::TermsChanged | CancellationState::Reviewed => {
                    res.state = AutoCancelState::Alerted;
                    res.alert = Some("verification_state_unexpected".into());
                }
            }
            records::upsert_inventory_auto_cancel_in(&tx, workspace_id, &res).await?;
            Ok(res)
        }
        .await;
        finish(tx, result).await
    }
}

fn subscription_security_fingerprint(item: &SubscriptionItem) -> Result<String> {
    item.subscription
        .security_config_fingerprint()
        .map_err(|error| Error::Catalog(std::sync::Arc::new(error)))
}

pub(crate) fn terms_match_reservation(
    res: &InventoryAutoCancelReservation,
    terms: &p::CancellationTerms,
) -> Result<bool> {
    if terms.membership.key.target.key != res.target_key
        || terms.membership.key.plan.key != res.plan_key
    {
        return Ok(false);
    }
    if let Some(expected_key) = &res.membership_key
        && expected_key != &terms.membership.key
    {
        return Ok(false);
    }
    if terms.membership.state != p::MembershipState::Active
        || terms.membership.paid != Some(true)
        || terms.membership.renews != Some(true)
    {
        return Ok(false);
    }
    if terms.membership.billing_charge_at_ms() != Some(res.billing_cycle_at_ms) {
        return Ok(false);
    }
    if let Some(expected_effect) = &res.cancellation_effect
        && expected_effect != effect_name(terms.effect)
    {
        return Ok(false);
    }
    if let Some(summary) = &res.terms_summary
        && (summary.label != terms.membership.label
            || summary.effect != terms.effect
            || summary.provider_revision_hex != terms.provider_revision.to_hex()
            || summary.renews_at_ms != terms.membership.renews_at_ms
            || summary.expires_at_ms != terms.membership.expires_at_ms
            || summary.expires_at_is_charge_time != terms.membership.expires_at_is_charge_time)
    {
        return Ok(false);
    }
    if !terms.accepts_reason(res.reason_id.as_deref()) {
        return Ok(false);
    }
    Ok(true)
}

/// Stream-hash checkpoint + sorted retry keys directly with BLAKE3 so arbitrarily large
/// retry queues (including > 512 KiB) never hit protocol message serialization caps.
pub(crate) fn progress_signature(checkpoint: &[u8], retry_keys: &[String]) -> String {
    let mut sorted: Vec<&str> = retry_keys.iter().map(String::as_str).collect();
    sorted.sort_unstable();
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"auto_cancel_progress_v2\0");
    hasher.update(&(checkpoint.len() as u64).to_le_bytes());
    hasher.update(checkpoint);
    hasher.update(&(sorted.len() as u64).to_le_bytes());
    for key in sorted {
        hasher.update(&(key.len() as u64).to_le_bytes());
        hasher.update(key.as_bytes());
    }
    hasher.finalize().to_hex().to_string()
}

/// Clamp `incomplete_items` strictly within per-item byte, entry-count, and total-byte budgets,
/// summarizing any omitted entries with count + streaming BLAKE3 digest.
pub(crate) fn bound_incomplete_items(raw: Vec<String>) -> Vec<String> {
    let total_raw = raw.len();
    let mut kept = Vec::new();
    let mut used_bytes = 0usize;
    let mut omitted_count = 0usize;
    let mut overflow_hasher = blake3::Hasher::new();
    overflow_hasher.update(b"auto_cancel_incomplete_overflow_v1\0");
    // Reserve room for one overflow summary entry (~128 bytes).
    let max_kept_entries = MAX_INCOMPLETE_ITEMS_COUNT.saturating_sub(1);
    let max_kept_bytes = MAX_INCOMPLETE_ITEMS_TOTAL_BYTES.saturating_sub(256);

    for item in raw {
        let clamped = clamp_audit_entry(&item, MAX_INCOMPLETE_ITEM_BYTES);
        let entry_cost = clamped.len() + 4;
        if kept.len() < max_kept_entries && used_bytes + entry_cost <= max_kept_bytes {
            used_bytes += entry_cost;
            kept.push(clamped);
        } else {
            omitted_count += 1;
            overflow_hasher.update(&(item.len() as u64).to_le_bytes());
            overflow_hasher.update(item.as_bytes());
        }
    }
    if omitted_count > 0 {
        let digest = overflow_hasher.finalize().to_hex();
        kept.push(format!(
            "retry_overflow:omitted={omitted_count}:total={total_raw}:blake3={}",
            &digest.as_str()[..16]
        ));
    }
    kept
}

fn clamp_audit_entry(item: &str, max_bytes: usize) -> String {
    if item.len() <= max_bytes {
        return item.to_owned();
    }
    let suffix = format!(
        "..#{}",
        &blake3::hash(item.as_bytes()).to_hex().as_str()[..8]
    );
    let prefix_limit = max_bytes.saturating_sub(suffix.len());
    let mut end = 0usize;
    for (idx, ch) in item.char_indices() {
        let next = idx + ch.len_utf8();
        if next > prefix_limit {
            break;
        }
        end = next;
    }
    format!("{}{suffix}", &item[..end])
}
