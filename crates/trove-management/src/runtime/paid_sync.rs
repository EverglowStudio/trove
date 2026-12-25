//! Generic, capability-driven paid-subscription sync preview and idempotent reconciliation.
//!
//! Uses only the plugin `AccountInventory` contract; zero site-specific logic is
//! embedded here. Preview snapshots are read-only and bound to
//! `(preview_id, node_id, workspace_id, provider, account_id, batch_id, rule_version, complete)`.
//! Apply strictly enforces expiry, rule-version/account invariants, and incomplete-snapshot
//! safety guards, and never initiates upstream purchases or unsubscribes.

use super::*;
use crate::{
    account_inventory::{Action, Command, ReconciliationMode, Reply},
    store::records::{
        InventoryAssociationOwnership, PaidSyncCommandState, PaidSyncReserveOutcome,
        PersistedPaidSyncManaged, PersistedPaidSyncPreview, PersistedPaidSyncPreviewItem,
    },
};
use buffa::Enumeration;
use std::collections::{BTreeMap, BTreeSet};
use trove_core::library::catalog::{
    ExternalId, SubscriptionConfig, SubscriptionDraft, SubscriptionItem, SubscriptionKind,
    SubscriptionRoute,
};
use trove_integration_protocol as p;
use uuid::Uuid;

pub(super) const PAID_MEMBERSHIP_COLLECTION: &str = "memberships";

const DEFAULT_PREVIEW_TTL_MS: u64 = 300_000;
const MIN_PREVIEW_TTL_MS: u64 = 1_000;
const MAX_PREVIEW_TTL_MS: u64 = 3_600_000;
const DEFAULT_PAGE_SIZE: u32 = 64;
const DEFAULT_INTERVAL_SECS: u32 = 3_600;

/// Returns `true` only when a plugin explicitly declares remote paid-membership
/// inventory capability:
/// 1) `CapabilitySpec::AccountInventory` is present,
/// 2) it exposes a remote `"memberships"` collection (`InventoryMode::Remote`), and
/// 3) it declares a membership plan format distinct from `descriptor.identity_format`.
///
/// Generic follow-only remote collections (e.g. `"follows"`, `"following"`)
/// never qualify as paid-membership sync capability.
pub(super) fn supports_paid_membership_inventory(descriptor: &p::Descriptor) -> bool {
    let Ok(p::CapabilitySpec::AccountInventory {
        formats,
        collections,
        ..
    }) = descriptor.capability(p::Capability::AccountInventory)
    else {
        return false;
    };
    let has_remote_memberships = collections
        .iter()
        .any(|c| c.id == PAID_MEMBERSHIP_COLLECTION && c.mode == p::InventoryMode::Remote);
    let has_plan_format = formats.iter().any(|f| *f != descriptor.identity_format);
    has_remote_memberships && has_plan_format
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct ExternalIdentityKey {
    namespace: String,
    value: String,
}

impl ExternalIdentityKey {
    fn from_item(item: &SubscriptionItem) -> Self {
        Self {
            namespace: item.subscription.external_id.namespace.clone(),
            value: item.subscription.external_id.value.clone(),
        }
    }
}

/// Derive a deterministic, canonical non-nil RFC 4122 UUID for a single paid-sync
/// reconciliation step from `(step, command_id, canonical item identity)`.
/// Used across create and pause operations so partial-failure resume is strictly
/// idempotent and never mints random UUIDs.
#[allow(clippy::too_many_arguments)]
pub(crate) fn deterministic_item_command_id(
    step: &str,
    command_id: &str,
    workspace_id: &str,
    provider: &str,
    account_id: &str,
    identity_namespace: &str,
    subscription_kind: SubscriptionKind,
    target_key: &str,
) -> Result<String> {
    let digest = p::digest(&(
        "trove.paid_sync.step.v1",
        step,
        command_id,
        workspace_id,
        provider,
        account_id,
        identity_namespace,
        subscription_kind,
        target_key,
    ))?;
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&digest.0[..16]);
    bytes[6] = (bytes[6] & 0x0f) | 0x50;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    let derived = Uuid::from_bytes(bytes).to_string();
    store::uuid(&derived)?;
    Ok(derived)
}

fn tally_reconcile_counts(items: &[PaidSyncReconcileItem]) -> (u64, u64, u64, u64) {
    let mut created_count = 0u64;
    let mut reused_count = 0u64;
    let mut paused_count = 0u64;
    let mut conflict_count = 0u64;
    for item in items {
        match item.outcome.as_known() {
            Some(PaidSyncReconcileOutcome::Created) => created_count += 1,
            Some(PaidSyncReconcileOutcome::Reused) => reused_count += 1,
            Some(PaidSyncReconcileOutcome::Paused) => paused_count += 1,
            Some(PaidSyncReconcileOutcome::Conflict) => conflict_count += 1,
            _ => {}
        }
    }
    (created_count, reused_count, paused_count, conflict_count)
}

fn failed_precondition(message: &'static str) -> Error {
    Error::Catalog(Arc::new(weft_core::ConnectError::failed_precondition(
        message,
    )))
}

fn classify_indeterminate_observations(
    observations: &[p::InventoryObservation],
) -> Result<(u64, BTreeSet<String>)> {
    let mut indeterminate_count = 0u64;
    let mut protected_target_keys = BTreeSet::new();
    for obs in observations {
        let p::InventoryObservation::Membership { membership } = obs else {
            return Err(failed_precondition(
                "inventory collection returned non-membership observations",
            ));
        };
        if membership.paid.is_none() || membership.state == p::MembershipState::Unknown {
            indeterminate_count = indeterminate_count.saturating_add(1);
            protected_target_keys.insert(membership.key.target.key.clone());
        }
    }
    Ok((indeterminate_count, protected_target_keys))
}

struct ObservedPaidTarget {
    display_name: String,
    expires_at_ms: Option<i64>,
    plan_label: Option<String>,
}

fn parse_subscription_kind(raw: Option<&str>) -> Result<Option<SubscriptionKind>> {
    match raw {
        None | Some("") => Ok(None),
        Some("public_identity") => Ok(Some(SubscriptionKind::PublicIdentity)),
        Some("collection") => Ok(Some(SubscriptionKind::Collection)),
        Some(_) => Err(Error::Invalid("invalid subscription_kind")),
    }
}

fn valid_explicit_network_route(route: &RouteChoice) -> bool {
    matches!(
        route.selection.as_ref(),
        Some(
            route_choice::Selection::Direct(true)
                | route_choice::Selection::Node(_)
                | route_choice::Selection::Pool(_)
        )
    )
}

fn status_from_i32(raw: i32) -> Result<PaidSyncItemStatus> {
    PaidSyncItemStatus::from_i32(raw).ok_or(Error::Schema)
}

fn preview_item_to_wire(item: &PersistedPaidSyncPreviewItem) -> PaidSyncPreviewItem {
    PaidSyncPreviewItem {
        target_key: item.target_key.clone(),
        display_name: item.display_name.clone(),
        status: item.status.into(),
        existing_subscription_id: item.existing_subscription_id.clone(),
        conflict_reason: item.conflict_reason.clone(),
        conflicting_account_id: item.conflicting_account_id.clone(),
        expires_at_ms: item.expires_at_ms,
        paid: item.paid,
        plan_label: item.plan_label.clone(),
        ..Default::default()
    }
}

fn apply_request_digest(req: &ApplyPaidSubscriptionSyncRequest) -> Result<String> {
    Ok(p::digest(&(
        "trove.paid_sync.apply.v1",
        &req.preview_id,
        &req.node_id,
        &req.workspace_id,
        &req.provider,
        &req.account_id,
        &req.batch_id,
        req.rule_version,
        req.pause_missing,
        req.expect_complete,
    ))?
    .to_hex())
}

impl Management {
    /// Fetch a read-only paid-subscription inventory snapshot from a capable provider
    /// plugin and produce a persisted preview classifying `Added`, `Existing`, `Conflict`,
    /// and (only on complete snapshots) `MayPause` items.
    pub async fn preview_paid_subscriptions(
        &self,
        request: PaidSubscriptionPreviewRequest,
    ) -> Result<PaidSubscriptionPreview> {
        let _work = self.admit_work()?;
        store::known_fields(&request)?;
        store::text(&request.workspace_id, 256)?;
        store::text(&request.provider, 128)?;
        let account_uuid = Uuid::parse_str(&request.account_id)
            .map_err(|_| Error::Invalid("account_id UUID required"))?;
        let page_size = request.page_size.unwrap_or(DEFAULT_PAGE_SIZE);
        if !(1..=p::MAX_PAGE_ROWS as u32).contains(&page_size) {
            return Err(Error::Invalid("page_size must be between 1 and 128"));
        }
        let ttl_ms = request.preview_ttl_ms.unwrap_or(DEFAULT_PREVIEW_TTL_MS);
        if !(MIN_PREVIEW_TTL_MS..=MAX_PREVIEW_TTL_MS).contains(&ttl_ms) {
            return Err(Error::Invalid("preview_ttl_ms out of bounds"));
        }
        let requested_kind = parse_subscription_kind(request.subscription_kind.as_deref())?;
        let interval_secs = request.interval_secs.unwrap_or(DEFAULT_INTERVAL_SECS);

        // Verify workspace catalog handle exists before doing upstream work.
        let library = self.store.library(&request.workspace_id)?;

        // Verify account exists, is enabled, belongs to the requested provider, and has ready credentials.
        let (account, credentials) = self.store.inventory_account(account_uuid).await?;
        if !account.enabled {
            return Err(failed_precondition("account is disabled"));
        }
        if account.provider != request.provider {
            return Err(Error::Invalid(
                "account does not belong to requested provider",
            ));
        }

        // Verify the registered plugin explicitly declares paid-membership inventory capability
        // (remote `"memberships"` collection + distinct plan format; follow-only collections never qualify).
        let handle = self.ensure_healthy_plugin(&request.provider).await?;
        let describe_attempt = weft_plugin_host::Attempt::new(Uuid::now_v7().to_string(), 1)?;
        let client = trove_integration_sdk::Client::attach(
            handle,
            &describe_attempt,
            Duration::from_secs(10),
        )
        .await
        .map_err(|_| failed_precondition("provider does not support paid subscription sync"))?;
        if !supports_paid_membership_inventory(client.descriptor()) {
            return Err(failed_precondition(
                "provider does not declare paid-membership inventory capability",
            ));
        }
        let collection = match request.collection.as_deref().filter(|c| !c.is_empty()) {
            Some(requested) if requested == PAID_MEMBERSHIP_COLLECTION => {
                PAID_MEMBERSHIP_COLLECTION.to_owned()
            }
            Some(_) => {
                return Err(failed_precondition(
                    "collection does not declare paid-membership inventory capability",
                ));
            }
            None => PAID_MEMBERSHIP_COLLECTION.to_owned(),
        };

        let existing_rule = self
            .store
            .read_inventory_rule_opt(account_uuid, &collection)
            .await?;
        let rule_version = existing_rule.as_ref().map_or(0, |r| r.revision);

        // Resolve route without ever silently falling back to Direct.
        let route = match request.route.into_option() {
            Some(choice) => {
                if !valid_explicit_network_route(&choice) {
                    return Err(Error::Invalid("explicit network route choice required"));
                }
                choice
            }
            None => {
                let (_, provider_routes) = self
                    .store
                    .scheduling_accounts_and_routes(
                        Some(&request.workspace_id),
                        Some(&request.provider),
                    )
                    .await?;
                provider_routes
                    .get(&request.provider)
                    .and_then(|v| v.clone())
                    .or_else(|| {
                        existing_rule
                            .as_ref()
                            .and_then(|r| r.rule.pull.as_ref().map(|pull| pull.route.clone()))
                    })
                    .filter(valid_explicit_network_route)
                    .ok_or(failed_precondition(
                        "explicit route or configured provider route required",
                    ))?
            }
        };

        let identity_namespace = request
            .identity_namespace
            .as_deref()
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .or_else(|| {
                existing_rule
                    .as_ref()
                    .map(|r| r.rule.identity_namespace.clone())
            })
            .unwrap_or_else(|| client.descriptor().identity_format.name.clone());
        let subscription_kind = requested_kind
            .or_else(|| existing_rule.as_ref().map(|r| r.rule.kind))
            .unwrap_or(SubscriptionKind::PublicIdentity);
        let route_policy = existing_rule
            .as_ref()
            .map(|r| r.rule.subscription.route_policy.clone())
            .unwrap_or(SubscriptionRoute::Inherit);

        // Execute strictly read-only inventory pagination against the provider.
        let batch_id = Uuid::now_v7();
        let reply = self
            .account_inventory(Command {
                command_id: batch_id,
                action: Action::Refresh {
                    account_id: account_uuid,
                    collection: collection.clone(),
                    page_size,
                    route,
                },
            })
            .await
            .map_err(|failure| failure.cause)?;
        let Reply::Batch(batch) = reply else {
            return Err(Error::Schema);
        };
        let (_, _, observations) = self.store.staged_inventory_observations(batch_id).await?;

        let now_ms = self.store.now_ms();
        let expires_at_ms = now_ms
            .checked_add(i64::try_from(ttl_ms).map_err(|_| Error::Capacity)?)
            .ok_or(Error::Capacity)?;

        // Extract active paid memberships observed in this batch.
        // Reject any follow-only / non-membership observation so a misclassified collection
        // can never look like an empty paid-membership snapshot.
        // Any row with unknown paid status (`paid == None`) or indeterminate membership state
        // (`state == Unknown`) makes mirror completeness indeterminate: record it, protect
        // matching local subscriptions from auto-pause, and surface warnings in the preview.
        let (indeterminate_count, protected_target_keys) =
            classify_indeterminate_observations(&observations)?;
        let mut paid_targets: BTreeMap<String, ObservedPaidTarget> = BTreeMap::new();
        for obs in &observations {
            let p::InventoryObservation::Membership { membership } = obs else {
                return Err(failed_precondition(
                    "inventory collection returned non-membership observations",
                ));
            };
            if membership.paid.is_none() || membership.state == p::MembershipState::Unknown {
                continue;
            }
            if membership.paid != Some(true) || membership.state != p::MembershipState::Active {
                continue;
            }
            if membership.expires_at_ms.is_some_and(|exp| exp <= now_ms) {
                continue;
            }
            let target_key = membership.key.target.key.clone();
            let display_name = membership
                .target_display_name
                .as_deref()
                .filter(|s| !s.is_empty())
                .or(membership
                    .target_handle
                    .as_deref()
                    .filter(|s| !s.is_empty()))
                .unwrap_or(&target_key)
                .to_owned();
            let entry = paid_targets
                .entry(target_key)
                .or_insert_with(|| ObservedPaidTarget {
                    display_name: display_name.clone(),
                    expires_at_ms: membership.expires_at_ms,
                    plan_label: (!membership.label.is_empty()).then(|| membership.label.clone()),
                });
            // Keep the longest expiry when multiple active paid tiers exist for the same target.
            match (entry.expires_at_ms, membership.expires_at_ms) {
                (Some(cur), Some(next)) if next > cur => entry.expires_at_ms = Some(next),
                (Some(_), None) => entry.expires_at_ms = None,
                _ => {}
            }
        }

        // Load all existing subscriptions in this workspace from Catalog, indexed by
        // COMPLETE external identity `(namespace, value)` — never by `external_id.value` alone.
        // Keeping all providers/kinds in the index also surfaces Catalog-level binding conflicts
        // (`provider_mismatch` / `subscription_kind_mismatch`) during preview instead of failing apply.
        let mut existing_by_external_id: BTreeMap<ExternalIdentityKey, SubscriptionItem> =
            BTreeMap::new();
        {
            let _gate = self.store.subscription_gate.lock().await;
            let mut scan_after = String::new();
            loop {
                let page = match library
                    .catalog()
                    .subscription_page(scan_after, store::MAX_PAGE)
                    .await
                {
                    Ok(page) => page,
                    Err(err) if err.code == connectrpc::ErrorCode::NotFound => break,
                    Err(err) => return Err(super::subscriptions::catalog_error(err)),
                };
                for item in page.entries {
                    existing_by_external_id.insert(ExternalIdentityKey::from_item(&item), item);
                }
                if !page.has_more {
                    break;
                }
                scan_after = page.through;
            }
        }

        let mut items = Vec::new();
        let mut added_count = 0u64;
        let mut existing_count = 0u64;
        let mut conflict_count = 0u64;
        let mut may_pause_count = 0u64;

        for (target_key, observed) in &paid_targets {
            let lookup_key = ExternalIdentityKey {
                namespace: identity_namespace.clone(),
                value: target_key.clone(),
            };
            if let Some(existing) = existing_by_external_id.get(&lookup_key) {
                let same_provider = existing.subscription.source_provider == request.provider;
                let same_kind = existing.subscription.kind == subscription_kind;
                let item_account = existing.subscription.config.account_ref.as_deref();
                let same_account = item_account == Some(request.account_id.as_str());
                let same_node =
                    existing.subscription.config.execution_node_id == self.store.node_id;
                if same_provider && same_kind && same_account && same_node {
                    existing_count += 1;
                    items.push(PersistedPaidSyncPreviewItem {
                        target_key: target_key.clone(),
                        display_name: observed.display_name.clone(),
                        status: PaidSyncItemStatus::Existing as i32,
                        existing_subscription_id: Some(existing.item_id.clone()),
                        conflict_reason: None,
                        conflicting_account_id: None,
                        expires_at_ms: observed.expires_at_ms,
                        paid: true,
                        plan_label: observed.plan_label.clone(),
                    });
                } else {
                    conflict_count += 1;
                    let reason = if !same_provider {
                        "provider_mismatch"
                    } else if !same_kind {
                        "subscription_kind_mismatch"
                    } else if item_account.is_none() {
                        "anonymous_binding"
                    } else if !same_account {
                        "account_mismatch"
                    } else {
                        "execution_node_mismatch"
                    };
                    items.push(PersistedPaidSyncPreviewItem {
                        target_key: target_key.clone(),
                        display_name: observed.display_name.clone(),
                        status: PaidSyncItemStatus::Conflict as i32,
                        existing_subscription_id: Some(existing.item_id.clone()),
                        conflict_reason: Some(reason.to_owned()),
                        conflicting_account_id: existing.subscription.config.account_ref.clone(),
                        expires_at_ms: observed.expires_at_ms,
                        paid: true,
                        plan_label: observed.plan_label.clone(),
                    });
                }
            } else {
                added_count += 1;
                items.push(PersistedPaidSyncPreviewItem {
                    target_key: target_key.clone(),
                    display_name: observed.display_name.clone(),
                    status: PaidSyncItemStatus::Added as i32,
                    existing_subscription_id: None,
                    conflict_reason: None,
                    conflicting_account_id: None,
                    expires_at_ms: observed.expires_at_ms,
                    paid: true,
                    plan_label: observed.plan_label.clone(),
                });
            }
        }

        // Only a COMPLETE paid-membership snapshot with zero indeterminate rows can classify
        // missing subscriptions as MayPause, and ONLY for subscriptions demonstrably managed by
        // the confirmed paid-mirror policy within the exact `(provider, kind, namespace)` identity
        // scope — never manually created, reused, indeterminate-protected, conservative-rule, or
        // foreign-namespace/kind subscriptions.
        let snapshot_complete = batch.complete && indeterminate_count == 0;
        let mirror_policy_allows_pause = existing_rule
            .as_ref()
            .is_none_or(|r| r.rule.mode == ReconciliationMode::Mirror && r.rule.paid_only);
        if snapshot_complete && mirror_policy_allows_pause {
            let managed_items: BTreeSet<(String, String)> = self
                .store
                .list_paid_sync_managed(
                    &request.workspace_id,
                    &request.provider,
                    &request.account_id,
                    &collection,
                    &identity_namespace,
                    subscription_kind,
                )
                .await?
                .into_iter()
                .map(|entry| (entry.target_key, entry.subscription_id))
                .collect();
            let all_account_assocs = self
                .store
                .list_inventory_association_meta(&request.account_id, None)
                .await?;
            let held_by_other_collection: BTreeSet<String> = all_account_assocs
                .iter()
                .filter(|meta| {
                    meta.workspace_id == request.workspace_id
                        && meta.provider_id == request.provider
                        && meta.collection != collection
                        && !meta.conflict
                })
                .map(|meta| meta.item_id.clone())
                .collect();
            let mirror_rule_created: BTreeSet<String> = if let Some(rule) = existing_rule.as_ref()
                && rule.rule.mode == ReconciliationMode::Mirror
                && rule.rule.paid_only
                && rule.rule.workspace_id == request.workspace_id
                && rule.rule.identity_namespace == identity_namespace
                && rule.rule.kind == subscription_kind
            {
                all_account_assocs
                    .iter()
                    .filter(|meta| {
                        meta.workspace_id == request.workspace_id
                            && meta.provider_id == request.provider
                            && meta.collection == collection
                            && meta.ownership == InventoryAssociationOwnership::RuleCreated
                            && !meta.conflict
                    })
                    .map(|meta| meta.item_id.clone())
                    .collect()
            } else {
                BTreeSet::new()
            };

            for (identity_key, existing) in &existing_by_external_id {
                if existing.subscription.source_provider != request.provider
                    || existing.subscription.kind != subscription_kind
                    || identity_key.namespace != identity_namespace
                {
                    continue;
                }
                if paid_targets.contains_key(&identity_key.value)
                    || protected_target_keys.contains(&identity_key.value)
                {
                    continue;
                }
                if !existing.subscription.config.enabled {
                    continue;
                }
                if existing.subscription.config.account_ref.as_deref()
                    != Some(request.account_id.as_str())
                    || existing.subscription.config.execution_node_id != self.store.node_id
                {
                    continue;
                }
                if held_by_other_collection.contains(&existing.item_id) {
                    continue;
                }
                let is_managed = managed_items
                    .contains(&(identity_key.value.clone(), existing.item_id.clone()))
                    || mirror_rule_created.contains(&existing.item_id);
                if !is_managed {
                    continue;
                }
                may_pause_count += 1;
                items.push(PersistedPaidSyncPreviewItem {
                    target_key: identity_key.value.clone(),
                    display_name: existing.subscription.title.clone(),
                    status: PaidSyncItemStatus::MayPause as i32,
                    existing_subscription_id: Some(existing.item_id.clone()),
                    conflict_reason: None,
                    conflicting_account_id: None,
                    expires_at_ms: None,
                    paid: false,
                    plan_label: None,
                });
            }
        }

        let preview_id = Uuid::now_v7().to_string();
        let mut warnings = Vec::new();
        if !batch.complete {
            let reason = batch
                .failure
                .clone()
                .unwrap_or_else(|| "inventory_snapshot_incomplete".to_owned());
            warnings.push(format!(
                "pause_missing withheld: incomplete inventory snapshot ({reason})"
            ));
        }
        if indeterminate_count > 0 {
            warnings.push(format!(
                "pause_missing withheld: {indeterminate_count} indeterminate membership row(s) skipped (unknown paid status or membership state)"
            ));
        }
        let incomplete_reason =
            (!snapshot_complete).then(|| match (batch.complete, indeterminate_count > 0) {
                (false, true) => {
                    let batch_reason = batch
                        .failure
                        .clone()
                        .unwrap_or_else(|| "inventory_snapshot_incomplete".to_owned());
                    format!("{batch_reason};indeterminate_membership_rows")
                }
                (false, false) => batch
                    .failure
                    .clone()
                    .unwrap_or_else(|| "inventory_snapshot_incomplete".to_owned()),
                (true, true) => "indeterminate_membership_rows".to_owned(),
                (true, false) => unreachable!(),
            });

        let persisted = PersistedPaidSyncPreview {
            version: crate::store::records::PAID_SYNC_PREVIEW_VERSION,
            preview_id: preview_id.clone(),
            node_id: self.store.node_id.clone(),
            workspace_id: request.workspace_id.clone(),
            provider: request.provider.clone(),
            account_id: request.account_id.clone(),
            collection: collection.clone(),
            batch_id: batch_id.to_string(),
            rule_version,
            account_revision: credentials.account_revision,
            credential_revision: credentials.credential_revision,
            identity_namespace,
            subscription_kind,
            interval_secs,
            route_policy,
            created_at_ms: now_ms,
            expires_at_ms,
            complete: snapshot_complete,
            incomplete_reason: incomplete_reason.clone(),
            indeterminate_count,
            protected_target_keys,
            warnings: warnings.clone(),
            items: items.clone(),
        };
        self.store.save_paid_sync_preview(&persisted).await?;

        Ok(PaidSubscriptionPreview {
            preview_id,
            node_id: self.store.node_id.clone(),
            workspace_id: request.workspace_id,
            provider: request.provider,
            account_id: request.account_id,
            collection,
            batch_id: batch_id.to_string(),
            rule_version,
            account_revision: credentials.account_revision,
            credential_revision: credentials.credential_revision,
            created_at_ms: now_ms,
            expires_at_ms,
            complete: snapshot_complete,
            incomplete_reason,
            items: items.iter().map(preview_item_to_wire).collect(),
            added_count,
            existing_count,
            conflict_count,
            may_pause_count,
            observed_pages: u64::from(batch.pages),
            observed_rows: batch.observed,
            indeterminate_count,
            warnings,
            ..Default::default()
        })
    }

    /// Re-verify a persisted paid-subscription preview snapshot and apply idempotent
    /// per-item reconciliation strictly within Trove's local Catalog.
    ///
    /// Never initiates upstream purchases or unsubscribes. Rejects expired previews,
    /// mismatched bindings, changed rules/accounts, and any attempt to pause missing
    /// subscriptions from an incomplete snapshot.
    pub async fn apply_paid_subscription_sync(
        &self,
        request: ApplyPaidSubscriptionSyncRequest,
    ) -> Result<ApplyPaidSubscriptionSyncReceipt> {
        let _work = self.admit_work()?;
        store::known_fields(&request)?;
        store::uuid(&request.command_id)?;
        store::uuid(&request.preview_id)?;
        store::text(&request.node_id, 256)?;
        store::text(&request.workspace_id, 256)?;
        store::text(&request.provider, 128)?;
        let account_uuid = Uuid::parse_str(&request.account_id)
            .map_err(|_| Error::Invalid("account_id UUID required"))?;
        let batch_uuid = Uuid::parse_str(&request.batch_id)
            .map_err(|_| Error::Invalid("batch_id UUID required"))?;

        let digest = apply_request_digest(&request)?;

        // Fast-path replay/conflict check BEFORE waiting on an in-flight command lock so
        // conflicting payloads fail immediately and already-finalized commands replay cleanly.
        if let Some(saved) = self
            .store
            .read_paid_sync_receipt(&request.command_id)
            .await?
        {
            if saved.request_digest != digest {
                return Err(Error::Conflict);
            }
            if saved.state == PaidSyncCommandState::Finalized {
                let mut receipt = saved.receipt.ok_or(Error::Schema)?;
                receipt.duplicate = true;
                return Ok(receipt);
            }
        }

        // Serialize concurrent replays for the same `command_id` within this process while
        // the durable store reservation guarantees atomic single-writer safety across
        // concurrent transactions and process restarts.
        let cmd_lock = self.store.paid_sync_command_lock(&request.command_id);
        let _cmd_guard = cmd_lock.lock().await;

        let prior_state = self
            .store
            .read_paid_sync_receipt(&request.command_id)
            .await?;
        let already_reserved = match prior_state {
            Some(saved) => {
                if saved.request_digest != digest {
                    return Err(Error::Conflict);
                }
                if saved.state == PaidSyncCommandState::Finalized {
                    let mut receipt = saved.receipt.ok_or(Error::Schema)?;
                    receipt.duplicate = true;
                    return Ok(receipt);
                }
                true
            }
            None => false,
        };

        let preview = self
            .store
            .read_paid_sync_preview(&request.preview_id)
            .await?
            .ok_or(Error::NotFound)?;

        // Re-verify all bound preview fields.
        if request.node_id != self.store.node_id || request.node_id != preview.node_id {
            return Err(failed_precondition("execution node mismatch"));
        }
        if request.workspace_id != preview.workspace_id {
            return Err(failed_precondition("workspace mismatch"));
        }
        if request.provider != preview.provider {
            return Err(failed_precondition("provider mismatch"));
        }
        if request.account_id != preview.account_id {
            return Err(failed_precondition("account mismatch"));
        }
        if request.batch_id != preview.batch_id {
            return Err(failed_precondition("batch mismatch"));
        }
        if request.rule_version != preview.rule_version {
            return Err(failed_precondition("rule version mismatch"));
        }
        if request.expect_complete != preview.complete {
            return Err(failed_precondition("completeness expectation mismatch"));
        }
        if preview.collection != PAID_MEMBERSHIP_COLLECTION {
            return Err(failed_precondition(
                "preview collection is not a paid-membership collection",
            ));
        }

        // CRITICAL safety guard: incomplete or indeterminate snapshots can NEVER pause/disable
        // missing subscriptions.
        if (!preview.complete || preview.indeterminate_count > 0) && request.pause_missing {
            return Err(failed_precondition(
                "cannot pause missing subscriptions from an incomplete or indeterminate inventory snapshot",
            ));
        }

        let now_ms = self.store.now_ms();
        let live_rule = self
            .store
            .read_inventory_rule_opt(account_uuid, &preview.collection)
            .await?;

        let mut live_batch_indeterminate_count = preview.indeterminate_count;
        let mut live_batch_protected_keys = preview.protected_target_keys.clone();

        // Validate expiry and live preconditions before reserving a new command; an already
        // reserved command resuming after a partial failure may complete its reserved work.
        if !already_reserved {
            if now_ms >= preview.expires_at_ms {
                return Err(failed_precondition(
                    "paid subscription sync preview expired",
                ));
            }
            let live_rule_version = live_rule.as_ref().map_or(0, |r| r.revision);
            if live_rule_version != preview.rule_version {
                return Err(failed_precondition(
                    "inventory rule version changed since preview",
                ));
            }
            let (live_account, live_credentials) =
                self.store.inventory_account(account_uuid).await?;
            if !live_account.enabled
                || live_account.provider != preview.provider
                || live_credentials.account_revision != preview.account_revision
                || live_credentials.credential_revision != preview.credential_revision
            {
                return Err(failed_precondition(
                    "account or credentials changed since preview",
                ));
            }
            let batch = self.store.inventory_batch(batch_uuid).await?;
            let (_, _, observations) = self.store.staged_inventory_observations(batch_uuid).await?;
            let (batch_indeterminate_count, batch_protected_keys) =
                classify_indeterminate_observations(&observations)?;
            if batch_indeterminate_count != preview.indeterminate_count
                || batch_protected_keys != preview.protected_target_keys
            {
                return Err(failed_precondition(
                    "inventory batch indeterminate protection mismatch",
                ));
            }
            let expected_complete = batch.complete && batch_indeterminate_count == 0;
            if batch.account_id != account_uuid
                || batch.collection != preview.collection
                || expected_complete != preview.complete
            {
                return Err(failed_precondition("inventory batch mismatch"));
            }
            if (!batch.complete || batch_indeterminate_count > 0) && request.pause_missing {
                return Err(failed_precondition(
                    "cannot pause missing subscriptions from an incomplete or indeterminate inventory snapshot",
                ));
            }
            live_batch_indeterminate_count = batch_indeterminate_count;
            live_batch_protected_keys = batch_protected_keys;
        } else if request.pause_missing
            && let Ok((_, _, observations)) =
                self.store.staged_inventory_observations(batch_uuid).await
        {
            let (batch_indeterminate_count, batch_protected_keys) =
                classify_indeterminate_observations(&observations)?;
            live_batch_indeterminate_count =
                live_batch_indeterminate_count.max(batch_indeterminate_count);
            live_batch_protected_keys.extend(batch_protected_keys);
            if live_batch_indeterminate_count > 0 {
                return Err(failed_precondition(
                    "cannot pause missing subscriptions from an incomplete or indeterminate inventory snapshot",
                ));
            }
        }

        // Atomically reserve `(command_id, request_digest)` in a single durable transaction
        // BEFORE performing any Catalog or store side effects.
        let mut reconcile_items = match self
            .store
            .reserve_paid_sync_command(
                &request.command_id,
                &digest,
                &preview.workspace_id,
                &preview.provider,
            )
            .await?
        {
            PaidSyncReserveOutcome::Finalized(mut saved) => {
                saved.duplicate = true;
                return Ok(*saved);
            }
            PaidSyncReserveOutcome::ReservedNew => Vec::with_capacity(preview.items.len()),
            PaidSyncReserveOutcome::Resumed(persisted) => {
                if persisted.len() > preview.items.len() {
                    return Err(Error::Schema);
                }
                persisted
            }
        };

        let mirror_policy_allows_pause = live_rule
            .as_ref()
            .is_none_or(|r| r.rule.mode == ReconciliationMode::Mirror && r.rule.paid_only);
        let plugin_metadata = self.plugin_metadata(&preview.provider).await;
        let rule_manual_only = live_rule
            .as_ref()
            .is_some_and(|r| r.rule.subscription.manual_only);
        let library = self.store.library(&preview.workspace_id)?;

        {
            let _gate = self.store.subscription_gate.lock().await;
            self.store
                .ensure_catalog_initialized(&library, "paid_sync")
                .await
                .map_err(super::subscriptions::catalog_error)?;

            for item in preview.items.iter().skip(reconcile_items.len()) {
                let status = status_from_i32(item.status)?;
                let step_outcome = match status {
                    PaidSyncItemStatus::Added => {
                        let requested_draft = SubscriptionDraft {
                            kind: preview.subscription_kind,
                            title: if item.display_name.is_empty() {
                                item.target_key.clone()
                            } else {
                                item.display_name.clone()
                            },
                            external_id: ExternalId {
                                namespace: preview.identity_namespace.clone(),
                                value: item.target_key.clone(),
                            },
                            source_provider: preview.provider.clone(),
                            config: SubscriptionConfig {
                                enabled: true,
                                interval_secs: preview.interval_secs,
                                manual_only: false,
                                filters: Default::default(),
                                route_policy: preview.route_policy.clone(),
                                execution_node_id: self.store.node_id.clone(),
                                parent_item_id: None,
                                account_ref: Some(preview.account_id.clone()),
                                initial_window: None,
                            },
                        };
                        let mut resolved_draft = requested_draft.clone();
                        if rule_manual_only
                            || plugin_metadata
                                .as_ref()
                                .and_then(|meta| {
                                    meta.subscription_capabilities(
                                        preview.subscription_kind,
                                        &item.target_key,
                                    )
                                })
                                .is_some_and(|caps| caps.manual_only)
                        {
                            resolved_draft.config.manual_only = true;
                        }
                        resolved_draft
                            .validate()
                            .map_err(super::subscriptions::catalog_error)?;
                        let ensure_cmd = deterministic_item_command_id(
                            "ensure",
                            &request.command_id,
                            &preview.workspace_id,
                            &preview.provider,
                            &preview.account_id,
                            &preview.identity_namespace,
                            preview.subscription_kind,
                            &item.target_key,
                        )?;
                        let (sub, created) = library
                            .catalog()
                            .ensure_subscription_outcome_with_defaults(
                                ensure_cmd,
                                &requested_draft,
                                resolved_draft,
                            )
                            .await
                            .map_err(super::subscriptions::catalog_error)?;
                        let same_owner = sub.subscription.source_provider == preview.provider
                            && sub.subscription.kind == preview.subscription_kind
                            && sub.subscription.external_id.namespace == preview.identity_namespace
                            && sub.subscription.external_id.value == item.target_key
                            && sub.subscription.config.account_ref.as_deref()
                                == Some(preview.account_id.as_str())
                            && sub.subscription.config.execution_node_id == self.store.node_id;
                        if !same_owner {
                            PaidSyncReconcileItem {
                                target_key: item.target_key.clone(),
                                outcome: PaidSyncReconcileOutcome::Conflict.into(),
                                subscription_id: Some(sub.item_id),
                                reason: Some("ownership_conflict".into()),
                                ..Default::default()
                            }
                        } else {
                            self.store
                                .observe_subscription(&preview.workspace_id, &sub, now_ms)
                                .await?;
                            if created {
                                // Record explicit paid-sync managed ownership only for subscriptions
                                // created by paid-sync; manually created / reused subscriptions are
                                // never tagged and can never be auto-paused later.
                                self.store
                                    .save_paid_sync_managed(&PersistedPaidSyncManaged {
                                        version: 1,
                                        workspace_id: preview.workspace_id.clone(),
                                        provider: preview.provider.clone(),
                                        account_id: preview.account_id.clone(),
                                        collection: preview.collection.clone(),
                                        identity_namespace: preview.identity_namespace.clone(),
                                        subscription_kind: preview.subscription_kind,
                                        target_key: item.target_key.clone(),
                                        subscription_id: sub.item_id.clone(),
                                    })
                                    .await?;
                                PaidSyncReconcileItem {
                                    target_key: item.target_key.clone(),
                                    outcome: PaidSyncReconcileOutcome::Created.into(),
                                    subscription_id: Some(sub.item_id),
                                    reason: None,
                                    ..Default::default()
                                }
                            } else {
                                PaidSyncReconcileItem {
                                    target_key: item.target_key.clone(),
                                    outcome: PaidSyncReconcileOutcome::Reused.into(),
                                    subscription_id: Some(sub.item_id),
                                    reason: Some("already_exists".into()),
                                    ..Default::default()
                                }
                            }
                        }
                    }
                    PaidSyncItemStatus::Existing => {
                        if let Some(sub_id) = &item.existing_subscription_id {
                            match library.catalog().subscription(sub_id.clone()).await {
                                Ok(sub)
                                    if sub.subscription.source_provider == preview.provider
                                        && sub.subscription.kind == preview.subscription_kind
                                        && sub.subscription.external_id.namespace
                                            == preview.identity_namespace
                                        && sub.subscription.external_id.value
                                            == item.target_key
                                        && sub.subscription.config.account_ref.as_deref()
                                            == Some(preview.account_id.as_str())
                                        && sub.subscription.config.execution_node_id
                                            == self.store.node_id =>
                                {
                                    PaidSyncReconcileItem {
                                        target_key: item.target_key.clone(),
                                        outcome: PaidSyncReconcileOutcome::Reused.into(),
                                        subscription_id: Some(sub.item_id),
                                        reason: None,
                                        ..Default::default()
                                    }
                                }
                                Ok(sub) => PaidSyncReconcileItem {
                                    target_key: item.target_key.clone(),
                                    outcome: PaidSyncReconcileOutcome::Conflict.into(),
                                    subscription_id: Some(sub.item_id),
                                    reason: Some("ownership_changed".into()),
                                    ..Default::default()
                                },
                                Err(_) => PaidSyncReconcileItem {
                                    target_key: item.target_key.clone(),
                                    outcome: PaidSyncReconcileOutcome::Conflict.into(),
                                    subscription_id: Some(sub_id.clone()),
                                    reason: Some("subscription_deleted".into()),
                                    ..Default::default()
                                },
                            }
                        } else {
                            PaidSyncReconcileItem {
                                target_key: item.target_key.clone(),
                                outcome: PaidSyncReconcileOutcome::Conflict.into(),
                                subscription_id: None,
                                reason: Some("missing_subscription_id".into()),
                                ..Default::default()
                            }
                        }
                    }
                    PaidSyncItemStatus::Conflict => PaidSyncReconcileItem {
                        target_key: item.target_key.clone(),
                        outcome: PaidSyncReconcileOutcome::Conflict.into(),
                        subscription_id: item.existing_subscription_id.clone(),
                        reason: item.conflict_reason.clone(),
                        ..Default::default()
                    },
                    PaidSyncItemStatus::MayPause => {
                        if !preview.complete
                            || preview.indeterminate_count > 0
                            || live_batch_indeterminate_count > 0
                            || preview.protected_target_keys.contains(&item.target_key)
                            || live_batch_protected_keys.contains(&item.target_key)
                        {
                            PaidSyncReconcileItem {
                                target_key: item.target_key.clone(),
                                outcome: PaidSyncReconcileOutcome::SkippedIncomplete.into(),
                                subscription_id: item.existing_subscription_id.clone(),
                                reason: Some(
                                    if preview.protected_target_keys.contains(&item.target_key)
                                        || live_batch_protected_keys.contains(&item.target_key)
                                    {
                                        "indeterminate_membership_protected".into()
                                    } else if preview.indeterminate_count > 0
                                        || live_batch_indeterminate_count > 0
                                    {
                                        "indeterminate_snapshot".into()
                                    } else {
                                        "incomplete_snapshot".into()
                                    },
                                ),
                                ..Default::default()
                            }
                        } else if !request.pause_missing {
                            PaidSyncReconcileItem {
                                target_key: item.target_key.clone(),
                                outcome: PaidSyncReconcileOutcome::SkippedPolicy.into(),
                                subscription_id: item.existing_subscription_id.clone(),
                                reason: Some("pause_missing_disabled".into()),
                                ..Default::default()
                            }
                        } else if !mirror_policy_allows_pause {
                            PaidSyncReconcileItem {
                                target_key: item.target_key.clone(),
                                outcome: PaidSyncReconcileOutcome::SkippedPolicy.into(),
                                subscription_id: item.existing_subscription_id.clone(),
                                reason: Some("not_paid_mirror_policy".into()),
                                ..Default::default()
                            }
                        } else if let Some(sub_id) = &item.existing_subscription_id {
                            let sub = match library.catalog().subscription(sub_id.clone()).await {
                                Ok(sub) => Some(sub),
                                Err(err) if err.code == connectrpc::ErrorCode::NotFound => None,
                                Err(err) => return Err(super::subscriptions::catalog_error(err)),
                            };
                            match sub {
                                None => PaidSyncReconcileItem {
                                    target_key: item.target_key.clone(),
                                    outcome: PaidSyncReconcileOutcome::SkippedPolicy.into(),
                                    subscription_id: Some(sub_id.clone()),
                                    reason: Some("subscription_deleted".into()),
                                    ..Default::default()
                                },
                                Some(sub) => {
                                    let identity_matches = sub.subscription.source_provider
                                        == preview.provider
                                        && sub.subscription.kind == preview.subscription_kind
                                        && sub.subscription.external_id.namespace
                                            == preview.identity_namespace
                                        && sub.subscription.external_id.value == item.target_key
                                        && sub.subscription.config.account_ref.as_deref()
                                            == Some(preview.account_id.as_str())
                                        && sub.subscription.config.execution_node_id
                                            == self.store.node_id;
                                    if !identity_matches {
                                        PaidSyncReconcileItem {
                                            target_key: item.target_key.clone(),
                                            outcome: PaidSyncReconcileOutcome::Conflict.into(),
                                            subscription_id: Some(sub.item_id),
                                            reason: Some("ownership_changed".into()),
                                            ..Default::default()
                                        }
                                    } else {
                                        // Re-verify confirmed paid-mirror management before pausing.
                                        let is_managed = self
                                            .store
                                            .is_paid_sync_managed(
                                                &preview.workspace_id,
                                                &preview.provider,
                                                &preview.account_id,
                                                &preview.collection,
                                                &preview.identity_namespace,
                                                preview.subscription_kind,
                                                &item.target_key,
                                                &sub.item_id,
                                            )
                                            .await?;
                                        let all_assocs = self
                                            .store
                                            .list_inventory_association_meta(
                                                &preview.account_id,
                                                None,
                                            )
                                            .await?;
                                        let held_by_other_collection = all_assocs.iter().any(|m| {
                                            m.workspace_id == preview.workspace_id
                                                && m.provider_id == preview.provider
                                                && m.collection != preview.collection
                                                && m.item_id == sub.item_id
                                                && !m.conflict
                                        });
                                        let is_mirror_rule_created =
                                            live_rule.as_ref().is_some_and(|r| {
                                                r.rule.mode == ReconciliationMode::Mirror
                                                    && r.rule.paid_only
                                                    && r.rule.workspace_id == preview.workspace_id
                                                    && r.rule.identity_namespace
                                                        == preview.identity_namespace
                                                    && r.rule.kind == preview.subscription_kind
                                            }) && all_assocs.iter().any(|m| {
                                                m.workspace_id == preview.workspace_id
                                                    && m.provider_id == preview.provider
                                                    && m.collection == preview.collection
                                                    && m.item_id == sub.item_id
                                                    && m.ownership
                                                        == InventoryAssociationOwnership::RuleCreated
                                                    && !m.conflict
                                            });
                                        if held_by_other_collection
                                            || (!is_managed && !is_mirror_rule_created)
                                        {
                                            PaidSyncReconcileItem {
                                                target_key: item.target_key.clone(),
                                                outcome: PaidSyncReconcileOutcome::SkippedPolicy
                                                    .into(),
                                                subscription_id: Some(sub.item_id),
                                                reason: Some("not_paid_mirror_managed".into()),
                                                ..Default::default()
                                            }
                                        } else {
                                            let disable_cmd = deterministic_item_command_id(
                                                "pause",
                                                &request.command_id,
                                                &preview.workspace_id,
                                                &preview.provider,
                                                &preview.account_id,
                                                &preview.identity_namespace,
                                                preview.subscription_kind,
                                                &item.target_key,
                                            )?;
                                            let prior_disable = self
                                                .store
                                                .read_subscription_enabled_command(&disable_cmd)
                                                .await?;
                                            let resumed_own_pause =
                                                prior_disable.as_ref().is_some_and(|rec| {
                                                    rec.matches_intent(
                                                        &preview.workspace_id,
                                                        &sub.item_id,
                                                        false,
                                                        false,
                                                    )
                                                });
                                            if !sub.subscription.config.enabled
                                                && !resumed_own_pause
                                            {
                                                PaidSyncReconcileItem {
                                                    target_key: item.target_key.clone(),
                                                    outcome: PaidSyncReconcileOutcome::Reused
                                                        .into(),
                                                    subscription_id: Some(sub.item_id),
                                                    reason: Some("already_paused".into()),
                                                    ..Default::default()
                                                }
                                            } else {
                                                // Pause ONLY Trove's local subscription scheduling;
                                                // never invoke any upstream provider cancellation
                                                // or unsubscribe call.
                                                let key = SubscriptionKey {
                                                    workspace_id: preview.workspace_id.clone(),
                                                    item_id: sub.item_id.clone(),
                                                    ..Default::default()
                                                };
                                                self.store
                                                    .observe_subscription(
                                                        &preview.workspace_id,
                                                        &sub,
                                                        now_ms,
                                                    )
                                                    .await?;
                                                let prepared = self
                                                    .store
                                                    .prepare_subscription_enabled_command(
                                                        &disable_cmd,
                                                        &key,
                                                        false,
                                                        false,
                                                    )
                                                    .await?;
                                                let updated = library
                                                    .catalog()
                                                    .set_subscription_enabled(
                                                        disable_cmd,
                                                        sub.item_id.clone(),
                                                        false,
                                                    )
                                                    .await
                                                    .map_err(super::subscriptions::catalog_error)?;
                                                if !prepared.applied {
                                                    let _ = self
                                                        .store
                                                        .complete_subscription_enabled_command(
                                                            &key,
                                                            &prepared,
                                                            updated.subscription.config.manual_only,
                                                        )
                                                        .await?;
                                                }
                                                self.store
                                                    .observe_subscription(
                                                        &preview.workspace_id,
                                                        &updated,
                                                        now_ms,
                                                    )
                                                    .await?;
                                                PaidSyncReconcileItem {
                                                    target_key: item.target_key.clone(),
                                                    outcome: PaidSyncReconcileOutcome::Paused
                                                        .into(),
                                                    subscription_id: Some(updated.item_id),
                                                    reason: None,
                                                    ..Default::default()
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                        } else {
                            PaidSyncReconcileItem {
                                target_key: item.target_key.clone(),
                                outcome: PaidSyncReconcileOutcome::SkippedPolicy.into(),
                                subscription_id: None,
                                reason: Some("missing_subscription_id".into()),
                                ..Default::default()
                            }
                        }
                    }
                    PaidSyncItemStatus::Unspecified => {
                        return Err(Error::Schema);
                    }
                };
                reconcile_items.push(step_outcome);
                self.store
                    .update_paid_sync_progress(&request.command_id, &digest, &reconcile_items)
                    .await?;
            }
        }

        let (created_count, reused_count, paused_count, conflict_count) =
            tally_reconcile_counts(&reconcile_items);
        let receipt = ApplyPaidSubscriptionSyncReceipt {
            command_id: request.command_id.clone(),
            preview_id: preview.preview_id,
            node_id: preview.node_id,
            workspace_id: preview.workspace_id,
            provider: preview.provider,
            account_id: preview.account_id,
            batch_id: preview.batch_id,
            rule_version: preview.rule_version,
            complete: preview.complete,
            pause_missing: request.pause_missing,
            duplicate: false,
            created_count,
            reused_count,
            paused_count,
            conflict_count,
            items: reconcile_items,
            ..Default::default()
        };

        let (mut final_receipt, duplicate) = self
            .store
            .finalize_paid_sync_receipt(&request.command_id, &digest, &receipt)
            .await?;
        final_receipt.duplicate = duplicate;

        if !duplicate {
            self.wake_subscription_scheduler();
        }
        Ok(final_receipt)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use tokio::sync::Barrier;

    #[test]
    fn deterministic_item_command_ids_are_stable_and_distinct_per_step_and_identity() {
        let cmd = Uuid::now_v7().to_string();
        let ensure_a = deterministic_item_command_id(
            "ensure",
            &cmd,
            "ws-1",
            "prov-1",
            "acct-1",
            "creator",
            SubscriptionKind::PublicIdentity,
            "target-1",
        )
        .unwrap();
        let ensure_a_again = deterministic_item_command_id(
            "ensure",
            &cmd,
            "ws-1",
            "prov-1",
            "acct-1",
            "creator",
            SubscriptionKind::PublicIdentity,
            "target-1",
        )
        .unwrap();
        assert_eq!(ensure_a, ensure_a_again);
        assert!(store::uuid(&ensure_a).is_ok());

        let pause_a = deterministic_item_command_id(
            "pause",
            &cmd,
            "ws-1",
            "prov-1",
            "acct-1",
            "creator",
            SubscriptionKind::PublicIdentity,
            "target-1",
        )
        .unwrap();
        assert_ne!(ensure_a, pause_a);

        let other_ns = deterministic_item_command_id(
            "ensure",
            &cmd,
            "ws-1",
            "prov-1",
            "acct-1",
            "alt-ns",
            SubscriptionKind::PublicIdentity,
            "target-1",
        )
        .unwrap();
        assert_ne!(ensure_a, other_ns);

        let other_kind = deterministic_item_command_id(
            "ensure",
            &cmd,
            "ws-1",
            "prov-1",
            "acct-1",
            "creator",
            SubscriptionKind::Collection,
            "target-1",
        )
        .unwrap();
        assert_ne!(ensure_a, other_kind);

        let other_target = deterministic_item_command_id(
            "ensure",
            &cmd,
            "ws-1",
            "prov-1",
            "acct-1",
            "creator",
            SubscriptionKind::PublicIdentity,
            "target-2",
        )
        .unwrap();
        assert_ne!(ensure_a, other_target);
    }

    #[tokio::test]
    async fn atomic_reservation_rejects_conflicts_resumes_progress_and_freezes_final_receipt() {
        let root = tempfile::tempdir().unwrap();
        let url = format!("sqlite:{}", root.path().join("paid-sync.db").display());
        let platform = weft_storage::Store::open(&url).await.unwrap();
        let store = crate::store::ManagementStore::open(&platform)
            .await
            .unwrap();

        let cmd = Uuid::now_v7().to_string();
        let digest = "a".repeat(64);
        let conflicting_digest = "b".repeat(64);

        // Concurrent reservations on the same command_id: exactly one gets ReservedNew,
        // the rest get Resumed (all serialized atomically in SQLite transactions).
        let barrier = Arc::new(Barrier::new(6));
        let mut tasks = Vec::new();
        for _ in 0..6 {
            let s = store.clone();
            let c = cmd.clone();
            let d = digest.clone();
            let b = barrier.clone();
            tasks.push(tokio::spawn(async move {
                b.wait().await;
                s.reserve_paid_sync_command(&c, &d, "ws-1", "prov-1")
                    .await
                    .unwrap()
            }));
        }
        let mut new_count = 0usize;
        let mut resumed_count = 0usize;
        for task in tasks {
            match task.await.unwrap() {
                PaidSyncReserveOutcome::ReservedNew => new_count += 1,
                PaidSyncReserveOutcome::Resumed(items) => {
                    assert!(items.is_empty());
                    resumed_count += 1;
                }
                PaidSyncReserveOutcome::Finalized(_) => panic!("not finalized yet"),
            }
        }
        assert_eq!(new_count, 1, "exactly one caller wins initial reservation");
        assert_eq!(resumed_count, 5);

        // Conflicting digest against reserved command MUST fail with Conflict.
        assert!(matches!(
            store
                .reserve_paid_sync_command(&cmd, &conflicting_digest, "ws-1", "prov-1")
                .await,
            Err(Error::Conflict)
        ));

        // Persist partial reconciliation progress (1 of 2 items completed before simulated crash).
        let item_0 = PaidSyncReconcileItem {
            target_key: "creator-1".into(),
            outcome: PaidSyncReconcileOutcome::Created.into(),
            subscription_id: Some(Uuid::now_v7().to_string()),
            ..Default::default()
        };
        store
            .update_paid_sync_progress(&cmd, &digest, std::slice::from_ref(&item_0))
            .await
            .unwrap();
        assert!(matches!(
            store
                .update_paid_sync_progress(&cmd, &conflicting_digest, std::slice::from_ref(&item_0))
                .await,
            Err(Error::Conflict)
        ));

        // Resuming the same command_id restores persisted partial progress cleanly.
        match store
            .reserve_paid_sync_command(&cmd, &digest, "ws-1", "prov-1")
            .await
            .unwrap()
        {
            PaidSyncReserveOutcome::Resumed(items) => assert_eq!(items, vec![item_0.clone()]),
            other => panic!("expected Resumed with partial progress, got {other:?}"),
        }

        // Finalize receipt immutably.
        let item_1 = PaidSyncReconcileItem {
            target_key: "creator-2".into(),
            outcome: PaidSyncReconcileOutcome::Paused.into(),
            subscription_id: Some(Uuid::now_v7().to_string()),
            ..Default::default()
        };
        let original_receipt = ApplyPaidSubscriptionSyncReceipt {
            command_id: cmd.clone(),
            preview_id: Uuid::now_v7().to_string(),
            node_id: "node-1".into(),
            workspace_id: "ws-1".into(),
            provider: "prov-1".into(),
            account_id: Uuid::now_v7().to_string(),
            batch_id: Uuid::now_v7().to_string(),
            complete: true,
            pause_missing: true,
            created_count: 1,
            paused_count: 1,
            items: vec![item_0, item_1],
            ..Default::default()
        };
        let (finalized, dup) = store
            .finalize_paid_sync_receipt(&cmd, &digest, &original_receipt)
            .await
            .unwrap();
        assert!(!dup);
        assert_eq!(finalized, original_receipt);

        // Finalized receipt is strictly immutable: even attempting to re-finalize with a
        // mutated receipt payload under the same digest returns the original frozen receipt.
        let mut tampered = original_receipt.clone();
        tampered.created_count = 99;
        tampered.items.clear();
        let (replayed, dup2) = store
            .finalize_paid_sync_receipt(&cmd, &digest, &tampered)
            .await
            .unwrap();
        assert!(dup2);
        assert_eq!(replayed, original_receipt);

        // Progress updates and conflicting payloads after finalization are rejected.
        assert!(matches!(
            store.update_paid_sync_progress(&cmd, &digest, &[]).await,
            Err(Error::Conflict)
        ));
        assert!(matches!(
            store
                .reserve_paid_sync_command(&cmd, &conflicting_digest, "ws-1", "prov-1")
                .await,
            Err(Error::Conflict)
        ));
        assert!(matches!(
            store
                .finalize_paid_sync_receipt(&cmd, &conflicting_digest, &original_receipt)
                .await,
            Err(Error::Conflict)
        ));
        match store
            .reserve_paid_sync_command(&cmd, &digest, "ws-1", "prov-1")
            .await
            .unwrap()
        {
            PaidSyncReserveOutcome::Finalized(saved) => assert_eq!(*saved, original_receipt),
            other => panic!("expected Finalized replay, got {other:?}"),
        }

        drop(store);
        platform.close().await.unwrap();
    }

    #[tokio::test]
    async fn partial_failure_resume_with_deterministic_ensure_and_pause_command_ids() {
        let root = tempfile::tempdir().unwrap();
        let url = format!("sqlite:{}", root.path().join("resume.db").display());
        let owner = weft_core::service::Owner::open(&url).await.unwrap();
        let platform = Arc::new(weft_storage::Store::open(&url).await.unwrap());
        let now_ms = 1_760_000_000_000i64;
        let mut store = crate::store::ManagementStore::open(&platform)
            .await
            .unwrap()
            .with_clock(Arc::new(move || now_ms));
        store.attach_owner(&owner);
        let logs = root.path().join("logs");
        let cas = root.path().join("cas");
        store.attach_host_operations(logs.clone(), cas.clone());
        let host = Arc::new(weft_plugin_host::Host::new());
        let files = Arc::new(weft_core::managed_files::ManagedFiles::new(
            weft_core::files::FileStore::open(&cas).unwrap(),
        ));
        let ingest = Arc::new(
            weft_ingest::IngestRuntime::open(
                platform.clone(),
                files,
                root.path().join("staging"),
                weft_ingest::Config {
                    provider_capacity: host.capacity(),
                    lease_ms: 60_000,
                    call_timeout: Duration::from_secs(60),
                    max_staging_bytes: 2 * 1024 * 1024,
                },
            )
            .await
            .unwrap(),
        );
        let logging = Arc::new(weft_host_logging::Logging::open(&logs, "info").unwrap());
        let management =
            Management::new(store.clone(), platform.clone(), ingest, host, None, logging);
        let node_id = platform.identity().await.unwrap();
        let workspace_id = "ws-resume";
        let provider = "synthetic-paid";
        let account_id = Uuid::now_v7().to_string();
        let preview_id = Uuid::now_v7().to_string();
        let batch_id = Uuid::now_v7().to_string();
        let command_id = Uuid::now_v7().to_string();

        let library = trove_core::library::Library::local(owner.clone(), workspace_id);
        let catalog = library.catalog();
        catalog.initialize().await.unwrap();

        let make_draft = |target: &str| SubscriptionDraft {
            kind: SubscriptionKind::PublicIdentity,
            title: format!("Creator {target}"),
            external_id: ExternalId {
                namespace: "creator".into(),
                value: target.into(),
            },
            source_provider: provider.into(),
            config: SubscriptionConfig {
                enabled: true,
                interval_secs: DEFAULT_INTERVAL_SECS,
                manual_only: false,
                filters: Default::default(),
                route_policy: SubscriptionRoute::Inherit,
                execution_node_id: node_id.clone(),
                parent_item_id: None,
                account_ref: Some(account_id.clone()),
                initial_window: None,
            },
        };

        // Pre-existing paid-sync-managed subscription that will be paused in item 2.
        let (sub_to_pause, created_pause_target) = catalog
            .ensure_subscription_outcome(Uuid::now_v7().to_string(), make_draft("drop-me"))
            .await
            .unwrap();
        assert!(created_pause_target);
        store
            .save_paid_sync_managed(&PersistedPaidSyncManaged {
                version: 1,
                workspace_id: workspace_id.into(),
                provider: provider.into(),
                account_id: account_id.clone(),
                collection: PAID_MEMBERSHIP_COLLECTION.into(),
                identity_namespace: "creator".into(),
                subscription_kind: SubscriptionKind::PublicIdentity,
                target_key: "drop-me".into(),
                subscription_id: sub_to_pause.item_id.clone(),
            })
            .await
            .unwrap();

        // Persist a complete 3-item preview (2 Added + 1 MayPause).
        let preview = PersistedPaidSyncPreview {
            version: crate::store::records::PAID_SYNC_PREVIEW_VERSION,
            preview_id: preview_id.clone(),
            node_id: node_id.clone(),
            workspace_id: workspace_id.into(),
            provider: provider.into(),
            account_id: account_id.clone(),
            collection: PAID_MEMBERSHIP_COLLECTION.into(),
            batch_id: batch_id.clone(),
            rule_version: 0,
            account_revision: 1,
            credential_revision: 1,
            identity_namespace: "creator".into(),
            subscription_kind: SubscriptionKind::PublicIdentity,
            interval_secs: DEFAULT_INTERVAL_SECS,
            route_policy: SubscriptionRoute::Inherit,
            created_at_ms: now_ms - 10_000,
            // Already past expiry: resuming a Reserved command must still complete its reserved work!
            expires_at_ms: now_ms - 1_000,
            complete: true,
            incomplete_reason: None,
            indeterminate_count: 0,
            protected_target_keys: BTreeSet::new(),
            warnings: Vec::new(),
            items: vec![
                PersistedPaidSyncPreviewItem {
                    target_key: "item-0-recorded".into(),
                    display_name: "Creator item-0-recorded".into(),
                    status: PaidSyncItemStatus::Added as i32,
                    existing_subscription_id: None,
                    conflict_reason: None,
                    conflicting_account_id: None,
                    expires_at_ms: None,
                    paid: true,
                    plan_label: None,
                },
                PersistedPaidSyncPreviewItem {
                    target_key: "item-1-crashed-after-ensure".into(),
                    display_name: "Creator item-1-crashed-after-ensure".into(),
                    status: PaidSyncItemStatus::Added as i32,
                    existing_subscription_id: None,
                    conflict_reason: None,
                    conflicting_account_id: None,
                    expires_at_ms: None,
                    paid: true,
                    plan_label: None,
                },
                PersistedPaidSyncPreviewItem {
                    target_key: "drop-me".into(),
                    display_name: "Creator drop-me".into(),
                    status: PaidSyncItemStatus::MayPause as i32,
                    existing_subscription_id: Some(sub_to_pause.item_id.clone()),
                    conflict_reason: None,
                    conflicting_account_id: None,
                    expires_at_ms: None,
                    paid: false,
                    plan_label: None,
                },
            ],
        };
        store.save_paid_sync_preview(&preview).await.unwrap();

        let req = ApplyPaidSubscriptionSyncRequest {
            command_id: command_id.clone(),
            preview_id: preview_id.clone(),
            node_id: node_id.clone(),
            workspace_id: workspace_id.into(),
            provider: provider.into(),
            account_id: account_id.clone(),
            batch_id: batch_id.clone(),
            rule_version: 0,
            pause_missing: true,
            expect_complete: true,
            ..Default::default()
        };
        let digest = apply_request_digest(&req).unwrap();

        // Simulate partial execution before crash:
        // - Command reserved in SQLite.
        // - Item 0 created in Catalog AND recorded in `completed_items`.
        // - Item 1 created in Catalog with its deterministic `ensure` command ID, CRASHED before recording progress or managed tag!
        // - Item 2 paused in Catalog with its deterministic `pause` command ID, CRASHED before recording progress or finalizing!
        assert!(matches!(
            store
                .reserve_paid_sync_command(&command_id, &digest, workspace_id, provider)
                .await
                .unwrap(),
            PaidSyncReserveOutcome::ReservedNew
        ));

        let ensure_0 = deterministic_item_command_id(
            "ensure",
            &command_id,
            workspace_id,
            provider,
            &account_id,
            "creator",
            SubscriptionKind::PublicIdentity,
            "item-0-recorded",
        )
        .unwrap();
        let (sub_0, created_0) = catalog
            .ensure_subscription_outcome(ensure_0, make_draft("item-0-recorded"))
            .await
            .unwrap();
        assert!(created_0);
        let item_0_done = PaidSyncReconcileItem {
            target_key: "item-0-recorded".into(),
            outcome: PaidSyncReconcileOutcome::Created.into(),
            subscription_id: Some(sub_0.item_id.clone()),
            reason: None,
            ..Default::default()
        };
        store
            .update_paid_sync_progress(&command_id, &digest, std::slice::from_ref(&item_0_done))
            .await
            .unwrap();

        let ensure_1 = deterministic_item_command_id(
            "ensure",
            &command_id,
            workspace_id,
            provider,
            &account_id,
            "creator",
            SubscriptionKind::PublicIdentity,
            "item-1-crashed-after-ensure",
        )
        .unwrap();
        let (sub_1, created_1) = catalog
            .ensure_subscription_outcome(ensure_1, make_draft("item-1-crashed-after-ensure"))
            .await
            .unwrap();
        assert!(created_1);

        let pause_2 = deterministic_item_command_id(
            "pause",
            &command_id,
            workspace_id,
            provider,
            &account_id,
            "creator",
            SubscriptionKind::PublicIdentity,
            "drop-me",
        )
        .unwrap();
        let pause_key = SubscriptionKey {
            workspace_id: workspace_id.into(),
            item_id: sub_to_pause.item_id.clone(),
            ..Default::default()
        };
        let prepared = store
            .prepare_subscription_enabled_command(&pause_2, &pause_key, false, false)
            .await
            .unwrap();
        catalog
            .set_subscription_enabled(pause_2, sub_to_pause.item_id.clone(), false)
            .await
            .unwrap();
        let _ = store
            .complete_subscription_enabled_command(&pause_key, &prepared, false)
            .await
            .unwrap();

        // Resume `apply_paid_subscription_sync` with the SAME `command_id`!
        let resumed = management
            .apply_paid_subscription_sync(req.clone())
            .await
            .unwrap();
        assert!(!resumed.duplicate);
        assert_eq!(resumed.created_count, 2);
        assert_eq!(resumed.reused_count, 0);
        assert_eq!(resumed.paused_count, 1);
        assert_eq!(resumed.conflict_count, 0);
        assert_eq!(resumed.items.len(), 3);
        assert_eq!(
            resumed.items[0].subscription_id.as_deref(),
            Some(sub_0.item_id.as_str())
        );
        assert_eq!(
            resumed.items[1].subscription_id.as_deref(),
            Some(sub_1.item_id.as_str())
        );
        assert_eq!(
            resumed.items[1].outcome.as_known(),
            Some(PaidSyncReconcileOutcome::Created),
            "deterministic ensure replay preserves Created outcome"
        );
        assert_eq!(
            resumed.items[2].outcome.as_known(),
            Some(PaidSyncReconcileOutcome::Paused),
            "deterministic pause replay preserves Paused outcome"
        );

        // Verify item 1 got its paid-sync-managed tag cleanly on resume, zero duplicate subscriptions!
        assert!(
            store
                .is_paid_sync_managed(
                    workspace_id,
                    provider,
                    &account_id,
                    PAID_MEMBERSHIP_COLLECTION,
                    "creator",
                    SubscriptionKind::PublicIdentity,
                    "item-1-crashed-after-ensure",
                    &sub_1.item_id,
                )
                .await
                .unwrap()
        );
        let page = catalog.subscription_page(String::new(), 20).await.unwrap();
        assert_eq!(
            page.entries.len(),
            3,
            "zero duplicate subscriptions created on resume"
        );
        assert!(
            !catalog
                .subscription(sub_to_pause.item_id)
                .await
                .unwrap()
                .subscription
                .config
                .enabled
        );

        // Subsequent replay returns `duplicate == true` with identical frozen receipt.
        let replayed = management.apply_paid_subscription_sync(req).await.unwrap();
        assert!(replayed.duplicate);
        assert_eq!(replayed.created_count, resumed.created_count);
        assert_eq!(replayed.paused_count, resumed.paused_count);
        assert_eq!(replayed.items, resumed.items);

        let _ = management.close().await;
    }
}
