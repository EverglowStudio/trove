//! Generic, capability-driven paid-subscription sync preview and idempotent reconciliation.
//!
//! Uses only the plugin `AccountInventory` contract; zero site-specific logic is
//! embedded here. Preview snapshots are read-only and bound to
//! `(preview_id, node_id, workspace_id, provider, account_id, batch_id, rule_version, complete)`.
//! Apply strictly enforces expiry, rule-version/account invariants, and incomplete-snapshot
//! safety guards, and never initiates upstream purchases or unsubscribes.

use super::*;
use crate::{
    account_inventory::{Action, Command, Reply},
    store::records::{
        PersistedPaidSyncPreview, PersistedPaidSyncPreviewItem, PersistedPaidSyncReceipt,
    },
};
use buffa::Enumeration;
use std::collections::BTreeMap;
use trove_core::library::catalog::{
    ExternalId, SubscriptionConfig, SubscriptionDraft, SubscriptionItem, SubscriptionKind,
    SubscriptionRoute,
};
use trove_integration_protocol as p;
use uuid::Uuid;

const DEFAULT_PREVIEW_TTL_MS: u64 = 300_000;
const MIN_PREVIEW_TTL_MS: u64 = 1_000;
const MAX_PREVIEW_TTL_MS: u64 = 3_600_000;
const DEFAULT_PAGE_SIZE: u32 = 64;
const DEFAULT_INTERVAL_SECS: u32 = 3_600;

fn failed_precondition(message: &'static str) -> Error {
    Error::Catalog(Arc::new(weft_core::ConnectError::failed_precondition(
        message,
    )))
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

        // Verify the registered plugin generically declares AccountInventory with a Remote collection.
        let handle = self.ensure_healthy_plugin(&request.provider).await?;
        let describe_attempt = weft_plugin_host::Attempt::new(Uuid::now_v7().to_string(), 1)?;
        let client =
            trove_integration_sdk::Client::attach(handle, &describe_attempt, Duration::from_secs(10))
                .await
                .map_err(|_| {
                    failed_precondition("provider does not support paid subscription sync")
                })?;
        let capability = client
            .descriptor()
            .capability(p::Capability::AccountInventory)
            .map_err(|_| {
                failed_precondition("provider does not declare account inventory capability")
            })?;
        let p::CapabilitySpec::AccountInventory { collections, .. } = capability else {
            return Err(Error::Schema);
        };
        let collection = match request.collection.as_deref().filter(|c| !c.is_empty()) {
            Some(requested) => {
                if !collections
                    .iter()
                    .any(|c| c.id == requested && c.mode == p::InventoryMode::Remote)
                {
                    return Err(Error::Invalid("unsupported remote inventory collection"));
                }
                requested.to_owned()
            }
            None => collections
                .iter()
                .find(|c| c.id == "memberships" && c.mode == p::InventoryMode::Remote)
                .or_else(|| {
                    collections
                        .iter()
                        .find(|c| c.mode == p::InventoryMode::Remote)
                })
                .map(|c| c.id.clone())
                .ok_or(failed_precondition(
                    "provider declares no remote inventory collection",
                ))?,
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
        let mut paid_targets: BTreeMap<String, ObservedPaidTarget> = BTreeMap::new();
        for obs in &observations {
            let p::InventoryObservation::Membership { membership } = obs else {
                continue;
            };
            if membership.paid != Some(true) || membership.state != p::MembershipState::Active {
                continue;
            }
            if membership
                .expires_at_ms
                .is_some_and(|exp| exp <= now_ms)
            {
                continue;
            }
            let target_key = membership.key.target.key.clone();
            let display_name = membership
                .target_display_name
                .as_deref()
                .filter(|s| !s.is_empty())
                .or(membership.target_handle.as_deref().filter(|s| !s.is_empty()))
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

        // Load all existing subscriptions for `(workspace_id, provider)` from Catalog.
        let mut existing_by_target: BTreeMap<String, SubscriptionItem> = BTreeMap::new();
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
                    if item.subscription.source_provider == request.provider {
                        existing_by_target
                            .insert(item.subscription.external_id.value.clone(), item);
                    }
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
            if let Some(existing) = existing_by_target.get(target_key) {
                let item_account = existing.subscription.config.account_ref.as_deref();
                let same_account = item_account == Some(request.account_id.as_str());
                let same_node = existing.subscription.config.execution_node_id == self.store.node_id;
                if same_account && same_node {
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
                    let reason = if item_account.is_none() {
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

        // Only a COMPLETE inventory snapshot can classify missing subscriptions as MayPause.
        // Incomplete/partial snapshots NEVER mark missing items for pause.
        if batch.complete {
            for (target_key, existing) in &existing_by_target {
                if paid_targets.contains_key(target_key) {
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
                may_pause_count += 1;
                items.push(PersistedPaidSyncPreviewItem {
                    target_key: target_key.clone(),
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
        let incomplete_reason = (!batch.complete).then(|| {
            batch
                .failure
                .clone()
                .unwrap_or_else(|| "inventory_snapshot_incomplete".to_owned())
        });

        let persisted = PersistedPaidSyncPreview {
            version: 1,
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
            complete: batch.complete,
            incomplete_reason: incomplete_reason.clone(),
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
            complete: batch.complete,
            incomplete_reason,
            items: items.iter().map(preview_item_to_wire).collect(),
            added_count,
            existing_count,
            conflict_count,
            may_pause_count,
            observed_pages: u64::from(batch.pages),
            observed_rows: batch.observed,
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

        // Idempotent replay check by command_id before touching live state.
        if let Some(saved) = self.store.read_paid_sync_receipt(&request.command_id).await? {
            if saved.request_digest != digest {
                return Err(Error::Conflict);
            }
            let mut receipt = saved.receipt;
            receipt.duplicate = true;
            return Ok(receipt);
        }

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
            return Err(failed_precondition(
                "completeness expectation mismatch",
            ));
        }

        // Reject expired previews (caller must refetch a fresh preview).
        let now_ms = self.store.now_ms();
        if now_ms >= preview.expires_at_ms {
            return Err(failed_precondition(
                "paid subscription sync preview expired",
            ));
        }

        // CRITICAL safety guard: incomplete snapshots can NEVER pause/disable missing subscriptions.
        if !preview.complete && request.pause_missing {
            return Err(failed_precondition(
                "cannot pause missing subscriptions from an incomplete inventory snapshot",
            ));
        }

        // Re-verify live rule version, account/credentials, and batch integrity.
        let live_rule_version = self
            .store
            .read_inventory_rule_revision(account_uuid, &preview.collection)
            .await?;
        if live_rule_version != preview.rule_version {
            return Err(failed_precondition(
                "inventory rule version changed since preview",
            ));
        }
        let (live_account, live_credentials) = self.store.inventory_account(account_uuid).await?;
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
        if batch.account_id != account_uuid
            || batch.collection != preview.collection
            || batch.complete != preview.complete
        {
            return Err(failed_precondition("inventory batch mismatch"));
        }

        let library = self.store.library(&preview.workspace_id)?;
        let mut created_count = 0u64;
        let mut reused_count = 0u64;
        let mut paused_count = 0u64;
        let mut conflict_count = 0u64;
        let mut reconcile_items = Vec::with_capacity(preview.items.len());

        {
            let _gate = self.store.subscription_gate.lock().await;
            library
                .catalog()
                .initialize()
                .await
                .map_err(super::subscriptions::catalog_error)?;

            for item in &preview.items {
                let status = status_from_i32(item.status)?;
                match status {
                    PaidSyncItemStatus::Added => {
                        let draft = SubscriptionDraft {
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
                                filters: Default::default(),
                                route_policy: preview.route_policy.clone(),
                                execution_node_id: self.store.node_id.clone(),
                                parent_item_id: None,
                                account_ref: Some(preview.account_id.clone()),
                                initial_window: None,
                            },
                        };
                        draft
                            .validate()
                            .map_err(super::subscriptions::catalog_error)?;
                        let ensure_cmd = p::digest(&(
                            "trove.paid_sync.ensure.v1",
                            &request.command_id,
                            &preview.workspace_id,
                            &preview.provider,
                            &preview.account_id,
                            &item.target_key,
                        ))?
                        .to_hex();
                        let (sub, created) = library
                            .catalog()
                            .ensure_subscription_outcome(ensure_cmd, draft)
                            .await
                            .map_err(super::subscriptions::catalog_error)?;
                        let same_owner = sub.subscription.config.account_ref.as_deref()
                            == Some(preview.account_id.as_str())
                            && sub.subscription.config.execution_node_id == self.store.node_id;
                        if !same_owner {
                            conflict_count += 1;
                            reconcile_items.push(PaidSyncReconcileItem {
                                target_key: item.target_key.clone(),
                                outcome: PaidSyncReconcileOutcome::Conflict.into(),
                                subscription_id: Some(sub.item_id),
                                reason: Some("ownership_conflict".into()),
                                ..Default::default()
                            });
                        } else {
                            self.store
                                .observe_subscription(&preview.workspace_id, &sub, now_ms)
                                .await?;
                            if created {
                                created_count += 1;
                                reconcile_items.push(PaidSyncReconcileItem {
                                    target_key: item.target_key.clone(),
                                    outcome: PaidSyncReconcileOutcome::Created.into(),
                                    subscription_id: Some(sub.item_id),
                                    reason: None,
                                    ..Default::default()
                                });
                            } else {
                                reused_count += 1;
                                reconcile_items.push(PaidSyncReconcileItem {
                                    target_key: item.target_key.clone(),
                                    outcome: PaidSyncReconcileOutcome::Reused.into(),
                                    subscription_id: Some(sub.item_id),
                                    reason: Some("already_exists".into()),
                                    ..Default::default()
                                });
                            }
                        }
                    }
                    PaidSyncItemStatus::Existing => {
                        let Some(sub_id) = &item.existing_subscription_id else {
                            conflict_count += 1;
                            reconcile_items.push(PaidSyncReconcileItem {
                                target_key: item.target_key.clone(),
                                outcome: PaidSyncReconcileOutcome::Conflict.into(),
                                subscription_id: None,
                                reason: Some("missing_subscription_id".into()),
                                ..Default::default()
                            });
                            continue;
                        };
                        match library.catalog().subscription(sub_id.clone()).await {
                            Ok(sub)
                                if sub.subscription.config.account_ref.as_deref()
                                    == Some(preview.account_id.as_str())
                                    && sub.subscription.config.execution_node_id
                                        == self.store.node_id =>
                            {
                                reused_count += 1;
                                reconcile_items.push(PaidSyncReconcileItem {
                                    target_key: item.target_key.clone(),
                                    outcome: PaidSyncReconcileOutcome::Reused.into(),
                                    subscription_id: Some(sub.item_id),
                                    reason: None,
                                    ..Default::default()
                                });
                            }
                            Ok(sub) => {
                                conflict_count += 1;
                                reconcile_items.push(PaidSyncReconcileItem {
                                    target_key: item.target_key.clone(),
                                    outcome: PaidSyncReconcileOutcome::Conflict.into(),
                                    subscription_id: Some(sub.item_id),
                                    reason: Some("ownership_changed".into()),
                                    ..Default::default()
                                });
                            }
                            Err(_) => {
                                conflict_count += 1;
                                reconcile_items.push(PaidSyncReconcileItem {
                                    target_key: item.target_key.clone(),
                                    outcome: PaidSyncReconcileOutcome::Conflict.into(),
                                    subscription_id: Some(sub_id.clone()),
                                    reason: Some("subscription_deleted".into()),
                                    ..Default::default()
                                });
                            }
                        }
                    }
                    PaidSyncItemStatus::Conflict => {
                        conflict_count += 1;
                        reconcile_items.push(PaidSyncReconcileItem {
                            target_key: item.target_key.clone(),
                            outcome: PaidSyncReconcileOutcome::Conflict.into(),
                            subscription_id: item.existing_subscription_id.clone(),
                            reason: item.conflict_reason.clone(),
                            ..Default::default()
                        });
                    }
                    PaidSyncItemStatus::MayPause => {
                        if !preview.complete {
                            reconcile_items.push(PaidSyncReconcileItem {
                                target_key: item.target_key.clone(),
                                outcome: PaidSyncReconcileOutcome::SkippedIncomplete.into(),
                                subscription_id: item.existing_subscription_id.clone(),
                                reason: Some("incomplete_snapshot".into()),
                                ..Default::default()
                            });
                            continue;
                        }
                        if !request.pause_missing {
                            reconcile_items.push(PaidSyncReconcileItem {
                                target_key: item.target_key.clone(),
                                outcome: PaidSyncReconcileOutcome::SkippedPolicy.into(),
                                subscription_id: item.existing_subscription_id.clone(),
                                reason: Some("pause_missing_disabled".into()),
                                ..Default::default()
                            });
                            continue;
                        }
                        let Some(sub_id) = &item.existing_subscription_id else {
                            continue;
                        };
                        let sub = match library.catalog().subscription(sub_id.clone()).await {
                            Ok(sub) => sub,
                            Err(err) if err.code == connectrpc::ErrorCode::NotFound => continue,
                            Err(err) => return Err(super::subscriptions::catalog_error(err)),
                        };
                        if sub.subscription.config.account_ref.as_deref()
                            != Some(preview.account_id.as_str())
                            || sub.subscription.config.execution_node_id != self.store.node_id
                        {
                            conflict_count += 1;
                            reconcile_items.push(PaidSyncReconcileItem {
                                target_key: item.target_key.clone(),
                                outcome: PaidSyncReconcileOutcome::Conflict.into(),
                                subscription_id: Some(sub.item_id),
                                reason: Some("ownership_changed".into()),
                                ..Default::default()
                            });
                            continue;
                        }
                        if !sub.subscription.config.enabled {
                            reused_count += 1;
                            reconcile_items.push(PaidSyncReconcileItem {
                                target_key: item.target_key.clone(),
                                outcome: PaidSyncReconcileOutcome::Reused.into(),
                                subscription_id: Some(sub.item_id),
                                reason: Some("already_paused".into()),
                                ..Default::default()
                            });
                            continue;
                        }
                        // Pause ONLY Trove's local subscription scheduling; never invoke
                        // any upstream provider cancellation or unsubscribe call.
                        let key = SubscriptionKey {
                            workspace_id: preview.workspace_id.clone(),
                            item_id: sub.item_id.clone(),
                            ..Default::default()
                        };
                        let disable_cmd = Uuid::now_v7().to_string();
                        self.store
                            .observe_subscription(&preview.workspace_id, &sub, now_ms)
                            .await?;
                        let prepared = self
                            .store
                            .prepare_subscription_enabled_command(&disable_cmd, &key, false, false)
                            .await?;
                        let updated = library
                            .catalog()
                            .set_subscription_enabled(disable_cmd, sub.item_id.clone(), false)
                            .await
                            .map_err(super::subscriptions::catalog_error)?;
                        if !prepared.applied {
                            let _ = self
                                .store
                                .complete_subscription_enabled_command(&key, &prepared)
                                .await?;
                        }
                        self.store
                            .observe_subscription(&preview.workspace_id, &updated, now_ms)
                            .await?;
                        paused_count += 1;
                        reconcile_items.push(PaidSyncReconcileItem {
                            target_key: item.target_key.clone(),
                            outcome: PaidSyncReconcileOutcome::Paused.into(),
                            subscription_id: Some(updated.item_id),
                            reason: None,
                            ..Default::default()
                        });
                    }
                    PaidSyncItemStatus::Unspecified => {
                        return Err(Error::Schema);
                    }
                }
            }
        }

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

        self.store
            .save_paid_sync_receipt(&PersistedPaidSyncReceipt {
                version: 1,
                command_id: request.command_id,
                request_digest: digest,
                receipt: receipt.clone(),
            })
            .await?;

        self.wake_subscription_scheduler();
        Ok(receipt)
    }
}
