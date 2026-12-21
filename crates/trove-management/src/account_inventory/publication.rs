//! Account-owned rules enqueue public collection intents alongside private reconciliation.
use super::{
    schema::{association, batch, observation, publication, rule},
    *,
};
use crate::{
    ManagementStore,
    store::{
        finish,
        records::{self, InventoryAssociationMeta, InventoryAssociationOwnership},
    },
};
use sea_orm::{
    ActiveModelTrait, ColumnTrait, ConnectionTrait, DatabaseTransaction, EntityTrait,
    IntoActiveModel, QueryFilter, QueryOrder, QuerySelect, Set, sea_query::OnConflict,
};
use std::collections::{BTreeMap, BTreeSet};
use tokio_util::sync::CancellationToken;
use trove_core::library::{
    catalog::{ExternalId, SubscriptionDraft},
    views::ProviderManifestMetadata,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct MirrorPauseCandidate {
    pub workspace_id: String,
    pub provider_id: String,
    pub account_id: String,
    pub item_id: String,
    pub expected_config_revision: u64,
}

pub(super) async fn read_rule(
    db: &impl ConnectionTrait,
    account_id: Uuid,
    collection: &str,
) -> Result<Option<RuleReceipt>> {
    rule::Entity::find_by_id((account_id.to_string(), collection.to_owned()))
        .one(db)
        .await?
        .map(|row| {
            Ok(RuleReceipt {
                account_id,
                collection: collection.into(),
                revision: u64::try_from(row.revision).map_err(|_| Error::Schema)?,
                rule: decode(&row.payload)?,
                next_pull_at_ms: row.next_pull_at_ms,
                last_pull: row.last_pull,
            })
        })
        .transpose()
}

impl ManagementStore {
    pub(crate) async fn inventory_rule(
        &self,
        account_id: Uuid,
        collection: &str,
    ) -> Result<RuleReceipt> {
        collection_id(collection)?;
        read_rule(&self.connection, account_id, collection)
            .await?
            .ok_or(Error::NotFound)
    }

    pub(crate) async fn set_inventory_rule(
        &self,
        access: &p::AccountAccess,
        collection: &str,
        expected_revision: u64,
        mut rule: PublicationRule,
    ) -> Result<RuleReceipt> {
        collection_id(collection)?;
        self.library(&rule.workspace_id)?;
        let account = access.account.id.to_string();
        if rule.subscription.execution_node_id != self.node_id
            || rule
                .subscription
                .account_ref
                .as_ref()
                .is_some_and(|value| *value != account)
            || rule.include_targets.len() + rule.exclude_targets.len() > 128
            || rule
                .include_targets
                .iter()
                .any(|value| rule.exclude_targets.contains(value))
        {
            return Err(Error::Invalid(
                "inventory rule identity, node, or selection",
            ));
        }
        rule.subscription.account_ref = Some(account.clone());
        super::schedule::validate(&rule)?;
        if let Some(auto_cancel) = &rule.auto_cancel {
            super::auto_cancel::validate_policy(auto_cancel)?;
        }
        make_draft(
            &rule,
            &access.provider.provider_id,
            "inventory-rule-validation",
            None,
            None,
            None,
        )?;
        for target in rule
            .include_targets
            .iter()
            .chain(&rule.exclude_targets)
            .chain(
                rule.auto_cancel
                    .iter()
                    .flat_map(|policy| policy.target_overrides.keys()),
            )
        {
            make_draft(
                &rule,
                &access.provider.provider_id,
                target,
                None,
                None,
                None,
            )?;
        }
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            super::store::verify_access(self, &tx, access).await?;
            let prior = read_rule(&tx, access.account.id, collection).await?;
            if let Some(prior) = &prior
                && prior.rule == rule
                && (prior.revision == expected_revision
                    || prior.revision.checked_sub(1) == Some(expected_revision))
            {
                return Ok(prior.clone());
            }
            if prior.as_ref().map_or(0, |rule| rule.revision) != expected_revision {
                return Err(Error::Conflict);
            }
            if let Some(policy) = &rule.auto_cancel {
                super::auto_cancel::apply_target_overrides_in(
                    &tx,
                    &account,
                    &access.provider.provider_id,
                    collection,
                    policy,
                )
                .await?;
            }
            let revision = expected_revision.checked_add(1).ok_or(Error::Capacity)?;
            let next_pull_at_ms = if rule.enabled && rule.pull.is_some() {
                Some(self.now_ms())
            } else {
                None
            };
            rule::Entity::insert(rule::ActiveModel {
                account_id: Set(account),
                collection: Set(collection.into()),
                revision: Set(i64::try_from(revision).map_err(|_| Error::Capacity)?),
                next_pull_at_ms: Set(next_pull_at_ms),
                pull_command: Set(None),
                last_pull: Set(None),
                payload: Set(encode(&rule)?),
            })
            .on_conflict(
                OnConflict::columns([rule::Column::AccountId, rule::Column::Collection])
                    .update_columns([
                        rule::Column::Revision,
                        rule::Column::Payload,
                        rule::Column::NextPullAtMs,
                        rule::Column::PullCommand,
                        rule::Column::LastPull,
                    ])
                    .to_owned(),
            )
            .exec_without_returning(&tx)
            .await?;
            Ok(RuleReceipt {
                account_id: access.account.id,
                collection: collection.into(),
                revision,
                rule,
                next_pull_at_ms,
                last_pull: None,
            })
        }
        .await;
        finish(tx, result).await
    }

    pub(crate) async fn has_valid_association_for_item(
        &self,
        workspace_id: &str,
        provider_id: &str,
        item_id: &str,
    ) -> Result<bool> {
        records::has_other_valid_association_for_item_in(
            &self.connection,
            workspace_id,
            provider_id,
            item_id,
            None,
        )
        .await
    }

    pub(crate) async fn publish_inventory(
        &self,
        batch_id: Uuid,
        cancelled: &CancellationToken,
    ) -> Result<()> {
        let batch = batch_id.to_string();
        let batch_row = batch::Entity::find_by_id(&batch)
            .one(&self.connection)
            .await?
            .ok_or(Error::NotFound)?;
        let batch_receipt: BatchReceipt = decode(&batch_row.receipt)?;
        let account_id = batch_receipt.account_id.to_string();
        let collection = batch_receipt.collection.clone();
        let provider_id = batch_row.provider_id;
        let rule_revision = batch_receipt.rule_revision;
        let current_rule = read_rule(&self.connection, batch_receipt.account_id, &collection)
            .await?
            .map(|r| r.rule);
        // Load all present observations for this (account, collection) ONCE per batch
        // to avoid O(N^2) per-target database scans.
        let observed_identities =
            observed_target_identities(&self.connection, &account_id, &collection).await?;
        let mut initialized = BTreeSet::new();
        let mut verified_targets = BTreeSet::new();
        loop {
            let pending = publication::Entity::find()
                .filter(publication::Column::BatchId.eq(&batch))
                .filter(publication::Column::Finished.eq(false))
                .order_by_asc(publication::Column::Target)
                .limit(32)
                .all(&self.connection)
                .await?;
            if pending.is_empty() {
                break;
            }
            for row in pending {
                if cancelled.is_cancelled() {
                    return Err(Error::Closed);
                }
                let draft: SubscriptionDraft = decode(&row.draft)?;
                let (display_name, author_username) = observed_identities
                    .get(&draft.external_id.value)
                    .cloned()
                    .unwrap_or((None, None));
                let library = self.library(&row.workspace_id)?;
                let initialize = initialized.insert(row.workspace_id.clone());
                // The intent and its draft are pinned by the private transaction.
                let command =
                    p::digest(&("trove.inventory.ensure.v1", &batch, &row.target))?.to_hex();
                let ensured_draft = draft.clone();
                // Keep the nested Catalog command off the reconciliation task's
                // polling stack, and join it before acknowledging this row.
                let (item, created) = tokio::spawn(async move {
                    let catalog = library.catalog();
                    if initialize {
                        Box::pin(catalog.initialize())
                            .await
                            .map_err(|error| Error::Catalog(std::sync::Arc::new(error)))?;
                    }
                    Box::pin(catalog.ensure_subscription_outcome(command, ensured_draft))
                        .await
                        .map_err(|error| Error::Catalog(std::sync::Arc::new(error)))
                })
                .await??;
                let item_account = item.subscription.config.account_ref.as_deref();
                // Require an exact match on Some(row.account_id); anonymous (None) or
                // another account's binding is a conflict.
                let account_conflict = item_account != Some(row.account_id.as_str());
                let binding_conflict = item.subscription.source_provider != provider_id
                    || item.subscription.external_id != draft.external_id
                    || item.subscription.config.execution_node_id != self.node_id;
                let (ownership, conflict, conflicting_account_id) = if account_conflict {
                    (
                        InventoryAssociationOwnership::AccountConflict,
                        true,
                        item_account.map(str::to_owned),
                    )
                } else if binding_conflict {
                    (InventoryAssociationOwnership::Reused, true, None)
                } else if created {
                    (InventoryAssociationOwnership::RuleCreated, false, None)
                } else {
                    (InventoryAssociationOwnership::Reused, false, None)
                };
                let meta = InventoryAssociationMeta {
                    version: 1,
                    workspace_id: row.workspace_id.clone(),
                    provider_id: provider_id.clone(),
                    account_id: row.account_id.clone(),
                    collection: row.collection.clone(),
                    rule_revision,
                    target: row.target.clone(),
                    target_key: draft.external_id.value.clone(),
                    item_id: item.item_id.clone(),
                    created_config_revision: item.revision,
                    ownership,
                    conflict,
                    conflicting_account_id,
                    display_name,
                    author_username,
                };
                verified_targets.insert(row.target.clone());
                let tx = self.begin().await?;
                let result = async {
                    Self::lock(&tx).await?;
                    association::Entity::insert(association::ActiveModel {
                        account_id: Set(row.account_id.clone()),
                        collection: Set(row.collection.clone()),
                        target: Set(row.target.clone()),
                        workspace_id: Set(row.workspace_id.clone()),
                        item_id: Set(item.item_id.clone()),
                    })
                    .on_conflict(
                        OnConflict::columns([
                            association::Column::AccountId,
                            association::Column::Collection,
                            association::Column::Target,
                        ])
                        .update_columns([
                            association::Column::WorkspaceId,
                            association::Column::ItemId,
                        ])
                        .to_owned(),
                    )
                    .exec_without_returning(&tx)
                    .await?;
                    records::upsert_inventory_association_meta_in(&tx, &meta).await?;
                    if conflict {
                        stop_rule_on_conflict_in(&tx, &row.account_id, &row.collection).await?;
                    }
                    let mut current = row.into_active_model();
                    current.finished = Set(true);
                    current.update(&tx).await?;
                    Ok(())
                }
                .await;
                finish(tx, result).await?;
                if !conflict {
                    self.schedule_changed.notify_one();
                }
            }
        }

        // Recheck every pre-existing association (including legacy v17 links without
        // inventory-association-meta) against the live Catalog binding so account moves,
        // anonymous bindings, node moves, or deleted items mark conflict and block pulls/cancel.
        let existing_associations = association::Entity::find()
            .filter(association::Column::AccountId.eq(&account_id))
            .filter(association::Column::Collection.eq(&collection))
            .order_by_asc(association::Column::Target)
            .limit(MAX_INVENTORY_ROWS as u64 + 1)
            .all(&self.connection)
            .await?;
        if existing_associations.len() > MAX_INVENTORY_ROWS {
            return Err(Error::Capacity);
        }
        for assoc in existing_associations {
            if verified_targets.contains(&assoc.target) {
                continue;
            }
            if cancelled.is_cancelled() {
                return Err(Error::Closed);
            }
            let library = self.library(&assoc.workspace_id)?;
            let initialize = initialized.insert(assoc.workspace_id.clone());
            let item_id = assoc.item_id.clone();
            let live = tokio::spawn(async move {
                let catalog = library.catalog();
                if initialize {
                    Box::pin(catalog.initialize())
                        .await
                        .map_err(|error| Error::Catalog(std::sync::Arc::new(error)))?;
                }
                match Box::pin(catalog.subscription(item_id)).await {
                    Ok(item) => Ok(Some(item)),
                    Err(error) if error.code == connectrpc::ErrorCode::NotFound => Ok(None),
                    Err(error) => Err(Error::Catalog(std::sync::Arc::new(error))),
                }
            })
            .await??;
            let prior = records::read_inventory_association_meta_in(
                &self.connection,
                &assoc.workspace_id,
                &provider_id,
                &account_id,
                &collection,
                &assoc.target,
            )
            .await?;
            let (meta_opt, conflict) = match live {
                Some(item) => {
                    let item_account = item.subscription.config.account_ref.as_deref();
                    let account_conflict = item_account != Some(account_id.as_str());
                    let binding_conflict = item.subscription.source_provider != provider_id
                        || item.subscription.config.execution_node_id != self.node_id
                        || current_rule.as_ref().is_some_and(|rule| {
                            rule.workspace_id == assoc.workspace_id
                                && (item.subscription.kind != rule.kind
                                    || item.subscription.external_id.namespace
                                        != rule.identity_namespace)
                        });
                    let target_key = item.subscription.external_id.value.clone();
                    let (obs_name, obs_handle) = observed_identities
                        .get(&target_key)
                        .cloned()
                        .unwrap_or((None, None));
                    let (ownership, conflict, conflicting_account_id) = if account_conflict {
                        (
                            InventoryAssociationOwnership::AccountConflict,
                            true,
                            item_account.map(str::to_owned),
                        )
                    } else if binding_conflict {
                        (InventoryAssociationOwnership::Reused, true, None)
                    } else {
                        let preserved = prior
                            .as_ref()
                            .map(|m| match m.ownership {
                                InventoryAssociationOwnership::RuleCreated => {
                                    InventoryAssociationOwnership::RuleCreated
                                }
                                _ => InventoryAssociationOwnership::Reused,
                            })
                            .unwrap_or(InventoryAssociationOwnership::Reused);
                        (preserved, false, None)
                    };
                    let meta = InventoryAssociationMeta {
                        version: 1,
                        workspace_id: assoc.workspace_id.clone(),
                        provider_id: provider_id.clone(),
                        account_id: account_id.clone(),
                        collection: collection.clone(),
                        rule_revision: prior
                            .as_ref()
                            .map(|m| m.rule_revision)
                            .unwrap_or(rule_revision),
                        target: assoc.target.clone(),
                        target_key,
                        item_id: assoc.item_id.clone(),
                        created_config_revision: prior
                            .as_ref()
                            .map(|m| m.created_config_revision)
                            .unwrap_or(item.revision),
                        ownership,
                        conflict,
                        conflicting_account_id,
                        display_name: obs_name
                            .or_else(|| prior.as_ref().and_then(|m| m.display_name.clone())),
                        author_username: obs_handle
                            .or_else(|| prior.as_ref().and_then(|m| m.author_username.clone())),
                    };
                    (Some(meta), conflict)
                }
                None => {
                    let meta = prior.map(|mut existing| {
                        existing.ownership = InventoryAssociationOwnership::Reused;
                        existing.conflict = true;
                        existing.conflicting_account_id = None;
                        existing
                    });
                    (meta, true)
                }
            };
            let tx = self.begin().await?;
            let result = async {
                Self::lock(&tx).await?;
                if let Some(meta) = &meta_opt {
                    records::upsert_inventory_association_meta_in(&tx, meta).await?;
                }
                if conflict {
                    stop_rule_on_conflict_in(&tx, &account_id, &collection).await?;
                }
                Ok(())
            }
            .await;
            finish(tx, result).await?;
        }
        Ok(())
    }
}

async fn stop_rule_on_conflict_in(
    tx: &DatabaseTransaction,
    account_id: &str,
    collection: &str,
) -> Result<()> {
    if let Some(rule_row) = rule::Entity::find_by_id((account_id.to_owned(), collection.to_owned()))
        .one(tx)
        .await?
    {
        let mut rule_update = rule_row.into_active_model();
        rule_update.next_pull_at_ms = Set(None);
        rule_update.pull_command = Set(None);
        rule_update.last_pull = Set(Some("association_conflict".into()));
        rule_update.update(tx).await?;
    }
    Ok(())
}

struct DesiredTarget {
    target_key: String,
    display_name: Option<String>,
    target_handle: Option<String>,
}

async fn observed_target_identities(
    db: &impl ConnectionTrait,
    account_id: &str,
    collection: &str,
) -> Result<BTreeMap<String, (Option<String>, Option<String>)>> {
    let rows = observation::Entity::find()
        .filter(observation::Column::AccountId.eq(account_id))
        .filter(observation::Column::Collection.eq(collection))
        .filter(observation::Column::Present.eq(true))
        .order_by_asc(observation::Column::Identity)
        .limit(MAX_INVENTORY_ROWS as u64 + 1)
        .all(db)
        .await?;
    if rows.len() > MAX_INVENTORY_ROWS {
        return Err(Error::Capacity);
    }
    let decoded = super::attributes::observations(db, rows).await?;
    let mut map: BTreeMap<String, (Option<String>, Option<String>)> = BTreeMap::new();
    for observation in decoded.into_values() {
        let entry = map
            .entry(observation.value.target().key.clone())
            .or_insert((None, None));
        if entry.0.is_none() {
            entry.0 = observation.value.display_name().map(str::to_owned);
        }
        if entry.1.is_none() {
            entry.1 = observation.value.target_handle().map(str::to_owned);
        }
    }
    Ok(map)
}

pub(super) async fn prepare_publication<'a>(
    tx: &DatabaseTransaction,
    batch: &BatchReceipt,
    provider: &str,
    metadata: Option<&ProviderManifestMetadata>,
    now_ms: i64,
    observed: impl Iterator<Item = &'a p::InventoryObservation>,
) -> Result<(Option<PublicationRule>, Vec<MirrorPauseCandidate>)> {
    let rule = read_rule(tx, batch.account_id, &batch.collection).await?;
    if rule.as_ref().map_or(0, |rule| rule.revision) != batch.rule_revision {
        return Err(Error::Conflict);
    }
    let Some(rule) = rule.map(|rule| rule.rule).filter(|rule| rule.enabled) else {
        return Ok((None, Vec::new()));
    };
    let owner = batch.account_id.to_string();
    let mut desired: BTreeMap<String, DesiredTarget> = BTreeMap::new();
    // Track targets still present in the UNFILTERED complete upstream inventory so Mirror
    // distinguishes rule filter exclusion (`include_targets` / `exclude_targets` / `paid_only`)
    // from genuine upstream removal. Any indeterminate membership row (`state == Unknown` or
    // `paid_only && paid.is_none()`) makes the snapshot incomplete for mirror removal/pause and
    // explicitly protects matching local subscriptions.
    let mut upstream_present_targets: BTreeSet<String> = BTreeSet::new();
    let mut indeterminate_targets: BTreeSet<String> = BTreeSet::new();
    let mut has_indeterminate = false;
    for observation in observed {
        let target = observation.target();
        let target_hash = p::digest(&(
            &rule.workspace_id,
            &rule.identity_namespace,
            rule.kind,
            target,
        ))?
        .to_hex();
        let is_indeterminate = match observation {
            p::InventoryObservation::Follow { .. } => false,
            p::InventoryObservation::Membership { membership } => {
                membership.state == p::MembershipState::Unknown
                    || (rule.paid_only && membership.paid.is_none())
            }
        };
        if is_indeterminate {
            has_indeterminate = true;
            indeterminate_targets.insert(target_hash.clone());
        }
        let still_active_upstream = match observation {
            p::InventoryObservation::Follow { .. } => true,
            p::InventoryObservation::Membership { membership } => {
                membership.state != p::MembershipState::Ended
            }
        };
        if still_active_upstream || is_indeterminate {
            upstream_present_targets.insert(target_hash.clone());
        }
        if rule.selects(&target.key)
            && (!rule.paid_only
                || super::admission::paid_until(observation).is_some_and(|end| end > now_ms))
        {
            let entry = desired.entry(target_hash).or_insert_with(|| DesiredTarget {
                target_key: target.key.clone(),
                display_name: None,
                target_handle: None,
            });
            if entry.display_name.is_none() {
                entry.display_name = observation.display_name().map(str::to_owned);
            }
            if entry.target_handle.is_none() {
                entry.target_handle = observation.target_handle().map(str::to_owned);
            }
        }
    }
    let previous = association::Entity::find()
        .filter(association::Column::AccountId.eq(&owner))
        .filter(association::Column::Collection.eq(&batch.collection))
        .limit(MAX_INVENTORY_ROWS as u64 + 1)
        .all(tx)
        .await?;
    if previous.len() > MAX_INVENTORY_ROWS {
        return Err(Error::Capacity);
    }
    let mirror = batch.complete && !has_indeterminate && rule.mode == ReconciliationMode::Mirror;
    let mut pause_candidates = Vec::new();
    for row in previous {
        if let Some(existing) = desired.remove(&row.target) {
            if let Some(mut meta) = records::read_inventory_association_meta_in(
                tx,
                &row.workspace_id,
                provider,
                &owner,
                &batch.collection,
                &row.target,
            )
            .await?
            {
                let mut changed = false;
                if let Some(name) = existing.display_name
                    && meta.display_name.as_deref() != Some(name.as_str())
                {
                    meta.display_name = Some(name);
                    changed = true;
                }
                if let Some(handle) = existing.target_handle
                    && meta.author_username.as_deref() != Some(handle.as_str())
                {
                    meta.author_username = Some(handle);
                    changed = true;
                }
                if changed {
                    records::upsert_inventory_association_meta_in(tx, &meta).await?;
                }
            }
        } else if mirror
            && rule.workspace_id == row.workspace_id
            && !indeterminate_targets.contains(&row.target)
        {
            let prior_meta = records::read_inventory_association_meta_in(
                tx,
                &row.workspace_id,
                provider,
                &owner,
                &batch.collection,
                &row.target,
            )
            .await?;
            // Remove the link owned by this rule first.
            association::Entity::delete_by_id((
                owner.clone(),
                batch.collection.clone(),
                row.target.clone(),
            ))
            .exec(tx)
            .await?;
            records::delete_inventory_association_meta_in(
                tx,
                &row.workspace_id,
                provider,
                &owner,
                &batch.collection,
                &row.target,
            )
            .await?;
            // Cascade pause ONLY when: complete inventory confirmed TRUE upstream removal
            // (not merely excluded by rule filters `include_targets`/`exclude_targets`/`paid_only`),
            // this rule owns creation (RuleCreated && !conflict), and the last valid association
            // was released. Shared, manually created (Reused), conflicting, filter-excluded, or
            // user-modified subscriptions only unlink the rule association.
            if !upstream_present_targets.contains(&row.target)
                && let Some(meta) = prior_meta
                && meta.ownership == InventoryAssociationOwnership::RuleCreated
                && !meta.conflict
                && !records::has_other_valid_association_for_item_in(
                    tx,
                    &meta.workspace_id,
                    provider,
                    &meta.item_id,
                    None,
                )
                .await?
            {
                pause_candidates.push(MirrorPauseCandidate {
                    workspace_id: meta.workspace_id,
                    provider_id: provider.to_owned(),
                    account_id: owner.clone(),
                    item_id: meta.item_id,
                    expected_config_revision: meta.created_config_revision,
                });
            }
        }
    }
    if mirror {
        let pending = publication::Entity::find()
            .filter(publication::Column::AccountId.eq(&owner))
            .filter(publication::Column::Collection.eq(&batch.collection))
            .filter(publication::Column::WorkspaceId.eq(&rule.workspace_id))
            .filter(publication::Column::Finished.eq(false))
            .all(tx)
            .await?;
        for row in pending {
            if !desired.contains_key(&row.target) {
                publication::Entity::delete_by_id((row.batch_id, row.target))
                    .exec(tx)
                    .await?;
            }
        }
    }
    for (target, entry) in desired {
        let mut effective_rule = rule.clone();
        if !effective_rule.subscription.manual_only
            && metadata
                .and_then(|meta| meta.subscription_capabilities(rule.kind, &entry.target_key))
                .is_some_and(|caps| caps.manual_only)
        {
            effective_rule.subscription.manual_only = true;
        }
        if let Some(meta) = metadata {
            meta.validate_subscription_config(
                effective_rule.kind,
                &entry.target_key,
                &effective_rule.subscription,
            )
                .map_err(|error| Error::Catalog(std::sync::Arc::new(error)))?;
        } else if effective_rule.subscription.initial_window.is_some()
            || effective_rule.subscription.filters.video_quality.is_some()
        {
            return Err(Error::Invalid(
                "provider plugin does not declare support for requested subscription options",
            ));
        }
        let default_window = if effective_rule.subscription.initial_window.is_none() {
            metadata
                .and_then(|meta| meta.subscription_capabilities(rule.kind, &entry.target_key))
                .and_then(|caps| caps.effective_default_initial_window())
        } else {
            None
        };
        let draft = make_draft(
            &effective_rule,
            provider,
            &entry.target_key,
            entry.display_name.as_deref(),
            entry.target_handle.as_deref(),
            default_window,
        )?;
        publication::Entity::insert(publication::ActiveModel {
            batch_id: Set(batch.batch_id.to_string()),
            target: Set(target),
            account_id: Set(owner.clone()),
            collection: Set(batch.collection.clone()),
            workspace_id: Set(rule.workspace_id.clone()),
            draft: Set(encode(&draft)?),
            finished: Set(false),
        })
        .exec_without_returning(tx)
        .await?;
    }
    Ok((Some(rule), pause_candidates))
}

fn make_draft(
    rule: &PublicationRule,
    provider: &str,
    target: &str,
    display_name: Option<&str>,
    target_handle: Option<&str>,
    default_initial_window: Option<trove_core::library::catalog::SubscriptionInitialWindow>,
) -> Result<SubscriptionDraft> {
    let mut config = rule.subscription.clone();
    if config.initial_window.is_none() {
        config.initial_window = default_initial_window;
    }
    let build = |title: String| SubscriptionDraft {
        kind: rule.kind,
        title,
        external_id: ExternalId {
            namespace: rule.identity_namespace.clone(),
            value: target.into(),
        },
        source_provider: provider.into(),
        config: config.clone(),
    };
    for candidate in [display_name, target_handle].into_iter().flatten() {
        let trimmed = candidate.trim();
        if !trimmed.is_empty() {
            let draft = build(trimmed.to_owned());
            if draft.validate().is_ok() {
                return Ok(draft);
            }
        }
    }
    let draft = build(target.replace('/', " "));
    draft
        .validate()
        .map_err(|error| Error::Catalog(std::sync::Arc::new(error)))?;
    Ok(draft)
}
