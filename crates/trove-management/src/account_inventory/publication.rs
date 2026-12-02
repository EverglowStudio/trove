//! Account-owned rules enqueue public collection intents alongside private reconciliation.
use super::{
    schema::{association, publication, rule},
    *,
};
use crate::{ManagementStore, store::finish};
use sea_orm::{
    ActiveModelTrait, ColumnTrait, ConnectionTrait, DatabaseTransaction, EntityTrait,
    IntoActiveModel, QueryFilter, QueryOrder, QuerySelect, Set, sea_query::OnConflict,
};
use std::collections::BTreeMap;
use tokio_util::sync::CancellationToken;
use trove_core::library::catalog::{ExternalId, SubscriptionDraft};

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
        make_draft(
            &rule,
            &access.provider.provider_id,
            "inventory-rule-validation",
        )?;
        for target in rule.include_targets.iter().chain(&rule.exclude_targets) {
            make_draft(&rule, &access.provider.provider_id, target)?;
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
            let revision = expected_revision.checked_add(1).ok_or(Error::Capacity)?;
            let next_pull_at_ms = if rule.enabled && rule.pull.is_some() {
                Some(crate::external::facts::now_ms()?)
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

    pub(crate) async fn publish_inventory(
        &self,
        batch_id: Uuid,
        cancelled: &CancellationToken,
    ) -> Result<()> {
        let batch = batch_id.to_string();
        let mut initialized = std::collections::BTreeSet::new();
        loop {
            let pending = publication::Entity::find()
                .filter(publication::Column::BatchId.eq(&batch))
                .filter(publication::Column::Finished.eq(false))
                .order_by_asc(publication::Column::Target)
                .limit(32)
                .all(&self.connection)
                .await?;
            if pending.is_empty() {
                return Ok(());
            }
            for row in pending {
                if cancelled.is_cancelled() {
                    return Err(Error::Closed);
                }
                let draft: SubscriptionDraft = decode(&row.draft)?;
                let library = self.library(&row.workspace_id)?;
                let initialize = initialized.insert(row.workspace_id.clone());
                // The intent and its draft are pinned by the private transaction.
                let command =
                    p::digest(&("trove.inventory.ensure.v1", &batch, &row.target))?.to_hex();
                // Keep the nested Catalog command off the reconciliation task's
                // polling stack, and join it before acknowledging this row.
                let item = tokio::spawn(async move {
                    let catalog = library.catalog();
                    if initialize {
                        Box::pin(catalog.initialize())
                            .await
                            .map_err(|error| Error::Catalog(std::sync::Arc::new(error)))?;
                    }
                    Box::pin(catalog.ensure_subscription(command, draft))
                        .await
                        .map_err(|error| Error::Catalog(std::sync::Arc::new(error)))
                })
                .await??;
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
                    let mut current = row.into_active_model();
                    current.finished = Set(true);
                    current.update(&tx).await?;
                    Ok(())
                }
                .await;
                finish(tx, result).await?;
                self.schedule_changed.notify_one();
            }
        }
    }
}

pub(super) async fn prepare_publication<'a>(
    tx: &DatabaseTransaction,
    batch: &BatchReceipt,
    provider: &str,
    observed: impl Iterator<Item = &'a p::InventoryObservation>,
) -> Result<()> {
    let rule = read_rule(tx, batch.account_id, &batch.collection).await?;
    if rule.as_ref().map_or(0, |rule| rule.revision) != batch.rule_revision {
        return Err(Error::Conflict);
    }
    let Some(rule) = rule.map(|rule| rule.rule).filter(|rule| rule.enabled) else {
        return Ok(());
    };
    let owner = batch.account_id.to_string();
    let mut desired = BTreeMap::new();
    for observation in observed {
        let target = observation.target();
        let selected = (rule.include_targets.is_empty()
            || rule.include_targets.contains(&target.key))
            && !rule.exclude_targets.contains(&target.key);
        let paid = matches!(observation, p::InventoryObservation::Membership { membership } if membership.paid == Some(true));
        if selected && (!rule.paid_only || paid) {
            let key = p::digest(&(
                &rule.workspace_id,
                &rule.identity_namespace,
                rule.kind,
                target,
            ))?
            .to_hex();
            desired.entry(key).or_insert(&target.key);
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
    let mirror = batch.complete && rule.mode == ReconciliationMode::Mirror;
    for row in previous {
        if desired.remove(&row.target).is_none() && mirror && rule.workspace_id == row.workspace_id
        {
            // Remove only the link owned by this rule. Content, the Catalog
            // intent, and other accounts' links have independent lifecycles.
            association::Entity::delete_by_id((
                owner.clone(),
                batch.collection.clone(),
                row.target,
            ))
            .exec(tx)
            .await?;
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
    for (target, key) in desired {
        let draft = make_draft(&rule, provider, key)?;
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
    Ok(())
}

fn make_draft(rule: &PublicationRule, provider: &str, target: &str) -> Result<SubscriptionDraft> {
    let draft = SubscriptionDraft {
        kind: rule.kind,
        title: target.replace('/', " "),
        external_id: ExternalId {
            namespace: rule.identity_namespace.clone(),
            value: target.into(),
        },
        source_provider: provider.into(),
        config: rule.subscription.clone(),
    };
    draft
        .validate()
        .map_err(|error| Error::Catalog(std::sync::Arc::new(error)))?;
    Ok(draft)
}
