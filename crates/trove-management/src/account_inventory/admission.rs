//! Subscription eligibility belongs to the current inventory, independent of publication links.
use super::{
    schema::{batch, observation, rule, scope},
    *,
};
use crate::ManagementStore;
use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseTransaction, DbBackend, EntityTrait, QueryFilter,
    QueryOrder, QuerySelect,
};
use std::{collections::BTreeMap, sync::Mutex};
use trove_core::library::catalog::SubscriptionDraft;

impl PublicationRule {
    pub(super) fn selects(&self, target: &str) -> bool {
        (self.include_targets.is_empty() || self.include_targets.contains(target))
            && !self.exclude_targets.contains(target)
    }
}

pub(super) fn paid_until(value: &p::InventoryObservation) -> Option<i64> {
    match value {
        p::InventoryObservation::Membership { membership }
            if membership.paid == Some(true) && membership.state == p::MembershipState::Active =>
        {
            Some(membership.expires_at_ms.unwrap_or(i64::MAX))
        }
        _ => None,
    }
}

// The scope revision advances on every Apply and verified membership update.
// Keep one compact index per scope so a scheduler pass reads each inventory once.
#[derive(Default)]
pub(crate) struct PaidInventory(Mutex<BTreeMap<(String, String), Snapshot>>);

#[derive(Default)]
struct Snapshot {
    revision: i64,
    until: BTreeMap<String, i64>,
}

impl Snapshot {
    fn allows(&self, rule: &PublicationRule, target: &str, now: i64) -> bool {
        rule.selects(target) && self.until.get(target).is_some_and(|end| *end > now)
    }

    async fn load(
        tx: &DatabaseTransaction,
        owner: &str,
        collection: &str,
        provider: &str,
        revision: i64,
    ) -> Result<Self> {
        let mut snapshot = Self {
            revision,
            ..Default::default()
        };
        if !complete_inventory(tx, owner, collection, provider).await? {
            return Ok(snapshot);
        }
        let rows = observation::Entity::find()
            .filter(observation::Column::AccountId.eq(owner))
            .filter(observation::Column::Collection.eq(collection))
            .filter(observation::Column::Present.eq(true))
            .limit(MAX_INVENTORY_ROWS as u64 + 1)
            .all(tx)
            .await?;
        if rows.len() > MAX_INVENTORY_ROWS {
            return Err(Error::Capacity);
        }
        for row in super::attributes::observations(tx, rows)
            .await?
            .into_values()
        {
            if let Some(expiry) = paid_until(&row.value) {
                let end = snapshot
                    .until
                    .entry(row.value.target().key.clone())
                    .or_insert(expiry);
                *end = (*end).max(expiry);
            }
        }
        Ok(snapshot)
    }
}

// Only Apply and verified membership updates advance the scope. A partial
// Apply can leave old rows present. Check the latest Apply for this scope,
// even if other accounts have since accumulated many more receipts.
pub(super) async fn complete_inventory(
    tx: &impl ConnectionTrait,
    owner: &str,
    collection: &str,
    provider: &str,
) -> Result<bool> {
    use sea_orm::sea_query::{Alias, Expr, ExprTrait, Func};
    let field = |name: &'static str| {
        let receipt = Expr::col(batch::Column::Receipt);
        if tx.get_database_backend() == DbBackend::Sqlite {
            Expr::from(
                Func::cust(Alias::new("json_extract"))
                    .arg(receipt.cast_as(Alias::new("text")))
                    .arg(Expr::val(format!("$.{name}"))),
            )
        } else {
            let text = Func::cust(Alias::new("convert_from"))
                .arg(receipt)
                .arg(Expr::val("UTF8"));
            Expr::from(
                Func::cust(Alias::new("json_extract_path_text"))
                    .arg(Expr::from(text).cast_as(Alias::new("json")))
                    .arg(Expr::val(name)),
            )
        }
    };
    let latest = batch::Entity::find()
        .filter(batch::Column::ProviderId.eq(provider))
        .filter(batch::Column::Applied.eq(true))
        .filter(field("account_id").eq(owner))
        .filter(field("collection").eq(collection))
        .order_by_desc(field("applied_revision").cast_as(Alias::new("int8")))
        .one(tx)
        .await?;
    let Some(row) = latest else {
        return Ok(false);
    };
    Ok(decode::<BatchReceipt>(&row.receipt)?.complete)
}

impl ManagementStore {
    pub(crate) async fn inventory_allows_subscription_in(
        &self,
        tx: &DatabaseTransaction,
        workspace: &str,
        draft: &SubscriptionDraft,
        now: i64,
    ) -> Result<bool> {
        let Some(owner) = draft.config.account_ref.as_deref() else {
            return Ok(true);
        };
        if draft.config.execution_node_id != self.node_id {
            return Ok(true);
        }
        let rules = rule::Entity::find()
            .filter(rule::Column::AccountId.eq(owner))
            .limit(17)
            .all(tx)
            .await?;
        // The inventory descriptor supports up to sixteen collections.
        if rules.len() > 16 {
            return Err(Error::Capacity);
        }
        let mut restricted = false;
        for row in rules {
            let rule: PublicationRule = decode(&row.payload)?;
            if !rule.enabled
                || !rule.paid_only
                || rule.workspace_id != workspace
                || rule.kind != draft.kind
                || rule.identity_namespace != draft.external_id.namespace
                || rule.subscription.execution_node_id != draft.config.execution_node_id
                || rule.subscription.account_ref != draft.config.account_ref
            {
                continue;
            }
            if !restricted {
                let record = crate::store::read(tx, "account", owner).await?;
                let Some(crate::api::record::Value::Account(account)) = record.value else {
                    return Err(Error::Schema);
                };
                if account.provider != draft.source_provider {
                    return Ok(true);
                }
                restricted = true;
            }
            let key = (owner.to_owned(), row.collection);
            let Some(scope) = scope::Entity::find_by_id(key.clone()).one(tx).await? else {
                continue;
            };
            let target = &draft.external_id.value;
            let cache = &self.paid_inventory.0;
            let cached = cache
                .lock()
                .expect("paid inventory")
                .get(&key)
                .filter(|entry| entry.revision == scope.revision)
                .map(|entry| entry.allows(&rule, target, now));
            let allowed = if let Some(allowed) = cached {
                allowed
            } else {
                let index =
                    Snapshot::load(tx, owner, &key.1, &draft.source_provider, scope.revision)
                        .await?;
                let allowed = index.allows(&rule, target, now);
                let mut cache = cache.lock().expect("paid inventory");
                if cache.len() >= crate::store::MAX_PAGE as usize {
                    cache.clear();
                }
                cache.insert(key, index);
                allowed
            };
            if allowed {
                return Ok(true);
            }
        }
        Ok(!restricted)
    }
}
