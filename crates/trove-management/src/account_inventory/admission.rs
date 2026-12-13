//! Subscription eligibility belongs to the current inventory, independent of publication links.
use super::{
    schema::{batch, observation, rule, scope},
    *,
};
use crate::{
    ManagementStore,
    api::Start,
    store::{Binding, entities::record, finish, records},
};
use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseTransaction, DbBackend, EntityTrait, QueryFilter,
    QueryOrder, QuerySelect,
    sea_query::{Alias, Expr, ExprTrait, Func},
};
use std::{collections::BTreeMap, sync::Mutex};
use trove_core::library::catalog::{SubscriptionDraft, SubscriptionItem};
use weft_ingest::jobs::SubmitJob;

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
                *end = std::cmp::max(*end, expiry);
            }
        }
        Ok(snapshot)
    }
}

fn json_field(db: &impl ConnectionTrait, bytes: Expr, name: &'static str) -> Expr {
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

// Only Apply and verified membership updates advance the scope. A partial
// Apply can leave old rows present. Check the latest Apply for this scope,
// even if other accounts have since accumulated many more receipts.
pub(super) async fn complete_inventory(
    tx: &impl ConnectionTrait,
    owner: &str,
    collection: &str,
    provider: &str,
) -> Result<bool> {
    let field = |name| json_field(tx, Expr::col(batch::Column::Receipt), name);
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
    /// The provider and target are frozen with the ingest request. Only the
    /// immutable identity namespace and kind come from the Catalog item.
    pub(crate) async fn inventory_allows_local_command_in(
        &self,
        tx: &DatabaseTransaction,
        item: &SubscriptionItem,
        request: &SubmitJob,
        start: &Start,
    ) -> Result<bool> {
        if request.source != item.subscription.external_id.value
            || request.plugin_id != item.subscription.source_provider
            || request.key.command_id != start.command_id
            || request.target_node != self.node_id
        {
            return Ok(false);
        }
        let Some(owner) = start.account_id.as_deref() else {
            return Ok(true);
        };
        let mut frozen = item.subscription.clone();
        frozen.config.account_ref.clone_from(&start.account_id);
        frozen.config.execution_node_id.clone_from(&self.node_id);
        let workspace = &request.space.workspace_id;
        if self
            .inventory_allows_subscription_in(tx, workspace, &frozen, self.now_ms())
            .await?
        {
            return Ok(true);
        }

        // Independent settlement pulls record the exact command atomically at
        // admission. A reservation for the same author cannot authorize a manual
        // or periodic occurrence. Narrow the lookup before decoding its proof.
        let field = |name| json_field(tx, Expr::col(record::Column::Payload), name);
        let Some(row) = record::Entity::find()
            .filter(record::Column::Kind.eq(records::KIND_INVENTORY_AUTO_CANCEL))
            .filter(record::Column::Workspace.eq(""))
            .filter(record::Column::Provider.eq(&request.plugin_id))
            .filter(field("subscription_item_id").eq(&item.item_id))
            .filter(field("pull_command_ids").like(format!("%\"{}\"%", start.command_id)))
            .one(tx)
            .await?
        else {
            return Ok(false);
        };
        let reservation: records::InventoryAutoCancelReservation = decode(&row.payload)?;
        reservation.validate()?;
        Ok(reservation.state == records::AutoCancelState::Pulling
            && reservation.workspace_id == *workspace
            && reservation.provider_id == request.plugin_id
            && reservation.account_id == owner
            && reservation.target_key == request.source
            && reservation.subscription_item_id.as_ref() == Some(&item.item_id)
            && reservation.expected_config_revision == Some(item.revision)
            && reservation.frozen_execution_node_id.as_ref() == Some(&self.node_id)
            && reservation.pull_command_ids.contains(&start.command_id))
    }

    pub(crate) async fn inventory_allows_local_claim(
        &self,
        binding: &Binding,
        start: &Start,
    ) -> Result<bool> {
        if start.account_id.is_none() {
            return Ok(true);
        }
        let library = self.library(&binding.request.space.workspace_id)?;
        let item = match library
            .catalog()
            .subscription(binding.source_id.clone())
            .await
        {
            Ok(item) => item,
            Err(error) if error.code == connectrpc::ErrorCode::NotFound => return Ok(false),
            Err(error) => return Err(Error::Catalog(std::sync::Arc::new(error))),
        };
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            self.inventory_allows_local_command_in(&tx, &item, &binding.request, start)
                .await
        }
        .await;
        finish(tx, result).await
    }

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
