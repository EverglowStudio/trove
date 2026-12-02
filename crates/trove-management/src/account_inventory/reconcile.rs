use super::{
    schema::{batch, observation, scope, staged},
    store::verify_access,
    *,
};
use crate::{ManagementStore, store::finish};
use sea_orm::{
    ActiveModelTrait, ColumnTrait, ConnectionTrait, DatabaseTransaction, EntityTrait,
    IntoActiveModel, PaginatorTrait, QueryFilter, QueryOrder, QuerySelect, Set,
    sea_query::OnConflict,
};
use std::collections::BTreeMap;

pub(crate) fn collection_id(value: &str) -> Result<()> {
    if value.is_empty()
        || value.len() > 64
        || !value.bytes().all(|b| b.is_ascii_lowercase() || b == b'_')
    {
        return Err(Error::Invalid("inventory collection"));
    }
    Ok(())
}

impl ManagementStore {
    pub(crate) async fn begin_inventory(
        &self,
        id: Uuid,
        digest: p::Digest,
        access: &p::AccountAccess,
        collection: &str,
    ) -> Result<(BatchReceipt, bool)> {
        collection_id(collection)?;
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let id_string = id.to_string();
            if let Some(row) = batch::Entity::find_by_id(&id_string).one(&tx).await? {
                if row.digest != digest.to_hex() {
                    return Err(Error::Conflict);
                }
                return Ok((batch_receipt(&row)?, false));
            }
            verify_access(self, &tx, access).await?;
            if batch::Entity::find().count(&tx).await? >= MAX_BATCHES {
                return Err(Error::Capacity);
            }
            let receipt = BatchReceipt {
                batch_id: id,
                account_id: access.account.id,
                collection: collection.into(),
                base_revision: revision(&tx, &access.account.id.to_string(), collection).await?,
                pages: 0,
                observed: 0,
                complete: false,
                finished: false,
                failure: None,
                diff: None,
                applied_revision: None,
            };
            batch::Entity::insert(batch::ActiveModel {
                id: Set(id_string),
                digest: Set(digest.to_hex()),
                provider_id: Set(access.provider.provider_id.clone()),
                account_revision: Set(sql_revision(access.account.revision)?),
                credential_revision: Set(sql_revision(access.credential_revision)?),
                observed_at_ms: Set(crate::external::facts::now_ms()?),
                receipt: Set(encode(&receipt)?),
            })
            .exec_without_returning(&tx)
            .await?;
            Ok((receipt, true))
        }
        .await;
        finish(tx, result).await
    }

    pub(crate) async fn inventory_batch(&self, id: Uuid) -> Result<BatchReceipt> {
        let row = batch::Entity::find_by_id(id.to_string())
            .one(&self.connection)
            .await?
            .ok_or(Error::NotFound)?;
        batch_receipt(&row)
    }

    pub(crate) async fn stage_inventory_page(
        &self,
        id: Uuid,
        access: &p::AccountAccess,
        observations: Vec<p::InventoryObservation>,
    ) -> Result<()> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let row = batch::Entity::find_by_id(id.to_string())
                .one(&tx)
                .await?
                .ok_or(Error::NotFound)?;
            let mut receipt = batch_receipt(&row)?;
            if receipt.finished || receipt.pages >= MAX_INVENTORY_ROWS as u32 {
                return Err(Error::Conflict);
            }
            verify_access(self, &tx, access).await?;
            for value in observations {
                let identity = value.identity()?.to_hex();
                let payload = encode(&value)?;
                if let Some(old) = staged::Entity::find_by_id((row.id.clone(), identity.clone()))
                    .one(&tx)
                    .await?
                {
                    if old.payload != payload {
                        return Err(Error::Conflict);
                    }
                    continue;
                }
                receipt.observed += 1;
                if receipt.observed > MAX_INVENTORY_ROWS as u64 {
                    return Err(Error::Capacity);
                }
                staged::Entity::insert(staged::ActiveModel {
                    batch_id: Set(row.id.clone()),
                    identity: Set(identity),
                    payload: Set(payload),
                })
                .exec_without_returning(&tx)
                .await?;
            }
            receipt.pages += 1;
            save_batch(&tx, row, &receipt).await
        }
        .await;
        finish(tx, result).await
    }

    pub(crate) async fn seal_inventory(
        &self,
        id: Uuid,
        complete: bool,
        failure: Option<&str>,
    ) -> Result<BatchReceipt> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let row = batch::Entity::find_by_id(id.to_string())
                .one(&tx)
                .await?
                .ok_or(Error::NotFound)?;
            let mut receipt = batch_receipt(&row)?;
            if receipt.finished {
                return Ok(receipt);
            }
            let account_id = receipt.account_id.to_string();
            let current = revision(&tx, &account_id, &receipt.collection).await?;
            let (_, staged) = read_staged(&tx, &receipt).await?;
            let old = read_current(&tx, &account_id, &receipt.collection).await?;
            receipt.finished = true;
            receipt.complete = complete && failure.is_none() && receipt.pages > 0;
            receipt.failure = failure.map(str::to_owned);
            if current == receipt.base_revision {
                receipt.diff = Some(difference(&old, &staged, receipt.complete));
            }
            save_batch(&tx, row, &receipt).await?;
            Ok(receipt)
        }
        .await;
        finish(tx, result).await
    }

    pub(crate) async fn apply_inventory(&self, id: Uuid, base: u64) -> Result<BatchReceipt> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let row = batch::Entity::find_by_id(id.to_string())
                .one(&tx)
                .await?
                .ok_or(Error::NotFound)?;
            let mut receipt = batch_receipt(&row)?;
            let owner = receipt.account_id.to_string();
            if !receipt.finished || receipt.diff.is_none() || receipt.base_revision != base {
                return Err(Error::Conflict);
            }
            if receipt.applied_revision.is_some() {
                return Ok(receipt);
            }
            if revision(&tx, &owner, &receipt.collection).await? != base {
                return Err(Error::Conflict);
            }
            let credentials = self
                .credential_snapshot_in(&tx, &owner, &row.provider_id)
                .await?;
            if sql_revision(credentials.account_revision)? != row.account_revision
                || sql_revision(credentials.credential_revision)? != row.credential_revision
            {
                return Err(Error::Conflict);
            }
            let old = read_current(&tx, &owner, &receipt.collection).await?;
            let (identities, staged) = read_staged(&tx, &receipt).await?;
            if receipt.diff.as_ref() != Some(&difference(&old, &staged, receipt.complete)) {
                return Err(Error::Conflict);
            }
            let total = old.len() + staged.keys().filter(|key| !old.contains_key(*key)).count();
            if total > MAX_INVENTORY_ROWS {
                return Err(Error::Capacity);
            }
            for (key, observed) in staged {
                upsert_observation(
                    &tx,
                    &owner,
                    &receipt.collection,
                    key,
                    &observed,
                    row.observed_at_ms,
                )
                .await?;
            }
            if receipt.complete {
                for (key, old) in old {
                    if !identities.contains(&key) && old.present {
                        let mut update = observation::ActiveModel {
                            account_id: Set(owner.clone()),
                            collection: Set(receipt.collection.clone()),
                            identity: Set(key),
                            ..Default::default()
                        };
                        update.present = Set(false);
                        update.update(&tx).await?;
                    }
                }
            }
            receipt.applied_revision = Some(bump(&tx, &owner, &receipt.collection, base).await?);
            save_batch(&tx, row, &receipt).await?;
            Ok(receipt)
        }
        .await;
        finish(tx, result).await
    }

    pub(crate) async fn list_inventory(
        &self,
        account_id: Uuid,
        collection: &str,
        after: Option<String>,
        limit: u32,
    ) -> Result<Observations> {
        collection_id(collection)?;
        if !(1..=64).contains(&limit) {
            return Err(Error::Invalid("inventory list page limit"));
        }
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            super::store::account(&tx, account_id).await?;
            let owner = account_id.to_string();
            let scope_revision = revision(&tx, &owner, collection).await?;
            let mut query = observation::Entity::find()
                .filter(observation::Column::AccountId.eq(&owner))
                .filter(observation::Column::Collection.eq(collection))
                .order_by_asc(observation::Column::Identity)
                .limit(u64::from(limit) + 1);
            if let Some(after) = after {
                let (cursor_revision, identity) = after
                    .split_once(':')
                    .ok_or(Error::Invalid("inventory cursor"))?;
                if cursor_revision.parse::<u64>() != Ok(scope_revision)
                    || p::Digest::from_hex(identity).is_err()
                {
                    return Err(Error::Conflict);
                }
                query = query.filter(observation::Column::Identity.gt(identity));
            }
            let mut raw = query.all(&tx).await?;
            let next = if raw.len() > limit as usize {
                raw.pop();
                raw.last()
                    .map(|row| format!("{scope_revision}:{}", row.identity))
            } else {
                None
            };
            Ok(Observations {
                revision: scope_revision,
                next,
                rows: raw
                    .into_iter()
                    .map(observation_value)
                    .collect::<Result<_>>()?,
            })
        }
        .await;
        finish(tx, result).await
    }
}

pub(super) async fn update_verified_membership(
    tx: &DatabaseTransaction,
    review: &BillingReview,
) -> Result<()> {
    let owner = review.access.account.id.to_string();
    let value = p::InventoryObservation::Membership {
        membership: review.receipt.verified.clone().ok_or(Error::Schema)?,
    };
    let identity = value.identity()?.to_hex();
    let rows = observation::Entity::find()
        .filter(observation::Column::AccountId.eq(&owner))
        .filter(observation::Column::Identity.eq(&identity))
        .filter(observation::Column::Present.eq(true))
        .limit(17)
        .all(tx)
        .await?;
    if rows.len() > 16 {
        return Err(Error::Capacity);
    }
    let now = crate::external::facts::now_ms()?;
    for row in rows {
        upsert_observation(tx, &owner, &row.collection, identity.clone(), &value, now).await?;
        let base = revision(tx, &owner, &row.collection).await?;
        bump(tx, &owner, &row.collection, base).await?;
    }
    Ok(())
}

fn sql_revision(value: u64) -> Result<i64> {
    i64::try_from(value).map_err(|_| Error::Capacity)
}

async fn revision(db: &impl ConnectionTrait, owner: &str, collection: &str) -> Result<u64> {
    scope::Entity::find_by_id((owner.to_owned(), collection.to_owned()))
        .one(db)
        .await?
        .map_or(Ok(0), |row| {
            u64::try_from(row.revision).map_err(|_| Error::Schema)
        })
}

async fn bump(tx: &DatabaseTransaction, owner: &str, collection: &str, base: u64) -> Result<u64> {
    let next = base.checked_add(1).ok_or(Error::Capacity)?;
    scope::Entity::insert(scope::ActiveModel {
        account_id: Set(owner.to_owned()),
        collection: Set(collection.to_owned()),
        revision: Set(sql_revision(next)?),
    })
    .on_conflict(
        OnConflict::columns([scope::Column::AccountId, scope::Column::Collection])
            .update_column(scope::Column::Revision)
            .to_owned(),
    )
    .exec_without_returning(tx)
    .await?;
    Ok(next)
}

fn batch_receipt(row: &batch::Model) -> Result<BatchReceipt> {
    let receipt: BatchReceipt = decode(&row.receipt)?;
    if receipt.batch_id.to_string() != row.id
        || receipt.account_id.is_nil()
        || collection_id(&receipt.collection).is_err()
        || row.account_revision <= 0
        || row.credential_revision <= 0
        || receipt.observed > MAX_INVENTORY_ROWS as u64
        || (receipt.complete && (!receipt.finished || receipt.failure.is_some()))
    {
        return Err(Error::Schema);
    }
    Ok(receipt)
}

async fn save_batch(
    tx: &DatabaseTransaction,
    row: batch::Model,
    receipt: &BatchReceipt,
) -> Result<()> {
    let mut update = row.into_active_model();
    update.receipt = Set(encode(receipt)?);
    update.update(tx).await?;
    Ok(())
}

type Inventory = BTreeMap<String, p::InventoryObservation>;

async fn read_staged(
    tx: &DatabaseTransaction,
    receipt: &BatchReceipt,
) -> Result<(std::collections::BTreeSet<String>, Inventory)> {
    let rows = staged::Entity::find()
        .filter(staged::Column::BatchId.eq(receipt.batch_id.to_string()))
        .limit(MAX_INVENTORY_ROWS as u64 + 1)
        .all(tx)
        .await?;
    if rows.len() as u64 != receipt.observed {
        return Err(Error::Schema);
    }
    let values = rows
        .into_iter()
        .map(|row| {
            let value: p::InventoryObservation = decode(&row.payload)?;
            if value.identity()?.to_hex() != row.identity {
                return Err(Error::Schema);
            }
            Ok((row.identity, value))
        })
        .collect::<Result<Inventory>>()?;
    Ok((values.keys().cloned().collect(), values))
}

async fn read_current(
    tx: &DatabaseTransaction,
    owner: &str,
    collection: &str,
) -> Result<BTreeMap<String, Observation>> {
    let rows = observation::Entity::find()
        .filter(observation::Column::AccountId.eq(owner))
        .filter(observation::Column::Collection.eq(collection))
        .limit(MAX_INVENTORY_ROWS as u64 + 1)
        .all(tx)
        .await?;
    if rows.len() > MAX_INVENTORY_ROWS {
        return Err(Error::Capacity);
    }
    rows.into_iter()
        .map(|row| Ok((row.identity.clone(), observation_value(row)?)))
        .collect()
}

fn observation_value(row: observation::Model) -> Result<Observation> {
    let value: p::InventoryObservation = decode(&row.payload)?;
    if row.identity != value.identity()?.to_hex()
        || row.target != p::digest(value.target())?.to_hex()
    {
        return Err(Error::Schema);
    }
    Ok(Observation {
        value,
        present: row.present,
        observed_at_ms: row.observed_at_ms,
    })
}

fn difference(
    old: &BTreeMap<String, Observation>,
    observed: &Inventory,
    complete: bool,
) -> InventoryDiff {
    let mut diff = InventoryDiff {
        added: 0,
        updated: 0,
        missing: 0,
    };
    for (id, value) in observed {
        match old.get(id).filter(|old| old.present) {
            None => diff.added += 1,
            Some(old) if &old.value != value => diff.updated += 1,
            Some(_) => {}
        }
    }
    if complete {
        diff.missing = old
            .iter()
            .filter(|(id, old)| old.present && !observed.contains_key(*id))
            .count() as u64;
    }
    diff
}

async fn upsert_observation(
    tx: &DatabaseTransaction,
    owner: &str,
    collection: &str,
    identity: String,
    value: &p::InventoryObservation,
    now: i64,
) -> Result<()> {
    use observation::Column::*;
    let (renewal, expiry) = match value {
        p::InventoryObservation::Membership { membership } => {
            (membership.renews_at_ms, membership.expires_at_ms)
        }
        _ => (None, None),
    };
    observation::Entity::insert(observation::ActiveModel {
        account_id: Set(owner.to_owned()),
        collection: Set(collection.to_owned()),
        identity: Set(identity),
        target: Set(p::digest(value.target())?.to_hex()),
        present: Set(true),
        observed_at_ms: Set(now),
        renews_at_ms: Set(renewal),
        expires_at_ms: Set(expiry),
        payload: Set(encode(value)?),
    })
    .on_conflict(
        OnConflict::columns([AccountId, Collection, Identity])
            .update_columns([
                Target,
                Present,
                ObservedAtMs,
                RenewsAtMs,
                ExpiresAtMs,
                Payload,
            ])
            .to_owned(),
    )
    .exec_without_returning(tx)
    .await?;
    Ok(())
}
