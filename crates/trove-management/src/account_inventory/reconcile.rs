use super::{
    schema::{batch, observation, scope, staged},
    store::{account, release_renewed_memberships, verify_access},
    *,
};
use crate::{ManagementStore, store::finish};
use sea_orm::{
    ActiveModelTrait, ColumnTrait, ConnectionTrait, DatabaseTransaction, EntityTrait,
    IntoActiveModel, PaginatorTrait, QueryFilter, QueryOrder, QuerySelect, Set,
    sea_query::{Cond, Expr, ExprTrait, JoinType, OnConflict, Query},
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

pub(super) async fn list_inventory_in(
    tx: &DatabaseTransaction,
    account_id: Uuid,
    collection: &str,
    after: Option<&str>,
    limit: u32,
) -> Result<Observations> {
    collection_id(collection)?;
    if !(1..=super::MAX_RESULT_ROWS).contains(&limit) {
        return Err(Error::Invalid("inventory list page limit"));
    }
    let owner = account_id.to_string();
    let scope_revision = revision(tx, &owner, collection).await?;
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
    let mut raw = query.all(tx).await?;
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
        rows: super::attributes::observations(tx, raw)
            .await?
            .into_values()
            .collect(),
    })
}

// The scope key lives in the encoded receipt. Read one page of revision
// fences together without fetching rule payloads or account details.
async fn batch_scopes(
    tx: &DatabaseTransaction,
    keys: Cond,
) -> Result<BTreeMap<(String, String), sea_orm::QueryResult>> {
    use super::schema::rule;
    use crate::store::entities::record;

    let mut query = Query::select();
    query
        .columns([("s", "account_id"), ("s", "collection"), ("s", "revision")])
        .expr_as(Expr::col(("r", "revision")), "rule_revision")
        .column(("r", "pull_command"))
        .expr_as(Expr::col(("a", "revision")), "account_revision")
        .from_as(scope::Entity, "s")
        .join_as(
            JoinType::LeftJoin,
            rule::Entity,
            "r",
            Cond::all()
                .add(Expr::col(("s", "account_id")).equals(("r", "account_id")))
                .add(Expr::col(("s", "collection")).equals(("r", "collection"))),
        )
        .join_as(
            JoinType::LeftJoin,
            record::Entity,
            "a",
            Expr::col(("s", "account_id")).equals(("a", "id")),
        )
        .cond_where(keys);
    let mut scopes = BTreeMap::new();
    for row in tx.query_all(&query).await? {
        let key = (
            row.try_get("", "account_id")?,
            row.try_get("", "collection")?,
        );
        scopes.insert(key, row);
    }
    Ok(scopes)
}

impl ManagementStore {
    /// Read recovery owners in the same snapshot as effects and billing reviews.
    /// Keep every receipt intact for command replay, including superseded pulls.
    pub(crate) async fn inventory_batch_pins_in(
        tx: &DatabaseTransaction,
    ) -> Result<Vec<(String, String)>> {
        use std::collections::btree_map::Entry;

        let mut pins = Vec::new();
        let mut credentials = BTreeMap::new();
        let mut pages = batch::Entity::find()
            .filter(batch::Column::Applied.eq(false))
            .order_by_asc(batch::Column::Id)
            .paginate(tx, 32);
        while let Some(rows) = pages.fetch_and_next().await? {
            let mut batches = Vec::new();
            let mut keys = Cond::any();
            for row in rows {
                let receipt = batch_receipt(&row)?;
                let owner = receipt.account_id.to_string();
                keys = keys.add(
                    Cond::all()
                        .add(Expr::col(("s", "account_id")).eq(&owner))
                        .add(Expr::col(("s", "collection")).eq(&receipt.collection)),
                );
                batches.push((owner, row, receipt));
            }
            let scopes = batch_scopes(tx, keys).await?;
            for (owner, row, receipt) in batches {
                let key = (owner, receipt.collection);
                let scope = scopes.get(&key).ok_or(Error::Schema)?;
                let claim: Option<String> = scope.try_get("", "pull_command")?;
                // The scheduler waits for this artifact before settling a claim.
                if claim.as_deref() == Some(row.id.as_str()) {
                    pins.push((row.provider_id, receipt.artifact));
                    continue;
                }
                // Interrupted refreshes can still resume even if a later Apply
                // has invalidated their diff. Sealed ones can only be applied.
                let revision: i64 = scope.try_get("", "revision")?;
                let rule: Option<i64> = scope.try_get("", "rule_revision")?;
                if receipt.finished
                    && (receipt.diff.is_none()
                        || revision > sql_revision(receipt.base_revision)?
                        || rule.unwrap_or(0) > sql_revision(receipt.rule_revision)?)
                {
                    continue;
                }
                // Both restart and Apply require the original access revisions.
                // Temporary unavailability alone never releases a pin.
                let account: Option<i64> = scope.try_get("", "account_revision")?;
                if account.is_some_and(|v| v > row.account_revision) {
                    continue;
                }
                let revision = match credentials.entry(key.0) {
                    Entry::Occupied(entry) => *entry.get(),
                    Entry::Vacant(entry) => {
                        let key = crate::account_private::key(entry.key());
                        let metadata = weft_account_private::private_metadata_in(tx, &key).await?;
                        *entry.insert(sql_revision(metadata.revision)?)
                    }
                };
                if revision <= row.credential_revision {
                    pins.push((row.provider_id, receipt.artifact));
                }
            }
        }
        Ok(pins)
    }

    pub(crate) async fn begin_inventory(
        &self,
        id: Uuid,
        digest: p::Digest,
        access: &p::AccountAccess,
        collection: &str,
    ) -> Result<(BatchReceipt, bool)> {
        collection_id(collection)?;
        crate::store::text(&access.provider.artifact, 256)?;
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let id_string = id.to_string();
            if let Some(row) = batch::Entity::find_by_id(&id_string).one(&tx).await? {
                if row.digest != digest.to_hex() {
                    return Err(Error::Conflict);
                }
                let mut receipt = batch_receipt(&row)?;
                if receipt.finished {
                    return Ok((receipt, false));
                }
                verify_access(self, &tx, access).await?;
                check_batch_access(&row, &receipt, access)?;
                if receipt.collection != collection {
                    return Err(Error::Conflict);
                }
                // An interrupted pull has no proven snapshot. Read it again
                // under the original revision with the same command identity.
                staged::Entity::delete_many()
                    .filter(staged::Column::BatchId.eq(&id_string))
                    .exec(&tx)
                    .await?;
                receipt.pages = 0;
                receipt.observed = 0;
                let mut row = row.into_active_model();
                row.observed_at_ms = Set(self.now_ms());
                row.receipt = Set(encode(&receipt)?);
                row.update(&tx).await?;
                return Ok((receipt, true));
            }
            verify_access(self, &tx, access).await?;
            if batch::Entity::find()
                .filter(batch::Column::Applied.eq(false))
                .count(&tx)
                .await?
                >= MAX_BATCHES
            {
                return Err(Error::Capacity);
            }
            let owner = access.account.id.to_string();
            let base_revision = revision(&tx, &owner, collection).await?;
            if base_revision == 0 {
                scope::Entity::insert(scope::ActiveModel {
                    account_id: Set(owner),
                    collection: Set(collection.into()),
                    revision: Set(0),
                })
                .on_conflict(
                    OnConflict::columns([scope::Column::AccountId, scope::Column::Collection])
                        .do_nothing()
                        .to_owned(),
                )
                .exec_without_returning(&tx)
                .await?;
            }
            let receipt = BatchReceipt {
                batch_id: id,
                account_id: access.account.id,
                artifact: access.provider.artifact.clone(),
                collection: collection.into(),
                base_revision,
                rule_revision: super::publication::read_rule(&tx, access.account.id, collection)
                    .await?
                    .map_or(0, |rule| rule.revision),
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
                observed_at_ms: Set(self.now_ms()),
                applied: Set(false),
                receipt: Set(encode(&receipt)?),
            })
            .exec_without_returning(&tx)
            .await?;
            Ok((receipt, true))
        }
        .await;
        finish(tx, result).await
    }

    pub(crate) async fn staged_inventory_observations(
        &self,
        id: Uuid,
    ) -> Result<(String, BatchReceipt, Vec<p::InventoryObservation>)> {
        let row = batch::Entity::find_by_id(id.to_string())
            .one(&self.connection)
            .await?
            .ok_or(Error::NotFound)?;
        let receipt = batch_receipt(&row)?;
        let (_, staged) = read_staged(&self.connection, &receipt).await?;
        Ok((row.provider_id, receipt, staged.into_values().collect()))
    }

    pub(crate) async fn read_inventory_rule_opt(
        &self,
        account_id: Uuid,
        collection: &str,
    ) -> Result<Option<RuleReceipt>> {
        collection_id(collection)?;
        super::publication::read_rule(&self.connection, account_id, collection).await
    }

    pub(crate) async fn inventory_batch(&self, id: Uuid) -> Result<BatchReceipt> {
        self.inventory_batch_binding(id, None)
            .await?
            .map(|(_, receipt)| receipt)
            .ok_or(Error::NotFound)
    }

    pub(crate) async fn inventory_batch_binding(
        &self,
        id: Uuid,
        fingerprint: Option<p::Digest>,
    ) -> Result<Option<(String, BatchReceipt)>> {
        let Some(row) = batch::Entity::find_by_id(id.to_string())
            .one(&self.connection)
            .await?
        else {
            return Ok(None);
        };
        if fingerprint.is_some_and(|digest| row.digest != digest.to_hex()) {
            return Err(Error::Conflict);
        }
        let receipt = batch_receipt(&row)?;
        Ok(Some((row.provider_id, receipt)))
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
            check_batch_access(&row, &receipt, access)?;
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

    pub(crate) async fn missing_paid_memberships(
        &self,
        id: Uuid,
        access: &p::AccountAccess,
    ) -> Result<Vec<p::Membership>> {
        let tx = self.begin().await?;
        let result = async {
            let row = batch::Entity::find_by_id(id.to_string())
                .one(&tx)
                .await?
                .ok_or(Error::NotFound)?;
            let receipt = batch_receipt(&row)?;
            check_batch_access(&row, &receipt, access)?;
            let owner = receipt.account_id.to_string();
            let Some(rule) =
                super::publication::read_rule(&tx, receipt.account_id, &receipt.collection)
                    .await?
                    .filter(|r| r.rule.enabled && r.rule.paid_only)
            else {
                return Ok(Vec::new());
            };
            if receipt.finished
                || receipt.rule_revision != rule.revision
                || revision(&tx, &owner, &receipt.collection).await? != receipt.base_revision
            {
                return Err(Error::Conflict);
            }
            let (_, staged) = read_staged(&tx, &receipt).await?;
            let mut targets = std::collections::BTreeSet::new();
            let mut plans = std::collections::BTreeSet::new();
            for value in staged.values() {
                targets.insert(&value.target().key);
                if let p::InventoryObservation::Membership { membership } = value {
                    plans.insert(&membership.key.plan.key);
                }
            }
            let now = self.now_ms();
            let mut missing = Vec::new();
            for old in read_current(&tx, &owner, &receipt.collection)
                .await?
                .into_values()
            {
                if old.present
                    && super::admission::paid_until(&old.value).is_some_and(|end| end > now)
                    && let p::InventoryObservation::Membership { membership } = old.value
                    && rule.rule.selects(&membership.key.target.key)
                    && !targets.contains(&membership.key.target.key)
                    && !plans.contains(&membership.key.plan.key)
                {
                    missing.push(membership);
                }
            }
            Ok(missing)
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

    #[cfg(test)]
    pub(crate) async fn apply_inventory(&self, id: Uuid, base: u64) -> Result<BatchReceipt> {
        self.apply_inventory_with_metadata(id, base, None).await
    }

    pub(crate) async fn apply_inventory_with_metadata(
        &self,
        id: Uuid,
        base: u64,
        metadata: Option<&trove_core::library::views::ProviderManifestMetadata>,
    ) -> Result<BatchReceipt> {
        let now_ms = self.now_ms();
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
            let current_revision = recorded_revision(&tx, &owner, &receipt.collection).await?;
            if current_revision.unwrap_or(0) != base {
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
            let (active_rule, mirror_pause_candidates) =
                Box::pin(super::publication::prepare_publication(
                    &tx,
                    &receipt,
                    &row.provider_id,
                    metadata,
                    now_ms,
                    staged.values(),
                ))
                .await?;
            // Persist Mirror-pause and Auto-Cancel reservation intents atomically inside the
            // Apply SQL transaction so crashes or replays never drop pending side effects.
            for candidate in &mirror_pause_candidates {
                let effect_key = crate::store::records::pending_mirror_pause_key(
                    &candidate.workspace_id,
                    &candidate.item_id,
                    candidate.expected_config_revision,
                );
                crate::store::records::upsert_pending_effect_in(
                    &tx,
                    &crate::store::records::PendingInventoryEffect {
                        version: 1,
                        effect_key,
                        payload: crate::store::records::PendingInventoryEffectPayload::MirrorPause {
                            workspace_id: candidate.workspace_id.clone(),
                            provider_id: candidate.provider_id.clone(),
                            account_id: candidate.account_id.clone(),
                            item_id: candidate.item_id.clone(),
                            expected_config_revision: candidate.expected_config_revision,
                        },
                    },
                )
                .await?;
            }
            let auto_cancel_candidates = Box::pin(super::auto_cancel::reconcile_on_apply_in(
                &tx,
                &receipt,
                &row.provider_id,
                active_rule.as_ref(),
                &old,
                &staged,
                now_ms,
            ))
            .await?;
            for candidate in &auto_cancel_candidates {
                let account_str = candidate.account_id.to_string();
                let effect_key = crate::store::records::pending_auto_cancel_candidate_key(
                    &account_str,
                    &candidate.membership.key.target.key,
                    &candidate.membership.key.plan.key,
                    candidate.billing_cycle_at_ms,
                );
                crate::store::records::upsert_pending_effect_in(
                    &tx,
                    &crate::store::records::PendingInventoryEffect {
                        version: 1,
                        effect_key,
                        payload:
                            crate::store::records::PendingInventoryEffectPayload::AutoCancelCandidate {
                                workspace_id: candidate.workspace_id.clone(),
                                provider_id: row.provider_id.clone(),
                                artifact: receipt.artifact.clone(),
                                account_id: account_str,
                                collection: candidate.collection.clone(),
                                membership: candidate.membership.clone(),
                                billing_cycle_at_ms: candidate.billing_cycle_at_ms,
                                route: candidate.route.clone(),
                                reason_id: candidate.reason_id.clone(),
                            },
                    },
                )
                .await?;
            }
            if receipt.complete && current_revision.is_some() {
                let (account, _) = account(&tx, receipt.account_id).await?;
                Box::pin(release_renewed_memberships(&tx, &account, &staged)).await?;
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
            staged::Entity::delete_many()
                .filter(staged::Column::BatchId.eq(&row.id))
                .exec(&tx)
                .await?;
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
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            super::store::account(&tx, account_id).await?;
            list_inventory_in(&tx, account_id, collection, after.as_deref(), limit).await
        }
        .await;
        finish(tx, result).await
    }

    pub(crate) async fn preview_inventory(
        &self,
        id: Uuid,
        base: u64,
        after: Option<String>,
        limit: u32,
    ) -> Result<InventoryPreview> {
        if !(1..=super::MAX_RESULT_ROWS).contains(&limit)
            || after
                .as_ref()
                .is_some_and(|key| p::Digest::from_hex(key).is_err())
        {
            return Err(Error::Invalid("inventory preview page"));
        }
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let row = batch::Entity::find_by_id(id.to_string())
                .one(&tx)
                .await?
                .ok_or(Error::NotFound)?;
            let receipt = batch_receipt(&row)?;
            let owner = receipt.account_id.to_string();
            if !receipt.finished
                || receipt.base_revision != base
                || receipt.diff.is_none()
                || revision(&tx, &owner, &receipt.collection).await? != base
            {
                return Err(Error::Conflict);
            }
            let old = read_current(&tx, &owner, &receipt.collection).await?;
            let (_, staged) = read_staged(&tx, &receipt).await?;
            let identities: std::collections::BTreeSet<_> =
                old.keys().chain(staged.keys()).collect();
            let mut changes: Vec<_> = identities
                .into_iter()
                .filter(|key| after.as_ref().is_none_or(|after| *key > after))
                .filter_map(|key| {
                    let previous = old.get(key).filter(|row| row.present).map(|row| &row.value);
                    let observed = staged.get(key);
                    let kind = change_kind(previous, observed, receipt.complete)?;
                    Some(InventoryChange {
                        identity: key.clone(),
                        kind,
                        previous: previous.cloned(),
                        observed: observed.cloned(),
                    })
                })
                .take(limit as usize + 1)
                .collect();
            let next = if changes.len() > limit as usize {
                changes.pop();
                changes.last().map(|last| last.identity.clone())
            } else {
                None
            };
            Ok(InventoryPreview {
                batch_id: id,
                base_revision: base,
                changes,
                next,
            })
        }
        .await;
        finish(tx, result).await
    }
}

pub(super) async fn update_verified_membership(
    tx: &DatabaseTransaction,
    review: &BillingReview,
    now: i64,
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
    for row in rows {
        upsert_observation(tx, &owner, &row.collection, identity.clone(), &value, now).await?;
    }
    // A pull started before verification cannot prove a subsequent renewal,
    // even if the plan had no observation when that pull began.
    let scopes = scope::Entity::find()
        .filter(scope::Column::AccountId.eq(&owner))
        .all(tx)
        .await?;
    for row in scopes {
        let base = u64::try_from(row.revision).map_err(|_| Error::Schema)?;
        bump(tx, &owner, &row.collection, base).await?;
    }
    Ok(())
}

fn sql_revision(value: u64) -> Result<i64> {
    i64::try_from(value).map_err(|_| Error::Capacity)
}

async fn revision(db: &impl ConnectionTrait, owner: &str, collection: &str) -> Result<u64> {
    Ok(recorded_revision(db, owner, collection).await?.unwrap_or(0))
}

async fn recorded_revision(
    db: &impl ConnectionTrait,
    owner: &str,
    collection: &str,
) -> Result<Option<u64>> {
    scope::Entity::find_by_id((owner.to_owned(), collection.to_owned()))
        .one(db)
        .await?
        .map(|row| u64::try_from(row.revision).map_err(|_| Error::Schema))
        .transpose()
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

/// Only an unsealed, scheduler-owned attempt may be discarded. Explicit
/// refreshes keep their partial batch for a caller-controlled Apply.
pub(super) async fn discard_unfinished_pull(
    tx: &DatabaseTransaction,
    claim: &PullClaim,
) -> Result<()> {
    let id = claim.command_id.to_string();
    let Some(row) = batch::Entity::find_by_id(&id).one(tx).await? else {
        return Ok(());
    };
    let receipt = batch_receipt(&row)?;
    if receipt.finished
        || receipt.account_id != claim.account_id
        || receipt.collection != claim.collection
    {
        return Ok(());
    }
    staged::Entity::delete_many()
        .filter(staged::Column::BatchId.eq(&id))
        .exec(tx)
        .await?;
    batch::Entity::delete_by_id(id).exec(tx).await?;
    Ok(())
}

fn check_batch_access(
    row: &batch::Model,
    receipt: &BatchReceipt,
    access: &p::AccountAccess,
) -> Result<()> {
    if row.provider_id != access.provider.provider_id
        || receipt.artifact != access.provider.artifact
        || receipt.account_id != access.account.id
        || row.account_revision != sql_revision(access.account.revision)?
        || row.credential_revision != sql_revision(access.credential_revision)?
    {
        return Err(Error::Conflict);
    }
    Ok(())
}

fn batch_receipt(row: &batch::Model) -> Result<BatchReceipt> {
    let receipt: BatchReceipt = decode(&row.receipt)?;
    if receipt.batch_id.to_string() != row.id
        || receipt.account_id.is_nil()
        || crate::store::text(&receipt.artifact, 256).is_err()
        || collection_id(&receipt.collection).is_err()
        || row.account_revision <= 0
        || row.credential_revision <= 0
        || receipt.observed > MAX_INVENTORY_ROWS as u64
        || (receipt.complete && (!receipt.finished || receipt.failure.is_some()))
        || row.applied != receipt.applied_revision.is_some()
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
    update.applied = Set(receipt.applied_revision.is_some());
    update.receipt = Set(encode(receipt)?);
    update.update(tx).await?;
    Ok(())
}

type Inventory = BTreeMap<String, p::InventoryObservation>;

async fn read_staged(
    tx: &impl ConnectionTrait,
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
    super::attributes::observations(tx, rows).await
}

fn change_kind(
    previous: Option<&p::InventoryObservation>,
    observed: Option<&p::InventoryObservation>,
    complete: bool,
) -> Option<ChangeKind> {
    match (previous, observed) {
        (None, Some(_)) => Some(ChangeKind::Added),
        (Some(previous), Some(observed)) if previous != observed => Some(ChangeKind::Updated),
        (Some(_), None) if complete => Some(ChangeKind::Missing),
        _ => None,
    }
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
        match change_kind(
            old.get(id).filter(|old| old.present).map(|row| &row.value),
            Some(value),
            complete,
        ) {
            Some(ChangeKind::Added) => diff.added += 1,
            Some(ChangeKind::Updated) => diff.updated += 1,
            _ => {}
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

pub(super) async fn upsert_observation(
    tx: &DatabaseTransaction,
    owner: &str,
    collection: &str,
    identity: String,
    value: &p::InventoryObservation,
    now: i64,
) -> Result<()> {
    use observation::Column::*;
    let (subject, attributes) = super::attributes::write(value);
    observation::Entity::insert(observation::ActiveModel {
        account_id: Set(owner.to_owned()),
        collection: Set(collection.to_owned()),
        identity: Set(identity.clone()),
        target: Set(p::digest(value.target())?.to_hex()),
        present: Set(true),
        observed_at_ms: Set(now),
        subject: Set(encode(&subject)?),
    })
    .on_conflict(
        OnConflict::columns([AccountId, Collection, Identity])
            .update_columns([Target, Present, ObservedAtMs, Subject])
            .to_owned(),
    )
    .exec_without_returning(tx)
    .await?;
    super::attributes::replace(tx, owner, collection, &identity, attributes).await
}
