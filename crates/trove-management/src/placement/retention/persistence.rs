use super::{
    schema::{self, row},
    validation::encode,
    *,
};
use crate::{Error, store};
use sea_orm::{
    ActiveModelTrait, ColumnTrait, ConnectionTrait, DatabaseTransaction, EntityTrait,
    IntoActiveModel, PaginatorTrait, QueryFilter, QuerySelect, Set,
};

impl ManagementStore {
    /// A read of historical facts only; no network or disk admission is implied.
    pub async fn retention(&self, key: &RetentionKey) -> Result<RetentionRecord> {
        self.retention_connection(&self.connection, key).await
    }

    /// Exact historical intent on the caller's transaction, without starting
    /// another transaction or acquiring lifecycle/native guards in a SQL lock.
    pub async fn retention_in_transaction(
        &self,
        tx: &DatabaseTransaction,
        key: &RetentionKey,
    ) -> Result<RetentionRecord> {
        self.retention_connection(tx, key).await
    }

    async fn retention_connection(
        &self,
        connection: &impl ConnectionTrait,
        key: &RetentionKey,
    ) -> Result<RetentionRecord> {
        if key.target_node_id != self.node_id {
            return Err(Error::Conflict);
        }
        schema::decode(
            row::Entity::find_by_id(key.storage_key()?)
                .one(connection)
                .await?
                .ok_or(Error::NotFound)?,
        )
    }

    /// Every persisted intent protects this exact local object, including failed
    /// or interrupted receives. C never revokes or deletes retention obligations.
    pub async fn retains_hash(&self, hash: &str) -> Result<bool> {
        Ok(self
            .first_retention_connection(&self.connection, hash)
            .await?
            .is_some())
    }

    /// Every phase protects the local output. None covers only this indexed
    /// table/node lookup, not all file obligations or permission to release.
    pub async fn first_retention_in_transaction(
        &self,
        tx: &DatabaseTransaction,
        hash: &str,
    ) -> Result<Option<RetentionRecord>> {
        self.first_retention_connection(tx, hash).await
    }

    async fn first_retention_connection(
        &self,
        connection: &impl ConnectionTrait,
        hash: &str,
    ) -> Result<Option<RetentionRecord>> {
        store::binding_projection::check_hash(hash)?;
        row::Entity::find()
            .filter(row::Column::Hash.eq(hash))
            .filter(row::Column::NodeId.eq(&self.node_id))
            .limit(1)
            .one(connection)
            .await?
            .map(schema::decode)
            .transpose()
    }

    /// Idempotent durable intent precedes Pair, CAS, and transfer work.
    pub async fn ensure_retention_intent(
        &self,
        request: RetentionRequest,
    ) -> Result<RetentionRecord> {
        request.validate()?;
        if request.target_node_id != self.node_id {
            return Err(Error::Conflict);
        }
        let key = request.key().storage_key()?;
        let digest = request.digest()?;
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            if let Some(old) = row::Entity::find_by_id(key.clone()).one(&tx).await? {
                let old = schema::decode(old)?;
                if old.request != request || old.request_digest != digest {
                    return Err(Error::Conflict);
                }
                return Ok(old);
            }
            if row::Entity::find().count(&tx).await? >= u64::from(weft_storage::jobs::MAX_JOBS) {
                return Err(Error::Capacity);
            }
            let record = RetentionRecord {
                request,
                request_digest: digest,
                revision: 1,
                phase: RetentionPhase::Intent,
                retained: None,
                first_error: None,
            };
            row::ActiveModel {
                key: Set(key),
                node_id: Set(self.node_id.clone()),
                hash: Set(record.request.artifact.output.file.hash.clone()),
                size: Set(record.request.artifact.output.file.size as i64),
                revision: Set(1),
                payload: Set(encode(&record)?),
            }
            .insert(&tx)
            .await?;
            Ok(record)
        }
        .await;
        store::finish(tx, result).await
    }

    /// Trusted host receiver boundary, after all started I/O has settled.
    /// Retained additionally locks and checks the exact Item/fence on this SQL
    /// transaction; callers keep the verified reader alive through this commit.
    pub async fn record_retention(
        &self,
        expected: &RetentionRecord,
        phase: RetentionPhase,
        failure: Option<RetentionFailure>,
    ) -> Result<RetentionRecord> {
        expected.validate()?;
        if expected.request.target_node_id != self.node_id {
            return Err(Error::Conflict);
        }
        if failure.is_some() != matches!(phase, RetentionPhase::Failed | RetentionPhase::Cancelled)
            || !transition(expected.phase, phase)
        {
            return Err(Error::Conflict);
        }
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let row = row::Entity::find_by_id(expected.request.key().storage_key()?)
                .one(&tx)
                .await?
                .ok_or(Error::NotFound)?;
            let current = schema::decode(row.clone())?;
            if &current != expected {
                return Err(Error::Conflict);
            }
            let mut next = current;
            next.revision = next
                .revision
                .checked_add(1)
                .filter(|v| *v <= i64::MAX as u64)
                .ok_or(Error::Capacity)?;
            next.phase = phase;
            if next.first_error.is_none() {
                next.first_error = failure;
            }
            if phase == RetentionPhase::Retained {
                let applied = super::projection::require(&tx, &next.request).await?;
                next.retained = Some(RetentionReceipt {
                    key: next.request.key(),
                    request_digest: next.request_digest.clone(),
                    retained_revision: next.revision,
                    item_id: next.request.artifact.output.item_id.clone(),
                    file: next.request.artifact.output.file.clone(),
                    space_epoch: next.request.space_epoch.clone(),
                    applied,
                });
            }
            next.validate()?;
            let mut row = row.into_active_model();
            row.revision = Set(next.revision as i64);
            row.payload = Set(encode(&next)?);
            row.update(&tx).await?;
            Ok(next)
        }
        .await;
        store::finish(tx, result).await
    }
}

fn transition(old: RetentionPhase, new: RetentionPhase) -> bool {
    use RetentionPhase::*;
    matches!(
        (old, new),
        (_, Receiving)
            | (Receiving, Verifying)
            | (Verifying, Retained)
            | (Receiving | Verifying, Failed | Cancelled)
    )
}
