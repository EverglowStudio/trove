use super::{PlacementKey, PlacementSnapshot, PublishedFile};
use crate::{
    Error, ManagementStore, Result,
    store::{CaptureWriteback, binding_projection, entities::binding},
};
use sea_orm::{
    ColumnTrait, DatabaseTransaction, EntityTrait, QueryFilter, QueryOrder, QuerySelect,
};

/// Both roles remain obligations, including Fixed and identical file hashes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PlacementFileRole {
    Original,
    Output,
}

/// One persisted role, not a release authorization or a complete coverage proof.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PlacementFileObligation {
    pub key: PlacementKey,
    pub placement_digest: String,
    pub role: PlacementFileRole,
    pub file: PublishedFile,
}

impl ManagementStore {
    /// Read the exact binding on the caller's transaction. The caller owns the
    /// lifecycle fence and settlement; this method opens no pool or transaction.
    pub async fn placement_in_transaction(
        &self,
        tx: &DatabaseTransaction,
        key: &PlacementKey,
    ) -> Result<PlacementSnapshot> {
        key.validate()?;
        if key.execution_node_id != self.node_id {
            return Err(Error::Conflict);
        }
        let binding = self.binding_connection(tx, &key.job.command_id).await?;
        let placement = binding.placement.ok_or(Error::Conflict)?;
        if &placement.intent.key != key {
            return Err(Error::Conflict);
        }
        Ok(placement)
    }

    /// Every indexed match for this role/hash across all binding scopes in the
    /// caller's transaction, ordered by command_id. No role or phase is exempt.
    ///
    /// A limit outside 1..=128 is Invalid. The query fetches at most limit + 1
    /// rows; any overflow is Capacity, before payload decoding. Otherwise every
    /// row is fully decoded or the whole call fails. Success is never a partial
    /// page. Even an empty result is not a release or global coverage proof.
    pub async fn placement_file_obligations_in_transaction(
        &self,
        tx: &DatabaseTransaction,
        hash: &str,
        role: PlacementFileRole,
        limit: u32,
    ) -> Result<Vec<PlacementFileObligation>> {
        binding_projection::check_hash(hash)?;
        if !(1..=128).contains(&limit) {
            return Err(Error::Invalid("file obligation limit must be 1..=128"));
        }
        let column = match role {
            PlacementFileRole::Original => binding::Column::OriginalHash,
            PlacementFileRole::Output => binding::Column::OutputHash,
        };
        let rows = binding::Entity::find()
            .filter(column.eq(hash))
            .filter(
                sea_orm::Condition::any()
                    .add(binding::Column::ReleasePhase.is_null())
                    .add(binding::Column::ReleasePhase.ne(CaptureWriteback::PENDING)),
            )
            .order_by_asc(binding::Column::CommandId)
            .limit(u64::from(limit) + 1)
            .all(tx)
            .await?;
        if rows.len() > limit as usize {
            return Err(Error::Capacity);
        }
        let mut obligations = Vec::with_capacity(rows.len());
        for row in rows {
            let binding = binding_projection::decode(&row)?;
            let placement = binding.placement.ok_or(Error::Schema)?;
            if placement.intent.key.execution_node_id != self.node_id {
                return Err(Error::Conflict);
            }
            let file = binding_projection::file(&placement, role).ok_or(Error::Schema)?;
            if file.file.hash != hash {
                return Err(Error::Schema);
            }
            obligations.push(PlacementFileObligation {
                key: placement.intent.key.clone(),
                placement_digest: placement.placement_digest.clone(),
                role,
                file: file.clone(),
            });
        }
        Ok(obligations)
    }
}
