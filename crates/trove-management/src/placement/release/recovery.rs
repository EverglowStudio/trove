//! Bounded lookup of original Prepared bindings, never a CAS directory scan.
#[cfg(test)]
mod contracts;
#[cfg(test)]
mod fixture;
mod held;

pub use held::{PreparedRecovery, PreparedRecoveryTransaction, RecoveryOutcome};

use super::*;
use crate::store::{self, binding_projection, entities::binding};
use sea_orm::{ColumnTrait, EntityTrait, QueryFilter, QueryOrder, QuerySelect};

impl ManagementStore {
    /// Boot assembly must call this before normal CAS/metadata admission. A
    /// nonempty result must pass current held recovery before Owner startup;
    /// an empty result is not a proof of metadata/CAS coverage.
    pub async fn prepared_releases(
        &self,
        limit: u32,
        _file_use: &FileUse,
    ) -> Result<Vec<PlacementSnapshot>> {
        if !(1..=OBLIGATION_LIMIT).contains(&limit) {
            return Err(Error::Invalid("prepared release bound must be 1..=128"));
        }
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let rows = binding::Entity::find()
                .filter(binding::Column::ReleasePhase.eq("prepared"))
                .order_by_asc(binding::Column::CommandId)
                .limit(u64::from(limit) + 1)
                .all(&tx)
                .await?;
            if rows.len() > limit as usize {
                return Err(Error::Capacity);
            }
            let mut values = Vec::with_capacity(rows.len());
            for row in rows {
                let value = binding_projection::decode(&row)?;
                let placement = value.placement.ok_or(Error::Schema)?;
                if placement.intent.key.execution_node_id != self.node_id
                    || !matches!(&placement.release, ReleaseState::Prepared(_))
                {
                    return Err(Error::Schema);
                }
                values.push(placement);
            }
            Ok(values)
        }
        .await;
        store::finish(tx, result).await
    }
}
