use super::super::PlacementSnapshot;
use super::*;
use crate::{Error, store};
use sea_orm::{ActiveModelTrait, EntityTrait, IntoActiveModel, Set};

impl ManagementStore {
    /// CAS update on one of at most eight slots of the original file binding.
    /// Successful results and the first error survive a later target failure.
    pub async fn record_save(
        &self,
        request: &RetentionRequest,
        expected: &SaveTargetState,
        next: SaveTargetState,
    ) -> Result<PlacementSnapshot> {
        request.validate()?;
        expected.validate(request)?;
        next.validate(request)?;
        let key = &request.artifact.key;
        if key.execution_node_id != self.node_id
            || expected.node_id != next.node_id
            || expected.request_digest.is_some() && expected.request_digest != next.request_digest
            || expected.first_error.is_some() && expected.first_error != next.first_error
            || expected.receipt.is_some() && next.receipt.is_none()
            || !matches!(
                (expected.state, next.state),
                (_, SaveState::Ensuring)
                    | (
                        SaveState::Ensuring,
                        SaveState::Retained | SaveState::Failed | SaveState::Cancelled
                    )
            )
        {
            return Err(Error::Conflict);
        }
        if let (Some(old), Some(new)) = (&expected.receipt, &next.receipt)
            && new.retained_revision < old.retained_revision
        {
            return Err(Error::Conflict);
        }
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let row = store::entities::binding::Entity::find_by_id(key.job.command_id.clone())
                .one(&tx)
                .await?
                .ok_or(Error::NotFound)?;
            let mut binding: store::Binding = store::decode_binding(&row.payload)?;
            let old = binding.placement.as_ref().ok_or(Error::Conflict)?;
            old.validate_binding(&binding)?;
            if old.artifact() != Some(&request.artifact)
                || old.intent.save_node_ids != request.save_node_ids
            {
                return Err(Error::Conflict);
            }
            let mut updated = old.clone();
            let slot = updated
                .saves
                .iter_mut()
                .find(|v| v.node_id == request.target_node_id)
                .ok_or(Error::Conflict)?;
            if *slot == next {
                return Ok(updated);
            }
            if &*slot != expected {
                return Err(Error::Conflict);
            }
            *slot = next;
            updated.validate_binding(&binding)?;
            binding.placement = Some(updated.clone());
            let mut row = row.into_active_model();
            row.payload = Set(store::encode_binding(&binding)?);
            row.update(&tx).await?;
            Ok(updated)
        }
        .await;
        store::finish(tx, result).await
    }
}

/// Called by the combined strict binding validator; no I/O is performed.
pub(crate) fn validate_saves(snapshot: &PlacementSnapshot) -> Result<()> {
    for state in &snapshot.saves {
        if state.state == SaveState::Pending {
            if state.request_digest.is_some()
                || state.receipt.is_some()
                || state.first_error.is_some()
            {
                return Err(Error::Schema);
            }
            continue;
        }
        let artifact = snapshot.artifact().ok_or(Error::Schema)?;
        let digest = state.request_digest.as_ref().ok_or(Error::Schema)?;
        if digest.len() != 64
            || !digest
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(Error::Schema);
        }
        if let Some(receipt) = &state.receipt {
            let request = RetentionRequest {
                artifact: artifact.clone(),
                save_node_ids: snapshot.intent.save_node_ids.clone(),
                target_node_id: state.node_id.clone(),
                space_epoch: receipt.space_epoch.clone(),
            };
            state.validate(&request)?;
        } else if state.state == SaveState::Retained {
            return Err(Error::Schema);
        }
        if matches!(state.state, SaveState::Failed | SaveState::Cancelled)
            && state.first_error.is_none()
        {
            return Err(Error::Schema);
        }
    }
    Ok(())
}
