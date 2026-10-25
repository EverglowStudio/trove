use super::*;
use crate::store::{self, Binding, binding_projection, entities::binding};
use sea_orm::{ActiveModelTrait, DatabaseTransaction, EntityTrait, IntoActiveModel};
use std::sync::Mutex;
use weft_core::files::{ExactFileState, ExactReleaseGuard, FileError, RemovedFile};
use weft_storage::items::{LocalFileFact, LocalFileStatus};

impl ManagementStore {
    pub async fn prepare_release(
        &self,
        expected: &PlacementSnapshot,
        record: ReleaseRecord,
        _file_use: &FileUse,
    ) -> Result<PlacementSnapshot> {
        record.validate(expected)?;
        if matches!(&expected.release, ReleaseState::Released(_)) {
            return Err(Error::Conflict);
        }
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let (row, mut binding) = self.release_binding(&tx, expected).await?;
            super::super::check_processing(&tx, expected).await?;
            let state = Store::item_state_in_transaction(&tx, record.output.space())
                .await
                .map_err(weft_storage::jobs::JobError::from)?;
            if state.epoch != record.space_epoch
                || !covers(&state.applied_version, &record.output.required_applied)
            {
                return Err(Error::Conflict);
            }
            let mut updated = expected.clone();
            updated.release = ReleaseState::Prepared(Box::new(record));
            binding.placement = Some(updated.clone());
            let mut row = row.into_active_model();
            binding_projection::set(&mut row, &binding)?;
            row.update(&tx).await?;
            Ok(updated)
        }
        .await;
        store::finish(tx, result).await
    }

    /// This failure checkpoint also requires the same CAS's shared admission.
    /// A failed gate acquisition is not permission to mutate metadata unlocked.
    pub async fn refuse_release(
        &self,
        expected: &PlacementSnapshot,
        reason: Refusal,
        _file_use: &FileUse,
    ) -> Result<()> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let (row, mut binding) = self.release_binding(&tx, expected).await?;
            let placement = binding.placement.as_mut().ok_or(Error::Schema)?;
            let ReleaseState::Prepared(record) = &mut placement.release else {
                return Err(Error::Conflict);
            };
            record.refuse(reason);
            let mut row = row.into_active_model();
            binding_projection::set(&mut row, &binding)?;
            row.update(&tx).await?;
            Ok(())
        }
        .await;
        store::finish(tx, result).await
    }

    /// Trusted same-Owner boundary. The live gate has already fully checked the
    /// current two names before any SQL lock. No actor, network or hash scan may
    /// run after this entry; only borrowed-tx writeback classification remains to do.
    pub async fn begin_exact_release(
        &self,
        platform: Arc<Store>,
        expected: &PlacementSnapshot,
        gate: ExactReleaseGuard,
    ) -> Result<ReleaseTransaction> {
        let ReleaseState::Prepared(record) = &expected.release else {
            return Err(Error::Conflict);
        };
        record.validate(expected)?;
        if gate.manifest() != &record.manifest() {
            return Err(Error::Conflict);
        }
        let tx = self.begin().await?;
        let checked = async {
            Self::lock(&tx).await?;
            let value = self.release_binding(&tx, expected).await?;
            super::super::check_processing(&tx, expected).await?;
            let state = Store::item_state_in_transaction(&tx, record.output.space())
                .await
                .map_err(weft_storage::jobs::JobError::from)?;
            if state.epoch != record.space_epoch
                || !covers(&state.applied_version, &record.output.required_applied)
            {
                return Err(Error::Conflict);
            }
            obligations::check(self, &tx, expected).await?;
            Ok(value)
        }
        .await;
        let (row, binding) = match checked {
            Ok(value) => value,
            Err(error) => {
                let result = store::finish(tx, Err(error)).await;
                drop(gate);
                return result;
            }
        };
        Ok(ReleaseTransaction {
            tx,
            row,
            binding,
            platform,
            gate: Arc::new(Mutex::new(gate)),
        })
    }

    pub(super) async fn release_binding(
        &self,
        tx: &DatabaseTransaction,
        expected: &PlacementSnapshot,
    ) -> Result<(binding::Model, Binding)> {
        expected.intent.key.validate()?;
        if expected.intent.key.execution_node_id != self.node_id {
            return Err(Error::Conflict);
        }
        let row = binding::Entity::find_by_id(expected.intent.key.job.command_id.clone())
            .one(tx)
            .await?
            .ok_or(Error::NotFound)?;
        let binding = binding_projection::decode(&row)?;
        if binding.placement.as_ref() != Some(expected) {
            return Err(Error::Conflict);
        }
        Ok((row, binding))
    }
}

/// The original admitted future owns this bounded transaction and its actual
/// exclusive gate. This is not a new worker/owner or a reusable release permit.
#[must_use = "abort or remove_and_settle must be awaited by the owned worker"]
pub struct ReleaseTransaction {
    tx: DatabaseTransaction,
    row: binding::Model,
    binding: Binding,
    platform: Arc<Store>,
    // The parent retains a reference even if the blocking worker panics. Only
    // this guard owns the fd; Arc counts are never used as release permission.
    gate: Arc<Mutex<ExactReleaseGuard>>,
}

impl ReleaseTransaction {
    /// For the existing writeback reader only; caller must not start another SQL
    /// transaction, Owner operation, file acquisition, or network call here.
    pub fn connection(&self) -> &DatabaseTransaction {
        &self.tx
    }

    pub async fn abort(self, cause: Error) -> Result<PlacementSnapshot> {
        let result = store::finish(self.tx, Err(cause)).await;
        drop(self.gate);
        result
    }

    /// Host has checked writeback on this same transaction. Once removal starts,
    /// cancellation cannot drop its join or pretend it reversed the removal.
    pub async fn remove_and_settle(
        self,
        cancel: &CancellationToken,
        shutdown: &CancellationToken,
    ) -> Result<PlacementSnapshot> {
        if cancel.is_cancelled() {
            return self.abort(Refusal::Cancelled.error()).await;
        }
        if shutdown.is_cancelled() {
            return self.abort(Error::Closed).await;
        }
        let gate = self.gate.clone();
        let removed = tokio::task::spawn_blocking(move || {
            gate.lock()
                .map_err(|_| FileError::Integrity("release guard worker poisoned"))?
                .remove_exact()
        })
        .await;
        match removed {
            Ok(result) => self.settle(result).await,
            Err(error) => self.abort(error.into()).await,
        }
    }

    async fn settle(
        self,
        removed: weft_core::files::FileResult<RemovedFile>,
    ) -> Result<PlacementSnapshot> {
        let Self {
            tx,
            row,
            mut binding,
            platform,
            gate,
        } = self;
        let (missing, primary) = match removed {
            Ok(removed) => {
                let expected = binding.placement.as_ref().and_then(|p| match &p.release {
                    ReleaseState::Prepared(record) => Some(record.manifest()),
                    _ => None,
                });
                if expected.as_ref() != Some(&removed.manifest) {
                    (false, Some(Refusal::Integrity.error()))
                } else {
                    (true, None)
                }
            }
            Err(error) => {
                // Unlike an acquire error, this observation was made by our
                // still-held gate after its only actual removal attempt.
                let missing = matches!(
                    &error,
                    FileError::Release {
                        state: ExactFileState::BlobMissing | ExactFileState::BothMissing,
                        ..
                    }
                );
                (missing, Some(file_error(error)))
            }
        };
        let result = async {
            let placement = binding.placement.as_mut().ok_or(Error::Schema)?;
            let ReleaseState::Prepared(record) = &mut placement.release else {
                return Err(Error::Conflict);
            };
            if missing {
                let file = &record.output;
                let (local, _) = platform
                    .item_record_file_fact_in_transaction(
                        &tx,
                        file.space(),
                        &file.item_id,
                        &LocalFileFact {
                            hash: file.file.hash.clone(),
                            size: file.file.size,
                            status: LocalFileStatus::Missing,
                            verified_bytes: 0,
                        },
                        false,
                    )
                    .await
                    .map_err(weft_storage::jobs::JobError::from)?;
                let local = local.ok_or(Error::Conflict)?;
                if local.selected || local.status != LocalFileStatus::Missing {
                    return Err(Error::Conflict);
                }
            }
            if primary.is_some() {
                record.refuse(Refusal::RecoveryRequired);
            } else {
                record.last_refusal = None;
                placement.release = ReleaseState::Released(record.clone());
            }
            let updated = placement.clone();
            let mut row = row.into_active_model();
            binding_projection::set(&mut row, &binding)?;
            row.update(&tx).await?;
            Ok(updated)
        }
        .await;
        let settled = store::finish(tx, result).await;
        drop(gate);
        match primary {
            None => settled,
            Some(cause) => Error::combine(Err(cause), settled.map(|_| ())),
        }
    }
}

fn file_error(error: FileError) -> Error {
    Error::Ingest(weft_ingest::Error::Cas(Arc::new(
        weft_core::managed_files::ManagedFileError::File(error),
    )))
}
