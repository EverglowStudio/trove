use super::{authority::Proof, *};
use std::sync::{Arc, Mutex};
use weft_core::{
    CancellationToken,
    files::{FileError, FileStore, HeldRecoveryGuard, RecoveredFile, RecoveryState},
};
use weft_storage::{
    Store,
    items::{LocalFileFact, LocalFileStatus},
};

pub(super) struct Held {
    gate: Arc<Mutex<HeldRecoveryGuard>>,
    state: RecoveryState,
    pub(super) blob: Option<InodeObservation>,
    pub(super) manifest: Option<InodeObservation>,
}

impl Held {
    pub(super) fn open(
        files: &FileStore,
        expected: &Manifest,
        stop: &CancellationToken,
    ) -> std::result::Result<Self, FileError> {
        files.verify_root()?;
        let gate = files.try_recover_exact(expected, stop)?;
        let state = gate.observe()?;
        let (blob, manifest) = gate.allocation();
        Ok(Self {
            gate: Arc::new(Mutex::new(gate)),
            state,
            blob: blob.map(Into::into),
            manifest: manifest.map(Into::into),
        })
    }

    pub(super) fn valid_for(
        &self,
        receipt: &ReclamationReceipt,
    ) -> std::result::Result<(), RetainedBecause> {
        if receipt.state != ReclamationState::Prepared {
            return if self.state == RecoveryState::BlobMissing {
                Err(RetainedBecause::IncompletePair)
            } else {
                Ok(())
            };
        }
        let same = |current: Option<InodeObservation>, previous: Option<InodeObservation>| {
            current.is_none_or(|current| {
                previous
                    .is_some_and(|old| (current.device, current.inode) == (old.device, old.inode))
            })
        };
        if same(self.blob, receipt.blob) && same(self.manifest, receipt.manifest) {
            Ok(())
        } else {
            Err(RetainedBecause::ObjectChanged)
        }
    }

    pub(super) async fn finish(
        &self,
        stop: CancellationToken,
    ) -> Result<(std::result::Result<RecoveredFile, FileError>, bool)> {
        let gate = self.gate.clone();
        Ok(tokio::task::spawn_blocking(move || {
            let mut gate = gate.lock().expect("one owned reclamation worker");
            let removed = gate.finish(&stop);
            let missing = removed.is_ok()
                || matches!(
                    gate.observe(),
                    Ok(RecoveryState::BlobMissing | RecoveryState::BothMissing)
                );
            (removed, missing)
        })
        .await?)
    }
}

impl ManagementStore {
    pub(crate) async fn reclaim_expired(
        &self,
        platform: &Store,
        files: FileStore,
        candidate: Candidate,
        stop: CancellationToken,
        run_id: uuid::Uuid,
    ) -> Result<Option<ReclamationReceipt>> {
        if stop.is_cancelled() {
            return Ok(None);
        }
        let old = self
            .current_reclamation(&self.connection, &candidate)
            .await?;
        if old.state.settled() {
            return Ok(Some(old));
        }
        let expected = candidate.manifest();
        let token = stop.clone();
        let held =
            tokio::task::spawn_blocking(move || Held::open(&files, &expected, &token)).await?;
        let held = match held {
            Ok(held) => held,
            Err(_) if stop.is_cancelled() => return Ok(None),
            Err(error) => {
                return self
                    .persist_reclamation_refusal(&candidate, file_refusal(&error))
                    .await
                    .map(Some);
            }
        };

        let prepared = Box::pin(self.prepare_reclamation(&candidate, &held, run_id)).await?;
        if prepared.state != ReclamationState::Prepared || prepared.reason.is_some() {
            return Ok(Some(prepared));
        }
        if stop.is_cancelled() {
            return Ok(None);
        }

        let tx = self.begin().await?;
        let result =
            Box::pin(self.finish_reclamation(&tx, platform, &candidate, &prepared, &held, &stop))
                .await;
        let settled = store::finish(tx, result).await;
        drop(held);
        let receipt = settled?;
        if receipt.is_some() {
            self.notify_storage_changed().await?;
        }
        Ok(receipt)
    }

    async fn prepare_reclamation(
        &self,
        candidate: &Candidate,
        held: &Held,
        run_id: uuid::Uuid,
    ) -> Result<ReclamationReceipt> {
        // Journal the exact inode allocation before any name can disappear.
        // Keep the CAS locks across this commit, the final re-check and settlement.
        let tx = self.begin().await?;
        let prepared = async {
            let now = now_ms()?;
            expire(&tx, None, now).await?;
            let mut receipt = self.current_reclamation(&tx, candidate).await?;
            if receipt.state.settled() {
                return Ok(receipt);
            }
            let refusal = match held.valid_for(&receipt) {
                Err(reason) => Some(reason),
                Ok(()) => match Box::pin(self.prove_reclamation(&tx, candidate, now)).await? {
                    Proof::Retain(reason) => Some(reason),
                    Proof::Approve(_) => None,
                },
            };
            if let Some(reason) = refusal {
                receipt.reason = Some(reason);
            } else {
                receipt.state = ReclamationState::Prepared;
                receipt.run_id = Some(run_id);
                receipt.reason = None;
                // Keep the corresponding pre-unlink measurements across a partial retry.
                receipt.blob = held.blob.or(receipt.blob);
                receipt.manifest = held.manifest.or(receipt.manifest);
            }
            store_receipt(&tx, &receipt).await?;
            Ok(receipt)
        }
        .await;
        store::finish(tx, prepared).await
    }

    #[cfg(test)]
    pub(super) async fn interrupt_reclamation_for_test(
        &self,
        files: &FileStore,
        candidate: Candidate,
        after_manifest: bool,
    ) -> Result<()> {
        let files = files.clone();
        let root = files.root().to_owned();
        let manifest = candidate.manifest();
        let expected = manifest.clone();
        let held = tokio::task::spawn_blocking(move || {
            Held::open(&files, &expected, &CancellationToken::new())
        })
        .await?
        .expect("isolated exact file");
        let recorded = self
            .prepare_reclamation(&candidate, &held, uuid::Uuid::now_v7())
            .await?;
        assert_eq!(recorded.state, ReclamationState::Prepared);
        assert!(recorded.reason.is_none());
        tokio::task::spawn_blocking(move || {
            if after_manifest {
                held.gate
                    .lock()
                    .unwrap()
                    .finish(&CancellationToken::new())
                    .unwrap();
            } else {
                // Reproduce the durable state after unlinking and syncing the
                // blob, immediately before the next boundary of finish().
                let hash = &manifest.hash;
                let shard = root.join("objects").join(&hash[..2]).join(&hash[2..4]);
                std::fs::remove_file(shard.join(hash)).unwrap();
                std::fs::File::open(shard).unwrap().sync_all().unwrap();
                assert_eq!(
                    held.gate.lock().unwrap().observe().unwrap(),
                    RecoveryState::BlobMissing
                );
            }
        })
        .await?;
        Ok(())
    }

    async fn finish_reclamation(
        &self,
        tx: &DatabaseTransaction,
        platform: &Store,
        candidate: &Candidate,
        prepared: &ReclamationReceipt,
        held: &Held,
        stop: &CancellationToken,
    ) -> Result<Option<ReclamationReceipt>> {
        if stop.is_cancelled() {
            return Ok(None);
        }
        let mut receipt = self.current_reclamation(tx, candidate).await?;
        if receipt != *prepared {
            return Err(Error::Conflict);
        }
        let approval = match Box::pin(self.prove_reclamation(tx, candidate, now_ms()?)).await? {
            Proof::Approve(approval) => approval,
            Proof::Retain(reason) => {
                receipt.reason = Some(reason);
                store_receipt(tx, &receipt).await?;
                return Ok(Some(receipt));
            }
        };
        if stop.is_cancelled() {
            return Ok(None);
        }

        let (removed, missing) = held.finish(stop.clone()).await?;
        if missing {
            clear_availability(platform, tx, &approval.local, &candidate.manifest()).await?;
        }
        if let Err(error) = removed {
            // A prepared receipt remains retryable after either unlink or fsync failed.
            receipt.reason = Some(file_refusal(&error));
            store_receipt(tx, &receipt).await?;
            return Ok(Some(receipt));
        }
        receipt.state = if receipt.blob.is_some() {
            ReclamationState::Released
        } else {
            ReclamationState::AlreadyAbsent
        };
        receipt.settled_at_ms = Some(now_ms()?);
        store_receipt(tx, &receipt).await?;

        // Other covered members share the outcome, without counting one CAS
        // allocation more than once or letting a stale candidate remove a new copy.
        for member in approval
            .members
            .into_iter()
            .filter(|member| member.trash_id != candidate.trash_id)
        {
            let mut alias = self.current_reclamation(tx, &member).await?;
            if !alias.state.settled() {
                alias.state = receipt.state;
                alias.reason = None;
                alias.credited_trash_id = receipt.trash_id.clone();
                alias.run_id = receipt.run_id;
                alias.settled_at_ms = receipt.settled_at_ms;
                store_receipt(tx, &alias).await?;
            }
        }
        Ok(Some(receipt))
    }

    async fn current_reclamation(
        &self,
        db: &impl ConnectionTrait,
        candidate: &Candidate,
    ) -> Result<ReclamationReceipt> {
        let receipt = read_receipt(db, &self.node_id, &candidate.trash_id)
            .await?
            .unwrap_or_else(|| candidate.receipt(&self.node_id));
        candidate.confirm(&receipt, &self.node_id)?;
        Ok(receipt)
    }

    async fn persist_reclamation_refusal(
        &self,
        candidate: &Candidate,
        reason: RetainedBecause,
    ) -> Result<ReclamationReceipt> {
        let tx = self.begin().await?;
        let result = async {
            let mut receipt = self.current_reclamation(&tx, candidate).await?;
            if !receipt.state.settled() {
                receipt.reason = Some(reason);
                store_receipt(&tx, &receipt).await?;
            }
            Ok(receipt)
        }
        .await;
        store::finish(tx, result).await
    }
}

pub(super) async fn clear_availability(
    platform: &Store,
    tx: &DatabaseTransaction,
    local: &[(ItemSpaceKey, String)],
    manifest: &Manifest,
) -> Result<()> {
    let fact = LocalFileFact {
        hash: manifest.hash.clone(),
        size: manifest.size,
        status: LocalFileStatus::Missing,
        verified_bytes: 0,
    };
    for (space, file_id) in local {
        let (local, _) = platform
            .item_record_file_fact_in_transaction(tx, space, file_id, &fact, false)
            .await
            .map_err(item_error)?;
        if local.is_none_or(|local| local.selected || local.status != LocalFileStatus::Missing) {
            return Err(Error::Conflict);
        }
    }
    Ok(())
}

pub(super) fn file_refusal(error: &FileError) -> RetainedBecause {
    use weft_core::files::ExactFileState;
    match error {
        FileError::Busy => RetainedBecause::Busy,
        FileError::Release {
            state: ExactFileState::BlobMissing | ExactFileState::ManifestMissing,
            ..
        } => RetainedBecause::IncompletePair,
        FileError::Release { source, .. } => file_refusal(source),
        FileError::Invalid(_) | FileError::Integrity(_) => RetainedBecause::CoverageUnknown,
        _ => RetainedBecause::Storage,
    }
}
