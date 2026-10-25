//! Prepared recovery under the current CAS gate and the original SQL fence.
use super::super::{Refusal, ReleaseState, covers, obligations};
use crate::{
    Error, ManagementStore, Result,
    placement::{PlacementKey, PlacementSnapshot},
    store,
};
use sea_orm::DatabaseTransaction;
use std::sync::{Arc, Mutex};
use tokio_util::sync::CancellationToken;
use weft_core::{
    files::{FileError, HeldRecoveryGuard, RecoveryState},
    managed_files::ManagedFileError,
};
use weft_storage::{
    Store,
    items::{LocalFileFact, LocalFileStatus},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecoveryOutcome {
    Complete,
    Partial,
}

/// A local recovery result, never a fresh retention or release permission.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PreparedRecovery {
    pub key: PlacementKey,
    pub outcome: RecoveryOutcome,
}

/// The caller is the original owned pre-Owner startup, not a new task owner.
/// Keep its future alive through the blocking join and actual SQL settlement.
#[must_use = "await abort or recover_and_settle before closing the original Store"]
pub struct PreparedRecoveryTransaction {
    tx: DatabaseTransaction,
    platform: Arc<Store>,
    expected: PlacementSnapshot,
    initial: RecoveryState,
    gate: Arc<Mutex<HeldRecoveryGuard>>,
}

impl ManagementStore {
    /// Full CAS verification has already happened in the blocking acquisition.
    /// The supplied Store and live guard must be the original startup instances.
    pub async fn begin_prepared_recovery(
        &self,
        platform: Arc<Store>,
        expected: &PlacementSnapshot,
        gate: HeldRecoveryGuard,
    ) -> Result<PreparedRecoveryTransaction> {
        let ReleaseState::Prepared(record) = &expected.release else {
            return Err(Error::Conflict);
        };
        record.validate(expected)?;
        if gate.manifest() != &record.manifest() {
            return Err(Error::Conflict);
        }
        let gate = Arc::new(Mutex::new(gate));
        let worker_gate = gate.clone();
        let initial = tokio::task::spawn_blocking(move || {
            worker_gate
                .lock()
                .map_err(|_| Refusal::Integrity.error())?
                .observe()
                .map_err(file_error)
        })
        .await??;
        let tx = self.begin().await?;
        let checked = async {
            Self::lock(&tx).await?;
            self.release_binding(&tx, expected).await?;
            crate::placement::check_processing(&tx, expected).await?;
            let state = Store::item_state_in_transaction(&tx, record.output.space())
                .await
                .map_err(weft_storage::jobs::JobError::from)?;
            if state.epoch != record.space_epoch
                || !covers(&state.applied_version, &record.output.required_applied)
            {
                return Err(Error::Conflict);
            }
            // Keeping verified complete bytes is not a release permission.
            // Partial recovery may remove a name and correct LocalMissing,
            // so it still requires the entire current obligation set.
            match initial {
                RecoveryState::Complete => Ok(()),
                RecoveryState::BlobMissing | RecoveryState::BothMissing => {
                    obligations::check(self, &tx, expected).await
                }
            }
        }
        .await;
        if let Err(error) = checked {
            let result = store::finish(tx, Err(error)).await;
            drop(gate);
            return result;
        }
        Ok(PreparedRecoveryTransaction {
            tx,
            platform,
            expected: expected.clone(),
            initial,
            gate,
        })
    }
}

impl PreparedRecoveryTransaction {
    /// Borrow only for the existing writeback obligation reader. No nested BEGIN,
    /// file acquisition, actor, network or full-byte scan is allowed here.
    pub fn connection(&self) -> &DatabaseTransaction {
        &self.tx
    }

    pub async fn abort(self, cause: Error) -> Result<PreparedRecovery> {
        let result = store::finish(self.tx, Err(cause)).await;
        drop(self.gate);
        result
    }

    /// Host has checked writeback on this same fenced transaction. Complete can only
    /// be retained; the only finish call is for an already missing blob.
    pub async fn recover_and_settle(self, stop: CancellationToken) -> Result<PreparedRecovery> {
        let core_stop = weft_core::CancellationToken::new();
        if stop.is_cancelled() {
            core_stop.cancel();
        }
        let worker_stop = core_stop.clone();
        let caller_stop = stop.clone();
        let gate = self.gate.clone();
        let initial = self.initial;
        let mut task = tokio::task::spawn_blocking(move || {
            let mut gate = match gate.lock() {
                Ok(gate) => gate,
                Err(_) => return Attempt::failed(Refusal::Integrity.error()),
            };
            if caller_stop.is_cancelled() {
                worker_stop.cancel();
            }
            attempt(&mut gate, initial, &worker_stop)
        });
        // Forward this caller's cancellation to Core, then still join the same
        // blocking task. Cancellation after Core's boundary cannot undo its I/O.
        let joined = tokio::select! {
            biased;
            _ = stop.cancelled() => {
                core_stop.cancel();
                task.await
            }
            joined = &mut task => joined,
        };
        // No select-away, abort or cancellation rewrite of a completed mutation.
        // The parent's gate also survives a worker panic until rollback joins.
        match joined {
            Ok(attempt) => self.settle(attempt).await,
            Err(error) => self.abort(error.into()).await,
        }
    }

    async fn settle(self, attempt: Attempt) -> Result<PreparedRecovery> {
        let Self {
            tx,
            platform,
            expected,
            gate,
            ..
        } = self;
        let outcome = attempt.result;
        if !attempt.missing
            && let Err(error) = &outcome
        {
            let result = store::finish(tx, Err(error.clone())).await;
            drop(gate);
            return result;
        }
        let result = async {
            if attempt.missing {
                let ReleaseState::Prepared(record) = &expected.release else {
                    return Err(Error::Conflict);
                };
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
                if local.item_id != file.item_id
                    || local.hash != file.file.hash
                    || local.selected
                    || local.status != LocalFileStatus::Missing
                    || local.verified_bytes != 0
                {
                    return Err(Error::Conflict);
                }
            }
            // Never rewrite the binding, receipts or either journal error field.
            Ok(())
        }
        .await;
        let settled = store::finish(tx, result).await;
        drop(gate);
        Error::combine(outcome, settled).map(|outcome| PreparedRecovery {
            key: expected.intent.key,
            outcome,
        })
    }
}

struct Attempt {
    missing: bool,
    result: Result<RecoveryOutcome>,
}

impl Attempt {
    fn failed(error: Error) -> Self {
        Self {
            missing: false,
            result: Err(error),
        }
    }
}

fn attempt(
    gate: &mut HeldRecoveryGuard,
    initial: RecoveryState,
    stop: &weft_core::CancellationToken,
) -> Attempt {
    match gate.observe() {
        Ok(current) if current == initial => {}
        Ok(_) => return Attempt::failed(Refusal::Integrity.error()),
        Err(error) => return Attempt::failed(file_error(error)),
    }
    if initial == RecoveryState::Complete {
        return if stop.is_cancelled() {
            Attempt::failed(Refusal::Cancelled.error())
        } else {
            Attempt {
                missing: false,
                result: Ok(RecoveryOutcome::Complete),
            }
        };
    }
    let finished = gate.finish(stop).map_err(file_error).and_then(|value| {
        if &value.manifest != gate.manifest() || value.initial_state != initial {
            Err(Refusal::Integrity.error())
        } else {
            Ok(RecoveryOutcome::Partial)
        }
    });
    // Even a typed FileError::Release state is not used as an unlocked permit.
    // Reobserve the current exact names under the SAME live guard after join work.
    match gate.observe() {
        Ok(RecoveryState::BothMissing) => Attempt {
            missing: true,
            result: finished,
        },
        Ok(RecoveryState::BlobMissing) => Attempt {
            missing: true,
            result: match finished {
                Err(error) => Err(error),
                Ok(_) => Err(Refusal::Integrity.error()),
            },
        },
        Ok(RecoveryState::Complete) => {
            Attempt::failed(with_cleanup(finished, Refusal::Integrity.error()))
        }
        Err(error) => Attempt::failed(with_cleanup(finished, file_error(error))),
    }
}

fn with_cleanup(primary: Result<RecoveryOutcome>, cleanup: Error) -> Error {
    match primary {
        Ok(_) => cleanup,
        Err(cause) => Error::Cleanup {
            cause: Arc::new(cause),
            cleanup: Arc::new(cleanup),
        },
    }
}

fn file_error(error: FileError) -> Error {
    Error::Ingest(weft_ingest::Error::Cas(Arc::new(ManagedFileError::File(
        error,
    ))))
}

#[cfg(test)]
mod token_contracts {
    use super::super::fixture::Fixture;
    use super::*;
    use std::{
        future::Future,
        task::{Context, Poll, Waker},
    };
    use weft_core::files::{ExactFileState, ReleaseStage};
    use weft_storage::items::LocalFileStatus;

    #[tokio::test]
    async fn cancellation_after_admission_reaches_core_and_waits_for_the_original_join() {
        let f = Fixture::new(RecoveryState::BlobMissing).await;
        let tx = f.begin().await;
        let gate = tx.gate.clone();
        let stop = CancellationToken::new();
        let error = {
            let mut recovery = std::pin::pin!(tx.recover_and_settle(stop.clone()));
            {
                let _blocked = gate.lock().unwrap();
                let mut context = Context::from_waker(Waker::noop());
                // Synchronous polls while the original worker is blocked on
                // its actual guard; no await occurs while this test lock lives.
                assert!(matches!(
                    recovery.as_mut().poll(&mut context),
                    Poll::Pending
                ));
                stop.cancel();
                // Cancellation forwards, but cannot return before that join.
                assert!(matches!(
                    recovery.as_mut().poll(&mut context),
                    Poll::Pending
                ));
            }
            recovery.await.unwrap_err()
        };
        drop(gate);
        let Error::Ingest(weft_ingest::Error::Cas(error)) = error else {
            panic!("original typed Core cancellation required");
        };
        assert!(matches!(
            error.as_ref(),
            ManagedFileError::File(FileError::Release {
                stage: ReleaseStage::Validate,
                state: ExactFileState::BlobMissing,
                source,
            }) if matches!(source.as_ref(), FileError::Cancelled)
        ));
        f.unchanged().await;
        assert_eq!(f.local().await.status, LocalFileStatus::Missing);
        let files = f.files.clone();
        let blob = f.blob.clone();
        let table = f.table.clone();
        tokio::task::spawn_blocking(move || {
            assert_eq!(
                std::fs::symlink_metadata(blob).unwrap_err().kind(),
                std::io::ErrorKind::NotFound
            );
            assert!(std::fs::symlink_metadata(table).unwrap().is_file());
            drop(files.acquire_use().unwrap());
        })
        .await
        .unwrap();
        f.close().await;
    }
}
