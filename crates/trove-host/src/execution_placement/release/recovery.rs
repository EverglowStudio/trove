//! Original owned startup recovery before any Owner or ManagedFiles exists.
use super::*;
use weft_core::files::FileStore;

#[cfg(test)]
mod contracts;

/// The original startup must await this future through every worker/SQL join.
/// It must supply its actual Store/FileStore pair and hold no shared FileUse.
/// Success covers only this database, never unknown metadata roots/consumers.
pub(crate) async fn recover_prepared(
    platform: Arc<Store>,
    management: &ManagementStore,
    files: FileStore,
) -> Result<Vec<PreparedRecovery>> {
    let shared_store = files.clone();
    let file_use = tokio::task::spawn_blocking(move || shared_store.acquire_use())
        .await?
        .map_err(file_error)?;
    let pending = management
        .prepared_releases(OBLIGATION_LIMIT, &file_use)
        .await;
    // Neither the schema check's nor our enumeration's shared guard may live
    // into the EX request. No upgrade, wait loop or cancellation of other work.
    drop(file_use);
    let pending = pending?;
    let mut recovered = Vec::with_capacity(pending.len());
    for placement in pending {
        recovered.push(recover_one(platform.clone(), management, files.clone(), placement).await?);
    }
    Ok(recovered)
}

async fn recover_one(
    platform: Arc<Store>,
    management: &ManagementStore,
    files: FileStore,
    placement: PlacementSnapshot,
) -> Result<PreparedRecovery> {
    let ReleaseState::Prepared(record) = &placement.release else {
        return Err(Error::Conflict);
    };
    let manifest = record.manifest();
    // Checked startup has no caller cancellation source. Each API phase uses
    // its own local token; the original owned task joins every blocking call
    // even when the opening observer is dropped.
    let worker_stop = weft_core::CancellationToken::new();
    let worker_manifest = manifest.clone();
    let gate = tokio::task::spawn_blocking(move || {
        files.try_recover_exact(&worker_manifest, &worker_stop)
    })
    .await?
    .map_err(file_error)?;
    let tx = management
        .begin_prepared_recovery(platform, &placement, gate)
        .await?;
    // This is the same writeback borrowed reader and platform boundary as sealed D.
    #[cfg(not(target_os = "macos"))]
    {
        tx.abort(Refusal::CoverageUnproven.error()).await
    }
    #[cfg(target_os = "macos")]
    {
        // Absent is only this fenced SQLite transaction's exact schema fact.
        // All other obligations have already passed; no global coverage follows.
        let obligation = match weft_writeback::schema_state(tx.connection()).await {
            Ok(weft_writeback::SchemaState::Absent) => Ok(None),
            Ok(weft_writeback::SchemaState::Present) => {
                weft_writeback::file_obligation(tx.connection(), &manifest).await
            }
            Err(error) => Err(error),
        };
        match obligation {
            Ok(None) => {}
            Ok(Some(_)) => return tx.abort(Refusal::RecoveryObligation.error()).await,
            Err(error) => {
                return tx
                    .abort(Error::Io(Arc::new(std::io::Error::other(error))))
                    .await;
            }
        }
        tx.recover_and_settle(CancellationToken::new()).await
    }
}

fn file_error(error: FileError) -> Error {
    cas(ManagedFileError::File(error))
}
