//! Explicit single-command continuation over the original Management owner.
#[cfg(test)]
mod contracts;
mod fresh;
mod recovery;

use super::{CasOrigin, ExecutionPlacement, replication::RetentionTarget};
use futures::{FutureExt, future::BoxFuture};
use std::sync::Arc;
use tokio_util::sync::CancellationToken;
use trove_management::{
    Error, Execution, ManagementStore, Result,
    placement::{PlacementKey, PlacementSnapshot, release::*},
};
use weft_core::{
    ConnectError,
    files::{FileError, FileUse},
    managed_files::{ManagedFileError, ManagedFiles},
    service::Owner,
};
use weft_storage::Store;

pub(crate) use recovery::recover_prepared;

impl ExecutionPlacement {
    /// Release only within this checked internal SQLite product instance.
    /// External CAS and unsupported platform roles remain explicit refusals.
    pub async fn release(&self, key: &PlacementKey) -> Result<Execution> {
        if key.execution_node_id != self.processor.owner.identity() {
            return Err(Error::Conflict);
        }
        require_coverage(self.cas_origin)?;
        let replication = self
            .replication
            .as_ref()
            .ok_or(Refusal::TargetsNotFresh.error())?;
        let owner = self.processor.owner.clone();
        let file_use = owner
            .files()
            .map_err(rpc)?
            .acquire_use()
            .await
            .map_err(cas)?;
        let worker: Arc<dyn ReleaseWorker> = Arc::new(Worker {
            owner,
            targets: replication.release_targets(),
        });
        self.management.start_release(key, (worker, file_use)).await
    }
}

fn require_coverage(origin: CasOrigin) -> Result<()> {
    // Only TroveHost's checked internal branch constructs this provenance.
    // This is not a claim about external CAS, NAS/PG or another metadata DB.
    match origin {
        CasOrigin::Internal if cfg!(target_os = "macos") => Ok(()),
        _ => Err(Refusal::CoverageUnproven.error()),
    }
}

#[derive(Clone)]
struct Worker {
    owner: Arc<Owner>,
    targets: Vec<Arc<dyn RetentionTarget>>,
}

impl ReleaseWorker for Worker {
    fn release(
        &self,
        store: ManagementStore,
        platform: Arc<Store>,
        placement: PlacementSnapshot,
        file_use: FileUse,
        cancel: CancellationToken,
        shutdown: CancellationToken,
    ) -> BoxFuture<'static, Result<()>> {
        let this = self.clone();
        async move {
            this.run(store, platform, placement, file_use, cancel, shutdown)
                .await
        }
        .boxed()
    }
}

impl Worker {
    async fn run(
        self,
        store: ManagementStore,
        platform: Arc<Store>,
        mut placement: PlacementSnapshot,
        file_use: FileUse,
        cancel: CancellationToken,
        shutdown: CancellationToken,
    ) -> Result<()> {
        if placement.intent.key.execution_node_id != self.owner.identity() {
            return Err(Error::Conflict);
        }
        // A historical Released replay does not inspect or unlink a later copy.
        if matches!(&placement.release, ReleaseState::Released(_)) {
            return Ok(());
        }
        stop(&cancel, &shutdown)?;
        let files = self.owner.files().map_err(rpc)?;
        let preparation = fresh::prepare(
            &self.owner,
            &files,
            &store,
            &mut placement,
            &self.targets,
            &cancel,
            &shutdown,
        )
        .await;
        let (record, pin) = match preparation {
            Ok(value) => value,
            Err(error) => {
                return checkpoint(
                    &store,
                    &placement,
                    Refusal::TargetsNotFresh,
                    &file_use,
                    error,
                )
                .await;
            }
        };
        let manifest = record.manifest();
        placement = store.prepare_release(&placement, record, &file_use).await?;
        drop(pin);
        // Both references protect preparation/admission. Neither may survive
        // the exclusive request, including on Prepared recovery.
        drop(file_use);
        stop(&cancel, &shutdown)?;
        let gate = match files.try_release_exact(&manifest).await {
            Ok(gate) => gate,
            Err(error) => {
                let reason = match &error {
                    ManagedFileError::File(FileError::Busy) => Refusal::Busy,
                    ManagedFileError::File(FileError::Release { .. }) => Refusal::RecoveryRequired,
                    ManagedFileError::Capacity => Refusal::Capacity,
                    ManagedFileError::Closed => Refusal::Closed,
                    _ => Refusal::Storage,
                };
                return checkpoint_after_gate(&files, &store, &placement, reason, cas(error)).await;
            }
        };
        stop(&cancel, &shutdown)?;
        let tx = store
            .begin_exact_release(platform, &placement, gate)
            .await?;
        // The writeback's existing dependency is macOS-only. Unsupported/unknown coverage
        // is a refusal, never an empty obligation set on another platform.
        #[cfg(not(target_os = "macos"))]
        {
            tx.abort(Refusal::CoverageUnproven.error())
                .await
                .map(|_| ())
        }
        #[cfg(target_os = "macos")]
        {
            // Absent classifies only writeback in this same final transaction. Fresh
            // Ensure, live EX and every other obligation have already passed.
            let obligation = match weft_writeback::schema_state(tx.connection()).await {
                Ok(weft_writeback::SchemaState::Absent) => Ok(None),
                Ok(weft_writeback::SchemaState::Present) => {
                    weft_writeback::file_obligation(tx.connection(), &manifest).await
                }
                Err(error) => Err(error),
            };
            match obligation {
                Ok(None) => {}
                Ok(Some(_)) => {
                    return tx
                        .abort(Refusal::RecoveryObligation.error())
                        .await
                        .map(|_| ());
                }
                Err(error) => {
                    // Keep the original typed cause inside the existing carrier.
                    return tx
                        .abort(Error::Io(Arc::new(std::io::Error::other(error))))
                        .await
                        .map(|_| ());
                }
            }
            tx.remove_and_settle(&cancel, &shutdown).await.map(|_| ())
        }
    }
}

async fn checkpoint(
    store: &ManagementStore,
    placement: &PlacementSnapshot,
    reason: Refusal,
    file_use: &FileUse,
    primary: Error,
) -> Result<()> {
    if !matches!(&placement.release, ReleaseState::Prepared(_)) {
        return Err(primary);
    }
    combine(
        primary,
        store.refuse_release(placement, reason, file_use).await,
    )
}

async fn checkpoint_after_gate(
    files: &ManagedFiles,
    store: &ManagementStore,
    placement: &PlacementSnapshot,
    reason: Refusal,
    primary: Error,
) -> Result<()> {
    match files.acquire_use().await {
        Ok(file_use) => checkpoint(store, placement, reason, &file_use, primary).await,
        Err(error) => combine(primary, Err(cas(error))),
    }
}

fn combine(primary: Error, cleanup: Result<()>) -> Result<()> {
    Err(match cleanup {
        Ok(()) => primary,
        Err(cleanup) => Error::Cleanup {
            cause: Arc::new(primary),
            cleanup: Arc::new(cleanup),
        },
    })
}

fn rpc(error: ConnectError) -> Error {
    Error::Plugin(weft_plugin_host::Error::Rpc(Arc::new(error)))
}

fn cas(error: ManagedFileError) -> Error {
    match error {
        ManagedFileError::Capacity => Error::Capacity,
        ManagedFileError::Closed => Error::Closed,
        ManagedFileError::File(FileError::Cancelled) => Refusal::Cancelled.error(),
        error => Error::Ingest(weft_ingest::Error::Cas(Arc::new(error))),
    }
}

fn stop(cancel: &CancellationToken, shutdown: &CancellationToken) -> Result<()> {
    if cancel.is_cancelled() {
        return Err(Refusal::Cancelled.error());
    }
    if shutdown.is_cancelled() {
        return Err(Error::Closed);
    }
    Ok(())
}
