//! Explicit offline maintenance. All SQL belongs to the two business stores.
use super::{Request, generation::Binding, offline::LockedLibrary};
use crate::{Error, Result};
use std::fs::File;
use trove_management::ManagementStore;
use weft_storage::Store;

/// The caller's owned task retains writer/source OFDs throughout this function.
/// Return the host gate only after both pools have really closed and the final
/// strict read-only check has completed; the response owns it through flush.
pub(super) async fn recover(request: &Request, binding: &Binding) -> Result<File> {
    let library = LockedLibrary::open(request, binding)?
        .ok_or(Error::Invalid("recover requires an initialized generation"))?;
    library.check(true).await?;
    // open_existing validates without bootstrap, missing-file creation, claim
    // recovery or an Owner. Failed open also awaits its actual pool close.
    let store = Store::open_existing(&format!("{}?mode=rw", library.url()?))
        .await
        .map_err(trove_management::Error::from)?;
    let result = maintain(&store).await;
    let closed = store.close().await.map_err(trove_management::Error::from);
    Error::combine(result, closed.map_err(Error::from))?;
    library.check(false).await?;
    Ok(library.into_host_lock())
}

async fn maintain(store: &Store) -> Result<()> {
    // Recheck business admission on the actual writable pool before any write.
    ManagementStore::check_recoverable(store.connection()).await?;
    let mut after = None;
    loop {
        let page = weft_ingest::jobs::recover_offline_job_claims(store, after.clone(), 128)
            .await
            .map_err(trove_management::Error::from)?;
        if page.exhausted {
            break;
        }
        if page.through.is_none() || page.through == after {
            return Err(Error::Invalid("job recovery keyset did not advance"));
        }
        after = page.through;
    }
    // Resume only persisted Compacting jobs; Full Completed retains its details.
    let mut after = None;
    loop {
        let page = weft_ingest::jobs::resume_offline_job_compactions(
            store.connection(),
            &store.writer_fence(),
            after.clone(),
            128,
        )
        .await
        .map_err(trove_management::Error::from)?;
        if page.exhausted {
            break;
        }
        if page.through.is_none() || page.through == after {
            return Err(Error::Invalid("job compaction keyset did not advance"));
        }
        after = page.through;
    }
    // weft-ingest's bounded transactions and this product transaction are separate.
    // The same external gates span both; partial failure is safe to re-enter.
    ManagementStore::recover_offline(store.connection()).await?;
    Ok(())
}
