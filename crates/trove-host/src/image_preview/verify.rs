use super::{Result, failure::derivation, failure::failure, failure::storage, run_derivation};
use std::{path::PathBuf, sync::Arc};
use trove_core::library::preview::{
    PreviewFailureCode as Code, PreviewRequest, RECIPE_VERSION, THUMBNAIL_MAX_EDGE,
};
use weft_core::{
    CancellationToken,
    items::{GetItem, ItemSpaceKey, LocalFileStatus},
    service::Owner,
};
use weft_ingest::{IngestRuntime, JobState};
use weft_media_derive::{
    CasSource, DerivationOutcome, DerivationRequest, Operation, ReadyDerivation, ToolIdentity,
    WorkerConfig,
};

/// Acquire only the actual Owner's CAS, outside admission and SQL locks.
pub(super) async fn acquire_use(owner: &Owner) -> Result<weft_core::files::FileUse> {
    use weft_core::{files::FileError, managed_files::ManagedFileError};
    owner
        .files()
        .map_err(|_| failure(Code::Storage))?
        .acquire_use()
        .await
        .map_err(|error| {
            failure(match error {
                ManagedFileError::Closed => Code::Closed,
                ManagedFileError::Capacity | ManagedFileError::File(FileError::Busy) => Code::Busy,
                ManagedFileError::Worker(_) => Code::Worker,
                ManagedFileError::File(_) => Code::Cas,
            })
        })
}

fn get(request: &PreviewRequest) -> GetItem {
    GetItem {
        space: ItemSpaceKey {
            app_id: "trove".into(),
            workspace_id: request.workspace_id().to_owned(),
        },
        item_id: request.source_item_id().to_owned(),
    }
}

pub(super) async fn original(owner: &Owner, request: &PreviewRequest) -> Result<()> {
    let current = owner
        .item_get_file_meta(get(request))
        .await
        .map_err(storage)?;
    if &current != request.expected() {
        return Err(failure(Code::VersionChanged));
    }
    Ok(())
}

pub(super) async fn execute(
    owner: Arc<Owner>,
    ingest: Arc<IngestRuntime>,
    request: PreviewRequest,
    tools: ToolIdentity,
    config: WorkerConfig,
    executable: PathBuf,
    stop: CancellationToken,
) -> Result<ReadyDerivation> {
    original(&owner, &request).await?;
    if stop.is_cancelled() {
        return Err(failure(Code::Cancelled));
    }
    // Borrow the already attached CAS, including an external product runtime binding. media derivation
    // independently copies and verifies original bytes through its read-only CAS.
    let files = owner.files().map_err(|_| failure(Code::Storage))?;
    let reader = files
        .open_reader(&request.expected().hash)
        .await
        .map_err(|_| failure(Code::NotReady))?;
    if reader.manifest().hash != request.expected().hash
        || reader.manifest().size != request.expected().size
    {
        return Err(failure(Code::VersionChanged));
    }
    drop(reader);
    let space = get(&request).space;
    let recipe = DerivationRequest {
        recipe_version: RECIPE_VERSION,
        source: CasSource {
            hash: request.expected().hash.clone(),
            version: request.expected().hash.clone(),
            size: request.expected().size,
        },
        operation: match &request {
            PreviewRequest::Thumbnail(_) => Operation::Thumbnail {
                max_edge: THUMBNAIL_MAX_EDGE,
            },
            PreviewRequest::Tile(tile) => Operation::Tile {
                region: weft_media_derive::Region {
                    x: tile.region.x,
                    y: tile.region.y,
                    width: tile.region.width,
                    height: tile.region.height,
                },
                max_edge: tile.max_edge,
            },
        },
        tools,
    };
    let submitted = recipe
        .submit(owner.identity().to_owned(), space.clone(), None)
        .map_err(derivation)?;
    let outcome = run_derivation(
        ingest.clone(),
        submitted.clone(),
        config,
        executable,
        stop.clone(),
        // media derivation owns this guard; the original operation retains its outer guard
        // after media derivation joins, through all publication/source verification below.
        acquire_use(&owner).await?,
    )
    .await
    .map_err(derivation)?;
    let ready = match outcome {
        DerivationOutcome::Ready(ready) => *ready,
        DerivationOutcome::Compacting(_) | DerivationOutcome::Compacted(_) => {
            return Err(failure(Code::NotReady));
        }
    };
    // An idempotent Thumbnail may name its source as the actual weft-ingest target.
    // The complete publication proofs below still apply to that same Item.
    if ready.request != recipe
        || ready.job.request != submitted
        || ready.job.state != JobState::Completed
        || ready.job.published_files != 1
        || (ready.item_id == request.source_item_id()
            && (!matches!(request, PreviewRequest::Thumbnail(_))
                || &ready.file != request.expected()))
    {
        return Err(failure(Code::NotReady));
    }
    // Re-read the actual weft-ingest target, rather than treating a computed key or a
    // historical compacted receipt as a durable Ready proof.
    let mut targets = ingest
        .jobs()
        .targets(&submitted.key, "", 2)
        .await
        .map_err(|error| derivation(error.into()))?;
    if targets.len() != 1 {
        return Err(failure(Code::NotReady));
    }
    let target = targets.pop().ok_or_else(|| failure(Code::NotReady))?;
    if target.item_id.as_deref() != Some(ready.item_id.as_str())
        || target.intent.and_then(|intent| intent.file).as_ref() != Some(&ready.file)
    {
        return Err(failure(Code::NotReady));
    }
    let output = GetItem {
        space: space.clone(),
        item_id: ready.item_id.clone(),
    };
    let published = owner.item_get_file_meta(output).await.map_err(storage)?;
    // Do not normalize application/octet-stream before this exact comparison.
    if published != ready.file {
        return Err(failure(Code::VersionChanged));
    }
    let local = owner
        .item_file_state(space, ready.item_id.clone())
        .await
        .map_err(storage)?;
    if local.hash != published.hash
        || local.status != LocalFileStatus::Ready
        || local.verified_bytes != published.size
    {
        return Err(failure(Code::NotReady));
    }
    let output = files
        .open_reader(&published.hash)
        .await
        .map_err(|_| failure(Code::NotReady))?;
    if output.manifest().hash != published.hash || output.manifest().size != published.size {
        return Err(failure(Code::VersionChanged));
    }
    drop(output);
    original(&owner, &request).await?;
    if stop.is_cancelled() {
        return Err(failure(Code::Cancelled));
    }
    // Both direct and wire callers require actual source/output facts, including
    // Completed reuse. The receipt validator never substitutes optional telemetry.
    super::operation::receipt(&ready, &request)?;
    Ok(ready)
}
