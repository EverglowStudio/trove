use super::{Result, failure::derivation, failure::failure, failure::storage};
use trove_core::library::remux::{
    MAX_OUTPUT_BYTES, PreviewFailureCode as Code, ReadyRemux, RemuxRequest, VideoSourceRequest,
};
use weft_core::{
    items::{GetItem, ItemFile, ItemSpaceKey, LocalFileStatus},
    service::Owner,
};
use weft_ingest::{IngestRuntime, JobState, SubmitJob};
use weft_media_derive::{CasSource, DerivationOutcome, DerivationRequest};

/// Only the Owner's real CAS participates; the retained guard is not a Ready receipt.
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

pub(super) fn space(request: &VideoSourceRequest) -> ItemSpaceKey {
    ItemSpaceKey {
        app_id: "trove".into(),
        workspace_id: request.workspace_id.clone(),
    }
}

pub(super) fn source(request: &VideoSourceRequest) -> CasSource {
    CasSource {
        hash: request.expected.hash.clone(),
        version: request.expected.hash.clone(),
        size: request.expected.size,
    }
}

pub(super) async fn original(owner: &Owner, request: &VideoSourceRequest) -> Result<()> {
    let get = GetItem {
        space: space(request),
        item_id: request.source_item_id.clone(),
    };
    if owner
        .item_get_file_meta(get.clone())
        .await
        .map_err(storage)?
        != request.expected
    {
        return Err(failure(Code::VersionChanged));
    }
    whole(owner, &request.expected).await?;
    if owner.item_get_file_meta(get).await.map_err(storage)? != request.expected {
        return Err(failure(Code::VersionChanged));
    }
    Ok(())
}

async fn whole(owner: &Owner, file: &ItemFile) -> Result<()> {
    let files = owner.files().map_err(|_| failure(Code::Storage))?;
    let reader = files
        .open_reader(&file.hash)
        .await
        .map_err(|_| failure(Code::NotReady))?;
    if reader.manifest().hash != file.hash || reader.manifest().size != file.size {
        return Err(failure(Code::VersionChanged));
    }
    // ready_path verifies every chunk, the whole hash and durable publication.
    // Keep the reader pin until it settles, including on observer disconnect.
    files
        .ready_path(&file.hash)
        .await
        .map_err(|_| failure(Code::NotReady))?;
    drop(reader);
    Ok(())
}

pub(super) async fn publication(
    owner: &Owner,
    ingest: &IngestRuntime,
    request: &RemuxRequest,
    recipe: DerivationRequest,
    submitted: SubmitJob,
    outcome: DerivationOutcome,
) -> Result<ReadyRemux> {
    let ready = match outcome {
        DerivationOutcome::Ready(ready) => *ready,
        DerivationOutcome::Compacting(_) | DerivationOutcome::Compacted(_) => {
            return Err(failure(Code::NotReady));
        }
    };
    if ready.request != recipe
        || ready.job.request != submitted
        || ready.job.state != JobState::Completed
        || ready.job.published_files != 1
        || ready.item_id == request.source.source_item_id
        || ready.file.size == 0
        || ready.file.size > MAX_OUTPUT_BYTES
    {
        return Err(failure(Code::NotReady));
    }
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
    let space = space(&request.source);
    let get = GetItem {
        space: space.clone(),
        item_id: ready.item_id.clone(),
    };
    // Keep the exact weft-ingest MIME; media presentation is a consumer decision.
    if owner
        .item_get_file_meta(get.clone())
        .await
        .map_err(storage)?
        != ready.file
    {
        return Err(failure(Code::VersionChanged));
    }
    whole(owner, &ready.file).await?;
    let local = owner
        .item_file_state(space, ready.item_id.clone())
        .await
        .map_err(storage)?;
    if local.hash != ready.file.hash
        || local.status != LocalFileStatus::Ready
        || local.verified_bytes != ready.file.size
    {
        return Err(failure(Code::NotReady));
    }
    if owner.item_get_file_meta(get).await.map_err(storage)? != ready.file {
        return Err(failure(Code::VersionChanged));
    }
    // A cached Ready cannot turn an already compacting/compacted job into a
    // current publication proof while whole-blob verification was in progress.
    match ingest
        .jobs()
        .query(&submitted.key)
        .await
        .map_err(|error| derivation(error.into()))?
    {
        weft_ingest::JobRecord::Full(job)
            if job.state == JobState::Completed
                && job.request == submitted
                && job.published_files == 1 => {}
        _ => return Err(failure(Code::NotReady)),
    }
    let receipt = ReadyRemux {
        output_item_id: ready.item_id,
        published_file: ready.file,
        recipe_key: recipe.key().map_err(derivation)?,
        recipe_version: recipe.recipe_version,
        producer: request.expected_producer.clone(),
        publication_command_id: submitted.key.command_id,
        streams: request.streams.clone(),
        reused: ready.reused,
    };
    receipt.validate().map_err(|_| failure(Code::NotReady))?;
    Ok(receipt)
}
