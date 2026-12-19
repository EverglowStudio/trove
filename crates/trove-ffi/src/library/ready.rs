//! Consume media derivation's actual durable result without making its foreign DTO constructible.
use super::{
    LibraryEntry, LibraryError, LibraryFile, LibraryItemKind, LibraryLocation, TroveLibraryMedia,
    native::Native,
    runtime::{Media, Runtime, Shared},
};
use std::{path::PathBuf, sync::Arc};
use weft_core::{
    client::Client,
    items::{GetItem, ItemSpaceKey},
};
use weft_media::{Representation, SourceIdentity};
use weft_media_derive::{Operation, ReadyDerivation};

pub(super) struct ImageWork {
    pub original: Arc<TroveLibraryMedia>,
    pub demand: weft_media::images::ImageDerivativeRequest,
    pub tools: weft_media_derive::ToolPaths,
    pub executable: PathBuf,
}

pub(super) async fn derive(
    shared: &Arc<Shared>,
    native: &Native,
    client: &Client,
    space: ItemSpaceKey,
    work: ImageWork,
    observer: &mut tokio::sync::oneshot::Sender<Result<Arc<TroveLibraryMedia>, LibraryError>>,
) -> Result<Arc<Media>, LibraryError> {
    // iOS cannot launch the native media derivation worker or inspect external image tools.
    if cfg!(target_os = "ios") {
        return Err(LibraryError::Unsupported);
    }
    if native.location != LibraryLocation::Local {
        return Err(LibraryError::Unsupported);
    }
    if !work.original.inner.owner.ptr_eq(&Arc::downgrade(shared)) {
        return Err(LibraryError::InvalidInput);
    }
    let original = work.original.info();
    if original.representation != crate::Representation::Original {
        return Err(LibraryError::InvalidInput);
    }
    let tools = work.tools.clone();
    let identities = tokio::task::spawn_blocking(move || weft_media_derive::inspect_tools(&tools))
        .await
        .map_err(|_| LibraryError::Worker)?
        .map_err(|_| LibraryError::Derivation)?;
    let file = original.file;
    let request = weft_media_derive::image_request(
        weft_media_derive::CasSource {
            version: file.hash.clone(),
            hash: file.hash,
            size: file.size,
        },
        work.demand,
        identities.image.ok_or(LibraryError::Unsupported)?,
    )
    .map_err(|_| LibraryError::Derivation)?;
    let stop = shared.cancellation();
    if stop.is_cancelled() || observer.is_closed() {
        return Err(LibraryError::Cancelled);
    }
    let files = native.host.get().files();
    // This original command keeps use through media derivation join and prepare/open_fixed.
    let _file_use = files
        .files()
        .acquire_use()
        .await
        .map_err(|error| remember_file_use_error(shared, error))?;
    let submitted = request
        .submit(files.owner().identity().to_owned(), space.clone(), None)
        .map_err(|_| LibraryError::Derivation)?;
    let cancel = weft_core::CancellationToken::new();
    let run = trove_host::image_preview::run_derivation(
        files.ingest(),
        submitted,
        weft_media_derive::WorkerConfig {
            cas_root: files.cas_root().to_path_buf(),
            scratch_root: files.root().join("media-derive-scratch"),
            tools: work.tools,
        },
        work.executable,
        cancel.clone(),
        files
            .files()
            .acquire_use()
            .await
            .map_err(|error| remember_file_use_error(shared, error))?,
    );
    tokio::pin!(run);
    // media derivation owns the process and weft-ingest joins. This accepted product command keeps the
    // actual run until successful completion or cancel_and_wait has drained it.
    let result = tokio::select! { biased;
        _ = stop.cancelled() => { cancel.cancel(); run.await },
        _ = observer.closed() => { cancel.cancel(); run.await },
        result = &mut run => result,
    };
    let ready = match result.map_err(|error| remember_error(shared, error))? {
        weft_media_derive::DerivationOutcome::Ready(ready) => *ready,
        weft_media_derive::DerivationOutcome::Compacting(_)
        | weft_media_derive::DerivationOutcome::Compacted(_) => {
            return Err(LibraryError::NotReady);
        }
    };
    prepare(shared, native, client, space, work.original, ready).await
}

fn remember_file_use_error(
    shared: &Shared,
    error: weft_core::managed_files::ManagedFileError,
) -> LibraryError {
    use weft_core::{files::FileError, managed_files::ManagedFileError};
    use weft_media_derive::Error;
    remember_error(
        shared,
        match error {
            ManagedFileError::Closed => Error::Closed,
            ManagedFileError::Capacity | ManagedFileError::File(FileError::Busy) => Error::Capacity,
            ManagedFileError::Worker(_) => Error::Worker,
            ManagedFileError::File(error) => error.into(),
        },
    )
}

fn remember_error(shared: &Shared, error: weft_media_derive::Error) -> LibraryError {
    use weft_media_derive::Error;
    let (primary, cleanup) = match &error {
        Error::Cleanup { primary, cleanup } => (classify(primary), Some(classify(cleanup))),
        _ => (classify(&error), None),
    };
    if primary != LibraryError::Cancelled || cleanup.is_some() {
        shared.remember_failure(primary, cleanup);
    }
    primary
}

fn classify(error: &weft_media_derive::Error) -> LibraryError {
    use weft_media_derive::Error;
    match error {
        Error::Invalid(_) => LibraryError::InvalidInput,
        Error::Changed => LibraryError::VersionChanged,
        Error::Capacity => LibraryError::Busy,
        Error::Cancelled => LibraryError::Cancelled,
        Error::Closed => LibraryError::Closed,
        Error::Worker => LibraryError::Worker,
        Error::Cleanup { primary, .. } => classify(primary),
        _ => LibraryError::Derivation,
    }
}

pub async fn open(
    runtime: Arc<Runtime>,
    original: Arc<TroveLibraryMedia>,
    ready: ReadyDerivation,
) -> Result<Arc<TroveLibraryMedia>, LibraryError> {
    runtime.open_ready(original, ready).await
}

pub(super) async fn prepare(
    shared: &Arc<Shared>,
    native: &Native,
    client: &Client,
    space: ItemSpaceKey,
    original: Arc<TroveLibraryMedia>,
    ready: ReadyDerivation,
) -> Result<Arc<Media>, LibraryError> {
    if native.location != LibraryLocation::Local {
        return Err(LibraryError::Unsupported);
    }
    if !original.inner.owner.ptr_eq(&Arc::downgrade(shared)) {
        return Err(LibraryError::InvalidInput);
    }
    let info = original.info();
    if info.representation != crate::Representation::Original {
        return Err(LibraryError::InvalidInput);
    }
    if ready.request.source.hash != info.file.hash
        || ready.request.source.size != info.file.size
        || ready.request.source.version != info.file.hash
    {
        return Err(LibraryError::VersionChanged);
    }
    let submitted = ready
        .request
        .submit(
            native.host.get().files().owner().identity().to_owned(),
            space.clone(),
            ready.job.request.parent_item_id.clone(),
        )
        .map_err(|_| LibraryError::Derivation)?;
    if ready.job.request != submitted
        || ready.job.state != weft_ingest::JobState::Completed
        || ready.job.published_files != 1
    {
        return Err(LibraryError::NotReady);
    }
    let current = client
        .item_get_file_meta(GetItem {
            space: space.clone(),
            item_id: info.item_id.clone(),
        })
        .await?;
    if current.hash != info.file.hash || current.size != info.file.size {
        return Err(LibraryError::VersionChanged);
    }
    let get = GetItem {
        space,
        item_id: ready.item_id.clone(),
    };
    let mut output = client.item_get_file_meta(get.clone()).await?;
    if output.hash != ready.file.hash || output.size != ready.file.size {
        return Err(LibraryError::VersionChanged);
    }
    output.media_type = ready.request.operation.media_type().into();
    let identity = SourceIdentity::Cas {
        hash: info.file.hash.clone(),
    };
    let representation = match &ready.request.operation {
        Operation::Thumbnail { .. } | Operation::Tile { .. } => {
            Representation::Preview { original: identity }
        }
        Operation::Remux { .. } => Representation::Remux { original: identity },
        Operation::H264Proxy { .. } => Representation::Proxy { original: identity },
    };
    // The old source requests backend Close before waiting. Platform image/pixel
    // owners must continue releasing resources, and the backend pump must stay alive.
    original.close().await?;
    let entry = LibraryEntry {
        item_id: info.item_id.clone(),
        entry_id: info.entry_id,
        display_name: info.display_name,
        kind: LibraryItemKind::File,
        file: Some(LibraryFile {
            hash: output.hash.clone(),
            size: output.size,
            media_type: output.media_type.clone(),
        }),
    };
    let bindings = super::authorized::AuthorizedFileBindings {
        source: super::authorized::BoundItemFile {
            item: GetItem {
                space: get.space.clone(),
                item_id: info.item_id,
            },
            expected_hash: info.file.hash,
            expected_size: info.file.size,
        },
        derived_output: Some(super::authorized::BoundItemFile {
            item: get,
            expected_hash: ready.file.hash.clone(),
            expected_size: ready.file.size,
        }),
    };
    let reservation = shared.reserve()?;
    let mut media = native
        .open_fixed(client, output, entry, representation, bindings)
        .await?;
    media.derivation = Some(ready);
    Ok(reservation.register(media, original.inner.revision, None))
}
