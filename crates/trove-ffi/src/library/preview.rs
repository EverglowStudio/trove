//! Owned, fixed-source thumbnail control. Wire receipts never become local media derivation proofs.

pub(super) mod remote;
#[cfg(all(test, unix))]
mod tests;

use super::{
    LibraryEntry, LibraryError, LibraryFile, LibraryItemKind, TroveLibraryMedia,
    runtime::{Backing, Media, Shared},
};
use futures::StreamExt;
use std::{future::Future, sync::Arc};
use tokio::sync::oneshot;
#[cfg(unix)]
use trove_core::library::preview::PreviewFailure;
use trove_core::library::preview::{PreviewFailureCode, ThumbnailRequest};
use weft_core::{
    CancellationToken,
    client::Client,
    items::{GetItem, ItemFile, ItemSpaceKey},
};
use weft_media::{MediaPhase, Representation, SourceIdentity};

type Result<T> = std::result::Result<T, LibraryError>;
type Reply = oneshot::Sender<Result<Arc<TroveLibraryMedia>>>;

pub(super) async fn prepare(
    shared: &Arc<Shared>,
    backing: &Backing,
    client: &Client,
    space: ItemSpaceKey,
    revision: u64,
    original: Arc<TroveLibraryMedia>,
    observer: &mut Reply,
) -> Result<Arc<Media>> {
    let target_validated = original.inner.target_validated;
    if !original.inner.owner.ptr_eq(&Arc::downgrade(shared))
        || original.info().representation != crate::Representation::Original
    {
        return Err(LibraryError::InvalidInput);
    }
    shared.original(revision, &original)?;
    if observer.is_closed() {
        return Err(LibraryError::Cancelled);
    }
    let info = original.info();
    let request = ThumbnailRequest {
        workspace_id: space.workspace_id.clone(),
        source_item_id: info.item_id.clone(),
        expected: ItemFile {
            hash: info.file.hash.clone(),
            size: info.file.size,
            media_type: info.file.media_type.clone(),
        },
    };
    check_source(client, backing, &space, &request).await?;
    shared.original(revision, &original)?;
    if observer.is_closed() {
        return Err(LibraryError::Cancelled);
    }
    let cancel = CancellationToken::new();
    #[cfg(unix)]
    if let Backing::Native(native) = backing
        && native.location == super::LibraryLocation::Local
    {
        let work = async {
            native
                .host
                .get()
                .image_thumbnail(request.clone(), cancel.clone())
                .await
                .map_err(|failure| remember_failure(shared, failure))
        };
        let ready = owned(shared, revision, &original, observer, &cancel, work).await?;
        shared.original(revision, &original)?;
        check_source(client, backing, &space, &request).await?;
        if ready.request.source.hash != request.expected.hash
            || ready.request.source.size != request.expected.size
            || ready.request.source.version != request.expected.hash
            || ready.request.recipe_version != trove_core::library::preview::RECIPE_VERSION
            || ready.request.operation
                != (weft_media_derive::Operation::Thumbnail {
                    max_edge: trove_core::library::preview::THUMBNAIL_MAX_EDGE,
                })
            || client
                .item_get_file_meta(GetItem {
                    space: space.clone(),
                    item_id: ready.item_id.clone(),
                })
                .await?
                != ready.file
        {
            return Err(LibraryError::VersionChanged);
        }
        shared.original(revision, &original)?;
        if observer.is_closed() {
            return Err(LibraryError::Cancelled);
        }
        return super::ready::prepare(shared, native, client, space, original, ready).await;
    }
    backing.verify_pairing_live(&space).await?;
    let work = remote::thumbnail(shared, client, request.clone(), &cancel);
    let ready = owned(shared, revision, &original, observer, &cancel, work).await?;
    shared.original(revision, &original)?;
    check_source(client, backing, &space, &request).await?;
    let get = GetItem {
        space: space.clone(),
        item_id: ready.output_item_id,
    };
    backing.verify_pairing_live(&space).await?;
    let mut file = client.item_get_file_meta(get.clone()).await?;
    // Compare the original publication metadata before applying the recipe MIME.
    if file != ready.published_file {
        return Err(LibraryError::VersionChanged);
    }
    shared.original(revision, &original)?;
    if observer.is_closed() {
        return Err(LibraryError::Cancelled);
    }
    file.media_type = "image/png".into();
    let representation = Representation::Preview {
        original: SourceIdentity::Cas {
            hash: request.expected.hash.clone(),
        },
    };
    let entry = LibraryEntry {
        item_id: info.item_id,
        entry_id: info.entry_id,
        display_name: info.display_name,
        kind: LibraryItemKind::File,
        file: Some(LibraryFile {
            hash: file.hash.clone(),
            size: file.size,
            media_type: file.media_type.clone(),
        }),
    };
    // begin_close asks the existing backend to release its pixels and leases.
    // Its pump must keep running; no foreign renderer may await this future while
    // retaining allocations that the original session is waiting to reclaim.
    original.close().await?;
    if target_validated {
        shared.lock().ensure_open()?;
    } else {
        shared.current(revision)?;
    }
    if observer.is_closed() {
        return Err(LibraryError::Cancelled);
    }
    let reservation = shared.reserve()?;
    #[cfg(unix)]
    let bindings = super::authorized::AuthorizedFileBindings {
        source: super::authorized::BoundItemFile {
            item: GetItem {
                space: get.space.clone(),
                item_id: request.source_item_id,
            },
            expected_hash: request.expected.hash,
            expected_size: request.expected.size,
        },
        derived_output: Some(super::authorized::BoundItemFile {
            item: get,
            expected_hash: ready.published_file.hash,
            expected_size: ready.published_file.size,
        }),
    };
    let mut media = match backing {
        #[cfg(unix)]
        Backing::Native(native) => {
            native
                .open_fixed(client, file, entry, representation, bindings)
                .await
        }
        #[cfg(unix)]
        Backing::Daemon(daemon) => {
            daemon
                .open_fixed(client, file, entry, representation, bindings)
                .await
        }
        Backing::Web(web) => web.open_fixed(client, file, entry, representation).await,
    }?;
    media.target_validated = target_validated;
    Ok(reservation.register(media, revision, None))
}

async fn check_source(
    client: &Client,
    backing: &Backing,
    space: &ItemSpaceKey,
    request: &ThumbnailRequest,
) -> Result<()> {
    backing.verify_pairing_live(space).await?;
    check_source_metadata(client, space, request).await
}

async fn check_source_metadata(
    client: &Client,
    space: &ItemSpaceKey,
    request: &ThumbnailRequest,
) -> Result<()> {
    let actual = client
        .item_get_file_meta(GetItem {
            space: space.clone(),
            item_id: request.source_item_id.clone(),
        })
        .await?;
    if actual != request.expected {
        return Err(LibraryError::VersionChanged);
    }
    Ok(())
}

async fn owned<T>(
    shared: &Shared,
    revision: u64,
    original: &TroveLibraryMedia,
    observer: &mut Reply,
    cancel: &CancellationToken,
    work: impl Future<Output = Result<T>>,
) -> Result<T> {
    let target_validated = original.inner.target_validated;
    tokio::pin!(work);
    tokio::select! { biased;
        _ = async {
            if target_validated {
                shared.stop.cancelled().await;
            } else {
                shared.superseded(revision).await;
            }
        } => {},
        _ = retired(original) => {},
        _ = observer.closed() => {},
        result = &mut work => return result,
    }
    cancel.cancel();
    // Keep the exact start/stream/control future alive until actual settlement.
    // In particular, pre-Accepted cancellation must still learn an operation ID.
    match work.await {
        Ok(_) => Err(LibraryError::Cancelled),
        Err(error) => Err(error),
    }
}

async fn retired(original: &TroveLibraryMedia) {
    let mut states = original.inner.session.inner.states();
    while let Some(state) = states.next().await {
        if matches!(state.phase, MediaPhase::Closing | MediaPhase::Closed) {
            return;
        }
    }
}

#[cfg(unix)]
fn remember_failure(shared: &Shared, failure: PreviewFailure) -> LibraryError {
    let primary = classify(failure.primary);
    if primary != LibraryError::Cancelled || !failure.cleanup.is_empty() {
        shared.remember_failure(primary, failure.cleanup.into_iter().map(classify));
    }
    primary
}

pub(super) fn classify(code: PreviewFailureCode) -> LibraryError {
    use PreviewFailureCode as Code;
    match code {
        Code::InvalidInput => LibraryError::InvalidInput,
        Code::VersionChanged => LibraryError::VersionChanged,
        Code::NotReady => LibraryError::NotReady,
        Code::Busy => LibraryError::Busy,
        Code::Cancelled => LibraryError::Cancelled,
        Code::Closed => LibraryError::Closed,
        Code::Unsupported => LibraryError::Unsupported,
        Code::Storage => LibraryError::Storage,
        Code::Worker => LibraryError::Worker,
        Code::Unavailable => LibraryError::Unavailable,
        Code::Derivation
        | Code::Timeout
        | Code::Io
        | Code::Cas
        | Code::Ingest
        | Code::Host
        | Code::Job
        | Code::Media
        | Code::Tool => LibraryError::Derivation,
    }
}
