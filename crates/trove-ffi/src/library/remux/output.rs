use super::{RemuxWork, Result, TroveLibraryVideoProbe, remote};
use crate::library::{
    LibraryEntry, LibraryError, LibraryFile, LibraryItemKind, TroveLibraryMedia,
    runtime::{Backing, Media, Shared},
};
use futures::StreamExt;
use std::{future::Future, sync::Arc};
use tokio::sync::oneshot;
use trove_core::library::remux::{RemoteRemuxRequest, RemoteRemuxResult, VideoSourceRequest};
use weft_core::{
    CancellationToken,
    client::Client,
    items::{GetItem, ItemFile, ItemSpaceKey},
};
use weft_media::{MediaPhase, Representation, SourceIdentity};

type ProbeReply = oneshot::Sender<Result<Arc<TroveLibraryVideoProbe>>>;
type MediaReply = oneshot::Sender<Result<Arc<TroveLibraryMedia>>>;

pub(in crate::library) async fn prepare_probe(
    shared: &Arc<Shared>,
    backing: &Backing,
    client: &Client,
    space: ItemSpaceKey,
    revision: u64,
    original: Arc<TroveLibraryMedia>,
    observer: &mut ProbeReply,
) -> Result<Arc<TroveLibraryVideoProbe>> {
    current(shared, revision, &original)?;
    supported(backing)?;
    let request = source(&space, &original);
    request.validate()?;
    let cancel = CancellationToken::new();
    let work = async {
        let _foreground = shared.foreground(&cancel).await?;
        current(shared, revision, &original)?;
        check_source(client, backing, &space, &request).await?;
        current(shared, revision, &original)?;
        backing.verify_pairing_live(&space).await?;
        let result = remote::execute(
            shared,
            client,
            backing,
            &original,
            RemoteRemuxRequest::Probe(request.clone()),
            &cancel,
        )
        .await?;
        let RemoteRemuxResult::Probed(receipt) = result else {
            return Err(LibraryError::Integrity);
        };
        if receipt.source != request {
            return Err(LibraryError::Integrity);
        }
        current(shared, revision, &original)?;
        check_source(client, backing, &space, &request).await?;
        check_page(
            shared,
            client,
            backing,
            &space,
            &original,
            &request.workspace_id,
        )
        .await?;
        current(shared, revision, &original)?;
        Ok(receipt)
    };
    let receipt = owned(shared, revision, &original, observer, &cancel, work).await?;
    Ok(Arc::new(TroveLibraryVideoProbe {
        original,
        owner: Arc::downgrade(shared),
        revision,
        receipt,
    }))
}

pub(in crate::library) async fn prepare_remux(
    shared: &Arc<Shared>,
    backing: &Backing,
    client: &Client,
    space: ItemSpaceKey,
    revision: u64,
    work: RemuxWork,
    observer: &mut MediaReply,
) -> Result<Arc<Media>> {
    let RemuxWork { probe, request } = work;
    if !probe.owner.ptr_eq(&Arc::downgrade(shared)) {
        return Err(LibraryError::InvalidInput);
    }
    if probe.revision != revision {
        return Err(LibraryError::Cancelled);
    }
    let original = &probe.original;
    current(shared, revision, original)?;
    supported(backing)?;
    request.validate_for(&probe.receipt)?;
    if source(&space, original) != request.source {
        return Err(LibraryError::VersionChanged);
    }
    let cancel = CancellationToken::new();
    let control = async {
        let foreground = shared.foreground(&cancel).await?;
        current(shared, revision, original)?;
        check_source(client, backing, &space, &request.source).await?;
        current(shared, revision, original)?;
        backing.verify_pairing_live(&space).await?;
        let result = remote::execute(
            shared,
            client,
            backing,
            original,
            RemoteRemuxRequest::Remux(request.clone()),
            &cancel,
        )
        .await?;
        let RemoteRemuxResult::Ready(ready) = result else {
            return Err(LibraryError::Integrity);
        };
        current(shared, revision, original)?;
        check_source(client, backing, &space, &request.source).await?;
        let get = GetItem {
            space: space.clone(),
            item_id: ready.output_item_id.clone(),
        };
        backing.verify_pairing_live(&space).await?;
        let file = client.item_get_file_meta(get.clone()).await?;
        if file != ready.published_file {
            return Err(LibraryError::VersionChanged);
        }
        // The publication lookup may overlap a source mutation; pin it again after both reads.
        check_source(client, backing, &space, &request.source).await?;
        check_page(
            shared,
            client,
            backing,
            &space,
            original,
            &request.source.workspace_id,
        )
        .await?;
        current(shared, revision, original)?;
        Ok((foreground, get, file))
    };
    let (_foreground, get, mut file) =
        owned(shared, revision, original, observer, &cancel, control).await?;
    current(shared, revision, original)?;
    if observer.is_closed() {
        return Err(LibraryError::Cancelled);
    }
    let info = original.info();
    // Intentional replacement starts only after the control and publication are verified.
    // Stop watching Original closure now; our own close must not cancel a valid replacement.
    original.close().await?;
    shared.current(revision)?;
    if observer.is_closed() {
        return Err(LibraryError::Cancelled);
    }
    check_source(client, backing, &space, &request.source).await?;
    backing.verify_pairing_live(&space).await?;
    if client.item_get_file_meta(get.clone()).await? != file {
        return Err(LibraryError::VersionChanged);
    }
    shared.current(revision)?;
    if observer.is_closed() {
        return Err(LibraryError::Cancelled);
    }
    let published_file = file.clone();
    file.media_type = "video/mp4".into();
    let representation = Representation::Remux {
        original: SourceIdentity::Cas {
            hash: request.source.expected.hash.clone(),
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
    let reservation = shared.reserve_foreground().await?;
    // Keep this exact open future owned through late observer/Library cancellation. Runtime's
    // existing deliver path registers and drains a late result instead of leaking the source.
    #[cfg(unix)]
    let bindings = crate::library::authorized::AuthorizedFileBindings {
        source: crate::library::authorized::BoundItemFile {
            item: GetItem {
                space: space.clone(),
                item_id: request.source.source_item_id.clone(),
            },
            expected_hash: request.source.expected.hash.clone(),
            expected_size: request.source.expected.size,
        },
        derived_output: Some(crate::library::authorized::BoundItemFile {
            item: get.clone(),
            expected_hash: published_file.hash.clone(),
            expected_size: published_file.size,
        }),
    };
    let media = match backing {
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
    let media = reservation.register(media, revision, None);
    let verified = async {
        shared.current(revision)?;
        if observer.is_closed() {
            return Err(LibraryError::Cancelled);
        }
        check_source(client, backing, &space, &request.source).await?;
        backing.verify_pairing_live(&space).await?;
        if client.item_get_file_meta(get).await? != published_file {
            return Err(LibraryError::VersionChanged);
        }
        check_source(client, backing, &space, &request.source).await?;
        check_page(
            shared,
            client,
            backing,
            &space,
            original,
            &request.source.workspace_id,
        )
        .await?;
        shared.current(revision)?;
        if observer.is_closed() {
            return Err(LibraryError::Cancelled);
        }
        Ok(())
    }
    .await;
    if let Err(error) = verified {
        let closed = media.close().await;
        shared.media_failure(&media, closed);
        return Err(error);
    }
    Ok(media)
}

pub(in crate::library) fn deliver_probe(
    shared: &Arc<Shared>,
    revision: u64,
    result: Result<Arc<TroveLibraryVideoProbe>>,
    reply: ProbeReply,
) {
    let result = result.and_then(|probe| {
        current(shared, revision, &probe.original)?;
        if reply.is_closed() {
            return Err(LibraryError::Cancelled);
        }
        Ok(probe)
    });
    // A late probe holds no output/resource owner; dropping it only releases its retained Original.
    let _ = reply.send(result);
}

fn supported(backing: &Backing) -> Result<()> {
    #[cfg(unix)]
    if let Backing::Native(native) = backing
        && native.location == crate::library::LibraryLocation::Local
    {
        return Err(LibraryError::Unsupported);
    }
    #[cfg(not(unix))]
    let _ = backing;
    Ok(())
}

fn current(shared: &Arc<Shared>, revision: u64, original: &TroveLibraryMedia) -> Result<()> {
    if !original.inner.owner.ptr_eq(&Arc::downgrade(shared))
        || original.info().representation != crate::Representation::Original
    {
        return Err(LibraryError::InvalidInput);
    }
    if matches!(
        original.inner.session.inner.snapshot().phase,
        MediaPhase::Closing | MediaPhase::Closed
    ) {
        return Err(LibraryError::Closed);
    }
    shared.original(revision, original)?;
    let info = original.info();
    if !shared.lock().directory().page.entries.iter().any(|entry| {
        entry.item_id == info.item_id
            && entry.entry_id == info.entry_id
            && entry.file.as_ref() == Some(&info.file)
    }) {
        return Err(LibraryError::VersionChanged);
    }
    Ok(())
}

fn source(space: &ItemSpaceKey, original: &TroveLibraryMedia) -> VideoSourceRequest {
    let info = original.info();
    VideoSourceRequest {
        workspace_id: space.workspace_id.clone(),
        source_item_id: info.item_id,
        expected: ItemFile {
            hash: info.file.hash,
            size: info.file.size,
            media_type: info.file.media_type,
        },
    }
}

async fn check_source(
    client: &Client,
    backing: &Backing,
    space: &ItemSpaceKey,
    request: &VideoSourceRequest,
) -> Result<()> {
    backing.verify_pairing_live(space).await?;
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

pub(super) async fn check_page(
    shared: &Shared,
    client: &Client,
    backing: &Backing,
    space: &ItemSpaceKey,
    original: &TroveLibraryMedia,
    workspace: &str,
) -> Result<()> {
    use trove_core::library::{ItemChildrenAnchor, Library};
    backing.verify_pairing_live(space).await?;
    let revision = original.inner.revision;
    shared.current(revision)?;
    let (parent, anchor) = {
        let state = shared.lock();
        (
            state.directory().page.parent_item_id.clone(),
            state
                .directory()
                .page
                .entries
                .first()
                .cloned()
                .ok_or(LibraryError::VersionChanged)?,
        )
    };
    let library = Library::new(client.clone(), workspace);
    let anchor = match parent {
        Some(parent_id) => ItemChildrenAnchor::Entry {
            parent_id,
            entry_id: anchor.entry_id.ok_or(LibraryError::Integrity)?,
        },
        None => ItemChildrenAnchor::Root {
            item_id: anchor.item_id,
        },
    };
    // The live anchor, its directory and the bounded window share one SQL read.
    // Recheck the exact source entry below; unrelated publications may change the space.
    let page = library
        .children_window(anchor, crate::library::LIBRARY_PAGE_SIZE)
        .await
        .map_err(|error| {
            if error.code == weft_core::ErrorCode::NotFound {
                LibraryError::VersionChanged
            } else {
                error.into()
            }
        })?;
    let info = original.info();
    if !page
        .entries
        .into_iter()
        .map(crate::library::runtime::entry)
        .any(|entry| {
            entry.item_id == info.item_id
                && entry.entry_id == info.entry_id
                && entry.file.as_ref() == Some(&info.file)
        })
    {
        return Err(LibraryError::VersionChanged);
    }
    shared.current(revision)
}

async fn owned<T, R>(
    shared: &Shared,
    revision: u64,
    original: &TroveLibraryMedia,
    observer: &mut oneshot::Sender<R>,
    cancel: &CancellationToken,
    work: impl Future<Output = Result<T>>,
) -> Result<T> {
    tokio::pin!(work);
    tokio::select! { biased;
        _ = shared.superseded(revision) => {},
        _ = retired(original) => {},
        _ = observer.closed() => {},
        result = &mut work => return result,
    }
    cancel.cancel();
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
