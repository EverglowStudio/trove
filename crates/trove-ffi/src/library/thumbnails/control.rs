use super::{
    LibraryThumbnailPhase as Phase, LibraryThumbnailsCloseReport, TroveLibraryThumbnail,
    output::Output,
    rows::{Result, same_source},
    window::Active,
};
use crate::library::{
    LIBRARY_MAX_MEDIA, LibraryEntry, LibraryError,
    image::output::Publication,
    preview::remote::{self, Failure},
    runtime::{Backing, Media, Reservation, Runtime, Shared},
};
use futures::{StreamExt, stream::FuturesUnordered};
use rust_runtime::BoxFuture;
use std::sync::{Arc, Mutex};
use trove_core::library::preview::{PreviewRequest, ThumbnailRequest};
use weft_core::{
    CancellationToken,
    client::Client,
    items::{GetItem, ItemFile, ItemSpaceKey},
};

impl Runtime {
    pub(super) fn set_visible_thumbnails(
        &self,
        revision: u64,
        entries: Vec<LibraryEntry>,
    ) -> Result<u64> {
        let mut state = self.shared.lock();
        state.ensure_open()?;
        if entries.is_empty() {
            state.thumbnails.withdraw();
            self.shared.publish(&state);
            return Ok(state.thumbnails.state().epoch);
        }
        // Reject invalid or closing windows before scanning the page or reaping any output.
        state.thumbnails.state().admit(&entries)?;
        state.directory().visible(revision, &entries)?;
        if state.control_uncertain {
            return Err(LibraryError::Unavailable);
        }
        let epoch = state.thumbnails.install(entries)?;
        self.shared.publish(&state);
        Ok(epoch)
    }

    pub(super) fn thumbnail(&self, epoch: u64, index: u32) -> Result<Arc<TroveLibraryThumbnail>> {
        let output = {
            let state = self.shared.lock();
            state.ensure_open()?;
            if epoch != state.thumbnails.state().epoch {
                return Err(LibraryError::Cancelled);
            }
            if state.directory().pending || state.directory().page.loading {
                return Err(LibraryError::NotReady);
            }
            let row = state
                .thumbnails
                .state()
                .rows
                .get(index as usize)
                .ok_or(LibraryError::InvalidInput)?;
            if row.phase != Phase::Ready {
                return Err(row.error.unwrap_or(LibraryError::NotReady));
            }
            state
                .thumbnails
                .outputs
                .get(&row.id)
                .cloned()
                .ok_or(LibraryError::NotReady)?
        };
        output.ensure_current(epoch)?;
        Ok(output)
    }

    pub(super) async fn close_thumbnails(&self) -> LibraryThumbnailsCloseReport {
        let done = {
            let mut state = self.shared.lock();
            state.thumbnails.withdraw();
            let done = state.thumbnails.done.clone();
            self.shared.publish(&state);
            done
        };
        done.wait().await
    }
}

/// One private foreground intent, not a request queue or another control owner.
pub(in crate::library) struct Foreground {
    shared: Arc<Shared>,
}
impl Drop for Foreground {
    fn drop(&mut self) {
        self.shared.lock().foreground = false;
        self.shared.wake.notify_one();
    }
}

impl Shared {
    pub(in crate::library) fn control_uncertain(&self) {
        let mut state = self.lock();
        state.control_uncertain = true;
        if let Some(active) = &state.thumbnails.active {
            active.cancel.cancel();
        }
        self.publish(&state);
    }

    pub(in crate::library) async fn foreground(
        self: &Arc<Self>,
        cancel: &CancellationToken,
    ) -> Result<Foreground> {
        let mut changes = self.views.subscribe();
        {
            let mut state = self.lock();
            state.ensure_open()?;
            if state.control_uncertain {
                return Err(LibraryError::Unavailable);
            }
            if state.foreground {
                return Err(LibraryError::Busy);
            }
            state.foreground = true;
            state.thumbnails.foreground();
            self.publish(&state);
        }
        let guard = Foreground {
            shared: self.clone(),
        };
        loop {
            {
                let state = self.lock();
                state.ensure_open()?;
                if cancel.is_cancelled() {
                    return Err(LibraryError::Cancelled);
                }
                if state.control_uncertain {
                    return Err(LibraryError::Unavailable);
                }
                if state.thumbnails.active.is_none() {
                    return Ok(guard);
                }
            }
            tokio::select! {
                _ = cancel.cancelled() => return Err(LibraryError::Cancelled),
                changed = changes.changed() => { changed.map_err(|_| LibraryError::Worker)?; },
            }
        }
    }

    pub(in crate::library) async fn reserve_foreground(self: &Arc<Self>) -> Result<Reservation> {
        loop {
            let victim = {
                let mut state = self.lock();
                state.ensure_open()?;
                if !state.foreground {
                    return Err(LibraryError::Busy);
                }
                state.prune();
                if state.media.len() + state.reserved < LIBRARY_MAX_MEDIA {
                    state.reserved += 1;
                    return Ok(Reservation {
                        shared: self.clone(),
                        pending: true,
                    });
                }
                let output = state
                    .thumbnails
                    .yield_last()
                    .or_else(|| state.thumbnails.draining.first().cloned())
                    .ok_or(LibraryError::Busy)?;
                self.publish(&state);
                output
            };
            // This future is polled alongside the directory owner. Publishing
            // Yielded precedes waiting for the renderer's actual pixel leases.
            let closed = victim.media.close().await;
            self.media_failure(&victim.media, closed);
            reap(self);
        }
    }
}

#[derive(Clone)]
struct Key {
    task: rust_state::TaskId,
    row: u64,
    navigation: u64,
    source: LibraryEntry,
}

pub(in crate::library) fn start(
    shared: &Arc<Shared>,
    client: &Client,
    space: &ItemSpaceKey,
    backing: &Arc<Backing>,
) -> Option<BoxFuture<'static, ()>> {
    let (key, cancel, reservation) = {
        let mut state = shared.lock();
        if state.directory().page.closing
            || state.directory().page.loading
            || state.directory().pending
            || state.thumbnails.state().closing
            || state.foreground
            || state.control_uncertain
            || state.thumbnails.active.is_some()
        {
            return None;
        }
        state.prune();
        let available = state.media.len() + state.reserved < LIBRARY_MAX_MEDIA;
        if !available {
            if state
                .thumbnails
                .state()
                .rows
                .iter()
                .any(|row| row.phase == Phase::Pending)
            {
                state.thumbnails.foreground();
                shared.publish(&state);
            }
            return None;
        }
        let (task, work) = state.thumbnails.prepare()?;
        let key = Key {
            task,
            row: work.row,
            navigation: state.directory().navigation_epoch,
            source: work.source,
        };
        let cancel = CancellationToken::new();
        state.thumbnails.active = Some(Active {
            task,
            cancel: cancel.clone(),
        });
        state.reserved += 1;
        shared.publish(&state);
        (
            key,
            cancel,
            Reservation {
                shared: shared.clone(),
                pending: true,
            },
        )
    };
    let (shared, client, space, backing) = (
        shared.clone(),
        client.clone(),
        space.clone(),
        backing.clone(),
    );
    Some(Box::pin(async move {
        let result = prepare(
            &shared,
            &client,
            &space,
            &backing,
            &key,
            &cancel,
            reservation,
        )
        .await;
        let mut state = shared.lock();
        state.thumbnails.active = None;
        if let Err(failure) = result {
            let primary = failure.primary;
            state.control_uncertain |= !failure.settled;
            state.thumbnails.report.operation_settled &= failure.settled;
            if failure.remember || primary != LibraryError::Cancelled || !failure.cleanup.is_empty()
            {
                // One actual operation completion is consumed once by this worker.
                if state.thumbnails.report.first_error.is_some() && !failure.cleanup.is_empty() {
                    state.thumbnails.report.record(primary);
                } else {
                    state.thumbnails.report.first_error.get_or_insert(primary);
                }
                for error in &failure.cleanup {
                    state.thumbnails.report.record(*error);
                }
                state.remember_failure(primary, failure.cleanup);
            }
            state.thumbnails.prepared(key.task, Err(primary));
        }
        shared.publish(&state);
    }))
}

fn expected(source: &LibraryEntry) -> Result<ItemFile> {
    let file = source.file.as_ref().ok_or(LibraryError::InvalidInput)?;
    Ok(ItemFile {
        hash: file.hash.clone(),
        size: file.size,
        media_type: file.media_type.clone(),
    })
}

fn current(shared: &Shared, key: &Key, cancel: &CancellationToken) -> Result<Option<u64>> {
    let state = shared.lock();
    if state.directory().page.closing
        || cancel.is_cancelled()
        || state.directory().navigation_epoch != key.navigation
    {
        return Err(LibraryError::Cancelled);
    }
    if !state
        .thumbnails
        .state()
        .rows
        .iter()
        .any(|row| row.id == key.row && same_source(&row.source, &key.source))
    {
        return Err(LibraryError::Cancelled);
    }
    Ok(
        (!state.directory().pending && !state.directory().page.loading)
            .then_some(state.directory().generation),
    )
}

async fn verified(
    shared: &Shared,
    client: &Client,
    backing: &Backing,
    space: &ItemSpaceKey,
    key: &Key,
    cancel: &CancellationToken,
    publication: Option<(&str, &ItemFile)>,
) -> Result<u64> {
    let mut changes = shared.views.subscribe();
    loop {
        let Some(generation) = current(shared, key, cancel)? else {
            tokio::select! {
                _ = cancel.cancelled() => return Err(LibraryError::Cancelled),
                changed = changes.changed() => { changed.map_err(|_| LibraryError::Worker)?; },
            }
            continue;
        };
        verify_file(
            client,
            backing,
            space,
            &key.source.item_id,
            &expected(&key.source)?,
        )
        .await?;
        if let Some((item, file)) = publication {
            verify_file(client, backing, space, item, file).await?;
        }
        if current(shared, key, cancel)? == Some(generation) {
            return Ok(generation);
        }
    }
}

pub(in crate::library) async fn verify_file(
    client: &Client,
    backing: &Backing,
    space: &ItemSpaceKey,
    item: &str,
    file: &ItemFile,
) -> Result<()> {
    backing.verify_pairing_live(space).await?;
    let actual = client
        .item_get_file_meta(GetItem {
            space: space.clone(),
            item_id: item.to_owned(),
        })
        .await?;
    if actual != *file {
        return Err(LibraryError::VersionChanged);
    }
    Ok(())
}

async fn prepare(
    shared: &Arc<Shared>,
    client: &Client,
    space: &ItemSpaceKey,
    backing: &Backing,
    key: &Key,
    cancel: &CancellationToken,
    reservation: Reservation,
) -> std::result::Result<(), Failure> {
    verified(shared, client, backing, space, key, cancel, None)
        .await
        .map_err(Failure::new)?;
    let request = PreviewRequest::Thumbnail(ThumbnailRequest {
        workspace_id: space.workspace_id.clone(),
        source_item_id: key.source.item_id.clone(),
        expected: expected(&key.source).map_err(Failure::new)?,
    });
    let publication = derive(client, space, backing, &request, cancel).await?;
    verified(
        shared,
        client,
        backing,
        space,
        key,
        cancel,
        Some((&publication.item_id, &publication.file)),
    )
    .await
    .map_err(Failure::new)?;
    let media = publication
        .open_media(client, backing, space, key.source.clone())
        .await
        .map_err(Failure::new)?;
    let revision = shared.lock().directory().page.revision;
    let output = Arc::new(Output {
        media: reservation.register(media, revision, None),
        parent: Arc::downgrade(shared),
        row: key.row,
        navigation: key.navigation,
        source: key.source.clone(),
        published_item: publication.item_id,
        published_file: publication.file,
        sealed: Mutex::new(None),
    });
    // An opened but never delivered candidate remains owned through close.
    loop {
        let generation = match verified(
            shared,
            client,
            backing,
            space,
            key,
            cancel,
            Some((&output.published_item, &output.published_file)),
        )
        .await
        {
            Ok(generation) => generation,
            Err(error) => {
                if error != LibraryError::Cancelled {
                    shared.remember_failure(error, std::iter::empty());
                    shared
                        .lock()
                        .thumbnails
                        .report
                        .first_error
                        .get_or_insert(error);
                }
                output.seal(error);
                let closed = output.media.close().await;
                let errors = match &closed {
                    Ok(report) => {
                        crate::library::error::media_close_errors(report).collect::<Vec<_>>()
                    }
                    Err(error) => vec![*error],
                };
                shared.media_failure(&output.media, closed);
                let mut state = shared.lock();
                for error in errors {
                    state.thumbnails.media_failed = true;
                    state.thumbnails.report.record(error);
                }
                return Err(Failure::new(error));
            }
        };
        let mut state = shared.lock();
        if state.directory().page.closing
            || cancel.is_cancelled()
            || state.directory().navigation_epoch != key.navigation
        {
            drop(state);
            continue;
        }
        if state.directory().pending || state.directory().generation != generation {
            continue;
        }
        if state.thumbnails.prepared(
            key.task,
            Ok(Arc::new(TroveLibraryThumbnail {
                inner: output.clone(),
            })),
        ) {
            shared.publish(&state);
            return Ok(());
        }
        // A retired task owns its candidate until the cancellation path above drains it.
        cancel.cancel();
    }
}

async fn derive(
    client: &Client,
    space: &ItemSpaceKey,
    backing: &Backing,
    request: &PreviewRequest,
    cancel: &CancellationToken,
) -> std::result::Result<Publication, Failure> {
    if cancel.is_cancelled() {
        return Err(Failure::new(LibraryError::Cancelled));
    }
    #[cfg(unix)]
    if let Backing::Native(native) = backing
        && native.location == crate::library::LibraryLocation::Local
    {
        if cfg!(target_os = "ios") {
            return Err(Failure::new(LibraryError::Unsupported));
        }
        let PreviewRequest::Thumbnail(request_value) = request else {
            return Err(Failure::new(LibraryError::InvalidInput));
        };
        let ready = native
            .host
            .get()
            .image_thumbnail(request_value.clone(), cancel.clone())
            .await
            .map_err(Failure::preview)?;
        return Publication::local(ready, request, native, space).map_err(Failure::new);
    }
    backing
        .verify_pairing_live(space)
        .await
        .map_err(Failure::new)?;
    Publication::remote(
        remote::execute(client, request.clone(), cancel).await?,
        request,
    )
    .map_err(Failure::new)
}

/// Observe close_result, not a requested Close or a hidden output, to reclaim slots.
pub(in crate::library) fn reap(shared: &Shared) {
    let mut state = shared.lock();
    let changed = state.thumbnails.reap_outputs();
    let mut completed = Vec::new();
    state.thumbnails.draining.retain(|output| {
        if let Some(result) = output.media.session.inner.snapshot().close_result {
            completed.push((output.media.clone(), result));
            false
        } else {
            true
        }
    });
    let closing = state.thumbnails.state().closing;
    for (_, result) in &completed {
        for error in crate::library::error::media_close_errors(result) {
            state.thumbnails.media_failed = true;
            state.thumbnails.report.record(error);
        }
    }
    state.thumbnails.finish_close();
    if changed || !completed.is_empty() || closing != state.thumbnails.state().closing {
        shared.publish(&state);
    }
    drop(state);
    for (media, result) in completed {
        shared.media_failure(&media, Ok(result));
    }
    shared.lock().prune();
}

/// Rebuilt only when work/state changes. Each stream waits for an actual media
/// transition; no sleeps, Busy retries or periodic capacity checks are involved.
pub(in crate::library) async fn media_changed(media: Vec<Arc<Media>>) {
    let mut waiting = FuturesUnordered::new();
    for media in media {
        waiting.push(async move {
            let mut states = media.session.inner.states();
            let initial = media.session.inner.snapshot().phase;
            while let Some(state) = states.next().await {
                if state.close_result.is_some() || state.phase != initial {
                    return;
                }
            }
        });
    }
    if waiting.next().await.is_none() {
        std::future::pending::<()>().await;
    }
}
