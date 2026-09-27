use super::{
    LibraryThumbnailPhase as Phase, LibraryThumbnailsCloseReport, TroveLibraryThumbnail,
    output::Output,
    window::{Active, Result, same_source, validate_entries},
};
use crate::library::{
    LIBRARY_MAX_MEDIA, LibraryEntry, LibraryError,
    image::output::Publication,
    preview::remote::{self, Failure},
    runtime::{Backing, Media, Reservation, Runtime, Shared},
};
use futures::{StreamExt, stream::FuturesUnordered};
use std::sync::{Arc, Mutex};
use trove_core::library::preview::{PreviewRequest, ThumbnailRequest};
use uniffi::async_runtime::BoxFuture;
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
            return Ok(state.thumbnails.epoch);
        }
        validate_entries(&entries)?;
        if state.thumbnails.closing {
            return Err(LibraryError::Busy);
        }
        if state.view.loading || state.thumbnails.pending {
            return Err(LibraryError::NotReady);
        }
        if state.view.revision != revision
            || entries
                .iter()
                .any(|entry| !state.view.entries.contains(entry))
        {
            return Err(LibraryError::VersionChanged);
        }
        if state.control_uncertain {
            return Err(LibraryError::Unavailable);
        }
        let epoch = state.thumbnails.install(revision, entries)?;
        self.shared.publish(&state);
        Ok(epoch)
    }

    pub(super) fn thumbnail(&self, epoch: u64, index: u32) -> Result<Arc<TroveLibraryThumbnail>> {
        let output = {
            let state = self.shared.lock();
            state.ensure_open()?;
            if epoch != state.thumbnails.epoch {
                return Err(LibraryError::Cancelled);
            }
            if state.thumbnails.pending || state.view.loading {
                return Err(LibraryError::NotReady);
            }
            let row = state
                .thumbnails
                .rows
                .get(index as usize)
                .ok_or(LibraryError::InvalidInput)?;
            if row.phase != Phase::Ready {
                return Err(row.error.unwrap_or(LibraryError::NotReady));
            }
            row.output.clone().ok_or(LibraryError::NotReady)?
        };
        output.ensure_current(epoch)?;
        Ok(output)
    }

    pub(super) async fn close_thumbnails(&self) -> LibraryThumbnailsCloseReport {
        let mut done = {
            let mut state = self.shared.lock();
            state.thumbnails.withdraw();
            let done = state.thumbnails.done.subscribe();
            self.shared.publish(&state);
            done
        };
        loop {
            if let Some(report) = done.borrow_and_update().clone() {
                return report;
            }
            if done.changed().await.is_err() {
                return LibraryThumbnailsCloseReport {
                    first_error: Some(LibraryError::Worker),
                    cleanup_errors: Vec::new(),
                    operation_settled: false,
                    media_drained: false,
                };
            }
        }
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
            if let Some(active) = &state.thumbnails.active {
                active.cancel.cancel();
            }
            for row in &mut state.thumbnails.rows {
                if matches!(row.phase, Phase::Pending | Phase::Preparing) {
                    row.phase = Phase::Yielded;
                }
            }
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
        if state.view.closing
            || state.view.loading
            || state.thumbnails.pending
            || state.thumbnails.closing
            || state.foreground
            || state.control_uncertain
            || state.thumbnails.active.is_some()
        {
            return None;
        }
        state.prune();
        let available = state.media.len() + state.reserved < LIBRARY_MAX_MEDIA;
        if !available {
            let mut changed = false;
            for row in &mut state.thumbnails.rows {
                if row.phase == Phase::Pending {
                    row.phase = Phase::Yielded;
                    changed = true;
                }
            }
            if changed {
                shared.publish(&state);
            }
            return None;
        }
        let navigation = state.navigation_epoch;
        let row = state
            .thumbnails
            .rows
            .iter_mut()
            .find(|row| matches!(row.phase, Phase::Pending | Phase::Yielded))?;
        row.phase = Phase::Preparing;
        row.error = None;
        let key = Key {
            row: row.id,
            navigation,
            source: row.source.clone(),
        };
        let cancel = CancellationToken::new();
        state.thumbnails.active = Some(Active {
            row: key.row,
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
            let yielded = state.foreground && primary == LibraryError::Cancelled;
            if let Some(row) = state
                .thumbnails
                .rows
                .iter_mut()
                .find(|row| row.id == key.row)
            {
                if yielded {
                    row.phase = Phase::Yielded;
                    row.error = None;
                } else if row.error.is_none() {
                    row.phase = Phase::Failed;
                    row.error = Some(primary);
                }
            }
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
    if state.view.closing || cancel.is_cancelled() || state.navigation_epoch != key.navigation {
        return Err(LibraryError::Cancelled);
    }
    if !state
        .thumbnails
        .rows
        .iter()
        .any(|row| row.id == key.row && same_source(&row.source, &key.source))
    {
        return Err(LibraryError::Cancelled);
    }
    Ok((!state.thumbnails.pending && !state.view.loading).then_some(state.window.generation))
}

async fn verified(
    shared: &Shared,
    client: &Client,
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
        verify_file(client, space, &key.source.item_id, &expected(&key.source)?).await?;
        if let Some((item, file)) = publication {
            verify_file(client, space, item, file).await?;
        }
        if current(shared, key, cancel)? == Some(generation) {
            return Ok(generation);
        }
    }
}

pub(in crate::library) async fn verify_file(
    client: &Client,
    space: &ItemSpaceKey,
    item: &str,
    file: &ItemFile,
) -> Result<()> {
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
    verified(shared, client, space, key, cancel, None)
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
    let revision = shared.lock().view.revision;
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
        if state.view.closing || cancel.is_cancelled() || state.navigation_epoch != key.navigation {
            drop(state);
            continue;
        }
        if state.thumbnails.pending || state.window.generation != generation {
            continue;
        }
        if let Some(row) = state
            .thumbnails
            .rows
            .iter_mut()
            .find(|row| row.id == key.row && same_source(&row.source, &key.source))
        {
            row.output = Some(Arc::new(TroveLibraryThumbnail { inner: output }));
            row.phase = Phase::Ready;
            row.error = None;
            shared.publish(&state);
            return Ok(());
        }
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
    #[cfg(not(unix))]
    let _ = (space, backing);
    Publication::remote(
        remote::execute(client, request.clone(), cancel).await?,
        request,
    )
    .map_err(Failure::new)
}

/// Observe close_result, not a requested Close or a hidden output, to reclaim slots.
pub(in crate::library) fn reap(shared: &Shared) {
    let mut state = shared.lock();
    let mut retired = Vec::new();
    for row in &mut state.thumbnails.rows {
        if let Some(output) = &row.output
            && matches!(
                output.inner.media.session.inner.snapshot().phase,
                weft_media::MediaPhase::Closing | weft_media::MediaPhase::Closed
            )
        {
            output.inner.seal(LibraryError::Closed);
            retired.push(output.inner.clone());
            row.output = None;
            row.phase = Phase::Failed;
            row.error = Some(LibraryError::Closed);
        }
    }
    let changed = !retired.is_empty();
    state.thumbnails.draining.extend(retired);
    let mut completed = Vec::new();
    state.thumbnails.draining.retain(|output| {
        if let Some(result) = output.media.session.inner.snapshot().close_result {
            completed.push((output.media.clone(), result));
            false
        } else {
            true
        }
    });
    let closing = state.thumbnails.closing;
    for (_, result) in &completed {
        for error in crate::library::error::media_close_errors(result) {
            state.thumbnails.media_failed = true;
            state.thumbnails.report.record(error);
        }
    }
    state.thumbnails.finish_close();
    if changed || !completed.is_empty() || closing != state.thumbnails.closing {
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
