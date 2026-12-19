use super::super::preview::remote::{self, Failure};
use super::*;
use output::{Output, Publication};
use rust_runtime::BoxFuture;
use std::future::{Future, pending};
use trove_core::library::preview::{self as wire, PreviewRequest};
use weft_core::items::GetItem;

type Validation = (u64, Result<()>);

/// The only selection owner polls work and the latest source proof concurrently.
/// Neither an observer nor a view change drops an accepted operation future.
pub(super) async fn run(selection: Arc<Selection>, client: Client, backing: Arc<Backing>) {
    let mut changes = selection.views.subscribe();
    let mut active: Option<BoxFuture<'static, ()>> = None;
    let mut validation: Option<BoxFuture<'static, Validation>> = None;
    loop {
        selection.prune();
        {
            let mut state = selection.lock();
            if state.preview().closing() && active.is_none() && validation.is_none() {
                break;
            }
            if !state.preview().closing()
                && validation.is_none()
                && state.preview().view.source_validation_pending
            {
                let generation = state.preview().validation_generation;
                let selection = selection.clone();
                let client = client.clone();
                let backing = backing.clone();
                validation = Some(Box::pin(async move {
                    (generation, source(&selection, &client, &backing).await)
                }));
            }
            if !state.preview().closing()
                && !state.preview().view.source_validation_pending
                && active.is_none()
                && let Some(demand) = state.pending.take()
            {
                let cancel = CancellationToken::new();
                state.active = Some(Active {
                    task: demand.task,
                    cancel: cancel.clone(),
                });
                let _ = selection.dispatch(&mut state, Input::Send(Intent::Started(demand.task)));
                active = Some(Box::pin(execute(
                    selection.clone(),
                    client.clone(),
                    backing.clone(),
                    demand,
                    cancel,
                )));
            }
        }
        tokio::select! {
            result = poll(&mut validation), if validation.is_some() => {
                validation = None;
                validated(&selection, result.0, result.1);
            },
            _ = poll(&mut active), if active.is_some() => {
                active = None;
                let mut state = selection.lock();
                state.active = None;
            },
            changed = changes.changed() => {
                if changed.is_err() { selection.invalidate(LibraryError::Worker); }
            },
        }
    }
}

async fn poll<F: Future + Unpin>(future: &mut Option<F>) -> F::Output {
    match future {
        Some(future) => future.await,
        None => pending().await,
    }
}

pub(super) fn validated(selection: &Selection, generation: u64, result: Result<()>) {
    let _ = selection.dispatch(
        &mut selection.lock(),
        Input::Send(Intent::Validated(generation, result)),
    );
}

pub(super) async fn source(
    selection: &Selection,
    client: &Client,
    backing: &Backing,
) -> Result<()> {
    backing.verify_pairing_live(&selection.key.space).await?;
    let actual = client
        .item_get_file_meta(GetItem {
            space: selection.key.space.clone(),
            item_id: selection.key.item_id.clone(),
        })
        .await?;
    if actual != selection.key.expected {
        return Err(LibraryError::VersionChanged);
    }
    Ok(())
}

async fn verified_generation(
    selection: &Selection,
    client: &Client,
    backing: &Backing,
    kind: DemandKind,
    cancel: &CancellationToken,
    publication: Option<(&str, &ItemFile)>,
) -> Result<u64> {
    let mut changes = selection.views.subscribe();
    loop {
        if cancel.is_cancelled() {
            return Err(LibraryError::Cancelled);
        }
        selection.current_parent()?;
        let generation = {
            let state = selection.lock();
            state.preview().current_demand(kind)?;
            (!state.preview().view.source_validation_pending)
                .then_some(state.preview().validation_generation)
        };
        let Some(generation) = generation else {
            tokio::select! {
                _ = cancel.cancelled() => return Err(LibraryError::Cancelled),
                result = changes.changed() => { result.map_err(|_| LibraryError::Worker)?; },
            }
            continue;
        };
        if let Err(error) = source(selection, client, backing).await {
            selection.invalidate(error);
            return Err(error);
        }
        if let Some((item_id, expected)) = publication {
            backing.verify_pairing_live(&selection.key.space).await?;
            let actual = client
                .item_get_file_meta(GetItem {
                    space: selection.key.space.clone(),
                    item_id: item_id.to_owned(),
                })
                .await?;
            if actual != *expected {
                return Err(LibraryError::VersionChanged);
            }
        }
        if cancel.is_cancelled() {
            return Err(LibraryError::Cancelled);
        }
        let state = selection.lock();
        state.preview().current_demand(kind)?;
        if !state.preview().view.source_validation_pending
            && state.preview().validation_generation == generation
        {
            return Ok(generation);
        }
    }
}

pub(super) fn request(selection: &Selection, kind: DemandKind) -> Result<PreviewRequest> {
    let key = &selection.key;
    let state = selection.lock();
    state.preview().current_demand(kind)?;
    Ok(match kind {
        DemandKind::Preview => PreviewRequest::Thumbnail(wire::ThumbnailRequest {
            workspace_id: key.space.workspace_id.clone(),
            source_item_id: key.item_id.clone(),
            expected: key.expected.clone(),
        }),
        DemandKind::Detail(epoch) => {
            let geometry = output::geometry(
                state
                    .preview()
                    .view
                    .original_metadata
                    .ok_or(LibraryError::NotReady)?,
                state
                    .preview()
                    .view
                    .viewport
                    .clone()
                    .ok_or(LibraryError::NotReady)?,
            )?;
            PreviewRequest::Tile(wire::TileRequest {
                workspace_id: key.space.workspace_id.clone(),
                source_item_id: key.item_id.clone(),
                expected: key.expected.clone(),
                region: wire::ImageRegion {
                    x: geometry.region.x,
                    y: geometry.region.y,
                    width: geometry.region.width,
                    height: geometry.region.height,
                },
                max_edge: output::requested_edge(&geometry),
                view_epoch: epoch,
            })
        }
    })
}

struct Prepared {
    output: Arc<Output>,
    metadata: ImageSourceMetadata,
    item_id: String,
    file: ItemFile,
    generation: u64,
}

async fn prepare(
    selection: &Arc<Selection>,
    client: &Client,
    backing: &Backing,
    kind: DemandKind,
    cancel: &CancellationToken,
) -> std::result::Result<Prepared, Failure> {
    let parent = selection.current_parent().map_err(Failure::new)?;
    // Held through actual control settlement and any replacement-media join.
    let _foreground = parent.foreground(cancel).await.map_err(Failure::new)?;
    let request = request(selection, kind).map_err(Failure::new)?;
    verified_generation(selection, client, backing, kind, cancel, None)
        .await
        .map_err(Failure::new)?;
    let publication = derive(selection, client, backing, request, cancel)
        .await
        .inspect_err(|failure| {
            if !failure.settled {
                parent.control_uncertain();
            }
        })?;
    verified_generation(
        selection,
        client,
        backing,
        kind,
        cancel,
        Some((&publication.item_id, &publication.file)),
    )
    .await
    .map_err(Failure::new)?;
    let metadata_changed = {
        let state = selection.lock();
        state.preview().current_demand(kind).map_err(Failure::new)?;
        // One current/draining tile plus one candidate, never a third tile open.
        if matches!(kind, DemandKind::Detail(_))
            && state
                .outputs
                .iter()
                .filter(|output| {
                    output.info.kind == LibraryImageOutputKind::Detail
                        && output.media.session.inner.snapshot().close_result.is_none()
                })
                .count()
                >= 2
        {
            return Err(Failure::new(LibraryError::Busy));
        }
        state
            .preview()
            .view
            .original_metadata
            .is_some_and(|old| old != publication.metadata)
    };
    if metadata_changed {
        selection.invalidate(LibraryError::VersionChanged);
        return Err(Failure::new(LibraryError::VersionChanged));
    }
    if kind == DemandKind::Preview {
        let closed = selection.original.close().await;
        selection.prune();
        super::super::error::project_media_close(closed).map_err(Failure::new)?;
    }
    let generation = verified_generation(
        selection,
        client,
        backing,
        kind,
        cancel,
        Some((&publication.item_id, &publication.file)),
    )
    .await
    .map_err(Failure::new)?;
    let metadata = publication.metadata;
    let item_id = publication.item_id.clone();
    let file = publication.file.clone();
    let output = publication
        .open(selection, client, backing)
        .await
        .map_err(Failure::new)?;
    Ok(Prepared {
        output,
        metadata,
        item_id,
        file,
        generation,
    })
}

async fn derive(
    selection: &Selection,
    client: &Client,
    _backing: &Backing,
    request: PreviewRequest,
    cancel: &CancellationToken,
) -> std::result::Result<Publication, Failure> {
    selection.current_parent().map_err(Failure::new)?;
    if cancel.is_cancelled() {
        return Err(Failure::new(LibraryError::Cancelled));
    }
    #[cfg(unix)]
    if let Backing::Native(native) = _backing
        && native.location == super::super::LibraryLocation::Local
    {
        // iOS rejects before any external tool inspection or worker launch.
        if cfg!(target_os = "ios") {
            return Err(Failure::new(LibraryError::Unsupported));
        }
        let ready = match &request {
            PreviewRequest::Thumbnail(value) => {
                native
                    .host
                    .get()
                    .image_thumbnail(value.clone(), cancel.clone())
                    .await
            }
            PreviewRequest::Tile(value) => {
                native
                    .host
                    .get()
                    .image_tile(value.clone(), cancel.clone())
                    .await
            }
        }
        .map_err(Failure::preview)?;
        return Publication::local(ready, &request, native, &selection.key.space)
            .map_err(Failure::new);
    }
    _backing
        .verify_pairing_live(&selection.key.space)
        .await
        .map_err(Failure::new)?;
    // The same Client and cache/range backend are borrowed, never independently closed.
    let ready = remote::execute(client, request.clone(), cancel).await?;
    Publication::remote(ready, &request).map_err(Failure::new)
}

async fn execute(
    selection: Arc<Selection>,
    client: Client,
    backing: Arc<Backing>,
    demand: Demand,
    cancel: CancellationToken,
) {
    let Demand {
        task,
        kind,
        mut reply,
    } = demand;
    if reply.is_closed() {
        let _ = selection.dispatch(
            &mut selection.lock(),
            Input::Receive {
                id: task,
                reply: Err(LibraryError::Cancelled),
            },
        );
        return;
    }
    let work = prepare(&selection, &client, &backing, kind, &cancel);
    tokio::pin!(work);
    let result = tokio::select! { biased;
        _ = reply.closed() => { cancel.cancel(); work.await },
        result = &mut work => result,
    };
    let mut reply = Some(reply);
    let result: std::result::Result<(), Failure> = match result {
        Ok(mut prepared) => {
            loop {
                if reply.as_ref().is_none_or(|reply| reply.is_closed()) {
                    cancel.cancel();
                }
                let admission = {
                    let state = selection.lock();
                    state.preview().current_demand(kind).and_then(|()| {
                        if cancel.is_cancelled() {
                            Err(LibraryError::Cancelled)
                        } else if state.preview().view.source_validation_pending
                            || state.preview().validation_generation != prepared.generation
                        {
                            Err(LibraryError::NotReady)
                        } else {
                            Ok(())
                        }
                    })
                };
                match admission {
                    Err(LibraryError::NotReady) => {
                        match verified_generation(
                            &selection,
                            &client,
                            &backing,
                            kind,
                            &cancel,
                            Some((&prepared.item_id, &prepared.file)),
                        )
                        .await
                        {
                            Ok(generation) => {
                                prepared.generation = generation;
                                continue;
                            }
                            Err(error) => {
                                drain_candidate(&selection, &prepared.output).await;
                                break Err(Failure::new(error));
                            }
                        }
                    }
                    Err(error) => {
                        drain_candidate(&selection, &prepared.output).await;
                        break Err(Failure::new(error));
                    }
                    Ok(()) => {}
                }
                // Re-lock and atomically guard the send against watch/set_view/close.
                let delivered = {
                    let mut state = selection.lock();
                    if state.preview().current_demand(kind).is_err()
                        || cancel.is_cancelled()
                        || state.preview().view.source_validation_pending
                        || state.preview().validation_generation != prepared.generation
                    {
                        None
                    } else {
                        let result = selection.dispatch(
                            &mut state,
                            Input::Receive {
                                id: task,
                                reply: Ok(prepared.metadata),
                            },
                        );
                        if result.is_err() {
                            cancel.cancel();
                            continue;
                        }
                        reply.take().map(|reply| {
                            reply.send(Ok(Arc::new(TroveLibraryImageOutput {
                                inner: prepared.output.clone(),
                            })))
                        })
                    }
                };
                match delivered {
                    None => continue,
                    Some(sent) => {
                        if sent.is_err() {
                            drain_candidate(&selection, &prepared.output).await;
                        }
                        return;
                    }
                }
            }
        }
        Err(failure) => Err(failure),
    };
    if let Err(failure) = result {
        if !failure.settled
            && let Some(parent) = selection.parent.upgrade()
        {
            parent.control_uncertain();
        }
        let primary = failure.primary;
        remember(&selection, task, failure);
        if let Some(reply) = reply {
            let _ = reply.send(Err(primary));
        }
    }
}

async fn drain_candidate(selection: &Selection, output: &Output) {
    output.media.begin_close();
    let _ = output.media.close().await;
    selection.prune();
}

pub(super) fn remember(selection: &Selection, task: TaskId, failure: Failure) {
    let mut state = selection.lock();
    let identity = failure
        .operation
        .map(|value| (value.producer_node_id, value.operation_id));
    // One remote receipt may be observed more than once. Deduplicate only
    // the cleanup report, never the completion of an admitted demand.
    let repeated = identity.is_some() && identity == state.last_failure_operation;
    if identity.is_some() {
        state.last_failure_operation = identity;
    }
    state.report.operation_settled &= failure.settled;
    if !repeated
        && (failure.remember
            || failure.primary != LibraryError::Cancelled
            || !failure.cleanup.is_empty())
    {
        if state.report.first_error.is_some() && !failure.cleanup.is_empty() {
            state.report.record(failure.primary);
        } else {
            state.report.first_error.get_or_insert(failure.primary);
        }
        state
            .report
            .cleanup_errors
            .extend(failure.cleanup.iter().copied());
    }
    if !failure.settled || !failure.cleanup.is_empty() {
        selection.seal(&mut state, Some(failure.primary));
    } else {
        let _ = selection.dispatch(
            &mut state,
            Input::Receive {
                id: task,
                reply: Err(failure.primary),
            },
        );
    }
}
