use super::{Close, Result, failure::failure};
use futures::FutureExt;
use std::{future::Future, panic::AssertUnwindSafe, sync::Arc, sync::Mutex};
use tokio_util::task::task_tracker::TaskTrackerToken;
use trove_core::library::preview::{
    ImagePixelSize, ImageSourceMetadata, PreviewFailure, PreviewFailureCode as Code,
    PreviewFinished, PreviewOperation, PreviewReady, PreviewRequest, ReadyPreview, ReadyTile,
    THUMBNAIL_MAX_EDGE,
};
use weft_core::{CancellationToken, ConnectError, files::FileUse};
use weft_media_derive::ReadyDerivation;

pub(super) type Completion = weft_core::task::Owned<Result<ReadyDerivation>>;

pub(super) struct Guards {
    pub file_use: FileUse,
    pub work: Option<TaskTrackerToken>,
}

#[derive(Default)]
pub(super) struct State {
    pub closing: bool,
    pub active: Option<Active>,
    pub failure: Option<PreviewFailure>,
    // The latest operation whose failure is already included in `failure`.
    // Categories alone cannot identify an independently occurring failure.
    failure_operation: Option<String>,
    pub close: Option<Close>,
}

impl State {
    pub fn check_available(&self) -> Result<()> {
        if self.closing {
            Err(failure(Code::Closed))
        } else if self.active.is_some() {
            Err(failure(Code::Busy))
        } else {
            Ok(())
        }
    }
}

pub(super) struct Active {
    pub work: Arc<Work>,
    observers: usize,
    completed: bool,
}

pub(super) struct Work {
    pub operation: PreviewOperation,
    pub stop: CancellationToken,
    pub done: Completion,
}

/// One observer of the admitted operation. Drop only signals and detaches; the
/// host's slot and owned task retain completion through actual cleanup.
pub struct PreviewRun {
    work: Arc<Work>,
    state: Arc<Mutex<State>>,
}

pub(super) fn admit<F, Fut>(
    shared: &Arc<Mutex<State>>,
    operation: PreviewOperation,
    guards: Guards,
    execute: F,
) -> Result<PreviewRun>
where
    F: FnOnce(CancellationToken) -> Fut + Send + 'static,
    Fut: Future<Output = Result<ReadyDerivation>> + Send + 'static,
{
    let mut state = shared.lock().expect("preview admission");
    state.check_available()?;
    let stop = CancellationToken::new();
    let cancelled = stop.clone();
    let owned = shared.clone();
    let identity = operation.clone();
    // The task starts while the slot lock is held, and cannot publish completion
    // until registration finishes. No handler owns its JoinHandle exclusively.
    let task = tokio::spawn(async move {
        // Release CAS use before reporting idle, after terminal bookkeeping.
        let _work = guards.work;
        let _file_use = guards.file_use;
        let result = AssertUnwindSafe(execute(cancelled))
            .catch_unwind()
            .await
            .unwrap_or_else(|_| Err(failure(Code::Worker)));
        let mut state = owned.lock().expect("preview admission");
        if let Err(error) = &result
            && (error.primary != Code::Cancelled || !error.cleanup.is_empty())
        {
            // Retain the first failure. A cleanup/worker failure also seals this
            // capability, so later calls cannot hide it or grow an error history.
            if !error.cleanup.is_empty() || error.primary == Code::Worker {
                let previous = state.failure.take().map_or(Ok(()), Err);
                state.failure = super::failure::combine(previous, Err(error.clone())).err();
                state.failure_operation = Some(identity.operation_id.clone());
                state.closing = true;
            } else if state.failure.is_none() {
                state.failure = Some(error.clone());
                state.failure_operation = Some(identity.operation_id.clone());
            }
        }
        if let Some(active) = &mut state.active
            && active.work.operation == identity
        {
            active.completed = true;
            if active.observers == 0 {
                state.active = None;
            }
        }
        result
    });
    let work = Arc::new(Work {
        operation,
        stop,
        done: weft_core::task::Owned::observe(
            async move { task.await.map_err(|_| failure(Code::Worker))? },
            || Err(failure(Code::Worker)),
        ),
    });
    state.active = Some(Active {
        work: work.clone(),
        observers: 1,
        completed: false,
    });
    Ok(PreviewRun {
        work,
        state: shared.clone(),
    })
}

pub(super) async fn finish_close(
    shared: &Arc<Mutex<State>>,
    active: Option<Arc<Work>>,
) -> Result<()> {
    let terminal = match &active {
        // No timeout/abort: media derivation withdraw, provider cleanup and reap must finish
        // before Management can close the borrowed ingest.
        Some(work) => match work.done.clone().await {
            Ok(_) => Ok(()),
            Err(error) if error.primary == Code::Cancelled && error.cleanup.is_empty() => Ok(()),
            Err(error) => Err(error),
        },
        None => Ok(()),
    };
    let state = shared.lock().expect("preview admission");
    let retained = state.failure.clone().map_or(Ok(()), Err);
    if active
        .as_ref()
        .is_some_and(|work| state.failure_operation.as_ref() == Some(&work.operation.operation_id))
    {
        // The owned task recorded this terminal before completing its join.
        // Joining it again is observation, not another cleanup failure.
        retained
    } else {
        super::failure::combine(retained, terminal)
    }
}

pub(super) fn observe(
    shared: &Arc<Mutex<State>>,
    operation: &PreviewOperation,
) -> std::result::Result<PreviewRun, ConnectError> {
    let mut state = shared.lock().expect("preview admission");
    let active = state
        .active
        .as_mut()
        .filter(|active| &active.work.operation == operation)
        .ok_or_else(|| ConnectError::not_found("image preview operation is no longer active"))?;
    active.observers = active
        .observers
        .checked_add(1)
        .ok_or_else(|| ConnectError::resource_exhausted("image preview observers exhausted"))?;
    Ok(PreviewRun {
        work: active.work.clone(),
        state: shared.clone(),
    })
}

impl PreviewRun {
    pub fn operation(&self) -> &PreviewOperation {
        &self.work.operation
    }

    pub fn request_cancel(&self) {
        self.work.stop.cancel();
    }

    pub async fn wait(&self) -> Result<ReadyDerivation> {
        self.work.done.clone().await
    }

    pub async fn cancel_and_wait(&self) -> Result<ReadyDerivation> {
        self.request_cancel();
        self.wait().await
    }

    pub async fn finished(&self) -> PreviewFinished {
        PreviewFinished {
            operation: self.work.operation.clone(),
            outcome: self
                .wait()
                .await
                .and_then(|ready| receipt(&ready, &self.work.operation.request)),
        }
    }
}

pub(super) fn receipt(ready: &ReadyDerivation, request: &PreviewRequest) -> Result<PreviewReady> {
    let facts = ready
        .image_facts
        .as_ref()
        .ok_or_else(|| failure(Code::NotReady))?;
    if facts.original.source != ready.request.source
        || ready.request.source.hash != request.expected().hash
        || ready.request.source.size != request.expected().size
        || ready.request.source.version != request.expected().hash
        || (ready.item_id == request.source_item_id()
            && (!matches!(request, PreviewRequest::Thumbnail(_))
                || &ready.file != request.expected()))
    {
        return Err(failure(Code::NotReady));
    }
    let original_metadata = ImageSourceMetadata {
        stored_width: facts.original.stored_width,
        stored_height: facts.original.stored_height,
        exif_orientation: facts.original.exif_orientation,
        oriented_width: facts.original.oriented_width,
        oriented_height: facts.original.oriented_height,
    };
    let output_pixels = ImagePixelSize {
        width: facts.output.width,
        height: facts.output.height,
    };
    let recipe_key = ready.request.key().map_err(super::failure::derivation)?;
    let result = match (&ready.request.operation, request) {
        (weft_media_derive::Operation::Thumbnail { max_edge }, PreviewRequest::Thumbnail(_))
            if *max_edge == THUMBNAIL_MAX_EDGE =>
        {
            PreviewReady::Thumbnail(ReadyPreview {
                output_item_id: ready.item_id.clone(),
                published_file: ready.file.clone(),
                recipe_key,
                recipe_version: ready.request.recipe_version,
                max_edge: *max_edge,
                producer_artifact: ready.job.request.artifact.clone(),
                publication_command_id: ready.job.request.key.command_id.clone(),
                reused: ready.reused,
                original_metadata,
                output_pixels,
            })
        }
        (weft_media_derive::Operation::Tile { region, max_edge }, PreviewRequest::Tile(tile))
            if region.x == tile.region.x
                && region.y == tile.region.y
                && region.width == tile.region.width
                && region.height == tile.region.height
                && *max_edge == tile.max_edge =>
        {
            PreviewReady::Tile(ReadyTile {
                output_item_id: ready.item_id.clone(),
                published_file: ready.file.clone(),
                recipe_key,
                recipe_version: ready.request.recipe_version,
                max_edge: *max_edge,
                producer_artifact: ready.job.request.artifact.clone(),
                publication_command_id: ready.job.request.key.command_id.clone(),
                reused: ready.reused,
                region: tile.region,
                view_epoch: tile.view_epoch,
                original_metadata,
                output_pixels,
            })
        }
        _ => return Err(failure(Code::NotReady)),
    };
    result.validate().map_err(|_| failure(Code::NotReady))?;
    Ok(result)
}

impl Drop for PreviewRun {
    fn drop(&mut self) {
        self.request_cancel();
        let mut state = self.state.lock().expect("preview admission");
        if let Some(active) = &mut state.active
            && active.work.operation == self.work.operation
        {
            active.observers -= 1;
            if active.observers == 0 && active.completed {
                state.active = None;
            }
        }
    }
}
