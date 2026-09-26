use super::{LibraryError, Result, Shared, classify};
use futures::StreamExt;
use trove_core::library::preview::{
    ImagePreviewClient, PreviewEvent, PreviewEvents, PreviewFailure, PreviewFinished,
    PreviewOperation, PreviewReady, PreviewRequest, ReadyPreview, ThumbnailRequest,
};
use weft_core::{CancellationToken, ConnectError, ErrorCode, client::Client};

/// One control owner's complete error group. Settlement is separate from success.
pub(in crate::library) struct Failure {
    pub primary: LibraryError,
    pub cleanup: Vec<LibraryError>,
    pub operation: Option<Box<PreviewOperation>>,
    pub settled: bool,
    pub remember: bool,
}

impl Failure {
    pub(in crate::library) fn new(primary: LibraryError) -> Self {
        Self {
            primary,
            cleanup: Vec::new(),
            operation: None,
            settled: true,
            remember: false,
        }
    }

    pub(in crate::library) fn preview(failure: PreviewFailure) -> Self {
        let primary = classify(failure.primary);
        let cleanup: Vec<_> = failure.cleanup.into_iter().map(classify).collect();
        let remember = primary != LibraryError::Cancelled || !cleanup.is_empty();
        Self {
            primary,
            cleanup,
            operation: None,
            settled: true,
            remember,
        }
    }
}

pub(super) async fn thumbnail(
    shared: &Shared,
    client: &Client,
    request: ThumbnailRequest,
    cancel: &CancellationToken,
) -> Result<ReadyPreview> {
    match execute(client, PreviewRequest::Thumbnail(request), cancel).await {
        Ok(PreviewReady::Thumbnail(ready)) => Ok(ready),
        Ok(PreviewReady::Tile(_)) => Err(LibraryError::Integrity),
        Err(failure) => {
            if !failure.settled {
                shared.control_uncertain();
            }
            if failure.remember {
                shared.remember_failure(failure.primary, failure.cleanup);
            }
            Err(failure.primary)
        }
    }
}

pub(in crate::library) async fn execute(
    client: &Client,
    request: PreviewRequest,
    cancel: &CancellationToken,
) -> std::result::Result<PreviewReady, Failure> {
    if cancel.is_cancelled() {
        return Err(Failure::new(LibraryError::Cancelled));
    }
    let control =
        ImagePreviewClient::new(client.clone()).map_err(|error| Failure::new(error.into()))?;
    // Retain pre-Accepted startup until rejection or the actual withdrawal identity.
    let mut events = match &request {
        PreviewRequest::Thumbnail(value) => control.thumbnail(value.clone()).await,
        PreviewRequest::Tile(value) => control.tile(value.clone()).await,
    }
    .map_err(control_error)?;
    let operation = match events.next().await {
        Some(Ok(PreviewEvent::Accepted(operation))) if operation.request == request => operation,
        Some(Err(error)) => return Err(unconfirmed(None, error.into())),
        _ => return Err(unconfirmed(None, LibraryError::Integrity)),
    };
    let finished = tokio::select! { biased;
        result = finish(&mut events, &operation) => {
            match result {
                Ok(finished) => finished,
                Err(error) => {
                    let terminal = control.cancel_and_wait(operation.clone()).await;
                    return Err(failed_control(&operation, error, terminal));
                },
            }
        },
        _ = cancel.cancelled() => {
            let (stream, control) = futures::join!(
                finish(&mut events, &operation),
                control.cancel_and_wait(operation.clone()),
            );
            match (stream, control) {
                (Ok(stream), Ok(control)) if stream == control => stream,
                (Ok(_), Ok(_)) => return Err(unconfirmed(Some(operation), LibraryError::Integrity)),
                (Ok(stream), Err(error)) if error.code == ErrorCode::NotFound => {
                    // Only the matching Finished AND normal EOF prove settlement.
                    stream
                },
                (Ok(stream), Err(error)) => {
                    return Err(failed_control(&operation, error.into(), Ok(stream)));
                },
                (Err(error), control) => return Err(failed_control(&operation, error, control)),
            }
        },
    };
    let ready = finished.outcome.map_err(|error| {
        let mut failure = Failure::preview(error);
        failure.operation = Some(Box::new(operation.clone()));
        failure
    })?;
    if cancel.is_cancelled() {
        return Err(Failure::new(LibraryError::Cancelled));
    }
    Ok(ready)
}

async fn finish(
    events: &mut PreviewEvents,
    operation: &PreviewOperation,
) -> Result<PreviewFinished> {
    let finished = match events.next().await {
        Some(Ok(PreviewEvent::Finished(finished))) if &finished.operation == operation => finished,
        Some(Err(error)) => return Err(error.into()),
        _ => return Err(LibraryError::Integrity),
    };
    // The typed client withholds Finished until normal wire EOF; consume its
    // terminal state as well, keeping this exact stream owned through EOF.
    match events.next().await {
        None => Ok(*finished),
        Some(Err(error)) => Err(error.into()),
        Some(Ok(_)) => Err(LibraryError::Integrity),
    }
}

fn control_error(error: ConnectError) -> Failure {
    let rejected = matches!(
        error.code,
        ErrorCode::InvalidArgument
            | ErrorCode::NotFound
            | ErrorCode::PermissionDenied
            | ErrorCode::Unauthenticated
            | ErrorCode::ResourceExhausted
            | ErrorCode::Unimplemented
    );
    if rejected {
        Failure::new(error.into())
    } else {
        unconfirmed(None, error.into())
    }
}

fn failed_control(
    operation: &PreviewOperation,
    primary: LibraryError,
    terminal: std::result::Result<PreviewFinished, ConnectError>,
) -> Failure {
    let mut failure = Failure::new(primary);
    failure.remember = true;
    failure.operation = Some(Box::new(operation.clone()));
    match terminal {
        Ok(finished) if finished.operation == *operation => {
            if let Err(error) = finished.outcome {
                let error = Failure::preview(error);
                if error.primary != LibraryError::Cancelled {
                    failure.cleanup.push(error.primary);
                }
                failure.cleanup.extend(error.cleanup);
            }
        }
        Ok(_) => {
            failure.settled = false;
            failure
                .cleanup
                .extend([LibraryError::Integrity, LibraryError::Unavailable]);
        }
        Err(error) => {
            let error = LibraryError::from(error);
            failure.settled = false;
            failure.cleanup.push(error);
            if error != LibraryError::Unavailable {
                failure.cleanup.push(LibraryError::Unavailable);
            }
        }
    }
    failure
}

fn unconfirmed(operation: Option<PreviewOperation>, primary: LibraryError) -> Failure {
    Failure {
        primary,
        operation: operation.map(Box::new),
        cleanup: vec![LibraryError::Unavailable],
        settled: false,
        remember: true,
    }
}
