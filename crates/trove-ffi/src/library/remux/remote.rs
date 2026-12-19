use super::{Result, Shared};
use crate::library::{LibraryError, TroveLibraryMedia, preview::classify};
use futures::StreamExt;
use trove_core::library::remux::{
    PreviewFailure, RemoteRemuxClient, RemoteRemuxEvent, RemoteRemuxEvents, RemoteRemuxFinished,
    RemoteRemuxOperation, RemoteRemuxRequest, RemoteRemuxResult, VideoSourceRequest,
};
use weft_core::{CancellationToken, ConnectError, ErrorCode, client::Client};

struct Failure {
    primary: LibraryError,
    cleanup: Vec<LibraryError>,
    settled: bool,
    remember: bool,
}

impl Failure {
    fn rejected(primary: LibraryError) -> Self {
        Self {
            primary,
            cleanup: Vec::new(),
            settled: true,
            remember: false,
        }
    }

    fn terminal(failure: PreviewFailure) -> Self {
        let primary = classify(failure.primary);
        let cleanup: Vec<_> = failure.cleanup.into_iter().map(classify).collect();
        let remember = primary != LibraryError::Cancelled || !cleanup.is_empty();
        Self {
            primary,
            cleanup,
            settled: true,
            remember,
        }
    }

    fn unconfirmed(primary: LibraryError) -> Self {
        Self {
            primary,
            cleanup: vec![LibraryError::Unavailable],
            settled: false,
            remember: true,
        }
    }
}

pub(super) async fn execute(
    shared: &Shared,
    client: &Client,
    backing: &crate::library::runtime::Backing,
    original: &TroveLibraryMedia,
    request: RemoteRemuxRequest,
    cancel: &CancellationToken,
) -> Result<RemoteRemuxResult> {
    let source = request.source().clone();
    let work = run(client, request, cancel);
    tokio::pin!(work);
    let result = tokio::select! { biased;
        error = source_changed(shared, client, backing, original, &source) => {
            cancel.cancel();
            let error = match error {
                LibraryError::Closed | LibraryError::Cancelled => LibraryError::Cancelled,
                error => error,
            };
            match work.await {
                Ok(_) => Err(Failure::rejected(error)),
                Err(mut failure) if failure.primary == LibraryError::Cancelled => {
                    failure.primary = error;
                    Err(failure)
                }
                Err(failure) => Err(failure),
            }
        },
        result = &mut work => result,
    };
    match result {
        Ok(value) => Ok(value),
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

async fn source_changed(
    shared: &Shared,
    client: &Client,
    backing: &crate::library::runtime::Backing,
    original: &TroveLibraryMedia,
    source: &VideoSourceRequest,
) -> LibraryError {
    let mut views = shared.views.subscribe();
    let mut generation = shared.lock().directory().generation;
    let space = trove_core::library::Library::new(client.clone(), &source.workspace_id).space();
    loop {
        if let Err(error) = backing.verify_pairing_live(&space).await {
            return error;
        }
        // Watch uses the existing Library owner. A publication of a different Item does not
        // invalidate this source; a changed source cancels and joins the same accepted work.
        match client
            .item_get_file_meta(weft_core::items::GetItem {
                space: space.clone(),
                item_id: source.source_item_id.clone(),
            })
            .await
        {
            Ok(actual) if actual == source.expected => {}
            Ok(_) => return LibraryError::VersionChanged,
            Err(error) => return error.into(),
        }
        if let Err(error) = super::output::check_page(
            shared,
            client,
            backing,
            &space,
            original,
            &source.workspace_id,
        )
        .await
        {
            return error;
        }
        loop {
            if views.changed().await.is_err() {
                return LibraryError::Unavailable;
            }
            let next = shared.lock().directory().generation;
            if next != generation {
                generation = next;
                break;
            }
        }
    }
}

async fn run(
    client: &Client,
    request: RemoteRemuxRequest,
    cancel: &CancellationToken,
) -> std::result::Result<RemoteRemuxResult, Failure> {
    if cancel.is_cancelled() {
        return Err(Failure::rejected(LibraryError::Cancelled));
    }
    let control =
        RemoteRemuxClient::new(client.clone()).map_err(|error| Failure::rejected(error.into()))?;
    // Never race away the start future: cancellation before Accepted still needs its identity.
    let mut events = match &request {
        RemoteRemuxRequest::Probe(value) => control.probe(value.clone()).await,
        RemoteRemuxRequest::Remux(value) => control.remux(value.clone()).await,
    }
    .map_err(start_error)?;
    let operation = match events.next().await {
        Some(Ok(RemoteRemuxEvent::Accepted(operation))) if operation.request == request => {
            operation
        }
        Some(Err(error)) => return Err(Failure::unconfirmed(error.into())),
        _ => return Err(Failure::unconfirmed(LibraryError::Integrity)),
    };
    let finished = tokio::select! { biased;
        _ = cancel.cancelled() => {
            let (stream, control) = futures::join!(
                finish(&mut events, &operation),
                control.cancel_and_wait(operation.clone()),
            );
            match (stream, control) {
                (Ok(stream), Ok(control)) if stream == control => stream,
                (Ok(stream), Err(error)) if error.code == ErrorCode::NotFound => {
                    // NotFound alone proves nothing. This path has matching Finished + normal EOF.
                    stream
                }
                (Ok(stream), Ok(control)) => {
                    let mut cleanup = Vec::new();
                    append_terminal(&mut cleanup, stream);
                    append_terminal(&mut cleanup, control);
                    cleanup.push(LibraryError::Unavailable);
                    return Err(Failure {
                        primary: LibraryError::Integrity, cleanup, settled: false, remember: true,
                    });
                }
                (Ok(stream), Err(error)) => return Err(failed_pair(error.into(), Ok(stream))),
                (Err(error), control) => return Err(failed_pair(error, control)),
            }
        },
        result = finish(&mut events, &operation) => {
            match result {
                Ok(finished) => finished,
                Err(error) => {
                    let control = control.cancel_and_wait(operation.clone()).await;
                    return Err(failed_pair(error, control));
                }
            }
        },
    };
    let result = finished.outcome.map_err(Failure::terminal)?;
    if cancel.is_cancelled() {
        // A genuine publication can win cancellation; this caller must still not select it.
        return Err(Failure::rejected(LibraryError::Cancelled));
    }
    Ok(result)
}

async fn finish(
    events: &mut RemoteRemuxEvents,
    operation: &RemoteRemuxOperation,
) -> Result<RemoteRemuxFinished> {
    let finished = match events.next().await {
        Some(Ok(RemoteRemuxEvent::Finished(value))) if &value.operation == operation => value,
        Some(Err(error)) => return Err(error.into()),
        _ => return Err(LibraryError::Integrity),
    };
    // The typed client has already withheld Finished until normal wire EOF. Retain its final state.
    match events.next().await {
        None => Ok(*finished),
        Some(Err(error)) => Err(error.into()),
        Some(Ok(_)) => Err(LibraryError::Integrity),
    }
}

fn start_error(error: ConnectError) -> Failure {
    if matches!(
        error.code,
        ErrorCode::InvalidArgument
            | ErrorCode::NotFound
            | ErrorCode::PermissionDenied
            | ErrorCode::Unauthenticated
            | ErrorCode::ResourceExhausted
            | ErrorCode::Unimplemented
    ) {
        Failure::rejected(error.into())
    } else {
        Failure::unconfirmed(error.into())
    }
}

fn append_terminal(errors: &mut Vec<LibraryError>, terminal: RemoteRemuxFinished) {
    if let Err(error) = terminal.outcome {
        let error = Failure::terminal(error);
        if error.primary != LibraryError::Cancelled {
            errors.push(error.primary);
        }
        errors.extend(error.cleanup);
    }
}

fn failed_pair(
    primary: LibraryError,
    control: std::result::Result<RemoteRemuxFinished, ConnectError>,
) -> Failure {
    let mut cleanup = Vec::new();
    match control {
        Ok(terminal) => append_terminal(&mut cleanup, terminal),
        Err(error) => cleanup.push(error.into()),
    }
    if cleanup.last() != Some(&LibraryError::Unavailable) {
        cleanup.push(LibraryError::Unavailable);
    }
    // A typed control reply cannot repair a failed/mismatched original stream or unknown ACK.
    Failure {
        primary,
        cleanup,
        settled: false,
        remember: true,
    }
}
