use trove_core::library::remux::{PreviewFailure, PreviewFailureCode as Code};
use weft_core::{ConnectError, ErrorCode};

pub(super) fn failure(primary: Code) -> PreviewFailure {
    PreviewFailure {
        primary,
        cleanup: Vec::new(),
    }
}

pub(super) fn combine<T>(
    result: Result<T, PreviewFailure>,
    cleanup: Result<(), PreviewFailure>,
) -> Result<T, PreviewFailure> {
    match (result, cleanup) {
        (Ok(value), Ok(())) => Ok(value),
        (Err(error), Ok(())) | (Ok(_), Err(error)) => Err(error),
        (Err(mut primary), Err(cleanup)) => {
            primary.cleanup.push(cleanup.primary);
            primary.cleanup.extend(cleanup.cleanup);
            Err(primary)
        }
    }
}

pub(super) fn derivation(error: weft_media_derive::Error) -> PreviewFailure {
    let mut causes = Vec::new();
    flatten(&error, &mut causes);
    PreviewFailure {
        primary: causes.remove(0),
        cleanup: causes,
    }
}

fn flatten(error: &weft_media_derive::Error, causes: &mut Vec<Code>) {
    use weft_media_derive::Error;
    match error {
        Error::Cleanup { primary, cleanup } => {
            flatten(primary, causes);
            flatten(cleanup, causes);
        }
        Error::Ingest(error) => ingest(error, causes),
        Error::Host(error) => host(error, causes),
        Error::Job(error) => job(error, causes),
        error => causes.push(classify(error)),
    }
}

fn classify(error: &weft_media_derive::Error) -> Code {
    use weft_media_derive::Error;
    match error {
        Error::Invalid(_) => Code::InvalidInput,
        Error::Changed => Code::VersionChanged,
        Error::Capacity => Code::Busy,
        Error::Cancelled => Code::Cancelled,
        Error::Closed => Code::Closed,
        Error::Worker => Code::Worker,
        Error::Timeout => Code::Timeout,
        Error::Io(_) => Code::Io,
        Error::Cas(_) => Code::Cas,
        Error::Ingest(_) => Code::Ingest,
        Error::Host(_) => Code::Host,
        Error::Job(_) => Code::Job,
        Error::Media(_) => Code::Media,
        Error::Tool { .. } => Code::Tool,
        Error::Cleanup { primary, .. } => classify(primary),
    }
}

fn ingest(error: &weft_ingest::Error, causes: &mut Vec<Code>) {
    use weft_ingest::Error;
    match error {
        Error::Cleanup { cause, cleanup } => {
            ingest(cause, causes);
            ingest(cleanup, causes);
        }
        Error::Provider(error) => host(error, causes),
        Error::Job(error) => job(error, causes),
        _ => causes.push(Code::Ingest),
    }
}

fn host(error: &weft_plugin_host::Error, causes: &mut Vec<Code>) {
    use weft_plugin_host::Error;
    match error {
        Error::CallCleanup { cause, cleanup } => {
            host(cause, causes);
            host(cleanup, causes);
        }
        Error::Cleanup(error) => host(error, causes),
        _ => causes.push(Code::Host),
    }
}

fn job(error: &weft_storage::jobs::JobError, causes: &mut Vec<Code>) {
    if let weft_storage::jobs::JobError::Cleanup { primary, cleanup } = error {
        job(primary, causes);
        job(cleanup, causes);
    } else {
        causes.push(Code::Job);
    }
}

pub(super) fn storage(error: ConnectError) -> PreviewFailure {
    failure(match error.code {
        ErrorCode::InvalidArgument => Code::InvalidInput,
        ErrorCode::NotFound | ErrorCode::FailedPrecondition => Code::NotReady,
        _ => Code::Storage,
    })
}

pub(super) fn connect(error: PreviewFailure) -> ConnectError {
    let code = match error.primary {
        Code::InvalidInput => ErrorCode::InvalidArgument,
        Code::VersionChanged | Code::NotReady => ErrorCode::FailedPrecondition,
        Code::Busy => ErrorCode::ResourceExhausted,
        Code::Cancelled => ErrorCode::Canceled,
        Code::Closed => ErrorCode::Unavailable,
        Code::Unsupported => ErrorCode::Unimplemented,
        _ => ErrorCode::Internal,
    };
    ConnectError::new(code, "remote remux request was not admitted")
}

/// Preserve both classifications in the existing host error tree, without paths,
/// tool output, URLs or arbitrary request data in diagnostics.
pub fn host_error(error: PreviewFailure) -> crate::Error {
    error.cleanup.into_iter().fold(
        crate::Error::Invalid(label(error.primary)),
        |primary, cleanup| crate::Error::Cleanup {
            cause: std::sync::Arc::new(primary),
            cleanup: std::sync::Arc::new(crate::Error::Invalid(label(cleanup))),
        },
    )
}

fn label(code: Code) -> &'static str {
    match code {
        Code::InvalidInput => "remote remux: invalid input",
        Code::VersionChanged => "remote remux: version changed",
        Code::NotReady => "remote remux: not ready",
        Code::Busy => "remote remux: busy",
        Code::Cancelled => "remote remux: cancelled",
        Code::Closed => "remote remux: closed",
        Code::Unsupported => "remote remux: unsupported",
        Code::Storage => "remote remux: storage failure",
        Code::Derivation => "remote remux: derivation failure",
        Code::Worker => "remote remux: worker failure",
        Code::Timeout => "remote remux: timed out",
        Code::Io => "remote remux: filesystem failure",
        Code::Cas => "remote remux: CAS failure",
        Code::Ingest => "remote remux: ingest failure",
        Code::Host => "remote remux: provider host failure",
        Code::Job => "remote remux: durable job failure",
        Code::Media => "remote remux: invalid output",
        Code::Tool => "remote remux: video tool failure",
        Code::Unavailable => "remote remux: unavailable",
    }
}

pub(super) fn bare_cancel(error: &PreviewFailure) -> bool {
    error.primary == Code::Cancelled && error.cleanup.is_empty()
}

/// Never truncate ordered causes into a false successful drain acknowledgement.
/// The full local error remains available to close; the wire reports Capacity.
pub(super) fn wire_bound(
    finished: &trove_core::library::remux::RemoteRemuxFinished,
) -> Result<(), ConnectError> {
    if let Err(error) = &finished.outcome
        && error.cleanup.len() >= trove_core::library::remux::MAX_FAILURE_CAUSES
    {
        return Err(ConnectError::resource_exhausted(
            "remote remux failure exceeds control capacity",
        ));
    }
    Ok(())
}

#[cfg(test)]
#[path = "tests/failure.rs"]
mod tests;
