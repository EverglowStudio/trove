use trove_core::library::preview::{PreviewFailure, PreviewFailureCode as Code};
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
    ConnectError::new(code, "image preview request was not admitted")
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
        Code::InvalidInput => "image preview: invalid input",
        Code::VersionChanged => "image preview: version changed",
        Code::NotReady => "image preview: not ready",
        Code::Busy => "image preview: busy",
        Code::Cancelled => "image preview: cancelled",
        Code::Closed => "image preview: closed",
        Code::Unsupported => "image preview: unsupported",
        Code::Storage => "image preview: storage failure",
        Code::Derivation => "image preview: derivation failure",
        Code::Worker => "image preview: worker failure",
        Code::Timeout => "image preview: timed out",
        Code::Io => "image preview: filesystem failure",
        Code::Cas => "image preview: CAS failure",
        Code::Ingest => "image preview: ingest failure",
        Code::Host => "image preview: provider host failure",
        Code::Job => "image preview: durable job failure",
        Code::Media => "image preview: invalid output",
        Code::Tool => "image preview: image tool failure",
        Code::Unavailable => "image preview: unavailable",
    }
}
