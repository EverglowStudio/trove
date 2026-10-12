use super::ControlFailure;
use connectrpc::{ConnectError, ErrorCode};
use std::sync::Arc;
use trove_management::{Error, Failure, placement::retention::RetentionFailure as F};

pub(super) fn code(value: F) -> ErrorCode {
    match value {
        F::Conflict => ErrorCode::Aborted,
        F::PermissionDenied => ErrorCode::PermissionDenied,
        F::Unauthenticated => ErrorCode::Unauthenticated,
        F::NotFound => ErrorCode::NotFound,
        F::Unavailable => ErrorCode::Unavailable,
        F::DeadlineExceeded => ErrorCode::DeadlineExceeded,
        F::Integrity => ErrorCode::DataLoss,
        F::Capacity => ErrorCode::ResourceExhausted,
        F::Cancelled => ErrorCode::Canceled,
        F::Storage => ErrorCode::Internal,
    }
}
pub(super) fn connect(error: Error) -> ConnectError {
    ConnectError::new(code(F::from_error(&error)), "retention control rejected")
}

/// Keep ordered primary/cleanup categories. No raw database/provider/input text
/// crosses the wire; an over-budget tree is rejected instead of truncated.
pub(crate) fn project(error: Failure) -> Result<ControlFailure, ConnectError> {
    let mut codes = Vec::new();
    flatten(&error.cause, &mut codes)?;
    let result = ControlFailure {
        error_id: error.id,
        primary: codes.remove(0),
        cleanup: codes,
    };
    result.validate()?;
    Ok(result)
}
fn flatten(error: &Error, codes: &mut Vec<F>) -> Result<(), ConnectError> {
    if codes.len() >= 32 {
        return Err(ConnectError::resource_exhausted("retention failure budget"));
    }
    match error {
        Error::Cleanup { cause, cleanup } => {
            flatten(cause, codes)?;
            flatten(cleanup, codes)
        }
        Error::Ingest(weft_ingest::Error::Cleanup { cause, cleanup }) => {
            flatten(&Error::Ingest(cause.as_ref().clone()), codes)?;
            flatten(&Error::Ingest(cleanup.as_ref().clone()), codes)
        }
        Error::Ingest(weft_ingest::Error::Provider(error)) => {
            flatten(&Error::Plugin(error.clone()), codes)
        }
        Error::Ingest(weft_ingest::Error::Job(error)) => flatten(&Error::Job(error.clone()), codes),
        Error::Job(weft_storage::jobs::JobError::Cleanup { primary, cleanup }) => {
            flatten(&Error::Job(primary.as_ref().clone()), codes)?;
            flatten(&Error::Job(cleanup.as_ref().clone()), codes)
        }
        Error::Plugin(weft_plugin_host::Error::Cleanup(error)) => {
            flatten(&Error::Plugin(error.as_ref().clone()), codes)
        }
        Error::Plugin(weft_plugin_host::Error::CallObservation { cause, observation }) => {
            flatten(&Error::Plugin(cause.as_ref().clone()), codes)?;
            flatten(&Error::Plugin(observation.as_ref().clone()), codes)
        }
        Error::Plugin(weft_plugin_host::Error::CallCleanup { cause, cleanup }) => {
            flatten(&Error::Plugin(cause.as_ref().clone()), codes)?;
            flatten(&Error::Plugin(cleanup.as_ref().clone()), codes)
        }
        _ => {
            codes.push(F::from_error(error));
            Ok(())
        }
    }
}
pub(crate) fn restore(error: ControlFailure) -> Error {
    let mut primary = super::super::verify::rpc(ConnectError::new(
        code(error.primary),
        format!("retention failed; error_id={}", error.error_id),
    ));
    for cleanup in error.cleanup {
        primary = combine(
            primary,
            super::super::verify::rpc(ConnectError::new(code(cleanup), "retention cleanup failed")),
        );
    }
    primary
}
pub(super) fn combine(cause: Error, cleanup: Error) -> Error {
    Error::Cleanup {
        cause: Arc::new(cause),
        cleanup: Arc::new(cleanup),
    }
}
pub(super) fn unknown(cause: Error) -> Error {
    combine(
        cause,
        super::super::verify::rpc(ConnectError::unavailable(
            "retention remote completion/join is unconfirmed",
        )),
    )
}
/// Transport diagnostics may include addresses or tokens; keep only the code.
pub(super) fn transport(error: ConnectError) -> Error {
    super::super::verify::rpc(ConnectError::new(error.code, "retention transport failed"))
}
