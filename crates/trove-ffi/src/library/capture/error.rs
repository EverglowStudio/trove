use super::*;
use CaptureErrorKind as Kind;

/// Management's ErrorId is a UUID. Never accept arbitrary message text as an identifier.
pub(super) fn safe_id(value: String) -> Option<String> {
    (value.len() == 36
        && value.bytes().enumerate().all(|(index, byte)| {
            if [8, 13, 18, 23].contains(&index) {
                byte == b'-'
            } else {
                byte.is_ascii_hexdigit()
            }
        }))
    .then_some(value)
}

impl From<trove_host::Error> for CaptureError {
    fn from(error: trove_host::Error) -> Self {
        let mut failures = Vec::new();
        host_error(&error, &mut failures);
        let mut failures = failures.into_iter();
        Self::Failed {
            first_error: failures.next().unwrap_or(CaptureFailure {
                kind: Kind::Host,
                error_id: None,
            }),
            cleanup_errors: failures.collect(),
        }
    }
}

fn push(out: &mut Vec<CaptureFailure>, kind: Kind) {
    out.push(CaptureFailure {
        kind,
        error_id: None,
    });
}

fn rpc(error: &weft_core::ConnectError, out: &mut Vec<CaptureFailure>) {
    let error_id = error
        .message
        .as_deref()
        .and_then(|message| message.strip_prefix("operation failed; error_id="))
        .and_then(|id| safe_id(id.to_owned()));
    out.push(CaptureFailure {
        kind: code(error.code),
        error_id,
    });
}

fn host_error(error: &trove_host::Error, out: &mut Vec<CaptureFailure>) {
    use trove_host::Error as E;
    match error {
        E::Cleanup { cause, cleanup } => {
            host_error(cause, out);
            host_error(cleanup, out);
        }
        E::Core(error) => rpc(error, out),
        E::Management(error) => management(error, out),
        E::Automatic(error) => automatic(error, out),
        E::Execution(failure) => {
            let first = out.len();
            management(&failure.cause, out);
            // Use the public Management wire classification for the retained first cause.
            out[first].kind = code(failure.connect_error().code);
            out[first].error_id = safe_id(failure.id.clone());
        }
        E::Files(error) => files(error, out),
        E::Invalid(_) => push(out, Kind::InvalidInput),
        E::BrowserCapture(_) => push(out, Kind::Receiver),
        E::Io(_) => push(out, Kind::Io),
        E::Worker(_) => push(out, Kind::Worker),
        #[cfg(target_os = "macos")]
        E::MountCancelled => push(out, Kind::Canceled),
        #[cfg(target_os = "macos")]
        E::MountMetadataRoute(_) => push(out, Kind::Unavailable),
        #[cfg(target_os = "macos")]
        E::MountCommand { .. } => push(out, Kind::Host),
        E::SyncInit(_) => push(out, Kind::Host),
    }
}

fn automatic(
    error: &trove_management::browser_credentials::AutomaticError,
    out: &mut Vec<CaptureFailure>,
) {
    use trove_management::browser_credentials::AutomaticError as E;
    match error {
        E::Cleanup { cause, cleanup } => {
            automatic(cause, out);
            automatic(cleanup, out);
        }
        E::Management(error) => management(error, out),
        E::Owner(error) => rpc(error, out),
        E::Native(_) => push(out, Kind::Receiver),
        E::Task(_) | E::TaskLost => push(out, Kind::Worker),
    }
}

fn management(error: &trove_management::Error, out: &mut Vec<CaptureFailure>) {
    use trove_management::Error as E;
    match error {
        E::Cleanup { cause, cleanup } => {
            management(cause, out);
            management(cleanup, out);
        }
        E::Ingest(error) => ingest(error, out),
        E::Plugin(error) => plugin(error, out),
        E::Invalid(_) => push(out, Kind::InvalidInput),
        E::BrowserCredential(_) => push(out, Kind::InvalidArgument),
        E::CredentialUnavailable(_) => push(out, Kind::FailedPrecondition),
        E::Private(error) => private(error, out),
        E::PrivatePull(status) => push(out, code(*status)),
        E::PrivateWake(error) | E::Catalog(error) => rpc(error, out),
        E::LogCursorExpired => push(out, Kind::OutOfRange),
        E::LogCorrupt => push(out, Kind::DataLoss),
        E::Evidence(_) | E::Conflict => push(out, Kind::Conflict),
        E::NotFound => push(out, Kind::NotFound),
        E::Disabled | E::TrashExpired | E::Fenced => push(out, Kind::FailedPrecondition),
        E::Schema => push(out, Kind::Schema),
        E::Capacity => push(out, Kind::ResourceExhausted),
        E::Closed => push(out, Kind::Closed),
        E::Worker(_) | E::WorkerLost => push(out, Kind::Worker),
        E::Io(_) => push(out, Kind::Io),
        E::Route(_) => push(out, Kind::Unavailable),
        E::Database(_) | E::Job(_) | E::Store(_) => push(out, Kind::Storage),
        // Integration errors expose their transport source through Error::source.
        // It can contain CallCleanup even though Capture does not use integration actions.
        E::IntegrationCall(error) => source(error.as_ref(), out),
        E::IntegrationProtocol(_) => push(out, Kind::InvalidInput),
        E::Log(_) => push(out, Kind::Host),
    }
}

fn private(error: &weft_account_private::PrivateError, out: &mut Vec<CaptureFailure>) {
    use weft_account_private::PrivateError as E;
    // Keep Management's classification; private material never crosses this boundary.
    let kind = match error {
        E::Invalid => Kind::InvalidArgument,
        E::Capacity => Kind::ResourceExhausted,
        E::Conflict | E::BindingMismatch | E::CommandMismatch => Kind::Aborted,
        E::PermissionDenied => Kind::PermissionDenied,
        E::NotFound => Kind::NotFound,
        E::InvalidPhase | E::Bootstrapping | E::Schema => Kind::FailedPrecondition,
        E::Database => Kind::Internal,
    };
    push(out, kind);
}

fn source(error: &(dyn std::error::Error + 'static), out: &mut Vec<CaptureFailure>) {
    if let Some(error) = error.downcast_ref::<weft_plugin_host::Error>() {
        plugin(error, out);
    } else if let Some(next) = error.source() {
        source(next, out);
    } else {
        push(out, Kind::Host);
    }
}

fn ingest(error: &weft_ingest::Error, out: &mut Vec<CaptureFailure>) {
    use weft_ingest::Error as E;
    match error {
        E::Cleanup { cause, cleanup } => {
            ingest(cause, out);
            ingest(cleanup, out);
        }
        E::Provider(error) => plugin(error, out),
        E::ContextPreparation(error) | E::DownloadAdmission(error) | E::Completion(error) => {
            rpc(error, out)
        }
        E::Closed => push(out, Kind::Closed),
        E::Fenced => push(out, Kind::FailedPrecondition),
        E::Cancelled => push(out, Kind::Canceled),
        E::HandedOff => push(out, Kind::Aborted),
        E::Capacity => push(out, Kind::ResourceExhausted),
        E::Invalid(_) => push(out, Kind::InvalidInput),
        E::SourceChanged => push(out, Kind::Conflict),
        E::Io(_) => push(out, Kind::Io),
        E::ProviderLost | E::Worker(_) => push(out, Kind::Worker),
        E::Job(_) | E::Item(_) | E::Cas(_) | E::Storage(_) => push(out, Kind::Storage),
    }
}

fn plugin(error: &weft_plugin_host::Error, out: &mut Vec<CaptureFailure>) {
    use weft_plugin_host::Error as E;
    match error {
        E::CallCleanup { cause, cleanup } => {
            plugin(cause, out);
            plugin(cleanup, out);
        }
        E::CallObservation { cause, observation } => {
            plugin(cause, out);
            plugin(observation, out);
        }
        E::Cleanup(error) => plugin(error, out),
        E::Rpc(error) | E::Protocol(error) | E::RemoteTimeout(error) => rpc(error, out),
        E::Cancelled => push(out, Kind::Canceled),
        E::Timeout => push(out, Kind::DeadlineExceeded),
        E::StaleAttempt => push(out, Kind::Aborted),
        E::Closed => push(out, Kind::Closed),
        E::Capacity => push(out, Kind::ResourceExhausted),
        E::Invalid(_) => push(out, Kind::InvalidInput),
        E::Identity => push(out, Kind::FailedPrecondition),
        E::Crashed(_) | E::WorkerStopped => push(out, Kind::Worker),
        E::Io(_) => push(out, Kind::Io),
    }
}

fn files(error: &weft_file_host::Error, out: &mut Vec<CaptureFailure>) {
    use weft_file_host::Error as E;
    match error {
        E::Cleanup { cause, cleanup } => {
            files(cause, out);
            files(cleanup, out);
        }
        E::Core(error) => rpc(error, out),
        E::Ingest(error) => ingest(error, out),
        E::Plugin(error) => plugin(error, out),
        E::Closed => push(out, Kind::Closed),
        E::Invalid(_) => push(out, Kind::InvalidInput),
        E::Capacity => push(out, Kind::ResourceExhausted),
        E::Conflict | E::Stale => push(out, Kind::Conflict),
        E::Io(_) => push(out, Kind::Io),
        E::Worker(_) => push(out, Kind::Worker),
        E::Disconnected => push(out, Kind::Unavailable),
        _ => push(out, Kind::Storage),
    }
}

fn code(value: weft_core::ErrorCode) -> Kind {
    use weft_core::ErrorCode as C;
    match value {
        C::Canceled => Kind::Canceled,
        C::Unknown => Kind::Unknown,
        C::InvalidArgument => Kind::InvalidArgument,
        C::DeadlineExceeded => Kind::DeadlineExceeded,
        C::NotFound => Kind::NotFound,
        C::AlreadyExists => Kind::AlreadyExists,
        C::PermissionDenied => Kind::PermissionDenied,
        C::ResourceExhausted => Kind::ResourceExhausted,
        C::FailedPrecondition => Kind::FailedPrecondition,
        C::Aborted => Kind::Aborted,
        C::OutOfRange => Kind::OutOfRange,
        C::Unimplemented => Kind::Unimplemented,
        C::Internal => Kind::Internal,
        C::Unavailable => Kind::Unavailable,
        C::DataLoss => Kind::DataLoss,
        C::Unauthenticated => Kind::Unauthenticated,
        // Connect's public enum is non-exhaustive, even at the fixed platform revision.
        _ => Kind::Unknown,
    }
}

#[test]
fn provider_loss_reports_a_worker_failure_before_cleanup() {
    use weft_ingest::Error as Ingest;
    let cause = Ingest::Cleanup {
        cause: Ingest::ProviderLost.into(),
        cleanup: Ingest::Closed.into(),
    };
    let error = trove_host::Error::Management(trove_management::Error::Ingest(cause));
    let CaptureError::Failed {
        first_error,
        cleanup_errors,
    } = CaptureError::from(error);
    assert_eq!(first_error.kind, Kind::Worker);
    assert_eq!(first_error.error_id, None);
    assert_eq!(cleanup_errors.len(), 1);
    assert_eq!(cleanup_errors[0].kind, Kind::Closed);
}

#[test]
fn fenced_and_handed_off_errors_match_management_wire_codes() {
    let CaptureError::Failed {
        first_error,
        cleanup_errors,
    } = CaptureError::from(trove_host::Error::Management(
        trove_management::Error::Fenced,
    ));
    assert_eq!(first_error.kind, Kind::FailedPrecondition);
    assert!(cleanup_errors.is_empty());

    let CaptureError::Failed {
        first_error,
        cleanup_errors,
    } = CaptureError::from(trove_host::Error::Management(
        trove_management::Error::Ingest(weft_ingest::Error::Fenced),
    ));
    assert_eq!(first_error.kind, Kind::FailedPrecondition);
    assert!(cleanup_errors.is_empty());

    let CaptureError::Failed {
        first_error,
        cleanup_errors,
    } = CaptureError::from(trove_host::Error::Management(
        trove_management::Error::Ingest(weft_ingest::Error::HandedOff),
    ));
    assert_eq!(first_error.kind, Kind::Aborted);
    assert!(cleanup_errors.is_empty());
}
