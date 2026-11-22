/// Fixed product classifications; raw database paths, URLs and ticket errors stay private.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error, uniffi::Error)]
pub enum LibraryError {
    #[error("library is closing or closed")]
    Closed,
    #[error("library capacity is exhausted")]
    Busy,
    #[error("library request was superseded or detached")]
    Cancelled,
    #[error("library input is invalid")]
    InvalidInput,
    #[error("library item was not found")]
    NotFound,
    #[error("selected file version changed")]
    VersionChanged,
    #[error("selected local file is not Ready")]
    NotReady,
    #[error("library access denied")]
    PermissionDenied,
    #[error("library connection is unavailable")]
    Unavailable,
    #[error("library integrity check failed")]
    Integrity,
    #[error("library configuration is unsupported")]
    Unsupported,
    #[error("library storage operation failed")]
    Storage,
    #[error("library media operation failed")]
    Media,
    #[error("library owned worker failed")]
    Worker,
    #[error("library host operation failed")]
    Host,
    #[error("library media derivation failed")]
    Derivation,
}

impl From<weft_core::ConnectError> for LibraryError {
    fn from(error: weft_core::ConnectError) -> Self {
        use weft_core::ErrorCode;
        use weft_host_logging::diagnostic::FfiErrorKind;

        match FfiErrorKind::from(&error) {
            FfiErrorKind::InvalidArgument => Self::InvalidInput,
            FfiErrorKind::NotFound => Self::NotFound,
            FfiErrorKind::PermissionDenied | FfiErrorKind::Unauthenticated => {
                Self::PermissionDenied
            }
            FfiErrorKind::Unavailable | FfiErrorKind::DeadlineExceeded => Self::Unavailable,
            FfiErrorKind::Cancelled => Self::Cancelled,
            FfiErrorKind::ResourceExhausted => Self::Busy,
            FfiErrorKind::Internal if error.code == ErrorCode::DataLoss => Self::Integrity,
            FfiErrorKind::Internal if error.code == ErrorCode::Unimplemented => Self::Unsupported,
            FfiErrorKind::Internal | FfiErrorKind::Conflict | FfiErrorKind::FailedPrecondition => {
                Self::Storage
            }
        }
    }
}

impl From<weft_media::MediaError> for LibraryError {
    fn from(error: weft_media::MediaError) -> Self {
        use weft_media::MediaError;
        match error {
            MediaError::Closed => Self::Closed,
            MediaError::Busy => Self::Busy,
            MediaError::Cancelled | MediaError::Stale => Self::Cancelled,
            MediaError::SourceChanged => Self::VersionChanged,
            MediaError::Integrity => Self::Integrity,
            MediaError::InvalidInput => Self::InvalidInput,
            MediaError::Unsupported => Self::Unsupported,
            MediaError::Worker => Self::Worker,
            _ => Self::Media,
        }
    }
}

/// Preserve each known error in order. The existing Library domain has no omitted
/// count, so one additional Media classification marks incomplete media detail.
/// The exact report remains retained by the underlying MediaSession.
pub(super) fn media_close_errors(
    report: &weft_media::MediaCloseResult,
) -> impl Iterator<Item = LibraryError> + '_ {
    report
        .first_error
        .iter()
        .chain(report.cleanup_errors.iter())
        .cloned()
        .map(LibraryError::from)
        .chain((report.omitted_cleanup_errors != 0).then_some(LibraryError::Media))
}

/// Scalar public Library APIs expose only the first classification, not the report.
pub(super) fn project_media_close(
    result: Result<weft_media::MediaCloseResult, LibraryError>,
) -> Result<(), LibraryError> {
    let report = result?;
    media_close_errors(&report).next().map_or(Ok(()), Err)
}

#[cfg(test)]
mod tests {
    use super::*;
    use weft_core::{ConnectError, ErrorCode};

    #[test]
    fn connect_input_range_and_product_specific_categories_are_preserved() {
        for (code, expected) in [
            (ErrorCode::InvalidArgument, LibraryError::InvalidInput),
            (ErrorCode::OutOfRange, LibraryError::InvalidInput),
            (ErrorCode::DataLoss, LibraryError::Integrity),
            (ErrorCode::Unimplemented, LibraryError::Unsupported),
        ] {
            assert_eq!(
                LibraryError::from(ConnectError::new(code, "private")),
                expected
            );
        }
    }
}
