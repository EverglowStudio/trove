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
        match error.code {
            ErrorCode::NotFound => Self::NotFound,
            ErrorCode::PermissionDenied | ErrorCode::Unauthenticated => Self::PermissionDenied,
            ErrorCode::InvalidArgument => Self::InvalidInput,
            ErrorCode::Unavailable | ErrorCode::DeadlineExceeded => Self::Unavailable,
            ErrorCode::DataLoss => Self::Integrity,
            ErrorCode::Canceled => Self::Cancelled,
            ErrorCode::ResourceExhausted => Self::Busy,
            ErrorCode::Unimplemented => Self::Unsupported,
            _ => Self::Storage,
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
