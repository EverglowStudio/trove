use std::sync::Arc;

#[derive(Clone, Debug, thiserror::Error)]
pub enum Error {
    #[error("invalid management input: {0}")]
    Invalid(&'static str),
    #[error("Scan evidence rejected: {0}")]
    Evidence(&'static str),
    #[error("management identity or revision conflicts")]
    Conflict,
    #[error("management record not found")]
    NotFound,
    #[error("management record is disabled")]
    Disabled,
    #[error("management schema is unavailable or unsupported")]
    Schema,
    #[error("management capacity exhausted")]
    Capacity,
    #[error("management is closing")]
    Closed,
    #[error("management database operation failed")]
    Database(#[source] Arc<sea_orm::DbErr>),
    #[error(transparent)]
    Job(#[from] weft_storage::jobs::JobError),
    #[error(transparent)]
    Ingest(#[from] weft_ingest::Error),
    #[error(transparent)]
    Plugin(#[from] weft_plugin_host::Error),
    #[error(transparent)]
    Route(#[from] weft_core::routes::RouteError),
    #[error(transparent)]
    Store(#[from] weft_storage::StoreError),
    #[error(transparent)]
    Log(Arc<weft_host_logging::InitError>),
    #[error("management worker stopped")]
    Worker(#[source] Arc<tokio::task::JoinError>),
    #[error("management transport I/O failed")]
    Io(#[source] Arc<std::io::Error>),
    #[error("operation and cleanup both failed")]
    Cleanup {
        #[source]
        cause: Arc<Error>,
        cleanup: Arc<Error>,
    },
}
pub type Result<T> = std::result::Result<T, Error>;

impl From<sea_orm::DbErr> for Error {
    fn from(value: sea_orm::DbErr) -> Self {
        Self::Database(Arc::new(value))
    }
}
impl From<std::io::Error> for Error {
    fn from(value: std::io::Error) -> Self {
        Self::Io(Arc::new(value))
    }
}
impl From<weft_host_logging::InitError> for Error {
    fn from(value: weft_host_logging::InitError) -> Self {
        Self::Log(Arc::new(value))
    }
}
impl From<tokio::task::JoinError> for Error {
    fn from(value: tokio::task::JoinError) -> Self {
        Self::Worker(Arc::new(value))
    }
}
impl Error {
    /// Extract the actual driver code where SeaORM's source chain stops. The
    /// code is not relabelled as SQLSTATE without knowing the backend.
    pub fn database_code(&self) -> Option<String> {
        let error = match self {
            Self::Database(error)
            | Self::Job(weft_storage::jobs::JobError::Database(error))
            | Self::Ingest(weft_ingest::Error::Job(weft_storage::jobs::JobError::Database(
                error,
            ))) => error,
            Self::Cleanup { cause, .. } => return cause.database_code(),
            _ => return None,
        };
        use sea_orm::{DbErr, RuntimeErr};
        let driver = match error.as_ref() {
            DbErr::Conn(RuntimeErr::SqlxError(e))
            | DbErr::Exec(RuntimeErr::SqlxError(e))
            | DbErr::Query(RuntimeErr::SqlxError(e)) => e.as_database_error()?,
            _ => return None,
        };
        driver.code().map(|code| code.into_owned())
    }
    pub(crate) fn combine<T>(result: Result<T>, cleanup: Result<()>) -> Result<T> {
        match (result, cleanup) {
            (Ok(value), Ok(())) => Ok(value),
            (Err(error), Ok(())) | (Ok(_), Err(error)) => Err(error),
            (Err(cause), Err(cleanup)) => Err(Self::Cleanup {
                cause: Arc::new(cause),
                cleanup: Arc::new(cleanup),
            }),
        }
    }
    pub(crate) fn code(&self) -> connectrpc::ErrorCode {
        use connectrpc::ErrorCode as C;
        match self {
            Self::Invalid(_) => C::InvalidArgument,
            Self::Conflict | Self::Evidence(_) => C::Aborted,
            Self::NotFound => C::NotFound,
            Self::Disabled | Self::Schema => C::FailedPrecondition,
            Self::Capacity => C::ResourceExhausted,
            Self::Closed => C::Unavailable,
            Self::Ingest(weft_ingest::Error::Cancelled)
            | Self::Plugin(weft_plugin_host::Error::Cancelled)
            | Self::Ingest(weft_ingest::Error::Provider(weft_plugin_host::Error::Cancelled)) => {
                C::Canceled
            }
            Self::Plugin(weft_plugin_host::Error::Timeout)
            | Self::Ingest(weft_ingest::Error::Provider(weft_plugin_host::Error::Timeout)) => {
                C::DeadlineExceeded
            }
            Self::Ingest(weft_ingest::Error::Capacity)
            | Self::Plugin(weft_plugin_host::Error::Capacity) => C::ResourceExhausted,
            Self::Job(e) | Self::Ingest(weft_ingest::Error::Job(e)) => match e {
                weft_storage::jobs::JobError::Invalid(_) => C::InvalidArgument,
                weft_storage::jobs::JobError::Conflict
                | weft_storage::jobs::JobError::LeaseLost => C::Aborted,
                weft_storage::jobs::JobError::NotFound => C::NotFound,
                weft_storage::jobs::JobError::Capacity => C::ResourceExhausted,
                _ => C::Internal,
            },
            Self::Plugin(weft_plugin_host::Error::Rpc(e))
            | Self::Ingest(weft_ingest::Error::Provider(weft_plugin_host::Error::Rpc(e))) => e.code,
            Self::Route(_) => C::Unavailable,
            _ => C::Internal,
        }
    }
}

/// One final disposition shared by RPC observers, close, and repeated waits.
#[derive(Clone, Debug, thiserror::Error)]
#[error("operation failed; error_id={id}")]
pub struct Failure {
    pub id: String,
    #[source]
    pub cause: Error,
}
impl Failure {
    pub(crate) fn record(cause: Error, operation: &'static str) -> Self {
        let id = weft_host_logging::ErrorId::new().to_string();
        let database_code = cause.database_code();
        // P12's Cleanup holds two typed causes but has no Error::source. Give
        // both to P07's bounded error visitor in the same final event.
        let (primary, cleanup): (
            &(dyn std::error::Error + 'static),
            Option<&(dyn std::error::Error + 'static)>,
        ) = match &cause {
            Error::Cleanup { cause, cleanup } => (cause.as_ref(), Some(cleanup.as_ref())),
            Error::Ingest(weft_ingest::Error::Cleanup { cause, cleanup }) => {
                (cause.as_ref(), Some(cleanup.as_ref()))
            }
            _ => (&cause, None),
        };
        if let Some(cleanup) = cleanup {
            tracing::error!(target: "trove::management", error_id = %id, operation,
                database_code = database_code.as_deref(), error = primary, cleanup_error = cleanup, "management operation failed");
        } else {
            tracing::error!(target: "trove::management", error_id = %id, operation,
                database_code = database_code.as_deref(), error = primary, "management operation failed");
        }
        Self { id, cause }
    }
    pub fn connect_error(&self) -> connectrpc::ConnectError {
        connectrpc::ConnectError::new(self.cause.code(), self.to_string())
    }
}
