use std::{fmt, sync::Arc};

pub type Result<T> = std::result::Result<T, Error>;

/// Retain typed causes without displaying credentials, URLs or provider context.
#[derive(Clone, thiserror::Error)]
pub enum Error {
    #[error("{0}")]
    Invalid(&'static str),
    #[error("{operation} failed ({kind:?})")]
    Io {
        operation: &'static str,
        kind: std::io::ErrorKind,
        #[source]
        source: Arc<std::io::Error>,
    },
    #[error("database operation failed")]
    Database(#[from] weft_storage::DatabaseError),
    #[error("platform store operation failed")]
    Store(#[source] Arc<weft_storage::StoreError>),
    #[error("platform request failed")]
    Connect(#[source] Arc<weft_core::ConnectError>),
    #[error("CAS operation failed")]
    Files(#[source] Arc<weft_core::files::FileError>),
    #[error("managed CAS operation failed")]
    ManagedFiles(#[source] Arc<weft_core::managed_files::ManagedFileError>),
    #[error("ingest operation failed")]
    Ingest(#[source] Arc<weft_ingest::Error>),
    #[error("plugin operation failed")]
    Plugin(#[source] Arc<weft_plugin_host::Error>),
    #[error("management operation failed")]
    Management(#[source] Arc<trove_management::Error>),
    #[error("management cleanup failed")]
    ManagementClose(#[source] Arc<trove_management::Failure>),
    #[error("route runtime failed")]
    Route(#[source] Arc<weft_core::routes::RouteError>),
    #[error("logging initialization failed")]
    LoggingInit(#[source] Arc<weft_host_logging::InitError>),
    #[error("logging runtime failed")]
    Logging(#[source] Arc<weft_host_logging::Failure>),
    #[error("Trove host operation failed")]
    Host(#[source] Arc<trove_host::Error>),
    #[error("file host operation failed")]
    FileHost(#[source] Arc<weft_file_host::Error>),
    #[error("owned task failed")]
    Task(#[source] Arc<tokio::task::JoinError>),
    #[error("{cause}; cleanup also failed: {cleanup}")]
    Cleanup {
        #[source]
        cause: Arc<Error>,
        cleanup: Arc<Error>,
    },
}

impl fmt::Debug for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

impl Error {
    pub fn task_lost<T>() -> Result<T> {
        Err(Self::Invalid("host task ended without completion"))
    }

    pub fn io(operation: &'static str, error: std::io::Error) -> Self {
        Self::Io {
            operation,
            kind: error.kind(),
            source: Arc::new(error),
        }
    }

    pub fn combine<T>(result: Result<T>, cleanup: Result<()>) -> Result<T> {
        match (result, cleanup) {
            (Ok(value), Ok(())) => Ok(value),
            (Err(error), Ok(())) | (Ok(_), Err(error)) => Err(error),
            (Err(cause), Err(cleanup)) => Err(Self::Cleanup {
                cause: Arc::new(cause),
                cleanup: Arc::new(cleanup),
            }),
        }
    }
}

macro_rules! from {
    ($source:ty, $variant:ident) => {
        impl From<$source> for Error {
            fn from(error: $source) -> Self {
                Self::$variant(Arc::new(error))
            }
        }
    };
}
impl From<weft_storage::sea_orm::DbErr> for Error {
    fn from(error: weft_storage::sea_orm::DbErr) -> Self {
        Self::Database(error.into())
    }
}

from!(weft_storage::StoreError, Store);
from!(weft_core::ConnectError, Connect);
from!(weft_core::files::FileError, Files);
from!(weft_core::managed_files::ManagedFileError, ManagedFiles);
from!(weft_ingest::Error, Ingest);
from!(weft_plugin_host::Error, Plugin);
from!(trove_management::Error, Management);
from!(trove_management::Failure, ManagementClose);
from!(weft_core::routes::RouteError, Route);
from!(weft_host_logging::InitError, LoggingInit);
from!(weft_host_logging::Failure, Logging);
from!(trove_host::Error, Host);
from!(weft_file_host::Error, FileHost);
from!(tokio::task::JoinError, Task);

#[cfg(test)]
#[test]
fn database_cause_exposes_only_the_shared_category() {
    use std::error::Error as _;
    let error = Error::from(weft_storage::sea_orm::DbErr::Custom(
        "https://private.invalid/driver-detail".into(),
    ));
    let cause = error.source().unwrap();
    let database = cause.downcast_ref::<weft_storage::DatabaseError>().unwrap();
    assert_eq!(
        database.category(),
        weft_storage::DatabaseCategory::Internal
    );
    assert!(cause.source().is_none());
    assert!(!format!("{error:?} {cause} {cause:?}").contains("private.invalid"));
}
