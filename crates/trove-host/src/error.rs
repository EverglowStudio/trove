pub(crate) mod preview_failure;

use std::sync::Arc;

#[derive(Clone, Debug, thiserror::Error)]
pub enum Error {
    #[error("invalid Trove host state: {0}")]
    Invalid(&'static str),
    #[cfg(target_os = "macos")]
    #[error("native mount startup was cancelled")]
    MountCancelled,
    #[cfg(target_os = "macos")]
    #[error("mount metadata route failed: {0}")]
    MountMetadataRoute(#[from] weft_core::peer::RouteError),
    #[cfg(target_os = "macos")]
    #[error("native {operation} command failed (exit code {code:?})")]
    MountCommand {
        operation: &'static str,
        code: Option<i32>,
    },
    #[error("initial sync failed: {0}")]
    SyncInit(#[source] Arc<crate::sync_init::SyncError>),
    #[error(transparent)]
    Files(#[from] weft_file_host::Error),
    #[error("Trove management operation failed")]
    Management(#[from] trove_management::Error),
    #[error("automatic browser credentials failed: {0}")]
    Automatic(#[from] trove_management::browser_credentials::AutomaticError),
    #[error("browser capture failed")]
    BrowserCapture(#[source] Arc<trove_browser_helper::Error>),
    #[error(transparent)]
    Execution(#[from] trove_management::Failure),
    #[error("Trove transport failed")]
    Io(#[source] Arc<std::io::Error>),
    #[error("Trove host worker failed")]
    Worker(#[source] Arc<tokio::task::JoinError>),
    #[error("platform operation failed")]
    Core(#[source] Arc<weft_core::ConnectError>),
    #[error("operation and cleanup both failed")]
    Cleanup {
        #[source]
        cause: Arc<Error>,
        cleanup: Arc<Error>,
    },
}
pub type Result<T> = std::result::Result<T, Error>;
impl From<std::io::Error> for Error {
    fn from(error: std::io::Error) -> Self {
        Self::Io(Arc::new(error))
    }
}
impl From<tokio::task::JoinError> for Error {
    fn from(error: tokio::task::JoinError) -> Self {
        Self::Worker(Arc::new(error))
    }
}
impl From<weft_core::ConnectError> for Error {
    fn from(error: weft_core::ConnectError) -> Self {
        Self::Core(Arc::new(error))
    }
}
impl From<crate::sync_init::SyncError> for Error {
    fn from(error: crate::sync_init::SyncError) -> Self {
        Self::SyncInit(Arc::new(error))
    }
}
impl Error {
    pub(crate) fn task_lost<T>() -> Result<T> {
        Err(Self::Invalid("host task ended without completion"))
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
