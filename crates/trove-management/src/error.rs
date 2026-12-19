use std::sync::Arc;

mod diagnostic;

pub(crate) use diagnostic::{
    ProviderDiagnostics, plugin_failure_label, publication_label, remember_stored_label,
    validate_diagnostic_label,
};

#[derive(Clone, Debug, thiserror::Error)]
pub enum Error {
    #[error("invalid management input: {0}")]
    Invalid(&'static str),
    #[error("browser credential declaration or material is invalid")]
    BrowserCredential(#[source] Arc<trove_browser_contract::Error>),
    #[error(transparent)]
    CredentialUnavailable(#[from] crate::account_private::CredentialUnavailable),
    #[error(transparent)]
    Private(#[from] weft_account_private::PrivateError),
    #[error("account-private pull failed")]
    PrivatePull(connectrpc::ErrorCode),
    #[error("catalog subscription operation failed")]
    Catalog(#[source] Arc<weft_core::ConnectError>),
    #[error("private state committed but owner invalidation failed")]
    PrivateWake(#[source] Arc<connectrpc::ConnectError>),
    #[error("management evidence rejected: {0}")]
    Evidence(&'static str),
    #[error("management identity or revision conflicts")]
    Conflict,
    #[error("host log cursor is outside retention")]
    LogCursorExpired,
    #[error("host log record is corrupt")]
    LogCorrupt,
    #[error("management record not found")]
    NotFound,
    #[error("the recently deleted member is past its restore deadline")]
    TrashExpired,
    #[error("management record is disabled")]
    Disabled,
    #[error("management schema is unavailable or unsupported")]
    Schema,
    #[error("management capacity exhausted")]
    Capacity,
    #[error("management is closing")]
    Closed,
    #[error("management writer epoch is fenced")]
    Fenced,
    #[error("management database operation failed")]
    Database(#[from] weft_storage::DatabaseError),
    #[error(transparent)]
    Job(#[from] weft_ingest::jobs::JobError),
    #[error(transparent)]
    Ingest(#[from] weft_ingest::Error),
    #[error(transparent)]
    Plugin(#[from] weft_plugin_host::Error),
    #[error(transparent)]
    Route(#[from] weft_route::RouteError),
    #[error(transparent)]
    Store(#[from] weft_storage::StoreError),
    #[error(transparent)]
    Log(Arc<weft_host_logging::InitError>),
    #[error("management worker stopped")]
    Worker(#[source] Arc<tokio::task::JoinError>),
    #[error("management worker completion lost")]
    WorkerLost,
    #[error("integration protocol validation failed")]
    IntegrationProtocol(#[source] Arc<trove_integration_protocol::Error>),
    #[error("integration call failed")]
    IntegrationCall(#[source] Arc<trove_integration_sdk::CallError>),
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

impl From<trove_browser_contract::Error> for Error {
    fn from(value: trove_browser_contract::Error) -> Self {
        Self::BrowserCredential(Arc::new(value))
    }
}
impl From<trove_integration_protocol::Error> for Error {
    fn from(value: trove_integration_protocol::Error) -> Self {
        Self::IntegrationProtocol(Arc::new(value))
    }
}
impl From<trove_integration_sdk::CallError> for Error {
    fn from(value: trove_integration_sdk::CallError) -> Self {
        Self::IntegrationCall(Arc::new(value))
    }
}
impl From<sea_orm::DbErr> for Error {
    fn from(value: sea_orm::DbErr) -> Self {
        Self::Database(value.into())
    }
}
impl From<weft_storage::ledger::Rollback<Error>> for Error {
    fn from(failure: weft_storage::ledger::Rollback<Error>) -> Self {
        Self::Cleanup {
            cause: Arc::from(failure.operation),
            cleanup: Arc::new(Self::Database(failure.rollback)),
        }
    }
}

impl From<weft_storage::ledger::LedgerError> for Error {
    fn from(error: weft_storage::ledger::LedgerError) -> Self {
        use weft_storage::ledger::LedgerError;
        match error {
            LedgerError::Conflict => Self::Conflict,
            LedgerError::Capacity => Self::Capacity,
            LedgerError::Corrupt | LedgerError::InvalidRevision => Self::Schema,
            LedgerError::Database(db) => Self::from(db),
            LedgerError::Fenced => Self::Fenced,
            LedgerError::Rollback(both) => both.map(Self::from).into(),
        }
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
    /// True when the operation was rejected by the database or storage writer fence.
    pub fn is_fenced(&self) -> bool {
        match self {
            Self::Fenced
            | Self::Store(weft_storage::StoreError::Fenced)
            | Self::Job(weft_ingest::jobs::JobError::Fenced)
            | Self::Ingest(
                weft_ingest::Error::Fenced
                | weft_ingest::Error::Job(weft_ingest::jobs::JobError::Fenced)
                | weft_ingest::Error::Storage(weft_storage::StoreError::Fenced),
            ) => true,
            Self::Cleanup { cause, cleanup } => cause.is_fenced() || cleanup.is_fenced(),
            Self::Ingest(weft_ingest::Error::Cleanup { cause, cleanup }) => {
                matches!(
                    cause.as_ref(),
                    weft_ingest::Error::Fenced
                        | weft_ingest::Error::Job(weft_ingest::jobs::JobError::Fenced)
                        | weft_ingest::Error::Storage(weft_storage::StoreError::Fenced)
                ) || matches!(
                    cleanup.as_ref(),
                    weft_ingest::Error::Fenced
                        | weft_ingest::Error::Job(weft_ingest::jobs::JobError::Fenced)
                        | weft_ingest::Error::Storage(weft_storage::StoreError::Fenced)
                )
            }
            _ => false,
        }
    }

    /// Bounded diagnostic categories without provider messages or source payloads.
    pub fn diagnostic(&self) -> weft_host_logging::diagnostic::Diagnostic {
        diagnostic::project(self)
    }

    pub(crate) fn primary_diagnostic(&self) -> String {
        self.diagnostic().primary
    }

    /// Read the validated driver code from the primary safe source chain.
    /// Cleanup causes remain independent and are not substituted for it.
    pub fn database_code(&self) -> Option<String> {
        let mut error: &(dyn std::error::Error + 'static) = self;
        for _ in 0..weft_host_logging::MAX_ERROR_DEPTH {
            if let Some(database) = error.downcast_ref::<weft_storage::DatabaseError>() {
                return database.code().map(|code| code.value().to_owned());
            }
            error = error.source()?;
        }
        None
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
    /// Host's standard source chain follows the primary branch only. Expose
    /// its separate cleanup branch to the same bounded error event.
    #[cfg(test)]
    fn call_cleanup(&self) -> Option<&weft_plugin_host::Error> {
        fn ingest(error: &weft_ingest::Error) -> Option<&weft_plugin_host::Error> {
            match error {
                weft_ingest::Error::Provider(weft_plugin_host::Error::CallCleanup {
                    cleanup,
                    ..
                }) => Some(cleanup.as_ref()),
                weft_ingest::Error::Cleanup { cause, .. } => ingest(cause),
                _ => None,
            }
        }
        match self {
            Self::Plugin(weft_plugin_host::Error::CallCleanup { cleanup, .. }) => {
                Some(cleanup.as_ref())
            }
            Self::IntegrationCall(error) => match &error.source {
                trove_integration_sdk::CallFailure::Transport(
                    weft_plugin_host::Error::CallCleanup { cleanup, .. },
                ) => Some(cleanup.as_ref()),
                _ => None,
            },
            Self::Ingest(error) => ingest(error),
            Self::Cleanup { cause, .. } => cause.call_cleanup(),
            _ => None,
        }
    }

    /// The same error classification for in-process callers and the Management service.
    pub fn code(&self) -> connectrpc::ErrorCode {
        use connectrpc::ErrorCode as C;
        match self {
            Self::Cleanup { cause, .. } => cause.code(),
            Self::Plugin(weft_plugin_host::Error::CallCleanup { cause, .. })
            | Self::Ingest(weft_ingest::Error::Provider(weft_plugin_host::Error::CallCleanup {
                cause,
                ..
            })) => Self::Plugin(cause.as_ref().clone()).code(),
            Self::Plugin(weft_plugin_host::Error::CallObservation { cause, .. })
            | Self::Ingest(weft_ingest::Error::Provider(
                weft_plugin_host::Error::CallObservation { cause, .. },
            )) => Self::Plugin(cause.as_ref().clone()).code(),
            Self::Ingest(weft_ingest::Error::Cleanup { cause, .. }) => {
                Self::Ingest(cause.as_ref().clone()).code()
            }
            Self::IntegrationProtocol(error) => match error.as_ref() {
                trove_integration_protocol::Error::Invalid(_)
                | trove_integration_protocol::Error::Encoding(_) => C::InvalidArgument,
                trove_integration_protocol::Error::Limit(_) => C::ResourceExhausted,
                trove_integration_protocol::Error::Mismatch(_) => C::Aborted,
                trove_integration_protocol::Error::Unsupported(_) => C::Unimplemented,
            },
            Self::IntegrationCall(error) => match &error.source {
                trove_integration_sdk::CallFailure::Protocol(error) => {
                    Self::IntegrationProtocol(Arc::new(error.clone())).code()
                }
                trove_integration_sdk::CallFailure::Transport(error) => {
                    Self::Plugin(error.clone()).code()
                }
            },
            Self::Ingest(
                weft_ingest::Error::ContextPreparation(error)
                | weft_ingest::Error::DownloadAdmission(error),
            ) => error.code,
            Self::Invalid(_) => C::InvalidArgument,
            Self::LogCursorExpired => C::OutOfRange,
            Self::LogCorrupt => C::DataLoss,
            Self::BrowserCredential(_) => C::InvalidArgument,
            Self::CredentialUnavailable(_) => C::FailedPrecondition,
            Self::PrivateWake(error) | Self::Catalog(error) => error.code,
            Self::PrivatePull(code) => *code,
            Self::Private(error) => match error {
                weft_account_private::PrivateError::Invalid => C::InvalidArgument,
                weft_account_private::PrivateError::Capacity => C::ResourceExhausted,
                weft_account_private::PrivateError::Conflict
                | weft_account_private::PrivateError::BindingMismatch
                | weft_account_private::PrivateError::CommandMismatch => C::Aborted,
                weft_account_private::PrivateError::PermissionDenied => C::PermissionDenied,
                weft_account_private::PrivateError::NotFound => C::NotFound,
                weft_account_private::PrivateError::InvalidPhase
                | weft_account_private::PrivateError::Bootstrapping
                | weft_account_private::PrivateError::Schema => C::FailedPrecondition,
                weft_account_private::PrivateError::Database => C::Internal,
            },
            Self::Conflict | Self::Evidence(_) => C::Aborted,
            Self::NotFound => C::NotFound,
            Self::Disabled | Self::Schema | Self::TrashExpired | Self::Fenced => {
                C::FailedPrecondition
            }
            Self::Store(weft_storage::StoreError::Fenced)
            | Self::Ingest(
                weft_ingest::Error::Fenced
                | weft_ingest::Error::Storage(weft_storage::StoreError::Fenced),
            ) => C::FailedPrecondition,
            Self::Capacity => C::ResourceExhausted,
            Self::Closed => C::Unavailable,
            Self::Ingest(weft_ingest::Error::HandedOff) => C::Aborted,
            Self::Ingest(weft_ingest::Error::Cancelled)
            | Self::Plugin(weft_plugin_host::Error::Cancelled)
            | Self::Ingest(weft_ingest::Error::Provider(weft_plugin_host::Error::Cancelled)) => {
                C::Canceled
            }
            Self::Plugin(weft_plugin_host::Error::Timeout)
            | Self::Plugin(weft_plugin_host::Error::RemoteTimeout(_))
            | Self::Ingest(weft_ingest::Error::Provider(
                weft_plugin_host::Error::Timeout | weft_plugin_host::Error::RemoteTimeout(_),
            )) => C::DeadlineExceeded,
            Self::Ingest(weft_ingest::Error::Capacity)
            | Self::Plugin(weft_plugin_host::Error::Capacity) => C::ResourceExhausted,
            Self::Job(e) | Self::Ingest(weft_ingest::Error::Job(e)) => match e {
                weft_ingest::jobs::JobError::Invalid(_) => C::InvalidArgument,
                weft_ingest::jobs::JobError::Conflict | weft_ingest::jobs::JobError::LeaseLost => {
                    C::Aborted
                }
                weft_ingest::jobs::JobError::NotFound => C::NotFound,
                weft_ingest::jobs::JobError::Capacity
                | weft_ingest::jobs::JobError::FileSizeLimit { .. } => C::ResourceExhausted,
                weft_ingest::jobs::JobError::Fenced => C::FailedPrecondition,
                _ => C::Internal,
            },
            Self::Plugin(weft_plugin_host::Error::Rpc(e))
            | Self::Ingest(weft_ingest::Error::Provider(weft_plugin_host::Error::Rpc(e))) => e.code,
            Self::Route(_) => C::Unavailable,
            _ => C::Internal,
        }
    }

    /// True when the operation stopped cleanly due to cancellation, close, lease loss,
    /// or detached transfer handoff rather than an independent failure.
    pub fn interrupted(&self) -> bool {
        matches!(
            self,
            Self::Ingest(
                weft_ingest::Error::Cancelled
                    | weft_ingest::Error::HandedOff
                    | weft_ingest::Error::Closed
                    | weft_ingest::Error::Job(weft_ingest::jobs::JobError::LeaseLost)
                    | weft_ingest::Error::Provider(
                        weft_plugin_host::Error::Cancelled | weft_plugin_host::Error::StaleAttempt
                    )
            )
        ) || matches!(self, Self::Ingest(weft_ingest::Error::Cas(error))
            if matches!(error.as_ref(), weft_core::managed_files::ManagedFileError::File(weft_core::files::FileError::Cancelled)))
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
    pub fn record(cause: Error, operation: &'static str) -> Self {
        Self::record_for(
            cause,
            operation,
            crate::runtime::operations::JobLog::current().as_ref(),
        )
        .0
    }

    pub(crate) fn record_for(
        cause: Error,
        operation: &'static str,
        job: Option<&crate::runtime::operations::JobLog>,
    ) -> (Self, String) {
        let id = weft_host_logging::ErrorId::new().to_string();
        let provider = crate::runtime::operations::current_provider();
        let provider = job.map(|j| j.provider_id.as_str()).or(provider.as_deref());
        let diagnostics = job
            .and_then(|j| j.diagnostics.clone())
            .or_else(crate::runtime::operations::current_diagnostics);
        let diagnostic = diagnostic::project_for(&cause, provider, diagnostics.as_ref());
        let label = match diagnostic.primary.as_str() {
            "plugin.timeout" | "plugin.remote_timeout/deadline_exceeded" => {
                "plugin.rpc/deadline_exceeded".to_owned()
            }
            primary => validate_diagnostic_label(primary, diagnostics.as_ref())
                .map(str::to_owned)
                .unwrap_or_else(|| format!("connect/{}", cause.code().as_str())),
        };
        let cleanup = match &cause {
            Error::Cleanup { cleanup, .. } => Some(cleanup.as_ref().clone()),
            Error::Ingest(weft_ingest::Error::Cleanup { cleanup, .. }) => {
                Some(Error::Ingest(cleanup.as_ref().clone()))
            }
            Error::Plugin(weft_plugin_host::Error::CallCleanup { cleanup, .. })
            | Error::Ingest(weft_ingest::Error::Provider(weft_plugin_host::Error::CallCleanup {
                cleanup,
                ..
            })) => Some(Error::Plugin(cleanup.as_ref().clone())),
            Error::Job(weft_ingest::jobs::JobError::Cleanup { cleanup, .. })
            | Error::Ingest(weft_ingest::Error::Job(weft_ingest::jobs::JobError::Cleanup {
                cleanup,
                ..
            })) => Some(Error::Job(cleanup.as_ref().clone())),
            _ => None,
        };
        let cleanup_label = cleanup.as_ref().map(|e| {
            let value = diagnostic::project_for(e, provider, diagnostics.as_ref());
            validate_diagnostic_label(&value.primary, diagnostics.as_ref())
                .map(str::to_owned)
                .unwrap_or_else(|| format!("connect/{}", e.code().as_str()))
        });
        let sizes = match &cause {
            Error::Job(weft_ingest::jobs::JobError::FileSizeLimit { observed, limit })
            | Error::Ingest(weft_ingest::Error::Job(
                weft_ingest::jobs::JobError::FileSizeLimit { observed, limit },
            )) => Some((*observed, *limit)),
            _ => None,
        };
        tracing::error!(target: "trove::management", error_id = %id, error_code = cause.code().grpc_code(),
            process_session = %*crate::runtime::operations::PROCESS_SESSION,
            cleanup_error_code = cleanup.as_ref().map(|e| e.code().grpc_code()),
            cleanup_diagnostic_label = cleanup_label.as_deref(),
            observed_bytes = sizes.map(|(used,_)| used), limit_bytes = sizes.map(|(_,limit)|limit),
            job_id = job.map(|j| j.job_id.as_str()), provider_id = provider,
            subscription_id = job.and_then(|j| j.subscription_id.as_deref()),
            phase = job.map(|_| crate::api::TaskPhase::Failed as i32), operation,
            diagnostic_label = label.as_str(), error = diagnostic.primary.as_str(), cleanup_error = diagnostic.cleanup.as_str(),
            diagnostic_truncated = diagnostic.truncated, "management operation failed");
        (Self { id, cause }, label)
    }
    pub fn connect_error(&self) -> connectrpc::ConnectError {
        connectrpc::ConnectError::new(self.cause.code(), self.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn both_timeout_origins_keep_the_primary_deadline_code_through_cleanup() {
        use weft_plugin_host::Error as E;
        for timeout in [
            E::Timeout,
            E::from(weft_plugin_sdk::ConnectError::deadline_exceeded(
                "synthetic upstream",
            )),
        ] {
            let combined = E::CallCleanup {
                cause: Arc::new(E::CallObservation {
                    cause: Arc::new(timeout.clone()),
                    observation: Arc::new(E::Closed),
                }),
                cleanup: Arc::new(E::Timeout),
            };
            for error in [
                Error::Plugin(timeout.clone()),
                Error::Ingest(weft_ingest::Error::Provider(timeout)),
                Error::Plugin(combined.clone()),
                Error::Ingest(weft_ingest::Error::Cleanup {
                    cause: Arc::new(weft_ingest::Error::Provider(combined)),
                    cleanup: Arc::new(weft_ingest::Error::Closed),
                }),
            ] {
                assert_eq!(error.code(), connectrpc::ErrorCode::DeadlineExceeded);
            }
        }
    }

    #[test]
    fn host_call_cleanup_keeps_primary_code_and_a_separate_cleanup_branch() {
        let primary = weft_plugin_host::Error::Rpc(Arc::new(
            weft_plugin_sdk::ConnectError::unauthenticated("contract primary"),
        ));
        let cleanup = weft_plugin_host::Error::Timeout;
        let host = weft_plugin_host::Error::CallCleanup {
            cause: Arc::new(primary),
            cleanup: Arc::new(cleanup),
        };
        let wrapped = Error::Ingest(weft_ingest::Error::Cleanup {
            cause: Arc::new(weft_ingest::Error::Provider(host.clone())),
            cleanup: Arc::new(weft_ingest::Error::Closed),
        });
        for error in [Error::Plugin(host), wrapped] {
            assert_eq!(error.code(), connectrpc::ErrorCode::Unauthenticated);
            assert!(matches!(
                error.call_cleanup(),
                Some(weft_plugin_host::Error::Timeout)
            ));
            let failure = Failure::record(error, "dual_error_contract");
            assert_eq!(
                failure.connect_error().code,
                connectrpc::ErrorCode::Unauthenticated
            );
            assert!(matches!(
                failure.cause.call_cleanup(),
                Some(weft_plugin_host::Error::Timeout)
            ));
        }
    }
}
