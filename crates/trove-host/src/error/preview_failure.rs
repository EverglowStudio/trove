use trove_core::library::preview::{PreviewFailure, PreviewFailureCode as Code};
use weft_core::{ConnectError, ErrorCode};

pub(crate) fn failure(primary: Code) -> PreviewFailure {
    PreviewFailure {
        primary,
        cleanup: Vec::new(),
    }
}

pub(crate) fn combine<T>(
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

/// Only remux treats an acknowledged ingest/provider cancellation as cancellation
/// of the operation. Image preview reports the subsystem that failed instead.
#[derive(Clone, Copy)]
pub(crate) enum NestedCancellation {
    KeepSource,
    Propagate,
}

impl NestedCancellation {
    pub(crate) fn derivation(self, error: weft_media_derive::Error) -> PreviewFailure {
        let mut causes = Vec::new();
        self.flatten(&error, &mut causes);
        PreviewFailure {
            primary: causes.remove(0),
            cleanup: causes,
        }
    }

    fn flatten(self, error: &weft_media_derive::Error, causes: &mut Vec<Code>) {
        use weft_media_derive::Error;
        let code = match error {
            Error::Cleanup { primary, cleanup } => {
                self.flatten(primary, causes);
                return self.flatten(cleanup, causes);
            }
            Error::Ingest(error) => return self.ingest(error, causes),
            Error::Host(error) => return self.host(error, causes),
            Error::Job(error) => return job(error, causes),
            Error::Invalid(_) => Code::InvalidInput,
            Error::Changed => Code::VersionChanged,
            Error::Capacity => Code::Busy,
            Error::Cancelled => Code::Cancelled,
            Error::Closed => Code::Closed,
            Error::Worker => Code::Worker,
            Error::Timeout => Code::Timeout,
            Error::Io(_) => Code::Io,
            Error::Cas(_) => Code::Cas,
            Error::Progress(_) => Code::Derivation,
            Error::Media(_) => Code::Media,
            Error::Tool { .. } | Error::HardwareAccel { .. } => Code::Tool,
        };
        causes.push(code);
    }

    fn ingest(self, error: &weft_ingest::Error, causes: &mut Vec<Code>) {
        use weft_ingest::Error;
        match error {
            Error::Cleanup { cause, cleanup } => {
                self.ingest(cause, causes);
                self.ingest(cleanup, causes);
            }
            Error::Provider(error) => self.host(error, causes),
            Error::Job(error) => job(error, causes),
            Error::Cancelled if matches!(self, Self::Propagate) => causes.push(Code::Cancelled),
            _ => causes.push(Code::Ingest),
        }
    }

    fn host(self, error: &weft_plugin_host::Error, causes: &mut Vec<Code>) {
        use weft_plugin_host::Error;
        match error {
            Error::CallCleanup { cause, cleanup }
            | Error::CallObservation {
                cause,
                observation: cleanup,
            } => {
                self.host(cause, causes);
                self.host(cleanup, causes);
            }
            Error::Cleanup(error) => self.host(error, causes),
            Error::Cancelled if matches!(self, Self::Propagate) => causes.push(Code::Cancelled),
            Error::Capacity => causes.push(Code::Busy),
            Error::Rpc(rpc)
                if rpc.code == weft_plugin_sdk::ErrorCode::ResourceExhausted
                    && !error.is_protocol() =>
            {
                causes.push(Code::Busy)
            }
            _ => causes.push(Code::Host),
        }
    }
}

fn job(error: &weft_ingest::jobs::JobError, causes: &mut Vec<Code>) {
    if let weft_ingest::jobs::JobError::Cleanup { primary, cleanup } = error {
        job(primary, causes);
        job(cleanup, causes);
    } else {
        causes.push(Code::Job);
    }
}

pub(crate) fn storage(error: ConnectError) -> PreviewFailure {
    failure(match error.code {
        ErrorCode::InvalidArgument => Code::InvalidInput,
        ErrorCode::NotFound | ErrorCode::FailedPrecondition => Code::NotReady,
        _ => Code::Storage,
    })
}

pub(crate) fn connect(error: PreviewFailure, message: &'static str) -> ConnectError {
    let code = match error.primary {
        Code::InvalidInput => ErrorCode::InvalidArgument,
        Code::VersionChanged | Code::NotReady => ErrorCode::FailedPrecondition,
        Code::Busy => ErrorCode::ResourceExhausted,
        Code::Cancelled => ErrorCode::Canceled,
        Code::Closed => ErrorCode::Unavailable,
        Code::Unsupported => ErrorCode::Unimplemented,
        _ => ErrorCode::Internal,
    };
    ConnectError::new(code, message)
}

/// Preserve both classifications in the existing host error tree, without paths,
/// tool output, URLs or arbitrary request data in diagnostics.
pub(crate) fn host_error(error: PreviewFailure, label: fn(Code) -> &'static str) -> crate::Error {
    error.cleanup.into_iter().fold(
        crate::Error::Invalid(label(error.primary)),
        |primary, cleanup| crate::Error::Cleanup {
            cause: std::sync::Arc::new(primary),
            cleanup: std::sync::Arc::new(crate::Error::Invalid(label(cleanup))),
        },
    )
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use std::sync::Arc;
    use weft_media_derive::Error as DerivationError;
    use weft_plugin_host::Error as HostError;

    #[test]
    fn request_capacity_is_busy_but_unmarked_wire_failure_stays_host() {
        use weft_plugin_sdk::{ErrorDetail, REQUEST_CAPACITY_DETAIL, RequestCapacity};
        let refusal = || weft_plugin_sdk::ConnectError::resource_exhausted("capacity");
        let mut marked = refusal();
        marked.details.push(ErrorDetail::from_message(
            REQUEST_CAPACITY_DETAIL,
            &RequestCapacity::default(),
        ));
        let error = HostError::CallCleanup {
            cause: Arc::new(HostError::Rpc(Arc::new(marked))),
            cleanup: Arc::new(HostError::CallCleanup {
                cause: Arc::new(HostError::Capacity),
                cleanup: Arc::new(HostError::Rpc(Arc::new(refusal()))),
            }),
        };
        for policy in [
            NestedCancellation::KeepSource,
            NestedCancellation::Propagate,
        ] {
            let result = policy.derivation(DerivationError::Host(Arc::new(error.clone())));
            assert_eq!(result.primary, Code::Busy);
            assert_eq!(result.cleanup, [Code::Busy, Code::Host]);
        }
    }

    #[test]
    fn nested_cancellation_keeps_the_product_policy_and_all_cleanup_leaves() {
        use weft_ingest::Error as IngestError;
        let error = DerivationError::Cleanup {
            primary: Arc::new(DerivationError::Cancelled),
            cleanup: Arc::new(DerivationError::Ingest(Arc::new(IngestError::Cleanup {
                cause: Arc::new(IngestError::Cancelled),
                cleanup: Arc::new(IngestError::Provider(HostError::CallCleanup {
                    cause: Arc::new(HostError::Cancelled),
                    cleanup: Arc::new(HostError::Closed),
                })),
            }))),
        };
        for (policy, expected) in [
            (
                NestedCancellation::KeepSource,
                [Code::Ingest, Code::Host, Code::Host],
            ),
            (
                NestedCancellation::Propagate,
                [Code::Cancelled, Code::Cancelled, Code::Host],
            ),
        ] {
            let mapped = policy.derivation(error.clone());
            assert_eq!(mapped.primary, Code::Cancelled);
            assert_eq!(mapped.cleanup, expected);
        }
    }

    pub(crate) fn observed_failures() -> [DerivationError; 2] {
        // This is the actual call owner's observation-then-cleanup nesting.
        let error = HostError::CallCleanup {
            cause: Arc::new(HostError::CallObservation {
                cause: Arc::new(HostError::Cancelled),
                observation: Arc::new(HostError::Protocol(Arc::new(
                    weft_plugin_sdk::ConnectError::data_loss("private observer detail"),
                ))),
            }),
            cleanup: Arc::new(HostError::Timeout),
        };
        [
            DerivationError::Host(Arc::new(error.clone())),
            DerivationError::Ingest(Arc::new(weft_ingest::Error::Provider(error))),
        ]
    }

    pub(crate) fn oversized_observation() -> DerivationError {
        let mut error = HostError::Timeout;
        for _ in 0..32 {
            error = HostError::CallObservation {
                cause: Arc::new(HostError::Cancelled),
                observation: Arc::new(error),
            };
        }
        DerivationError::Cleanup {
            primary: Arc::new(DerivationError::Changed),
            cleanup: Arc::new(DerivationError::Host(Arc::new(error))),
        }
    }

    pub(crate) fn collect_labels(error: &crate::Error, labels: &mut Vec<&'static str>) {
        match error {
            crate::Error::Invalid(label) => labels.push(*label),
            crate::Error::Cleanup { cause, cleanup } => {
                collect_labels(cause, labels);
                collect_labels(cleanup, labels);
            }
            _ => panic!("unexpected mapped error category"),
        }
    }
}
