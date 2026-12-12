use crate::error::preview_failure::{self, NestedCancellation};
pub(super) use crate::error::preview_failure::{combine, failure, storage};
use trove_core::library::remux::{PreviewFailure, PreviewFailureCode as Code};
use weft_core::ConnectError;

pub(super) fn derivation(error: weft_media_derive::Error) -> PreviewFailure {
    NestedCancellation::Propagate.derivation(error)
}

pub(super) fn connect(error: PreviewFailure) -> ConnectError {
    preview_failure::connect(error, "remote remux request was not admitted")
}

pub fn host_error(error: PreviewFailure) -> crate::Error {
    preview_failure::host_error(error, label)
}

fn label(code: Code) -> &'static str {
    match code {
        Code::InvalidInput => "remote remux: invalid input",
        Code::VersionChanged => "remote remux: version changed",
        Code::NotReady => "remote remux: not ready",
        Code::Busy => "remote remux: busy",
        Code::Cancelled => "remote remux: cancelled",
        Code::Closed => "remote remux: closed",
        Code::Unsupported => "remote remux: unsupported",
        Code::Storage => "remote remux: storage failure",
        Code::Derivation => "remote remux: derivation failure",
        Code::Worker => "remote remux: worker failure",
        Code::Timeout => "remote remux: timed out",
        Code::Io => "remote remux: filesystem failure",
        Code::Cas => "remote remux: CAS failure",
        Code::Ingest => "remote remux: ingest failure",
        Code::Host => "remote remux: provider host failure",
        Code::Job => "remote remux: durable job failure",
        Code::Media => "remote remux: invalid output",
        Code::Tool => "remote remux: video tool failure",
        Code::Unavailable => "remote remux: unavailable",
    }
}

pub(super) fn bare_cancel(error: &PreviewFailure) -> bool {
    error.primary == Code::Cancelled && error.cleanup.is_empty()
}

/// Never truncate ordered causes into a false successful drain acknowledgement.
/// The full local error remains available to close; the wire reports Capacity.
pub(super) fn wire_bound(
    finished: &trove_core::library::remux::RemoteRemuxFinished,
) -> Result<(), ConnectError> {
    if let Err(error) = &finished.outcome
        && error.cleanup.len() >= trove_core::library::remux::MAX_FAILURE_CAUSES
    {
        return Err(ConnectError::resource_exhausted(
            "remote remux failure exceeds control capacity",
        ));
    }
    Ok(())
}

#[cfg(test)]
#[path = "tests/failure.rs"]
mod tests;

#[cfg(test)]
mod error_consumer_tests {
    use super::*;
    use crate::error::preview_failure::tests::{
        collect_labels, observed_failures, oversized_observation,
    };

    #[test]
    fn call_observation_keeps_business_observation_and_cleanup_without_body_text() {
        for source in observed_failures() {
            let mapped = derivation(source);
            assert_eq!(mapped.primary, Code::Cancelled);
            assert_eq!(mapped.cleanup, vec![Code::Host, Code::Host]);
            assert!(!bare_cancel(&mapped));
            let mut labels = Vec::new();
            collect_labels(&host_error(mapped), &mut labels);
            assert_eq!(
                labels,
                vec![
                    "remote remux: cancelled",
                    "remote remux: provider host failure",
                    "remote remux: provider host failure",
                ]
            );
        }
    }

    #[test]
    fn nested_observation_branch_keeps_every_leaf_past_the_wire_bound() {
        let mapped = derivation(oversized_observation());
        assert_eq!(mapped.primary, Code::VersionChanged);
        assert_eq!(mapped.cleanup[..32], [Code::Cancelled; 32]);
        assert_eq!(mapped.cleanup[32..], [Code::Host]);
        assert!(mapped.validate().is_err());
    }
}
