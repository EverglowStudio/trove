use crate::error::preview_failure::{self, NestedCancellation};
pub(super) use crate::error::preview_failure::{combine, failure, storage};
use trove_core::library::preview::{PreviewFailure, PreviewFailureCode as Code};
use weft_core::ConnectError;

pub(super) fn derivation(error: weft_media_derive::Error) -> PreviewFailure {
    NestedCancellation::KeepSource.derivation(error)
}

pub(super) fn connect(error: PreviewFailure) -> ConnectError {
    preview_failure::connect(error, "image preview request was not admitted")
}

pub fn host_error(error: PreviewFailure) -> crate::Error {
    preview_failure::host_error(error, label)
}

fn label(code: Code) -> &'static str {
    match code {
        Code::InvalidInput => "image preview: invalid input",
        Code::VersionChanged => "image preview: version changed",
        Code::NotReady => "image preview: not ready",
        Code::Busy => "image preview: busy",
        Code::Cancelled => "image preview: cancelled",
        Code::Closed => "image preview: closed",
        Code::Unsupported => "image preview: unsupported",
        Code::Storage => "image preview: storage failure",
        Code::Derivation => "image preview: derivation failure",
        Code::Worker => "image preview: worker failure",
        Code::Timeout => "image preview: timed out",
        Code::Io => "image preview: filesystem failure",
        Code::Cas => "image preview: CAS failure",
        Code::Ingest => "image preview: ingest failure",
        Code::Host => "image preview: provider host failure",
        Code::Job => "image preview: durable job failure",
        Code::Media => "image preview: invalid output",
        Code::Tool => "image preview: image tool failure",
        Code::Unavailable => "image preview: unavailable",
    }
}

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
            assert_eq!(mapped.primary, Code::Host);
            assert_eq!(mapped.cleanup, vec![Code::Host, Code::Host]);
            let mut labels = Vec::new();
            collect_labels(&host_error(mapped), &mut labels);
            assert_eq!(labels, vec!["image preview: provider host failure"; 3]);
        }
    }

    #[test]
    fn nested_observation_branch_keeps_every_leaf_past_the_wire_bound() {
        let mapped = derivation(oversized_observation());
        assert_eq!(mapped.primary, Code::VersionChanged);
        assert_eq!(mapped.cleanup, vec![Code::Host; 33]);
        assert!(mapped.validate().is_err());
    }
}
