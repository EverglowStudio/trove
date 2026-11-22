use super::*;
use std::sync::Arc;

#[test]
fn nested_primary_and_cleanup_are_ordered_and_overflow_is_not_truncated() {
    use weft_media_derive::Error;
    let error = Error::Cleanup {
        primary: Arc::new(Error::Changed),
        cleanup: Arc::new(Error::Cleanup {
            primary: Arc::new(Error::Worker),
            cleanup: Arc::new(Error::Host(Arc::new(
                weft_plugin_host::Error::CallCleanup {
                    cause: Arc::new(weft_plugin_host::Error::Cancelled),
                    cleanup: Arc::new(weft_plugin_host::Error::Closed),
                },
            ))),
        }),
    };
    let error = derivation(error);
    assert_eq!(error.primary, Code::VersionChanged);
    assert_eq!(
        error.cleanup,
        vec![Code::Worker, Code::Cancelled, Code::Host]
    );
    let mut error = Error::Cancelled;
    for _ in 0..32 {
        error = Error::Cleanup {
            primary: Arc::new(error),
            cleanup: Arc::new(Error::Worker),
        };
    }
    let error = derivation(error);
    assert_eq!(error.cleanup.len(), 32);
    assert!(error.validate().is_err());
    assert_eq!(
        combine::<()>(Err(failure(Code::Io)), Err(failure(Code::Io)))
            .unwrap_err()
            .cleanup,
        vec![Code::Io]
    );
}

#[test]
fn joined_provider_and_ingest_cancellation_allow_clean_close() {
    for error in [
        weft_media_derive::Error::from(weft_plugin_host::Error::Cancelled),
        weft_media_derive::Error::from(weft_ingest::Error::Cancelled),
    ] {
        assert!(bare_cancel(&derivation(error)));
    }
}
