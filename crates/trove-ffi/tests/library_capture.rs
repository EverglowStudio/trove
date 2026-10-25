#![cfg(unix)]

#[path = "library_capture_support/dto.rs"]
mod dto;
#[path = "library_capture_support/mod.rs"]
mod support;

use futures::{StreamExt, poll};
use support::*;
use trove_ffi::*;

#[tokio::test]
async fn failed_start_keeps_capture_error_separate_and_borrowed_host_alive() {
    let directory = tempfile::tempdir().unwrap();
    let (host, library) = open(&directory.path().join("host")).await;
    // The real Host has no browser provider. Failure must finish its retained Capture owner.
    let error = match library.enable_capture(config(), None).await {
        Ok(_) => panic!("an unregistered production provider must not accept Capture"),
        Err(error) => error,
    };
    assert_eq!(kind(&error), CaptureErrorKind::InvalidInput);
    library.refresh().await.unwrap();
    let report = library.close().await;
    let capture = report.capture.as_ref().unwrap();
    let CaptureError::Failed {
        first_error,
        cleanup_errors,
    } = error;
    assert_eq!(capture.first_error.as_ref(), Some(&first_error));
    assert_eq!(&capture.cleanup_errors, &cleanup_errors);
    assert!(capture.local_drained);
    assert_eq!(report.first_error, None);
    assert!(report.cleanup_errors.is_empty());
    assert!(report.client_local_drained && report.cache_closed);
    assert_eq!(report.host_closed, None);
    assert_eq!(library.close().await, report);
    let client = weft_core::client::Client::direct(host.files().owner());
    trove_core::library::Library::new(client.clone(), WORKSPACE)
        .state()
        .await
        .unwrap();
    assert!(client.close().await);
    // The original Host retains the same failed owner; do not erase its result.
    assert!(host.close().await.is_err());
}

#[tokio::test]
async fn detached_queued_start_and_close_observers_leave_owned_drain() {
    let directory = tempfile::tempdir().unwrap();
    let (host, library) = open(&directory.path().join("host")).await;
    let mut opening = Box::pin(library.enable_capture(config(), None));
    assert!(
        poll!(opening.as_mut()).is_pending(),
        "the first poll enqueues without polling Host"
    );
    drop(opening);
    let mut closing = Box::pin(library.close());
    assert!(poll!(closing.as_mut()).is_pending());
    drop(closing);
    let report = tokio::time::timeout(WAIT, library.close()).await.unwrap();
    let capture = report.capture.as_ref().unwrap();
    assert!(capture.local_drained);
    assert_eq!(
        capture.first_error, None,
        "the sealed queue never entered Host admission"
    );
    assert!(capture.cleanup_errors.is_empty());
    assert!(report.client_local_drained && report.cache_closed);
    assert_eq!(report.first_error, None);
    assert_eq!(library.close().await, report);
    host.close().await.unwrap();
}

#[tokio::test]
async fn local_rejects_management_material_without_consuming_host_admission() {
    let directory = tempfile::tempdir().unwrap();
    let (host, library) = open(&directory.path().join("host")).await;
    let error = match library
        .enable_capture(config(), Some("private-do-not-display".into()))
        .await
    {
        Ok(_) => panic!("Local does not accept a remote management proof"),
        Err(error) => error,
    };
    assert_eq!(kind(&error), CaptureErrorKind::InvalidInput);
    assert!(!format!("{error:?}").contains("private-do-not-display"));
    let report = library.close().await;
    assert_eq!(report.capture, None);
    assert!(report.client_local_drained);
    host.close().await.unwrap();
}

#[tokio::test]
#[ignore = "central supplies the production browser executable, SHA256 and actual artifact; no nested build"]
async fn actual_local_receiver_uses_original_host_and_retains_close() {
    let directory = tempfile::tempdir().unwrap();
    let (host, library) = open(&directory.path().join("host")).await;
    register_browser(&host).await;
    let capture = library.enable_capture(config(), None).await.unwrap();
    let connection = capture.connection().await.unwrap();
    assert!(connection.endpoint.starts_with("http://127.0.0.1:"));
    assert!(!connection.capture_token.is_empty());
    let mut states = capture.states();
    let initial = states.next().await.unwrap().unwrap();
    assert!(initial.accepting && !initial.closed);
    assert!(initial.transfers.is_empty());
    let duplicate = match library.enable_capture(config(), None).await {
        Ok(_) => panic!("a second Capture owner must be rejected"),
        Err(error) => error,
    };
    assert_eq!(kind(&duplicate), CaptureErrorKind::Busy);
    drop(states);
    drop(capture);
    // Foreign observation drop leaves the Library's original registered owner intact.
    library.refresh().await.unwrap();
    let report = library.close().await;
    let closed = report.capture.as_ref().unwrap();
    assert!(
        closed.local_drained && closed.first_error.is_none() && closed.cleanup_errors.is_empty()
    );
    assert!(report.client_local_drained && report.cache_closed);
    assert_eq!(report.host_closed, None);
    assert_eq!(library.close().await, report);
    host.close().await.unwrap();
}

#[tokio::test]
#[ignore = "central supplies an isolated Pair root and live authorized NAS; no nested build"]
async fn provisioned_pair_closes_capture_before_original_library_and_preserves_observers() {
    // Central execution supplies these inputs. This test never creates an alternate Host/NAS.
    let library = TroveLibrary::open_existing(
        std::env::var("TROVE_CAPTURE_TEST_ROOT").unwrap(),
        std::env::var("TROVE_CAPTURE_TEST_WORKSPACE").unwrap(),
        LibraryLocation::Pair {
            pairing_id: std::env::var("TROVE_CAPTURE_TEST_PAIRING").unwrap(),
        },
    )
    .await
    .unwrap();
    let missing = match library.enable_capture(config(), None).await {
        Ok(_) => panic!("Library bearer alone cannot authorize Management"),
        Err(error) => error,
    };
    assert_eq!(kind(&missing), CaptureErrorKind::Unauthenticated);
    let token = std::fs::read_to_string(
        std::env::var_os("TROVE_CAPTURE_TEST_MANAGEMENT_TOKEN_FILE").unwrap(),
    )
    .unwrap();
    let capture = library
        .enable_capture(config(), Some(token.trim_end().to_owned()))
        .await
        .unwrap();
    let mut states = capture.states();
    assert!(states.next().await.unwrap().unwrap().accepting);
    let mut close_observer = Box::pin(library.close());
    assert!(poll!(close_observer.as_mut()).is_pending());
    drop(close_observer);
    let report = tokio::time::timeout(WAIT, library.close()).await.unwrap();
    let capture_report = capture.close().await;
    assert_eq!(report.capture, Some(capture_report.clone()));
    assert!(
        capture_report.local_drained
            && capture_report.first_error.is_none()
            && capture_report.cleanup_errors.is_empty()
    );
    assert!(report.client_local_drained);
    assert_eq!(report.host_closed, Some(true));
    assert_eq!(report.first_error, None);
    let terminal = states.next().await.unwrap().unwrap();
    assert!(terminal.closed && !terminal.accepting);
    assert!(states.next().await.is_none());
    assert_eq!(library.close().await, report);
    assert_eq!(capture.close().await, capture_report);
}
