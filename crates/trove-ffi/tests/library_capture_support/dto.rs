use std::sync::Arc;
use trove_ffi::*;
use trove_host::browser_capture as host;
use trove_management::api;
use weft_core::{ConnectError, ErrorCode};

fn mapping() -> api::Mapping {
    api::Mapping {
        provider: "trove.browser".into(),
        remote_id: "remote".into(),
        version: "provider-version".into(),
        item_id: "item".into(),
        entry_id: Some("entry".into()),
        parent_item_id: Some("parent".into()),
        directory: false,
        source_id: "source".into(),
        target_key: "target".into(),
        ..Default::default()
    }
}

fn job() -> api::Job {
    api::Job {
        command_id: "command".into(),
        source_id: "source".into(),
        state: "completed".into(),
        attempt: Some(3),
        revision: Some(9),
        targets: 1,
        published_files: 1,
        published_bytes: 1025,
        failure_kind: Some("Authentication".into()),
        error_id: Some("01234567-89ab-4cde-8123-456789abcdef".into()),
        ..Default::default()
    }
}

fn transfer(outcome: host::Outcome) -> host::Transfer {
    host::Transfer {
        receipt: trove_browser_contract::CaptureReceipt {
            version: 1,
            capture_id: "capture".into(),
            page_id: "page".into(),
            media_ids: vec!["media".into()],
            expires_at_ms: 1001,
            state: trove_browser_contract::ReceiptState::Claimed,
        },
        command_id: "command".into(),
        source_id: Some("source".into()),
        job: Some(job()),
        outcome: Some(outcome),
        remote: Some(host::RemoteObservation {
            dispatch_active: false,
            control_active: false,
            stage: host::RemoteStage::Settled,
            node_id: "nas-node".into(),
            service_generation: "nas-generation".into(),
            remote_id: Some("remote".into()),
            mapping: Some(mapping()),
            ready: None,
            ready_files: Vec::new(),
            progress: None,
            failure: None,
        }),
        items: Vec::new(),
    }
}

#[test]
fn command_eligibility_follows_real_child_receipts_and_session_closure() {
    let mut source = transfer(host::Outcome::Job(Box::new(job())));
    let projected = |source: &host::Transfer, closed| {
        let row = CaptureSnapshot::from(host::Snapshot {
            transfers: vec![source.clone()],
            closed,
            ..Default::default()
        })
        .transfers
        .pop()
        .unwrap();
        (row.can_query, row.can_cancel, row.control_active)
    };
    assert_eq!(projected(&source, false), (true, true, false));
    source.items.push(host::TransferItem {
        plugin_id: "trove.browser".into(),
        media_id: "media".into(),
        command_id: source.command_id.clone(),
        source_id: source.source_id.take(),
        job: source.job.take(),
        outcome: None,
        mapping: None,
        ready: None,
    });
    assert_eq!(projected(&source, false), (true, true, false));
    source.remote.as_mut().unwrap().dispatch_active = true;
    assert_eq!(projected(&source, false), (false, true, false));
    source.remote.as_mut().unwrap().control_active = true;
    assert_eq!(projected(&source, false), (false, false, true));
    assert_eq!(projected(&source, true), (false, false, false));
    source.remote = None;
    assert_eq!(projected(&source, false), (false, true, false));
    source.items.clear();
    assert_eq!(projected(&source, false), (false, false, false));
}

#[test]
fn dto_preserves_full_job_mapping_receipt_and_actual_ready_without_deriving_one() {
    let mut source = transfer(host::Outcome::Job(Box::new(job())));
    let converted: CaptureTransfer = source.clone().into();
    assert!(
        converted.remote.as_ref().unwrap().ready.is_none(),
        "Completed is not Ready"
    );
    let result = converted.job.unwrap();
    assert_eq!(
        result,
        CaptureJob {
            command_id: "command".into(),
            source_id: "source".into(),
            state: "completed".into(),
            attempt: Some(3),
            revision: Some(9),
            targets: 1,
            published_files: 1,
            published_bytes: 1025,
            failure_kind: Some("Authentication".into()),
            error_id: Some("01234567-89ab-4cde-8123-456789abcdef".into()),
            compacted_result: None,
        }
    );
    let remote = source.remote.as_mut().unwrap();
    remote.ready = Some(host::ReadyFile {
        mapping: mapping(),
        hash: "a".repeat(64),
        size: 1025,
        verified_bytes: 1025,
        media_type: "video/mp4".into(),
    });
    remote.failure =
        Some(ConnectError::new(ErrorCode::DeadlineExceeded, "private raw details").into());
    let snapshot = CaptureSnapshot::from(host::Snapshot {
        accepting: true,
        closed: false,
        transfers: vec![source],
        evicted: 17,
        cancelled_before_dispatch: 2,
        failure: None,
    });
    assert_eq!(
        (
            snapshot.accepting,
            snapshot.closed,
            snapshot.evicted,
            snapshot.cancelled_before_dispatch
        ),
        (true, false, 17, 2)
    );
    let value = &snapshot.transfers[0];
    assert_eq!(
        value.receipt,
        CaptureReceipt {
            version: 1,
            capture_id: "capture".into(),
            page_id: "page".into(),
            media_ids: vec!["media".into()],
            expires_at_ms: 1001,
            state: CaptureReceiptState::Claimed,
        }
    );
    assert_eq!(value.command_id, "command");
    assert_eq!(value.source_id.as_deref(), Some("source"));
    assert!(
        matches!(&value.outcome, Some(CaptureOutcome::Job { job }) if job.as_ref() == value.job.as_ref().unwrap())
    );
    let remote = value.remote.as_ref().unwrap();
    assert_eq!(remote.stage, CaptureRemoteStage::Settled);
    assert_eq!(
        (
            &*remote.node_id,
            &*remote.service_generation,
            remote.remote_id.as_deref()
        ),
        ("nas-node", "nas-generation", Some("remote"))
    );
    let ready = remote.ready.as_ref().unwrap();
    assert_eq!(Some(&ready.mapping), remote.mapping.as_ref());
    assert_eq!(
        ready.mapping,
        CaptureMapping {
            provider: "trove.browser".into(),
            remote_id: "remote".into(),
            version: "provider-version".into(),
            item_id: "item".into(),
            entry_id: Some("entry".into()),
            parent_item_id: Some("parent".into()),
            directory: false,
            source_id: "source".into(),
            target_key: "target".into(),
        }
    );
    assert_eq!(
        (
            &*ready.hash,
            ready.size,
            ready.verified_bytes,
            &*ready.media_type
        ),
        (&*"a".repeat(64), 1025, 1025, "video/mp4")
    );
    assert_eq!(
        super::support::kind(remote.failure.as_ref().unwrap()),
        CaptureErrorKind::DeadlineExceeded
    );
    assert!(!format!("{snapshot:?}").contains("private raw details"));
}

#[test]
fn compacted_publication_keeps_all_fields_and_optional_presence() {
    let receipt = api::PublicationCompleted {
        key: Some(api::PublicationJobKey {
            namespace: "namespace".into(),
            command_id: "command".into(),
            ..Default::default()
        })
        .into(),
        request_digest: "digest".into(),
        root: Some(api::PublicationReference {
            namespace: "reference".into(),
            publication_scope: "scope".into(),
            target_key: "target".into(),
            ..Default::default()
        })
        .into(),
        root_item_id: "root".into(),
        root_object_revision: 8,
        targets: 4,
        placements: 5,
        published_files: 6,
        published_bytes: 7,
        ..Default::default()
    };
    let expected = CapturePublicationCompleted {
        key: Some(CapturePublicationJobKey {
            namespace: "namespace".into(),
            command_id: "command".into(),
        }),
        request_digest: "digest".into(),
        root: Some(CapturePublicationReference {
            namespace: "reference".into(),
            publication_scope: "scope".into(),
            target_key: "target".into(),
        }),
        root_item_id: "root".into(),
        root_object_revision: 8,
        targets: 4,
        placements: 5,
        published_files: 6,
        published_bytes: 7,
    };
    let mut original = job();
    original.attempt = None;
    original.revision = None;
    original.compacted_result = Some(api::job::CompactedResult::Compacting(
        receipt.clone().into(),
    ));
    let value: CaptureJob = original.clone().into();
    assert_eq!((value.attempt, value.revision), (None, None));
    assert_eq!(
        value.compacted_result,
        Some(CaptureCompactedResult::Compacting {
            receipt: expected.clone()
        })
    );
    original.compacted_result = Some(api::job::CompactedResult::Compacted(receipt.into()));
    let value: CaptureJob = original.into();
    assert_eq!(
        value.compacted_result,
        Some(CaptureCompactedResult::Compacted { receipt: expected })
    );
}

#[test]
fn detached_cancelled_unconfirmed_and_receipt_admission_never_manufacture_ready() {
    for outcome in [
        host::Outcome::Detached,
        host::Outcome::CancelledBeforeDispatch,
        host::Outcome::Unconfirmed(ConnectError::new(ErrorCode::Canceled, "private").into()),
    ] {
        let value: CaptureTransfer = transfer(outcome).into();
        assert!(value.remote.unwrap().ready.is_none());
        assert!(!matches!(value.outcome, Some(CaptureOutcome::Job { .. })));
    }
    let mut accepted = transfer(host::Outcome::Detached);
    accepted.receipt.state = trove_browser_contract::ReceiptState::Accepted;
    accepted.job = None;
    accepted.outcome = None;
    accepted.remote = None;
    let value: CaptureTransfer = accepted.into();
    assert_eq!(value.receipt.state, CaptureReceiptState::Accepted);
    assert!(value.job.is_none() && value.outcome.is_none() && value.remote.is_none());
}

#[test]
fn safe_errors_retain_primary_and_nested_cleanup_without_raw_messages() {
    let source = trove_host::Error::Cleanup {
        cause: Arc::new(
            ConnectError::new(ErrorCode::PermissionDenied, "private-management-token").into(),
        ),
        cleanup: Arc::new(trove_host::Error::Management(
            trove_management::Error::Cleanup {
                cause: Arc::new(trove_management::Error::Schema),
                cleanup: Arc::new(trove_management::Error::Ingest(
                    weft_ingest::Error::Provider(weft_plugin_host::Error::CallCleanup {
                        cause: Arc::new(weft_plugin_host::Error::Rpc(Arc::new(ConnectError::new(
                            ErrorCode::Unauthenticated,
                            "private-provider-token",
                        )))),
                        cleanup: Arc::new(weft_plugin_host::Error::Timeout),
                    }),
                )),
            },
        )),
    };
    let projected: CaptureError = source.into();
    assert!(!format!("{projected:?}").contains("private"));
    let CaptureError::Failed {
        first_error,
        cleanup_errors,
    } = projected;
    assert_eq!(first_error.kind, CaptureErrorKind::PermissionDenied);
    assert_eq!(
        cleanup_errors
            .iter()
            .map(|failure| failure.kind)
            .collect::<Vec<_>>(),
        vec![
            CaptureErrorKind::Schema,
            CaptureErrorKind::Unauthenticated,
            CaptureErrorKind::DeadlineExceeded,
        ]
    );
    for (wire, kind) in [
        (ErrorCode::Canceled, CaptureErrorKind::Canceled),
        (ErrorCode::Unimplemented, CaptureErrorKind::Unimplemented),
        (ErrorCode::Unavailable, CaptureErrorKind::Unavailable),
        (ErrorCode::Aborted, CaptureErrorKind::Aborted),
        (ErrorCode::DataLoss, CaptureErrorKind::DataLoss),
    ] {
        let error: CaptureError =
            trove_host::Error::from(ConnectError::new(wire, "private")).into();
        assert_eq!(super::support::kind(&error), kind);
    }
    let error: CaptureError = trove_host::Error::from(ConnectError::new(
        ErrorCode::Internal,
        "operation failed; error_id=01234567-89ab-4cde-8123-456789abcdef",
    ))
    .into();
    let CaptureError::Failed { first_error, .. } = error;
    assert_eq!(
        first_error.error_id.as_deref(),
        Some("01234567-89ab-4cde-8123-456789abcdef")
    );
    let mut poisoned = job();
    poisoned.error_id = Some("private-management-token".into());
    assert_eq!(CaptureJob::from(poisoned).error_id, None);
}

#[test]
fn current_job_diagnostics_remain_private_while_status_and_error_id_survive() {
    let mut original = job();
    original.failure = Some(api::PublicationFailure {
        kind: 1.into(),
        operation: "private-operation".into(),
        detail: "private-provider-response".into(),
        diagnostic_label: Some("plugin.rpc/unauthenticated/synthetic.private".into()),
        ..Default::default()
    })
    .into();
    let value: CaptureJob = original.into();
    assert_eq!(value.failure_kind.as_deref(), Some("Authentication"));
    assert_eq!(
        value.error_id.as_deref(),
        Some("01234567-89ab-4cde-8123-456789abcdef")
    );
    assert!(!format!("{value:?}").contains("private"));
}

#[test]
fn deadline_progress_and_cleanup_failures_keep_the_original_order() {
    use weft_plugin_host::Error as E;
    for cause in [
        E::Timeout,
        E::from(ConnectError::deadline_exceeded("private remote timeout")),
    ] {
        let error = trove_management::Error::Ingest(weft_ingest::Error::Provider(E::CallCleanup {
            cause: Arc::new(E::CallObservation {
                cause: Arc::new(cause),
                observation: Arc::new(E::Protocol(Arc::new(ConnectError::new(
                    ErrorCode::DataLoss,
                    "private observation details",
                )))),
            }),
            cleanup: Arc::new(E::Closed),
        }));
        let projected: CaptureError = trove_host::Error::Management(error).into();
        assert!(!format!("{projected:?}").contains("private"));
        let CaptureError::Failed {
            first_error,
            cleanup_errors,
        } = projected;
        assert_eq!(first_error.kind, CaptureErrorKind::DeadlineExceeded);
        assert_eq!(
            cleanup_errors
                .iter()
                .map(|failure| failure.kind)
                .collect::<Vec<_>>(),
            vec![CaptureErrorKind::DataLoss, CaptureErrorKind::Closed]
        );
    }
}

#[test]
fn automatic_errors_keep_owner_failure_before_management_cleanup() {
    use trove_management::browser_credentials::AutomaticError;
    let error = AutomaticError::Cleanup {
        cause: Arc::new(AutomaticError::Owner(Arc::new(ConnectError::new(
            ErrorCode::PermissionDenied,
            "private owner diagnostic",
        )))),
        cleanup: Arc::new(AutomaticError::Management(
            trove_management::Error::Private(weft_account_private::PrivateError::BindingMismatch),
        )),
    };
    let projected: CaptureError = trove_host::Error::Automatic(error).into();
    assert!(!format!("{projected:?}").contains("private"));
    let CaptureError::Failed {
        first_error,
        cleanup_errors,
    } = projected;
    assert_eq!(first_error.kind, CaptureErrorKind::PermissionDenied);
    assert_eq!(cleanup_errors.len(), 1);
    assert_eq!(cleanup_errors[0].kind, CaptureErrorKind::Aborted);
}

#[test]
fn current_management_variants_keep_public_categories() {
    use trove_management::{Error as E, account_private::CredentialUnavailable};
    use weft_account_private::PrivateError as P;
    let private = [
        (P::Invalid, CaptureErrorKind::InvalidArgument),
        (P::Capacity, CaptureErrorKind::ResourceExhausted),
        (P::Conflict, CaptureErrorKind::Aborted),
        (P::BindingMismatch, CaptureErrorKind::Aborted),
        (P::CommandMismatch, CaptureErrorKind::Aborted),
        (P::PermissionDenied, CaptureErrorKind::PermissionDenied),
        (P::NotFound, CaptureErrorKind::NotFound),
        (P::InvalidPhase, CaptureErrorKind::FailedPrecondition),
        (P::Bootstrapping, CaptureErrorKind::FailedPrecondition),
        (P::Schema, CaptureErrorKind::FailedPrecondition),
        (P::Database, CaptureErrorKind::Internal),
    ];
    let management = [
        (
            E::BrowserCredential(Arc::new(trove_browser_contract::Error::HeaderScope)),
            CaptureErrorKind::InvalidArgument,
        ),
        (
            E::CredentialUnavailable(CredentialUnavailable::Missing),
            CaptureErrorKind::FailedPrecondition,
        ),
        (
            E::PrivatePull(ErrorCode::PermissionDenied),
            CaptureErrorKind::PermissionDenied,
        ),
        (
            E::PrivatePull(ErrorCode::Unavailable),
            CaptureErrorKind::Unavailable,
        ),
        (
            E::PrivateWake(Arc::new(ConnectError::new(
                ErrorCode::Unavailable,
                "private invalidation diagnostic",
            ))),
            CaptureErrorKind::Unavailable,
        ),
        (
            E::Catalog(Arc::new(ConnectError::aborted("private catalog detail"))),
            CaptureErrorKind::Aborted,
        ),
        (E::LogCursorExpired, CaptureErrorKind::OutOfRange),
        (E::LogCorrupt, CaptureErrorKind::DataLoss),
        (
            E::Ingest(weft_ingest::Error::DownloadAdmission(Arc::new(
                ConnectError::resource_exhausted("private download detail"),
            ))),
            CaptureErrorKind::ResourceExhausted,
        ),
    ];
    for (error, expected) in private
        .into_iter()
        .map(|(error, kind)| (E::Private(error), kind))
        .chain(management)
    {
        let projected: CaptureError = trove_host::Error::Management(error).into();
        assert!(!format!("{projected:?}").contains("private"));
        let CaptureError::Failed {
            first_error,
            cleanup_errors,
        } = projected;
        assert_eq!(first_error.kind, expected);
        assert_eq!(first_error.error_id, None);
        assert!(cleanup_errors.is_empty());
    }
}

#[test]
fn safe_database_diagnostics_keep_capture_storage_and_cleanup_categories() {
    use trove_management::Error as E;
    let database = serde_json::from_value(serde_json::json!({
        "category": "execution",
        "code": {"backend": "sqlite", "value": "1555"}
    }))
    .unwrap();
    let error = E::Cleanup {
        cause: Arc::new(E::Database(database)),
        cleanup: Arc::new(E::Closed),
    };
    let projected: CaptureError = trove_host::Error::Management(error).into();
    assert!(!format!("{projected:?}").contains("1555"));
    let CaptureError::Failed {
        first_error,
        cleanup_errors,
    } = projected;
    assert_eq!(first_error.kind, CaptureErrorKind::Storage);
    assert_eq!(first_error.error_id, None);
    assert_eq!(cleanup_errors.len(), 1);
    assert_eq!(cleanup_errors[0].kind, CaptureErrorKind::Closed);
    assert_eq!(cleanup_errors[0].error_id, None);
}
