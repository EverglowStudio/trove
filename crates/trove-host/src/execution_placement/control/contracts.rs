use super::*;
use crate::execution_placement::replication::control::failure;
use std::sync::Arc;
use trove_management::{
    Error, Failure,
    placement::{PlacementKey, retention::RetentionFailure as F},
};

#[test]
fn original_nested_provider_observation_and_ingest_cleanup_keep_all_typed_causes() {
    let original = Failure {
        id: uuid::Uuid::now_v7().to_string(),
        cause: Error::Cleanup {
            cause: Arc::new(Error::Ingest(weft_ingest::Error::Provider(
                weft_plugin_host::Error::CallObservation {
                    cause: Arc::new(weft_plugin_host::Error::CallCleanup {
                        cause: Arc::new(weft_plugin_host::Error::Rpc(Arc::new(
                            connectrpc::ConnectError::unauthenticated("private provider input"),
                        ))),
                        cleanup: Arc::new(weft_plugin_host::Error::Timeout),
                    }),
                    observation: Arc::new(weft_plugin_host::Error::Cleanup(Arc::new(
                        weft_plugin_host::Error::Capacity,
                    ))),
                },
            ))),
            cleanup: Arc::new(Error::Ingest(weft_ingest::Error::Job(
                weft_storage::jobs::JobError::Cleanup {
                    primary: Arc::new(weft_storage::jobs::JobError::NotFound),
                    cleanup: Arc::new(weft_storage::jobs::JobError::Conflict),
                },
            ))),
        },
    };
    let failure = failure::project(original.clone()).unwrap();
    assert_eq!(failure.error_id, original.id);
    assert_eq!(failure.primary, F::Unauthenticated);
    assert_eq!(
        failure.cleanup,
        vec![F::DeadlineExceeded, F::Capacity, F::NotFound, F::Conflict]
    );
    let finished = Finished {
        key: PlacementKey {
            execution_node_id: "execution-node".into(),
            job: weft_storage::jobs::JobKey {
                namespace: "trove".into(),
                command_id: uuid::Uuid::now_v7().to_string(),
            },
        },
        outcome: Err(failure),
    };
    let wire = api::Finished::try_from(finished.clone()).unwrap();
    assert!(
        !serde_json::to_string(&wire)
            .unwrap()
            .contains("private provider input")
    );
    assert_eq!(Finished::try_from(wire).unwrap(), finished);
    let restored = finished.into_result().unwrap_err();
    let restored = failure::project(Failure {
        id: original.id,
        cause: restored,
    })
    .unwrap();
    assert_eq!(restored.primary, F::Unauthenticated);
    assert_eq!(
        restored.cleanup,
        vec![F::DeadlineExceeded, F::Capacity, F::NotFound, F::Conflict]
    );
}

#[test]
fn over_budget_failure_is_rejected_instead_of_truncated() {
    let mut cause = Error::Closed;
    for _ in 0..32 {
        cause = Error::Cleanup {
            cause: Arc::new(cause),
            cleanup: Arc::new(Error::Conflict),
        };
    }
    let error = failure::project(Failure {
        id: uuid::Uuid::now_v7().to_string(),
        cause,
    })
    .unwrap_err();
    assert_eq!(error.code, connectrpc::ErrorCode::ResourceExhausted);
}

#[test]
fn protocol_requires_explicit_processing_identity_and_route() {
    assert!(
        trove_management::placement::PlacementIntent::try_from(api::Intent::default()).is_err()
    );
    assert!(RunOptions::try_from(api::RunOptions::default()).is_err());
    let mut options = api::RunOptions {
        identity: Some(api::run_options::Identity::Anonymous(
            api::Empty::default().into(),
        )),
        route: Some(trove_management::api::RouteChoice {
            selection: Some(trove_management::api::route_choice::Selection::Direct(
                false,
            )),
            ..Default::default()
        })
        .into(),
        ..Default::default()
    };
    assert!(RunOptions::try_from(options.clone()).is_err());
    options.route.as_option_mut().unwrap().selection =
        Some(trove_management::api::route_choice::Selection::Direct(true));
    assert!(RunOptions::try_from(options).is_ok());
}
