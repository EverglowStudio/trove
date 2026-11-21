//! Safe GetOperation projection over existing SQLite dispatch facts.
use super::*;
use sea_orm::QueryOrder;

fn provider_evidence(value: serde_json::Value) -> wire::Material {
    wire::Material::new(
        wire::Format {
            name: "trove.session.receipt.v1".into(),
            version: 1,
        },
        wire::digest_bytes(b"fixture scope"),
        serde_json::to_vec(&value).unwrap(),
    )
    .unwrap()
}

#[test]
fn diagnostic_projects_only_typed_outcomes_allowlisted_reasons_and_http_status() {
    use persistence::diagnostic::project_outcome;
    use wire::{DispatchOutcome as Outcome, ExternalState as State};
    let cases = [
        (State::Accepted, "accepted", DispatchReason::Accepted),
        (
            State::NeedConfirm,
            "need_confirm",
            DispatchReason::NeedConfirm,
        ),
        (State::Rejected, "rejected", DispatchReason::Rejected),
        (State::NotSent, "cancelled", DispatchReason::Cancelled),
        (
            State::NotSent,
            "transport_setup",
            DispatchReason::TransportSetup,
        ),
        (
            State::NotSent,
            "invalid_input",
            DispatchReason::InvalidInput,
        ),
        (
            State::NotSent,
            "invalid_context_before_execute",
            DispatchReason::InvalidContextBeforeExecute,
        ),
        (State::Unknown, "transport", DispatchReason::Transport),
        (State::Unknown, "unreadable", DispatchReason::Unreadable),
        (
            State::Unknown,
            "cancelled_after_send",
            DispatchReason::CancelledAfterSend,
        ),
        (
            State::Unknown,
            "ambiguous_response",
            DispatchReason::AmbiguousResponse,
        ),
    ];
    for (state, fact, reason) in cases {
        let evidence = provider_evidence(serde_json::json!({
            "fact": fact, "status": 502,
            "request": {"body": "private-request-marker", "credentials": "private-credential-marker"},
            "body": "private-provider-text-marker", "retry_after_ms": 999
        }));
        let outcome = match state {
            State::Accepted => Outcome::Accepted {
                reference: wire::TypedRef {
                    format: format(),
                    key: "task:fixture".into(),
                },
                receipt: evidence,
            },
            State::NeedConfirm => Outcome::NeedConfirm { receipt: evidence },
            State::Rejected => Outcome::Rejected { receipt: evidence },
            State::NotSent => Outcome::NotSent {
                proof: wire::NotSentProof::ExecuteNotStarted { evidence },
            },
            State::Unknown => Outcome::Unknown {
                evidence: Some(evidence),
            },
            _ => unreachable!(),
        };
        let result = project_outcome("trove.session", &outcome);
        assert_eq!(
            result,
            DispatchDiagnostic {
                state,
                reason: Some(reason),
                http_status: Some(502),
            }
        );
        let public: api::ExternalDispatchDiagnostic = result.into();
        let state = match state {
            State::Accepted => "ACCEPTED",
            State::NeedConfirm => "NEED_CONFIRM",
            State::Rejected => "REJECTED",
            State::NotSent => "NOT_SENT",
            State::Unknown => "UNKNOWN",
            _ => unreachable!(),
        };
        assert_eq!(
            serde_json::to_value(public).unwrap(),
            serde_json::json!({
                "state": format!("EXTERNAL_STATE_{state}"),
                "reason": format!("EXTERNAL_DISPATCH_REASON_{}", fact.to_uppercase()),
                "httpStatus": 502,
            })
        );
        assert_eq!(project_outcome("other-provider", &outcome).reason, None);
    }
    let hidden = DispatchDiagnostic {
        state: State::Unknown,
        reason: None,
        http_status: None,
    };
    for value in [
        serde_json::json!({"fact": "private-arbitrary-text-marker", "status": 200}),
        serde_json::json!({"fact": "accepted", "status": 200}),
        serde_json::json!({"fact": "lost_completion", "status": 200}),
        serde_json::json!({"fact": "ambiguous_response", "status": "200"}),
        serde_json::json!({"fact": "ambiguous_response", "status": 99}),
        serde_json::json!({"fact": "ambiguous_response", "status": 600}),
    ] {
        assert_eq!(
            project_outcome(
                "trove.session",
                &Outcome::Unknown {
                    evidence: Some(provider_evidence(value)),
                }
            ),
            hidden
        );
    }
    let mut evidence = provider_evidence(serde_json::json!({"fact": "unreadable", "status": null}));
    let result = project_outcome(
        "trove.session",
        &Outcome::Unknown {
            evidence: Some(evidence.clone()),
        },
    );
    assert_eq!(result.reason, Some(DispatchReason::Unreadable));
    assert_eq!(result.http_status, None);
    evidence.format.version = 2;
    assert_eq!(
        project_outcome(
            "trove.session",
            &Outcome::Unknown {
                evidence: Some(evidence)
            }
        ),
        hidden
    );
    assert_eq!(
        project_outcome("trove.session", &Outcome::Unknown { evidence: None }),
        hidden
    );
}

#[test]
fn diagnostic_projects_complete_2xx_categories_without_provider_text() {
    use persistence::diagnostic::project_outcome;
    use wire::{DispatchOutcome as Outcome, ExternalState as State};
    let hidden = DispatchDiagnostic {
        state: State::Unknown,
        reason: None,
        http_status: None,
    };
    for (fact, reason) in [
        ("invalid_json", DispatchReason::InvalidJson),
        ("invalid_task_shape", DispatchReason::InvalidTaskShape),
        ("source_mismatch", DispatchReason::SourceMismatch),
    ] {
        for status in [200, 201, 204, 299] {
            let evidence = provider_evidence(serde_json::json!({
                "fact":fact, "status":status,
                "request":{"body":"private-request-marker", "credentials":"private-credential-marker"},
                "body":"private-response-marker", "title":"private-title-marker",
                "url":"https://example.com/private-response-marker", "retry_after_ms":999
            }));
            let outcome = Outcome::Unknown {
                evidence: Some(evidence.clone()),
            };
            let result = project_outcome("trove.session", &outcome);
            assert_eq!(
                result,
                DispatchDiagnostic {
                    state: State::Unknown,
                    reason: Some(reason),
                    http_status: Some(status)
                }
            );
            let public: api::ExternalDispatchDiagnostic = result.into();
            assert_eq!(
                serde_json::to_value(public).unwrap(),
                serde_json::json!({
                    "state":"EXTERNAL_STATE_UNKNOWN",
                    "reason":format!("EXTERNAL_DISPATCH_REASON_{}", fact.to_uppercase()),
                    "httpStatus":status
                })
            );
            assert_eq!(project_outcome("other-provider", &outcome), hidden);
            for outcome in [
                Outcome::Accepted {
                    reference: wire::TypedRef {
                        format: format(),
                        key: "task:fixture".into(),
                    },
                    receipt: evidence.clone(),
                },
                Outcome::NeedConfirm {
                    receipt: evidence.clone(),
                },
                Outcome::Rejected {
                    receipt: evidence.clone(),
                },
                Outcome::NotSent {
                    proof: wire::NotSentProof::ExecuteNotStarted {
                        evidence: evidence.clone(),
                    },
                },
            ] {
                let result = project_outcome("trove.session", &outcome);
                assert_eq!(result.reason, None);
                assert_eq!(result.http_status, None);
                assert_eq!(result.state, persistence::outcome_phase(&outcome));
            }
        }
        for status in [None, Some(199), Some(300), Some(500), Some(600)] {
            assert_eq!(
                project_outcome(
                    "trove.session",
                    &Outcome::Unknown {
                        evidence: Some(provider_evidence(
                            serde_json::json!({"fact":fact, "status":status})
                        )),
                    }
                ),
                hidden,
                "complete 2xx categories require a successful HTTP status"
            );
        }
    }
}

async fn stored_facts(
    store: &ManagementStore,
    operation_id: Uuid,
) -> (
    entities::operation::Model,
    Vec<entities::dispatch::Model>,
    Vec<entities::command::Model>,
    Option<entities::source_guard::Model>,
) {
    let row = store.external_plan(operation_id).await.unwrap();
    let dispatches = entities::dispatch::Entity::find()
        .order_by_asc(entities::dispatch::Column::Id)
        .all(&store.connection)
        .await
        .unwrap();
    let commands = entities::command::Entity::find()
        .order_by_asc(entities::command::Column::Id)
        .all(&store.connection)
        .await
        .unwrap();
    let guard = entities::source_guard::Entity::find_by_id(&row.guard_key)
        .one(&store.connection)
        .await
        .unwrap();
    (row, dispatches, commands, guard)
}

#[tokio::test]
async fn sqlite_get_diagnostic_reads_only_last_dispatch_and_preserves_history_guard_and_reopen() {
    let root = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", root.path().join("diagnostic.db").display());
    let platform = Store::open(&url).await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    let selected = selected(&store).await;
    assert!(
        store
            .get_operation(selected.operation.id)
            .await
            .unwrap()
            .last_dispatch_diagnostic
            .is_none()
    );
    let confirmed = confirmed(&store, &selected, 1).await;
    let first = fence(&store, &confirmed).await;
    let first_receipt = store
        .external_dispatched(
            first.dispatch.fence_id,
            Some(wire::DispatchResponse {
                dispatch: first.dispatch.clone(),
                outcome: wire::DispatchOutcome::NeedConfirm {
                    receipt: wire::Material::new(
                        format(),
                        first.dispatch.binding_digest,
                        b"private fixture terms".to_vec(),
                    )
                    .unwrap(),
                },
            }),
        )
        .await
        .unwrap();
    let consent = super::confirmed(&store, &selected, first_receipt.revision).await;
    let second = fence(&store, &consent).await;
    assert!(
        store
            .get_operation(selected.operation.id)
            .await
            .unwrap()
            .last_dispatch_diagnostic
            .is_none()
    );
    let completed = store
        .external_dispatched(
            second.dispatch.fence_id,
            Some(wire::DispatchResponse {
                dispatch: second.dispatch.clone(),
                outcome: wire::DispatchOutcome::Unknown {
                    evidence: Some(
                        wire::Material::new(
                            format(),
                            second.dispatch.binding_digest,
                            b"private fixture evidence".to_vec(),
                        )
                        .unwrap(),
                    ),
                },
            }),
        )
        .await
        .unwrap();
    assert!(completed.last_dispatch_diagnostic.is_none());
    let encoded = serde_json::to_vec(&completed).unwrap();
    assert!(!String::from_utf8_lossy(&encoded).contains("last_dispatch_diagnostic"));
    assert_eq!(
        serde_json::from_slice::<OperationReceipt>(&encoded).unwrap(),
        completed
    );
    let before = stored_facts(&store, selected.operation.id).await;
    assert_eq!(before.1.len(), 2);
    assert!(before.3.is_some());
    let observed = store.get_operation(selected.operation.id).await.unwrap();
    assert_eq!(observed.last_dispatch, Some(second.dispatch.fence_id));
    assert_eq!(
        observed.last_dispatch_diagnostic,
        Some(DispatchDiagnostic {
            state: wire::ExternalState::Unknown,
            reason: None,
            http_status: None,
        })
    );
    assert_eq!(observed.state, wire::ExternalState::Unknown);
    assert!(observed.locally_drained && observed.accepted.is_none());
    let public: api::ExternalReceipt = observed.clone().into();
    assert!(public.last_dispatch_diagnostic.as_option().is_some());
    assert_eq!(
        store
            .external_command(first.dispatch.fence_id)
            .await
            .unwrap(),
        first_receipt
    );
    assert_eq!(
        store
            .external_command(second.dispatch.fence_id)
            .await
            .unwrap(),
        completed
    );
    assert_eq!(stored_facts(&store, selected.operation.id).await, before);
    let mut another = selected.clone();
    another.command_id = id();
    another.operation.id = id();
    assert!(matches!(
        store
            .external_select(another, decode(&before.0.descriptor).unwrap())
            .await,
        Err(crate::Error::Conflict)
    ));
    check_offline(&store.connection).await.unwrap();
    drop(store);
    platform.close().await.unwrap();
    let platform = Store::open(&url).await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    assert_eq!(
        store.get_operation(selected.operation.id).await.unwrap(),
        observed
    );
    assert_eq!(stored_facts(&store, selected.operation.id).await, before);
    check_offline(&store.connection).await.unwrap();
    drop(store);
    platform.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_get_diagnostic_distinguishes_host_uncertainty_without_provider_evidence() {
    for reason in [
        DispatchReason::LostCompletion,
        DispatchReason::InvalidCompletion,
        DispatchReason::RecoveredFence,
    ] {
        let root = tempfile::tempdir().unwrap();
        let url = format!("sqlite:{}", root.path().join("uncertainty.db").display());
        let platform = Store::open(&url).await.unwrap();
        let store = ManagementStore::open(&platform).await.unwrap();
        let selected = selected(&store).await;
        let consent = confirmed(&store, &selected, 1).await;
        let request = fence(&store, &consent).await;
        match reason {
            DispatchReason::LostCompletion => {
                store
                    .external_dispatched(request.dispatch.fence_id, None)
                    .await
                    .unwrap();
            }
            DispatchReason::InvalidCompletion => {
                let mut invalid = request.dispatch.clone();
                invalid.fence_id = id();
                store
                    .external_dispatched(
                        request.dispatch.fence_id,
                        Some(wire::DispatchResponse {
                            dispatch: invalid,
                            outcome: wire::DispatchOutcome::Unknown { evidence: None },
                        }),
                    )
                    .await
                    .unwrap();
            }
            DispatchReason::RecoveredFence => {
                let tx = store.begin().await.unwrap();
                ManagementStore::lock(&tx).await.unwrap();
                let recovered = recover_in_transaction(&tx, &store.node_id).await;
                assert_eq!(store::finish(tx, recovered).await.unwrap(), 1);
            }
            _ => unreachable!(),
        }
        let before = stored_facts(&store, selected.operation.id).await;
        assert!(before.1[0].outcome.is_none());
        assert!(before.3.is_some());
        let observed = store.get_operation(selected.operation.id).await.unwrap();
        assert_eq!(
            observed.last_dispatch_diagnostic,
            Some(DispatchDiagnostic {
                state: wire::ExternalState::Unknown,
                reason: Some(reason),
                http_status: None,
            })
        );
        assert_eq!(observed.state, wire::ExternalState::Unknown);
        assert!(observed.locally_drained && observed.accepted.is_none());
        let public: api::ExternalReceipt = observed.clone().into();
        let reason = match reason {
            DispatchReason::LostCompletion => "LOST_COMPLETION",
            DispatchReason::InvalidCompletion => "INVALID_COMPLETION",
            DispatchReason::RecoveredFence => "RECOVERED_FENCE",
            _ => unreachable!(),
        };
        assert_eq!(
            serde_json::to_value(public.last_dispatch_diagnostic.as_option().unwrap()).unwrap(),
            serde_json::json!({
                "state": "EXTERNAL_STATE_UNKNOWN",
                "reason": format!("EXTERNAL_DISPATCH_REASON_{reason}"),
            })
        );
        assert_eq!(stored_facts(&store, selected.operation.id).await, before);
        check_offline(&store.connection).await.unwrap();
        drop(store);
        platform.close().await.unwrap();
        let platform = Store::open(&url).await.unwrap();
        let store = ManagementStore::open(&platform).await.unwrap();
        assert_eq!(
            store.get_operation(selected.operation.id).await.unwrap(),
            observed
        );
        assert_eq!(stored_facts(&store, selected.operation.id).await, before);
        drop(store);
        platform.close().await.unwrap();
    }
}
