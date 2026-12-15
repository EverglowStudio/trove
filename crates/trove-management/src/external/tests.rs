//! Real storage contracts, prepared for central execution only.
mod diagnostic;
mod need_confirm_cancel;
mod publication_reopen;

use super::{codec::*, *};
use crate::{ManagementStore, api, store};
use sea_orm::{EntityTrait, IntoActiveModel, Set};
use trove_integration_protocol as wire;
use uuid::Uuid;
use weft_storage::Store;

fn id() -> Uuid {
    Uuid::now_v7()
}
fn format() -> wire::Format {
    wire::Format {
        name: "fixture.external.v1".into(),
        version: 1,
    }
}
fn route() -> api::RouteChoice {
    api::RouteChoice {
        selection: Some(api::route_choice::Selection::Direct(true)),
        ..Default::default()
    }
}

pub(crate) async fn selected(store: &ManagementStore) -> SelectOperation {
    let source = id();
    let account = id();
    for value in [
        api::record::Value::Source(
            api::Source {
                id: source.to_string(),
                workspace_id: "fixture-space".into(),
                provider: "fixture".into(),
                remote_id: "item:1".into(),
                entry_name: "fixture".into(),
                label: "fixture".into(),
                execution_node_id: store.node_id.clone(),
                enabled: true,
                ..Default::default()
            }
            .into(),
        ),
        api::record::Value::Account(
            api::Account {
                id: account.to_string(),
                provider: "fixture".into(),
                remote_id: "remote-account".into(),
                label: "fixture".into(),
                enabled: true,
                ..Default::default()
            }
            .into(),
        ),
    ] {
        store
            .mutate(api::Mutation {
                command_id: id().to_string(),
                record: Some(api::Record {
                    value: Some(value),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            })
            .await
            .unwrap();
    }
    store
        .put_credential(
            &account.to_string(),
            0,
            b"{}".to_vec(),
            &::uuid::Uuid::now_v7().to_string(),
        )
        .await
        .unwrap();
    let provider = wire::ProviderIdentity {
        provider_id: "fixture".into(),
        artifact: "fixture-artifact".into(),
    };
    let source = wire::RecordRef {
        id: source,
        revision: 1,
    };
    let account = wire::RecordRef {
        id: account,
        revision: 1,
    };
    let origin = wire::MaterialOrigin {
        provider: provider.clone(),
        source: source.clone(),
        account: account.clone(),
        selection_id: id(),
    };
    let bytes = b"explicit selection".to_vec();
    let selection = wire::SelectedMaterial {
        material: wire::Material::new(
            format(),
            wire::material_origin_scope(&origin).unwrap(),
            bytes.clone(),
        )
        .unwrap(),
        origin,
        selected: wire::TypedRef {
            format: format(),
            key: "item:1".into(),
        },
    };
    let binding = wire::FrozenBinding {
        workspace_id: "fixture-space".into(),
        node_id: store.node_id.clone(),
        provider: provider.clone(),
        source,
        account,
        remote_account: Some(wire::RemoteAccount {
            reference: wire::TypedRef {
                format: format(),
                key: "remote-account".into(),
            },
            revision: 1,
        }),
        credential_revision: 1,
        subscription: None,
        association: None,
        selection_digest: wire::digest_bytes(&bytes),
        identity_format: format(),
        capability: wire::Capability::ExternalOperation,
        capability_version: 1,
        state_format: format(),
    };
    let scope = wire::binding_digest(&binding).unwrap();
    let input = SelectOperation {
        command_id: id(),
        operation: wire::OperationRef {
            id: id(),
            key: selection.selected.clone(),
        },
        execution: wire::Execution {
            source: wire::StatePart::new(format(), scope, b"item:1".to_vec()).unwrap(),
            selection: wire::StatePart::new(format(), scope, bytes).unwrap(),
            binding,
        },
        selection,
    };
    let descriptor = wire::Descriptor {
        version: 1,
        provider,
        identity_format: format(),
        account_format: format(),
        capabilities: vec![wire::CapabilitySpec::ExternalOperation {
            version: 1,
            formats: vec![format()],
            reference_formats: vec![format()],
        }],
    };
    let receipt = store
        .external_select(input.clone(), descriptor)
        .await
        .unwrap();
    assert_eq!(receipt.state, wire::ExternalState::Selected);
    assert!(receipt.consent.is_none() && receipt.last_dispatch.is_none());
    input
}

#[tokio::test]
async fn inspected_session_rescopes_selection_through_the_management_wire() {
    use crate::session::{InspectSession, SessionReceipt};

    let platform = Store::open("sqlite::memory:").await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    let selected = selected(&store).await;
    let mut execution = selected.execution.clone();
    let remote = execution.binding.remote_account.take().unwrap();
    execution.binding.capability = wire::Capability::Session;
    let scope = wire::binding_digest(&execution.binding).unwrap();
    execution.source.scope = scope;
    execution.selection.scope = scope;
    let inspect = InspectSession::try_from(api::SessionInspect {
        command_id: id().to_string(),
        execution: Some(execution.into()).into(),
        route: Some(route()).into(),
        ..Default::default()
    })
    .unwrap();
    let receipt: api::SessionReceipt = SessionReceipt {
        response: wire::SessionResponse {
            binding_digest: scope,
            mode: wire::SessionMode::Inspect,
            observation: wire::SessionObservation::Authenticated {
                remote_account: remote.reference.clone(),
                facts: wire::StatePart::new(format(), scope, b"inspected".to_vec()).unwrap(),
                renewal: None,
            },
        },
        remote_account: Some(remote),
    }
    .into();
    let execution = SessionReceipt::try_from(receipt)
        .unwrap()
        .external_execution(&inspect.request)
        .unwrap();
    let mut select = api::ExternalSelect {
        command_id: selected.command_id.to_string(),
        operation: Some(selected.operation.clone().into()).into(),
        selection: Some(selected.selection.clone().into()).into(),
        execution: Some(execution.into()).into(),
        ..Default::default()
    };
    assert_eq!(SelectOperation::try_from(select.clone()).unwrap(), selected);
    let execution = select.execution.as_option_mut().unwrap();
    execution.selection.as_option_mut().unwrap().scope = Some(scope.into()).into();
    assert!(matches!(
        SelectOperation::try_from(select),
        Err(crate::Error::IntegrationProtocol(_))
    ));
    drop(store);
    platform.close().await.unwrap();
}

async fn confirmed(
    store: &ManagementStore,
    selected: &SelectOperation,
    revision: u64,
) -> OperationReceipt {
    let input = QuoteOperation {
        command_id: id(),
        operation_id: selected.operation.id,
        expected_revision: revision,
        route: route(),
        context: Vec::new(),
    };
    assert!(
        store
            .external_claim(
                input.command_id,
                input.operation_id,
                "quote",
                wire::digest_bytes(b"fixture quote")
            )
            .await
            .unwrap()
    );
    let request = store.external_quote_plan(&input).await.unwrap();
    let scope = wire::binding_digest(&request.execution.binding).unwrap();
    let material = wire::Material::new(format(), scope, b"exact request".to_vec()).unwrap();
    let quote = wire::QuoteProposal {
        binding_digest: scope,
        operation: request.operation.clone(),
        operation_revision: request.operation_revision,
        quote_id: id(),
        selection_digest: wire::digest(&request.selection).unwrap(),
        request_digest: wire::digest(&material).unwrap(),
        request: material,
        confirmation: wire::Material::new(format(), scope, b"explicit terms".to_vec()).unwrap(),
        previous_confirmation: request
            .previous_confirmation
            .as_ref()
            .map(wire::digest)
            .transpose()
            .unwrap(),
    };
    let quoted = store
        .external_quoted(
            &input,
            &request,
            wire::QuoteResponse {
                proposal: quote.clone(),
            },
        )
        .await
        .unwrap();
    assert_eq!(quoted.revision, revision + 1);
    let confirmation_id = id();
    let input = ConfirmOperation {
        command_id: confirmation_id,
        operation_id: selected.operation.id,
        expected_revision: quoted.revision,
        accept_exact_request: true,
        consent: wire::Consent {
            confirmation_id,
            operation_revision: quote.operation_revision,
            quote_digest: wire::digest(&quote).unwrap(),
            request_digest: quote.request_digest,
            confirmation_digest: wire::digest(&quote.confirmation).unwrap(),
            previous_confirmation: quote.previous_confirmation,
        },
    };
    let result = store.external_confirm(input.clone()).await.unwrap();
    assert_eq!(result.revision, quoted.revision + 1);
    assert_eq!(store.external_confirm(input).await.unwrap(), result);
    result
}

async fn fence(store: &ManagementStore, receipt: &OperationReceipt) -> wire::DispatchRequest {
    let input = DispatchOperation {
        command_id: id(),
        operation_id: receipt.operation.id,
        expected_revision: receipt.revision,
        confirmation_id: receipt.consent.as_ref().unwrap().confirmation_id,
        route: route(),
        context: Vec::new(),
    };
    assert!(
        store
            .external_claim(
                input.command_id,
                input.operation_id,
                "dispatch",
                wire::digest_bytes(b"fixture dispatch")
            )
            .await
            .unwrap()
    );
    let (a, b) = tokio::join!(store.external_fence(&input), store.external_fence(&input));
    assert_ne!(
        a.is_ok(),
        b.is_ok(),
        "only one transaction grants dispatch authority"
    );
    a.or(b).unwrap()
}

#[tokio::test]
async fn sqlite_fence_recovery_preserves_unknown_and_blocks_a_new_operation() {
    let root = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", root.path().join("external.db").display());
    let platform = Store::open(&url).await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    let input = selected(&store).await;
    let confirmed = confirmed(&store, &input, 1).await;
    let request = fence(&store, &confirmed).await;
    assert!(check_offline(&store.connection).await.is_err());
    check_recoverable(&store.connection, &store.node_id)
        .await
        .unwrap();
    assert!(
        check_recoverable(&store.connection, "owner-foreign")
            .await
            .is_err()
    );
    let tx = store.begin().await.unwrap();
    ManagementStore::lock(&tx).await.unwrap();
    let recovered = recover_in_transaction(&tx, &store.node_id).await;
    assert_eq!(store::finish(tx, recovered).await.unwrap(), 1);
    check_offline(&store.connection).await.unwrap();
    let result = store.get_operation(input.operation.id).await.unwrap();
    assert_eq!(result.state, wire::ExternalState::Unknown);
    assert!(result.locally_drained);
    assert!(
        !store
            .external_claim(
                request.dispatch.fence_id,
                input.operation.id,
                "dispatch",
                wire::digest_bytes(b"fixture dispatch")
            )
            .await
            .unwrap()
    );
    let row = store.external_plan(input.operation.id).await.unwrap();
    let mut another = input.clone();
    another.command_id = id();
    another.operation.id = id();
    assert!(
        store
            .external_select(another, decode(&row.descriptor).unwrap())
            .await
            .is_err()
    );
    drop(store);
    platform.close().await.unwrap();
    let platform = Store::open(&url).await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    assert_eq!(
        store.get_operation(input.operation.id).await.unwrap().state,
        wire::ExternalState::Unknown
    );
    drop(store);
    platform.close().await.unwrap();
}

#[tokio::test]
async fn not_sent_needs_new_quote_and_confirmation_and_credential_aba_is_rejected() {
    let platform = Store::open("sqlite::memory:").await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    let input = selected(&store).await;
    let receipt = confirmed(&store, &input, 1).await;
    let request = fence(&store, &receipt).await;
    let response = wire::DispatchResponse {
        dispatch: request.dispatch.clone(),
        outcome: wire::DispatchOutcome::NotSent {
            proof: wire::NotSentProof::ExecuteNotStarted {
                evidence: wire::Material::new(
                    format(),
                    request.dispatch.binding_digest,
                    b"before execute".to_vec(),
                )
                .unwrap(),
            },
        },
    };
    let result = store
        .external_dispatched(request.dispatch.fence_id, Some(response))
        .await
        .unwrap();
    assert_eq!(result.state, wire::ExternalState::NotSent);
    let receipt = confirmed(&store, &input, result.revision).await;
    assert!(receipt.revision > result.revision);
    let account = input.execution.binding.account.id.to_string();
    store
        .delete_credential(&account, 1, &::uuid::Uuid::now_v7().to_string())
        .await
        .unwrap();
    store
        .restore_credential(
            &account,
            2,
            b"{}".to_vec(),
            &::uuid::Uuid::now_v7().to_string(),
        )
        .await
        .unwrap();
    let input = DispatchOperation {
        command_id: id(),
        operation_id: input.operation.id,
        expected_revision: receipt.revision,
        confirmation_id: receipt.consent.unwrap().confirmation_id,
        route: route(),
        context: Vec::new(),
    };
    store
        .external_claim(
            input.command_id,
            input.operation_id,
            "dispatch",
            wire::digest_bytes(b"aba"),
        )
        .await
        .unwrap();
    assert!(
        store.external_fence(&input).await.is_err(),
        "same bytes are not the same credential revision"
    );
    check_offline(&store.connection).await.unwrap();
    drop(store);
    platform.close().await.unwrap();
}

#[tokio::test]
async fn invalid_reply_is_unknown_and_offline_rejects_tampered_quote() {
    let platform = Store::open("sqlite::memory:").await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    let input = selected(&store).await;
    let receipt = confirmed(&store, &input, 1).await;
    let request = fence(&store, &receipt).await;
    let mut correlation = request.dispatch.clone();
    correlation.fence_id = id();
    let response = wire::DispatchResponse {
        dispatch: correlation,
        outcome: wire::DispatchOutcome::Unknown { evidence: None },
    };
    let result = store
        .external_dispatched(request.dispatch.fence_id, Some(response))
        .await
        .unwrap();
    assert_eq!(result.state, wire::ExternalState::Unknown);
    check_offline(&store.connection).await.unwrap();
    let row = store.external_plan(input.operation.id).await.unwrap();
    let mut changed = row.into_active_model();
    changed.quote_digest = Set(Some("0".repeat(64)));
    entities::operation::Entity::update(changed)
        .exec(&store.connection)
        .await
        .unwrap();
    assert!(check_offline(&store.connection).await.is_err());
    drop(store);
    platform.close().await.unwrap();
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires explicitly provisioned isolated TROVE_TEST_DATABASE_URL"]
async fn postgres_separate_pools_grant_one_fence_and_recover_without_dispatch() {
    let url =
        std::env::var("TROVE_TEST_DATABASE_URL").expect("isolated PostgreSQL database required");
    assert!(url.starts_with("postgres:") || url.starts_with("postgresql:"));
    Store::migrate(&url).await.unwrap();
    let first = Store::open(&url).await.unwrap();
    let second = Store::open(&url).await.unwrap();
    let a = ManagementStore::open(&first).await.unwrap();
    let b = ManagementStore::open(&second).await.unwrap();
    let input = selected(&a).await;
    let consent = confirmed(&a, &input, 1).await;
    let dispatch = DispatchOperation {
        command_id: id(),
        operation_id: input.operation.id,
        expected_revision: consent.revision,
        confirmation_id: consent.consent.unwrap().confirmation_id,
        route: route(),
        context: Vec::new(),
    };
    a.external_claim(
        dispatch.command_id,
        dispatch.operation_id,
        "dispatch",
        wire::digest_bytes(b"two independent pools"),
    )
    .await
    .unwrap();
    let (left, right) = tokio::join!(a.external_fence(&dispatch), b.external_fence(&dispatch));
    assert_ne!(left.is_ok(), right.is_ok());
    check_recoverable(&b.connection, &b.node_id).await.unwrap();
    let tx = b.begin().await.unwrap();
    ManagementStore::lock(&tx).await.unwrap();
    let result = recover_in_transaction(&tx, &b.node_id).await;
    assert_eq!(store::finish(tx, result).await.unwrap(), 1);
    check_offline(&a.connection).await.unwrap();
    assert_eq!(
        a.get_operation(input.operation.id).await.unwrap().state,
        wire::ExternalState::Unknown
    );
    drop((a, b));
    first.close().await.unwrap();
    second.close().await.unwrap();
}

pub(crate) async fn ready_publication(
    store: &ManagementStore,
) -> (PublishOperation, wire::ReadyVersion) {
    let selected = selected(store).await;
    let confirmed = confirmed(store, &selected, 1).await;
    let request = fence(store, &confirmed).await;
    let reference = wire::TypedRef {
        format: format(),
        key: "task:101".into(),
    };
    let receipt = store
        .external_dispatched(
            request.dispatch.fence_id,
            Some(wire::DispatchResponse {
                dispatch: request.dispatch.clone(),
                outcome: wire::DispatchOutcome::Accepted {
                    reference: reference.clone(),
                    receipt: wire::Material::new(
                        format(),
                        request.dispatch.binding_digest,
                        b"actual task 101".to_vec(),
                    )
                    .unwrap(),
                },
            }),
        )
        .await
        .unwrap();
    let inspect = InspectOperation {
        command_id: id(),
        operation_id: selected.operation.id,
        expected_revision: receipt.revision,
        route: route(),
        context: Vec::new(),
    };
    store
        .external_claim(
            inspect.command_id,
            inspect.operation_id,
            "inspect",
            wire::digest_bytes(b"inspect 101"),
        )
        .await
        .unwrap();
    let ready = wire::ReadyVersion {
        reference,
        target: weft_plugin_sdk::Target {
            id: "file:101".into(),
            display_name: "original.bin".into(),
            version: "ready-version-1".into(),
            size: Some(4),
            ..Default::default()
        },
        observation: wire::Material::new(
            format(),
            request.dispatch.binding_digest,
            b"ready".to_vec(),
        )
        .unwrap(),
    };
    let receipt = store
        .external_inspected(
            &inspect,
            wire::InspectExternalResponse {
                accepted: receipt.accepted.unwrap(),
                outcome: wire::InspectExternalOutcome::Ready {
                    version: ready.clone(),
                },
            },
        )
        .await
        .unwrap();
    let publish = PublishOperation {
        command_id: id(),
        operation_id: selected.operation.id,
        expected_revision: receipt.revision,
        ready_digest: wire::digest(&ready).unwrap(),
        publication_scope: "fixture-publication".into(),
        parent_item_id: None,
        name: "download.bin".into(),
        max_file_bytes: 4,
        route: route(),
        context: Vec::new(),
    };
    (publish, ready)
}

#[tokio::test]
async fn publication_requires_the_original_ready_pin_before_any_job_is_submitted() {
    let platform = Store::open("sqlite::memory:").await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    let (mut publish, ready) = Box::pin(ready_publication(&store)).await;
    publish.ready_digest = wire::digest_bytes(b"wrong pin");
    assert!(
        store
            .external_publication_plan(&publish, wire::digest_bytes(b"bad publication"), None)
            .await
            .is_err()
    );
    publish.ready_digest = wire::digest(&ready).unwrap();
    let digest = wire::digest_bytes(b"exact publication");
    let view = serde_json::from_value(serde_json::json!({
        "id": "fixture", "layout": "flat_works", "short_code": "fx",
        "group_as_work_in_date_type": true
    }))
    .unwrap();
    let plan = store
        .external_publication_plan(&publish, digest, Some(view))
        .await
        .unwrap();
    assert!(plan.view.as_ref().unwrap().group_as_work_in_date_type);
    let pin = plan.request.expected_root.as_ref().unwrap();
    assert_eq!(
        (&pin.id, &pin.version, pin.directory, pin.size),
        (&ready.target.id, &ready.target.version, false, Some(4))
    );
    assert_eq!(plan.request.key.command_id, publish.command_id.to_string());
    assert_eq!(
        store
            .external_publication_plan(&publish, digest, None)
            .await
            .unwrap(),
        plan
    );
    assert!(
        store
            .external_publication_plan(
                &publish,
                wire::digest_bytes(b"different command bytes"),
                None
            )
            .await
            .is_err()
    );
    let jobs = weft_ingest::jobs::JobStore::new(&platform);
    assert!(matches!(
        jobs.query(&plan.request.key).await,
        Err(weft_ingest::jobs::JobError::NotFound)
    ));
    check_offline(&store.connection).await.unwrap();
    drop((jobs, store));
    platform.close().await.unwrap();
}

#[tokio::test]
async fn need_confirm_successor_keeps_the_original_fence_and_separate_consent() {
    let platform = Store::open("sqlite::memory:").await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    let input = selected(&store).await;
    let first = confirmed(&store, &input, 1).await;
    let request = fence(&store, &first).await;
    let receipt = wire::Material::new(
        format(),
        request.dispatch.binding_digest,
        b"additional terms".to_vec(),
    )
    .unwrap();
    let expected = wire::NeedConfirmReceipt {
        dispatch: request.dispatch.clone(),
        receipt: receipt.clone(),
    };
    let result = store
        .external_dispatched(
            request.dispatch.fence_id,
            Some(wire::DispatchResponse {
                dispatch: request.dispatch.clone(),
                outcome: wire::DispatchOutcome::NeedConfirm { receipt },
            }),
        )
        .await
        .unwrap();
    let confirmed = confirmed(&store, &input, result.revision).await;
    assert_ne!(
        confirmed.consent.as_ref().unwrap().confirmation_id,
        first.consent.unwrap().confirmation_id
    );
    let next = fence(&store, &confirmed).await;
    assert_eq!(
        next.quote.previous_confirmation,
        Some(wire::digest(&expected).unwrap())
    );
    assert_eq!(
        next.dispatch.previous_confirmation,
        next.quote.previous_confirmation
    );
    assert_ne!(next.dispatch.fence_id, request.dispatch.fence_id);
    store
        .external_dispatched(next.dispatch.fence_id, None)
        .await
        .unwrap();
    check_offline(&store.connection).await.unwrap();
    drop(store);
    platform.close().await.unwrap();
}

async fn seed_provider_pair(
    store: &ManagementStore,
    provider_id: &str,
    remote_source: &str,
    remote_account: &str,
) -> (Uuid, Uuid) {
    let source = id();
    let account = id();
    for value in [
        api::record::Value::Source(
            api::Source {
                id: source.to_string(),
                workspace_id: "fixture-space".into(),
                provider: provider_id.into(),
                remote_id: remote_source.into(),
                entry_name: provider_id.into(),
                label: provider_id.into(),
                execution_node_id: store.node_id.clone(),
                enabled: true,
                ..Default::default()
            }
            .into(),
        ),
        api::record::Value::Account(
            api::Account {
                id: account.to_string(),
                provider: provider_id.into(),
                remote_id: remote_account.into(),
                label: provider_id.into(),
                enabled: true,
                ..Default::default()
            }
            .into(),
        ),
    ] {
        store
            .mutate(api::Mutation {
                command_id: id().to_string(),
                record: Some(api::Record {
                    value: Some(value),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            })
            .await
            .unwrap();
    }
    store
        .put_credential(
            &account.to_string(),
            0,
            b"{}".to_vec(),
            &Uuid::now_v7().to_string(),
        )
        .await
        .unwrap();
    (source, account)
}

#[tokio::test]
async fn delegated_selection_owner_is_authorized_and_spoofed_owner_is_rejected() {
    let platform = Store::open("sqlite::memory:").await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    let (origin_source, origin_account) =
        seed_provider_pair(&store, "trove.alpha", "alpha:post:42", "alpha-acct").await;
    let (relay_source, relay_account) =
        seed_provider_pair(&store, "trove.relay", "share:abc123def456", "relay-acct").await;

    let origin_provider = wire::ProviderIdentity {
        provider_id: "trove.alpha".into(),
        artifact: "alpha-v1".into(),
    };
    let relay_provider = wire::ProviderIdentity {
        provider_id: "trove.relay".into(),
        artifact: "relay-v1".into(),
    };
    let descriptor = wire::Descriptor {
        version: 1,
        provider: relay_provider.clone(),
        identity_format: format(),
        account_format: format(),
        capabilities: vec![wire::CapabilitySpec::ExternalOperation {
            version: 1,
            formats: vec![format()],
            reference_formats: vec![format()],
        }],
    };
    let build_select = |material_bytes: Vec<u8>| {
        let origin = wire::MaterialOrigin {
            provider: origin_provider.clone(),
            source: wire::RecordRef {
                id: origin_source,
                revision: 1,
            },
            account: wire::RecordRef {
                id: origin_account,
                revision: 1,
            },
            selection_id: id(),
        };
        let selection = wire::SelectedMaterial {
            material: wire::Material::new(
                format(),
                wire::material_origin_scope(&origin).unwrap(),
                material_bytes.clone(),
            )
            .unwrap(),
            origin,
            selected: wire::TypedRef {
                format: format(),
                key: "share:abc123def456".into(),
            },
        };
        let binding = wire::FrozenBinding {
            workspace_id: "fixture-space".into(),
            node_id: store.node_id.clone(),
            provider: relay_provider.clone(),
            source: wire::RecordRef {
                id: relay_source,
                revision: 1,
            },
            account: wire::RecordRef {
                id: relay_account,
                revision: 1,
            },
            remote_account: Some(wire::RemoteAccount {
                reference: wire::TypedRef {
                    format: format(),
                    key: "relay-acct".into(),
                },
                revision: 1,
            }),
            credential_revision: 1,
            subscription: None,
            association: None,
            selection_digest: wire::digest_bytes(&material_bytes),
            identity_format: format(),
            capability: wire::Capability::ExternalOperation,
            capability_version: 1,
            state_format: format(),
        };
        let scope = wire::binding_digest(&binding).unwrap();
        SelectOperation {
            command_id: id(),
            operation: wire::OperationRef {
                id: id(),
                key: selection.selected.clone(),
            },
            execution: wire::Execution {
                source: wire::StatePart::new(format(), scope, b"share:abc123def456".to_vec())
                    .unwrap(),
                selection: wire::StatePart::new(format(), scope, material_bytes).unwrap(),
                binding,
            },
            selection,
        }
    };

    // Spoofed owner naming a different provider than the verified origin must be rejected.
    let spoofed = serde_json::to_vec(&serde_json::json!({
        "schema": "trove.relay.selection.v1",
        "owner": {
            "provider": "trove.victim",
            "source_key": "victim:post:1"
        },
        "selected_count": 1
    }))
    .unwrap();
    assert!(matches!(
        store
            .external_select(build_select(spoofed), descriptor.clone())
            .await,
        Err(crate::Error::Conflict)
    ));

    // A different work on the same provider is not this source.
    let wrong_work = serde_json::to_vec(&serde_json::json!({
        "owner": {"provider": "trove.alpha", "source_key": "alpha:post:43"}
    }))
    .unwrap();
    assert!(matches!(
        store
            .external_select(build_select(wrong_work), descriptor.clone())
            .await,
        Err(crate::Error::Conflict)
    ));

    // Reserved or malformed owner payloads must also be rejected.
    for bad in [
        serde_json::json!({"owner": {"provider": "weft.local-import"}}),
        serde_json::json!({"owner": {"provider": ""}}),
        serde_json::json!({"owner": "trove.alpha"}),
        serde_json::json!({"owner": {"provider": "trove.alpha", "extra": true}}),
    ] {
        let bytes = serde_json::to_vec(&bad).unwrap();
        assert!(matches!(
            store
                .external_select(build_select(bytes), descriptor.clone())
                .await,
            Err(crate::Error::Invalid(_))
        ));
    }

    // Legitimate owner matching `selection.origin.provider.provider_id` succeeds and
    // freezes `plan.owner` into `OperationPublication`.
    let valid_bytes = serde_json::to_vec(&serde_json::json!({
        "schema": "trove.relay.selection.v1",
        "owner": {
            "provider": "trove.alpha",
            "source_key": "alpha:post:42"
        },
        "selected_count": 1
    }))
    .unwrap();
    let selected = build_select(valid_bytes);
    let receipt = store
        .external_select(selected.clone(), descriptor)
        .await
        .unwrap();
    let confirmed = confirmed(&store, &selected, receipt.revision).await;
    let request = fence(&store, &confirmed).await;
    let reference = wire::TypedRef {
        format: format(),
        key: "task:42".into(),
    };
    let receipt = store
        .external_dispatched(
            request.dispatch.fence_id,
            Some(wire::DispatchResponse {
                dispatch: request.dispatch.clone(),
                outcome: wire::DispatchOutcome::Accepted {
                    reference: reference.clone(),
                    receipt: wire::Material::new(
                        format(),
                        request.dispatch.binding_digest,
                        b"accepted".to_vec(),
                    )
                    .unwrap(),
                },
            }),
        )
        .await
        .unwrap();
    let inspect = InspectOperation {
        command_id: id(),
        operation_id: selected.operation.id,
        expected_revision: receipt.revision,
        route: route(),
        context: Vec::new(),
    };
    assert!(
        store
            .external_claim(
                inspect.command_id,
                inspect.operation_id,
                "inspect",
                wire::digest_bytes(b"inspect"),
            )
            .await
            .unwrap()
    );
    let ready = wire::ReadyVersion {
        reference,
        target: weft_plugin_sdk::Target {
            id: "file:task-42".into(),
            display_name: "clip.mp4".into(),
            version: "v1".into(),
            size: Some(16),
            ..Default::default()
        },
        observation: wire::Material::new(
            format(),
            request.dispatch.binding_digest,
            b"ready".to_vec(),
        )
        .unwrap(),
    };
    let receipt = store
        .external_inspected(
            &inspect,
            wire::InspectExternalResponse {
                accepted: receipt.accepted.unwrap(),
                outcome: wire::InspectExternalOutcome::Ready {
                    version: ready.clone(),
                },
            },
        )
        .await
        .unwrap();
    let publish = PublishOperation {
        command_id: id(),
        operation_id: selected.operation.id,
        expected_revision: receipt.revision,
        ready_digest: wire::digest(&ready).unwrap(),
        publication_scope: "delegated-scope".into(),
        parent_item_id: None,
        name: "clip.mp4".into(),
        max_file_bytes: 16,
        route: route(),
        context: Vec::new(),
    };
    let alpha_view: trove_core::library::views::ProviderViewSpec = serde_json::from_value(
        serde_json::json!({"id": "alpha", "short_code": "al", "layout": "creator_flat"}),
    )
    .unwrap();
    let plan = store
        .external_publication_plan(
            &publish,
            wire::digest_bytes(b"publish-delegated"),
            Some(alpha_view.clone()),
        )
        .await
        .unwrap();
    assert_eq!(plan.request.plugin_id, "trove.relay");
    assert_eq!(plan.view, Some(alpha_view));
    assert_eq!(
        plan.owner,
        Some(DelegatedPublicationOwner {
            provider: "trove.alpha".into(),
            source_key: Some("alpha:post:42".into()),
            media_key: Some("share:abc123def456".into()),
        })
    );
    check_offline(&store.connection).await.unwrap();
    drop(store);
    platform.close().await.unwrap();
}
