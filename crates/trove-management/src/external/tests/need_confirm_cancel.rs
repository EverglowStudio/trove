//! Real SQLite transitions and retained history; no manual database mutations.
use super::*;
use sea_orm::{ColumnTrait, QueryFilter, QueryOrder};
use std::{sync::Arc, time::Duration};
use weft_core::{files::FileStore, managed_files::ManagedFiles};
use weft_host_logging::Logging;
use weft_ingest::IngestRuntime;
use weft_plugin_host::Host;

async fn need_confirm(
    store: &ManagementStore,
    selected: &SelectOperation,
    revision: u64,
) -> (wire::DispatchRequest, OperationReceipt) {
    let confirmed = confirmed(store, selected, revision).await;
    let request = fence(store, &confirmed).await;
    let result = store
        .external_dispatched(
            request.dispatch.fence_id,
            Some(wire::DispatchResponse {
                dispatch: request.dispatch.clone(),
                outcome: wire::DispatchOutcome::NeedConfirm {
                    receipt: wire::Material::new(
                        format(),
                        request.dispatch.binding_digest,
                        b"explicit additional confirmation".to_vec(),
                    )
                    .unwrap(),
                },
            }),
        )
        .await
        .unwrap();
    assert_eq!(result.state, wire::ExternalState::NeedConfirm);
    assert!(result.locally_drained && result.accepted.is_none());
    (request, result)
}

async fn cancel(
    store: &ManagementStore,
    receipt: &OperationReceipt,
) -> (CancelOperation, OperationReceipt) {
    let input = CancelOperation {
        command_id: id(),
        operation_id: receipt.operation.id,
        expected_revision: receipt.revision,
    };
    assert!(
        store
            .external_claim(
                input.command_id,
                input.operation_id,
                "cancel",
                digest(&input).unwrap(),
            )
            .await
            .unwrap()
    );
    store.external_cancel(&input).await.unwrap();
    let receipt = store
        .external_complete(input.command_id, input.operation_id)
        .await
        .unwrap();
    (input, receipt)
}

fn successor(
    selected: &SelectOperation,
    mut descriptor: wire::Descriptor,
) -> (SelectOperation, wire::Descriptor) {
    let mut next = selected.clone();
    next.command_id = id();
    next.operation.id = id();
    next.execution.binding.provider.artifact = "fixture-artifact-next".into();
    descriptor.provider = next.execution.binding.provider.clone();
    let scope = wire::binding_digest(&next.execution.binding).unwrap();
    next.execution.source = wire::StatePart::new(
        next.execution.source.format.clone(),
        scope,
        next.execution.source.bytes.clone(),
    )
    .unwrap();
    next.execution.selection = wire::StatePart::new(
        next.execution.selection.format.clone(),
        scope,
        next.execution.selection.bytes.clone(),
    )
    .unwrap();
    (next, descriptor)
}

#[tokio::test]
async fn sqlite_withdrawal_releases_only_its_guard_and_reopens_both_histories() {
    let root = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", root.path().join("withdrawn.db").display());
    let platform = Store::open(&url).await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    let selected = selected(&store).await;
    // Each composite quote/confirm/dispatch phase owns a large debug future.
    let (_, first) = Box::pin(need_confirm(&store, &selected, 1)).await;
    // Include more than one dispatch in the retired operation's history.
    let (request, pending) = Box::pin(need_confirm(&store, &selected, first.revision)).await;
    let row = store.external_plan(selected.operation.id).await.unwrap();
    let old_dispatch =
        entities::dispatch::Entity::find_by_id(request.dispatch.fence_id.to_string())
            .one(&store.connection)
            .await
            .unwrap()
            .unwrap();
    let old_commands = entities::command::Entity::find()
        .filter(entities::command::Column::OperationId.eq(&row.id))
        .order_by_asc(entities::command::Column::Id)
        .all(&store.connection)
        .await
        .unwrap();
    let (next, descriptor) = successor(&selected, decode(&row.descriptor).unwrap());
    assert!(matches!(
        store
            .external_select(next.clone(), descriptor.clone())
            .await,
        Err(crate::Error::Conflict)
    ));
    let stale = CancelOperation {
        command_id: id(),
        operation_id: selected.operation.id,
        expected_revision: pending.revision - 1,
    };
    assert!(matches!(
        store.external_cancel(&stale).await,
        Err(crate::Error::Conflict)
    ));
    assert_eq!(
        store
            .get_operation(selected.operation.id)
            .await
            .unwrap()
            .state,
        wire::ExternalState::NeedConfirm
    );
    let (cancelled, withdrawn) = cancel(&store, &pending).await;
    assert_eq!(withdrawn.state, wire::ExternalState::Withdrawn);
    assert_eq!(withdrawn.revision, pending.revision + 1);
    assert!(
        withdrawn.cancel_requested && withdrawn.locally_drained && withdrawn.accepted.is_none()
    );
    assert_eq!(withdrawn.quote, pending.quote);
    assert_eq!(withdrawn.consent, pending.consent);
    assert_eq!(withdrawn.last_dispatch, pending.last_dispatch);
    assert!(
        entities::source_guard::Entity::find_by_id(&row.guard_key)
            .one(&store.connection)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        store
            .external_command(request.dispatch.fence_id)
            .await
            .unwrap(),
        pending
    );
    assert!(
        !store
            .external_claim(
                request.dispatch.fence_id,
                selected.operation.id,
                "dispatch",
                wire::digest_bytes(b"fixture dispatch")
            )
            .await
            .unwrap()
    );
    assert!(
        store
            .external_quote_plan(&QuoteOperation {
                command_id: id(),
                operation_id: selected.operation.id,
                expected_revision: withdrawn.revision,
                route: route(),
                context: Vec::new(),
            })
            .await
            .is_err()
    );
    check_offline(&store.connection).await.unwrap();
    drop(store);
    platform.close().await.unwrap();

    let platform = Store::open(&url).await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    assert_eq!(
        store.external_command(cancelled.command_id).await.unwrap(),
        withdrawn
    );
    assert_eq!(
        store
            .external_command(request.dispatch.fence_id)
            .await
            .unwrap(),
        pending
    );
    let admitted = store
        .external_select(next.clone(), descriptor)
        .await
        .unwrap();
    assert_eq!(admitted.operation.key, withdrawn.operation.key);
    assert_eq!(admitted.binding.source, withdrawn.binding.source);
    assert_eq!(admitted.binding.account, withdrawn.binding.account);
    assert_ne!(
        admitted.binding.provider.artifact,
        withdrawn.binding.provider.artifact
    );
    let consent = Box::pin(confirmed(&store, &next, admitted.revision)).await;
    let next_request = fence(&store, &consent).await;
    let unknown = store
        .external_dispatched(next_request.dispatch.fence_id, None)
        .await
        .unwrap();
    assert_eq!(unknown.state, wire::ExternalState::Unknown);
    // A separate later Cancel on the retired operation cannot remove its successor's guard.
    let (_, still_withdrawn) = cancel(&store, &withdrawn).await;
    assert_eq!(still_withdrawn.state, wire::ExternalState::Withdrawn);
    assert_eq!(
        entities::source_guard::Entity::find_by_id(&row.guard_key)
            .one(&store.connection)
            .await
            .unwrap()
            .unwrap()
            .operation_id,
        next.operation.id.to_string()
    );
    assert_eq!(
        entities::dispatch::Entity::find_by_id(&old_dispatch.id)
            .one(&store.connection)
            .await
            .unwrap()
            .unwrap(),
        old_dispatch
    );
    for command in &old_commands {
        assert_eq!(
            entities::command::Entity::find_by_id(&command.id)
                .one(&store.connection)
                .await
                .unwrap()
                .as_ref(),
            Some(command)
        );
    }
    check_offline(&store.connection).await.unwrap();
    drop(store);
    platform.close().await.unwrap();

    let platform = Store::open(&url).await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    assert_eq!(
        store.external_command(cancelled.command_id).await.unwrap(),
        withdrawn
    );
    assert_eq!(
        store
            .external_command(request.dispatch.fence_id)
            .await
            .unwrap(),
        pending
    );
    assert_eq!(
        store.get_operation(next.operation.id).await.unwrap(),
        OperationReceipt {
            command_id: next.operation.id,
            last_dispatch_diagnostic: Some(DispatchDiagnostic {
                state: wire::ExternalState::Unknown,
                reason: Some(DispatchReason::LostCompletion),
                http_status: None,
            }),
            ..unknown
        }
    );
    check_offline(&store.connection).await.unwrap();
    drop(store);
    platform.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_unknown_fenced_and_accepted_cancellation_keep_the_guard() {
    for state in [
        wire::ExternalState::Unknown,
        wire::ExternalState::DispatchFenced,
        wire::ExternalState::Accepted,
    ] {
        let root = tempfile::tempdir().unwrap();
        let url = format!("sqlite:{}", root.path().join("blocked.db").display());
        let platform = Store::open(&url).await.unwrap();
        let store = ManagementStore::open(&platform).await.unwrap();
        let selected = selected(&store).await;
        let consent = confirmed(&store, &selected, 1).await;
        let request = fence(&store, &consent).await;
        let before = match state {
            wire::ExternalState::Unknown => store
                .external_dispatched(request.dispatch.fence_id, None)
                .await
                .unwrap(),
            wire::ExternalState::DispatchFenced => {
                store.get_operation(selected.operation.id).await.unwrap()
            }
            wire::ExternalState::Accepted => store
                .external_dispatched(
                    request.dispatch.fence_id,
                    Some(wire::DispatchResponse {
                        dispatch: request.dispatch.clone(),
                        outcome: wire::DispatchOutcome::Accepted {
                            reference: wire::TypedRef {
                                format: format(),
                                key: "task:original".into(),
                            },
                            receipt: wire::Material::new(
                                format(),
                                request.dispatch.binding_digest,
                                b"accepted original task".to_vec(),
                            )
                            .unwrap(),
                        },
                    }),
                )
                .await
                .unwrap(),
            _ => unreachable!(),
        };
        let row = store.external_plan(selected.operation.id).await.unwrap();
        let guard = entities::source_guard::Entity::find_by_id(&row.guard_key)
            .one(&store.connection)
            .await
            .unwrap()
            .unwrap();
        let (cancelled, after) = cancel(&store, &before).await;
        assert_eq!(after.state, state);
        assert!(after.cancel_requested);
        assert_eq!(after.locally_drained, before.locally_drained);
        assert_eq!(after.accepted, before.accepted);
        assert_eq!(after.last_dispatch, before.last_dispatch);
        assert_eq!(
            entities::source_guard::Entity::find_by_id(&row.guard_key)
                .one(&store.connection)
                .await
                .unwrap()
                .unwrap(),
            guard
        );
        let (next, descriptor) = successor(&selected, decode(&row.descriptor).unwrap());
        assert!(matches!(
            store
                .external_select(next.clone(), descriptor.clone())
                .await,
            Err(crate::Error::Conflict)
        ));
        if state == wire::ExternalState::DispatchFenced {
            assert!(check_offline(&store.connection).await.is_err());
            check_recoverable(&store.connection, &store.node_id)
                .await
                .unwrap();
            let tx = store.begin().await.unwrap();
            ManagementStore::lock(&tx).await.unwrap();
            let recovered = recover_in_transaction(&tx, &store.node_id).await;
            assert_eq!(store::finish(tx, recovered).await.unwrap(), 1);
            assert_eq!(
                store
                    .get_operation(selected.operation.id)
                    .await
                    .unwrap()
                    .state,
                wire::ExternalState::Unknown
            );
        }
        check_offline(&store.connection).await.unwrap();
        drop(store);
        platform.close().await.unwrap();

        let platform = Store::open(&url).await.unwrap();
        let store = ManagementStore::open(&platform).await.unwrap();
        assert_eq!(
            store.external_command(cancelled.command_id).await.unwrap(),
            after
        );
        assert!(matches!(
            store.external_select(next, descriptor).await,
            Err(crate::Error::Conflict)
        ));
        assert_eq!(
            entities::source_guard::Entity::find_by_id(&row.guard_key)
                .one(&store.connection)
                .await
                .unwrap()
                .unwrap(),
            guard
        );
        check_offline(&store.connection).await.unwrap();
        drop(store);
        platform.close().await.unwrap();
    }
}

#[tokio::test]
async fn sqlite_cancelling_a_later_quote_does_not_retire_need_confirm_history() {
    let platform = Store::open("sqlite::memory:").await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    let selected = selected(&store).await;
    let (request, pending) = need_confirm(&store, &selected, 1).await;
    let later = confirmed(&store, &selected, pending.revision).await;
    let row = store.external_plan(selected.operation.id).await.unwrap();
    let (_, withdrawn) = cancel(&store, &later).await;
    assert_eq!(withdrawn.state, wire::ExternalState::Withdrawn);
    assert_ne!(withdrawn.quote, pending.quote);
    assert_eq!(withdrawn.last_dispatch, Some(request.dispatch.fence_id));
    assert_eq!(
        entities::source_guard::Entity::find_by_id(&row.guard_key)
            .one(&store.connection)
            .await
            .unwrap()
            .unwrap()
            .operation_id,
        row.id
    );
    let (next, descriptor) = successor(&selected, decode(&row.descriptor).unwrap());
    assert!(matches!(
        store.external_select(next, descriptor).await,
        Err(crate::Error::Conflict)
    ));
    check_offline(&store.connection).await.unwrap();
    drop(store);
    platform.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_owned_cancel_drains_after_observer_drop_before_closing() {
    let root = tempfile::tempdir().unwrap();
    let platform = Arc::new(
        Store::open(&format!(
            "sqlite:{}",
            root.path().join("owned.db").display()
        ))
        .await
        .unwrap(),
    );
    let store = ManagementStore::open(&platform).await.unwrap();
    let selected = selected(&store).await;
    let (_, pending) = need_confirm(&store, &selected, 1).await;
    let row = store.external_plan(selected.operation.id).await.unwrap();
    let files = Arc::new(ManagedFiles::new(
        FileStore::open(root.path().join("cas")).unwrap(),
    ));
    let ingest = Arc::new(
        IngestRuntime::open(
            platform.clone(),
            files.clone(),
            root.path().join("staging"),
            weft_ingest::Config {
                provider_capacity: Default::default(),
                lease_ms: 3000,
                call_timeout: Duration::from_secs(15),
                max_staging_bytes: 4 * 1024 * 1024,
            },
        )
        .await
        .unwrap(),
    );
    let host = Arc::new(Host::new());
    let logging = Arc::new(Logging::open(root.path().join("logs"), "info").unwrap());
    let management = crate::Management::new(
        store.clone(),
        platform.clone(),
        ingest.clone(),
        host.clone(),
        None,
        logging.clone(),
    );
    let command = CancelOperation {
        command_id: id(),
        operation_id: selected.operation.id,
        expected_revision: pending.revision,
    };
    let tx = store.begin().await.unwrap();
    ManagementStore::lock(&tx).await.unwrap();
    {
        let observer = management.cancel_operation(command.clone());
        tokio::pin!(observer);
        assert!(futures::poll!(&mut observer).is_pending());
    }
    {
        let closing = management.close();
        tokio::pin!(closing);
        assert!(futures::poll!(&mut closing).is_pending());
        store::finish(tx, Ok(())).await.unwrap();
        tokio::time::timeout(Duration::from_secs(10), &mut closing)
            .await
            .unwrap()
            .unwrap();
    }
    let cancelled = store.external_command(command.command_id).await.unwrap();
    assert_eq!(cancelled.state, wire::ExternalState::Withdrawn);
    assert!(cancelled.cancel_requested && cancelled.locally_drained);
    assert_eq!(cancelled.last_dispatch, pending.last_dispatch);
    assert!(
        entities::source_guard::Entity::find_by_id(&row.guard_key)
            .one(&store.connection)
            .await
            .unwrap()
            .is_none()
    );
    check_offline(&store.connection).await.unwrap();
    host.close().await.unwrap();
    files.close().await.unwrap();
    logging.close().await.unwrap();
    drop((management, store, ingest));
    Arc::try_unwrap(platform)
        .ok()
        .unwrap()
        .close()
        .await
        .unwrap();
}
