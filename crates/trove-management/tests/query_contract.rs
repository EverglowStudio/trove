#![cfg(unix)]

#[allow(dead_code)]
mod support;

use connectrpc::ErrorCode;
use futures::FutureExt;
use sea_orm::TransactionTrait;
use std::{future::Future, time::Duration};
use support::{Fixture, Harness, QUERY_CONTEXT, QUERY_TARGET, QueryObservation, id, query_target};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixStream,
};
use trove_management::{
    Error, Failure,
    account_private::CredentialUnavailable,
    api,
    query::{AccountQueryReceipt, ResolveAccount},
    rpc,
};
use uuid::Uuid;
use weft_core::routes::RouteEndpoint;
use weft_plugin_sdk::{CancellationToken, Server};
use weft_storage::account_private::{
    AccountPrivateScope, Candidate, Dot, PrivateKey, PrivatePhase, PrivateState, private_merge_in,
    private_read_in,
};

const DEADLINE: Duration = Duration::from_secs(5);

#[test]
#[ignore = "only the fixture subprocess entrypoint, never a standalone acceptance case"]
fn fixture_plugin() {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let listener =
                tokio::net::UnixListener::bind(std::env::var_os("WEFT_PLUGIN_SOCKET").unwrap())
                    .unwrap();
            Server::new(Fixture)
                .unwrap()
                .serve(listener, CancellationToken::new())
                .await
                .unwrap();
        });
}

fn account_mutation(account: &api::Account, expected_revision: u64) -> api::Mutation {
    api::Mutation {
        command_id: id(),
        expected_revision,
        record: Some(api::Record {
            value: Some(api::record::Value::Account(account.clone().into())),
            ..Default::default()
        })
        .into(),
        ..Default::default()
    }
}

async fn ready_account(h: &Harness, provider: &str) -> api::Account {
    let account = api::Account {
        id: id(),
        provider: provider.into(),
        remote_id: id(),
        label: "Local query account".into(),
        enabled: true,
        ..Default::default()
    };
    let receipt = h
        .management
        .store
        .mutate(account_mutation(&account, 0))
        .await
        .unwrap();
    assert_eq!(receipt.record.revision, 1);
    let credential = h
        .management
        .store
        .put_credential(&account.id, 0, QUERY_CONTEXT.to_vec(), &id())
        .await
        .unwrap();
    assert!(credential.present);
    assert_eq!(credential.phase, api::CredentialPhase::Ready);
    assert_eq!(credential.revision, 1);
    account
}

fn input(account: &api::Account) -> ResolveAccount {
    ResolveAccount {
        command_id: Uuid::new_v4(),
        account_id: Uuid::parse_str(&account.id).unwrap(),
        provider_id: "management-fixture".into(),
        expected_artifact: "v1".into(),
        target: QUERY_TARGET.into(),
        route: api::RouteChoice {
            selection: Some(api::route_choice::Selection::Direct(true)),
            ..Default::default()
        },
    }
}

fn wire(input: &ResolveAccount) -> api::AccountResolve {
    api::AccountResolve {
        command_id: input.command_id.to_string(),
        account_id: input.account_id.to_string(),
        provider_id: input.provider_id.clone(),
        expected_artifact: input.expected_artifact.clone(),
        target: input.target.clone(),
        route: Some(input.route.clone()).into(),
        ..Default::default()
    }
}

fn spawn_query(
    h: &Harness,
    input: ResolveAccount,
) -> tokio::task::JoinHandle<Result<AccountQueryReceipt, Failure>> {
    let management = h.management.clone();
    tokio::spawn(async move { management.resolve_account(input).await })
}

async fn bounded<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(DEADLINE, future)
        .await
        .expect("query contract deadline")
}

struct QueryGate(UnixStream);

impl QueryGate {
    async fn accept(h: &Harness, input: &ResolveAccount) -> Self {
        bounded(async {
            let (mut stream, _) = h.events.accept().await.unwrap();
            let length = stream.read_u32().await.unwrap() as usize;
            assert!((1..=4096).contains(&length));
            let mut bytes = vec![0; length];
            stream.read_exact(&mut bytes).await.unwrap();
            assert_no_secret(&bytes);
            let observed: QueryObservation = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(observed.target, input.target);
            assert_eq!(observed.invocation.request_id, input.command_id.to_string());
            assert_eq!(observed.invocation.attempt, 1);
            assert_ne!(observed.invocation.lease_id, 0);
            assert_eq!(
                observed.invocation.instance_id,
                h.management.plugins().await.plugins[0].instance_id
            );
            observed.route.validate().unwrap();
            assert_eq!(observed.route.plugin_id, input.provider_id);
            assert_eq!(observed.route.request_id, observed.invocation.request_id);
            assert_eq!(observed.route.attempt, observed.invocation.attempt);
            assert_eq!(observed.route.endpoint, RouteEndpoint::Direct);
            assert_eq!(observed.route.node_id, "direct");
            assert_eq!(observed.route.node_revision, "direct-v1");
            assert_eq!(
                observed.route.engine_generation,
                h.routes.status().borrow().generation
            );
            let revoked = h.routes.watch_lease(observed.route.lease_id).await.unwrap();
            assert!(!revoked.is_cancelled());
            assert_route_held(h);
            Self(stream)
        })
        .await
    }

    async fn resolve(&mut self) {
        bounded(self.0.write_all(b"r")).await.unwrap();
    }

    async fn cleanup_started(&mut self) {
        // The fixture sends this only from the SDK-owned finish_call, after
        // Resolve has dropped and Call::cancelled has actually fired.
        assert_eq!(bounded(self.0.read_u8()).await.unwrap(), b'c');
    }

    async fn drain(mut self) {
        bounded(async {
            self.0.write_all(b"d").await.unwrap();
            let mut end = [0];
            assert_eq!(self.0.read(&mut end).await.unwrap(), 0);
        })
        .await;
    }
}

fn assert_route_held(h: &Harness) {
    let status = h.routes.status().borrow().clone();
    assert_eq!((status.active_leases, status.queued_leases), (1, 0));
}

async fn assert_pending<T>(task: &mut tokio::task::JoinHandle<T>) {
    // The socket gate establishes ordering. This short observation window only
    // checks that completion cannot escape while real cleanup remains held.
    assert!(
        tokio::time::timeout(Duration::from_millis(50), task)
            .await
            .is_err()
    );
}

fn assert_no_secret(bytes: &[u8]) {
    let visible = String::from_utf8_lossy(bytes);
    for forbidden in [
        "synthetic-account-query-secret",
        "credentials",
        "context_json",
    ] {
        assert!(!visible.contains(forbidden));
    }
}

async fn assert_no_ingest(h: &Harness) {
    assert!(
        h.ingest
            .jobs()
            .list("trove", "", 1)
            .await
            .unwrap()
            .is_empty()
    );
    let jobs = h
        .management
        .jobs(api::JobPage {
            limit: 1,
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(jobs.jobs.is_empty());
    for kind in ["source", "association"] {
        let records = h
            .management
            .store
            .list(api::Page {
                kind: kind.into(),
                limit: 1,
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(records.records.is_empty());
    }
}

fn assert_receipt(receipt: &AccountQueryReceipt, input: &ResolveAccount) {
    assert_eq!(receipt.command_id, input.command_id);
    assert_eq!(receipt.account_revision, 1);
    assert_eq!(receipt.credential_revision, 1);
    assert_eq!(receipt.provider_id, input.provider_id);
    assert_eq!(receipt.artifact, input.expected_artifact);
    assert_eq!(receipt.target, query_target());
    assert_no_secret(
        &serde_json::to_vec(&api::AccountQueryReceipt::from(receipt.clone())).unwrap(),
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ready_account_resolve_uses_full_route_and_private_context_without_ingest() {
    let h = Harness::open().await;
    let account = ready_account(&h, "management-fixture").await;
    let input = input(&account);
    let before = h
        .management
        .store
        .changes(api::ChangesRequest {
            limit: 100,
            ..Default::default()
        })
        .await
        .unwrap();
    // A read-only query must work when weft-ingest no longer admits any work.
    h.ingest.close().await.unwrap();
    let mut query = spawn_query(&h, input.clone());
    let mut gate = QueryGate::accept(&h, &input).await;
    gate.resolve().await;
    gate.cleanup_started().await;
    assert_route_held(&h);
    assert_pending(&mut query).await;
    gate.drain().await;
    let receipt = bounded(query).await.unwrap().unwrap();
    assert_receipt(&receipt, &input);
    support::route_counts(&h, 0, 0).await;
    assert_no_ingest(&h).await;
    let after = h
        .management
        .store
        .changes(api::ChangesRequest {
            limit: 100,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(after, before);
    assert_no_secret(&serde_json::to_vec(&after).unwrap());
    assert!(h.finish().await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn connect_resolve_returns_the_complete_sdk_target_projection() {
    let h = Harness::open().await;
    let account = ready_account(&h, "management-fixture").await;
    let input = input(&account);
    let request = wire(&input);
    let client = rpc::connect(&h.socket).await.unwrap();
    let query = tokio::spawn(async move {
        client
            .resolve_account(request)
            .await
            .map(|r| r.into_owned())
    });
    let mut gate = QueryGate::accept(&h, &input).await;
    gate.resolve().await;
    gate.cleanup_started().await;
    gate.drain().await;
    let receipt = bounded(query).await.unwrap().unwrap();
    assert_eq!(receipt.command_id, input.command_id.to_string());
    assert_eq!(receipt.account_revision, 1);
    assert_eq!(receipt.credential_revision, 1);
    assert_eq!(receipt.provider_id, input.provider_id);
    assert_eq!(receipt.artifact, input.expected_artifact);
    let expected = query_target();
    let target = receipt.target.as_option().unwrap();
    assert_eq!(target.id, expected.id);
    assert_eq!(target.display_name, expected.display_name);
    assert_eq!(target.version, expected.version);
    assert_eq!(target.directory, expected.directory);
    assert_eq!(target.size, expected.size);
    assert_eq!(target.metadata, expected.metadata);
    assert_no_secret(&serde_json::to_vec(&receipt).unwrap());
    support::route_counts(&h, 0, 0).await;
    assert_no_ingest(&h).await;
    assert!(h.finish().await.is_none());
}

async fn conflict_credentials(h: &Harness, account: &api::Account) {
    let key = PrivateKey {
        scope: AccountPrivateScope {
            space: weft_storage::items::ItemSpaceKey {
                app_id: "trove".into(),
                workspace_id: "accounts".into(),
            },
            account_id: account.id.clone(),
        },
        resource: "credentials".into(),
    };
    let tx = h.platform.connection().begin().await.unwrap();
    weft_storage::lock_file_lifecycle(&tx).await.unwrap();
    let local = private_read_in(&tx, &key).await.unwrap();
    let dot = Dot {
        writer: if local.state.clock[0].writer == 1 {
            2
        } else {
            1
        },
        counter: 1,
    };
    // Merge a real concurrent private-data candidate, without fabricating the
    // product's Conflict projection or changing its persistent schema.
    let remote = PrivateState {
        key,
        binding: local.state.binding,
        clock: vec![dot],
        delete_clock: vec![],
        candidates: vec![Candidate {
            dot,
            delete_clock_seen: vec![],
            payload: br#"{"credentials":{"token":"synthetic-remote-query-secret"}}"#.to_vec(),
        }],
    };
    let merged = private_merge_in(&tx, &remote).await.unwrap();
    assert_eq!(merged.phase, PrivatePhase::Conflict);
    tx.commit().await.unwrap();
    let state = h
        .management
        .store
        .credential_state(&account.id)
        .await
        .unwrap();
    assert_eq!(state.phase, api::CredentialPhase::Conflict);
    assert!(!state.present);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn artifact_provider_and_credential_conflicts_reject_before_sdk_resolve() {
    let h = Harness::open().await;
    let account = ready_account(&h, "management-fixture").await;
    let mut artifact = input(&account);
    artifact.expected_artifact = "other-artifact".into();
    let first = bounded(h.management.resolve_account(artifact))
        .await
        .unwrap_err();
    assert!(matches!(first.cause, Error::Conflict));
    let other = ready_account(&h, "other-provider").await;
    let provider = bounded(h.management.resolve_account(input(&other)))
        .await
        .unwrap_err();
    assert!(matches!(provider.cause, Error::Conflict));
    conflict_credentials(&h, &account).await;
    let credential = bounded(h.management.resolve_account(input(&account)))
        .await
        .unwrap_err();
    assert!(matches!(
        credential.cause,
        Error::CredentialUnavailable(CredentialUnavailable::Conflict)
    ));
    assert_eq!(
        credential.connect_error().code,
        ErrorCode::FailedPrecondition
    );
    assert!(h.events.accept().now_or_never().is_none());
    support::route_counts(&h, 0, 0).await;
    assert_no_ingest(&h).await;
    assert_eq!(h.finish().await, Some(first.id));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn account_or_credential_revision_change_during_resolve_rejects_the_result() {
    for change_account in [false, true] {
        let h = Harness::open().await;
        let mut account = ready_account(&h, "management-fixture").await;
        let input = input(&account);
        let mut query = spawn_query(&h, input.clone());
        let mut gate = QueryGate::accept(&h, &input).await;
        if change_account {
            account.label = "Changed while Resolve was held".into();
            let changed = h
                .management
                .store
                .mutate(account_mutation(&account, 1))
                .await
                .unwrap();
            assert_eq!(changed.record.revision, 2);
        } else {
            let changed = h
                .management
                .store
                .put_credential(
                    &account.id,
                    1,
                    br#"{"version":1,"credentials":{"token":"synthetic-new-query-secret"}}"#
                        .to_vec(),
                    &id(),
                )
                .await
                .unwrap();
            assert_eq!(changed.revision, 2);
        }
        gate.resolve().await;
        gate.cleanup_started().await;
        assert_route_held(&h);
        assert_pending(&mut query).await;
        gate.drain().await;
        let error = bounded(query).await.unwrap().unwrap_err();
        assert!(matches!(error.cause, Error::Conflict));
        assert_eq!(error.connect_error().code, ErrorCode::Aborted);
        support::route_counts(&h, 0, 0).await;
        assert_no_ingest(&h).await;
        assert_eq!(h.finish().await, Some(error.id));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancel_rpc_and_close_wait_for_actual_sdk_cleanup_and_keep_the_route() {
    let h = Harness::open().await;
    let account = ready_account(&h, "management-fixture").await;
    let input = input(&account);
    let mut query = spawn_query(&h, input.clone());
    let mut gate = QueryGate::accept(&h, &input).await;
    let client = rpc::connect(&h.socket).await.unwrap();
    let command_id = input.command_id;
    let mut cancel = tokio::spawn(async move {
        client
            .cancel_account_query(api::AccountQueryId {
                command_id: command_id.to_string(),
                ..Default::default()
            })
            .await
            .map(|r| r.into_owned())
    });
    // Resolve is never released: only actual cancellation can enter cleanup.
    gate.cleanup_started().await;
    let management = h.management.clone();
    let mut close = tokio::spawn(async move { management.close().await });
    assert_pending(&mut cancel).await;
    assert_pending(&mut query).await;
    assert_pending(&mut close).await;
    assert_route_held(&h);
    gate.drain().await;
    let error = bounded(query).await.unwrap().unwrap_err();
    assert_eq!(error.connect_error().code, ErrorCode::Canceled);
    let cancelled = bounded(cancel).await.unwrap().unwrap_err();
    assert_eq!(cancelled.code, ErrorCode::Canceled);
    assert!(
        cancelled
            .message
            .as_deref()
            .is_some_and(|message| message.contains(&error.id))
    );
    assert_eq!(bounded(close).await.unwrap().unwrap_err().id, error.id);
    assert_eq!(
        bounded(h.management.cancel_account_query(command_id))
            .await
            .unwrap_err()
            .id,
        error.id
    );
    support::route_counts(&h, 0, 0).await;
    assert_no_ingest(&h).await;
    assert_eq!(h.finish().await, Some(error.id));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn management_close_itself_cancels_resolve_and_drains_before_releasing_route() {
    let h = Harness::open().await;
    let account = ready_account(&h, "management-fixture").await;
    let input = input(&account);
    let mut query = spawn_query(&h, input.clone());
    let mut gate = QueryGate::accept(&h, &input).await;
    let management = h.management.clone();
    let mut close = tokio::spawn(async move { management.close().await });
    gate.cleanup_started().await;
    assert_pending(&mut query).await;
    assert_pending(&mut close).await;
    assert_route_held(&h);
    gate.drain().await;
    let error = bounded(query).await.unwrap().unwrap_err();
    assert_eq!(error.connect_error().code, ErrorCode::Canceled);
    assert_eq!(bounded(close).await.unwrap().unwrap_err().id, error.id);
    support::route_counts(&h, 0, 0).await;
    assert_no_ingest(&h).await;
    assert_eq!(h.finish().await, Some(error.id));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropping_the_resolve_observer_keeps_owned_work_and_allows_reattachment() {
    let h = Harness::open().await;
    let account = ready_account(&h, "management-fixture").await;
    let input = input(&account);
    let mut observer = Box::pin(h.management.resolve_account(input.clone()));
    let mut gate = tokio::select! {
        result = &mut observer => panic!("query completed before its gate: {result:?}"),
        gate = QueryGate::accept(&h, &input) => gate,
    };
    drop(observer);
    let mut reattached = spawn_query(&h, input.clone());
    gate.resolve().await;
    gate.cleanup_started().await;
    assert_route_held(&h);
    assert_pending(&mut reattached).await;
    gate.drain().await;
    let receipt = bounded(reattached).await.unwrap().unwrap();
    assert_receipt(&receipt, &input);
    assert_eq!(
        bounded(h.management.resolve_account(input)).await.unwrap(),
        receipt
    );
    assert!(h.events.accept().now_or_never().is_none());
    support::route_counts(&h, 0, 0).await;
    assert_no_ingest(&h).await;
    assert!(h.finish().await.is_none());
}
