#![cfg(unix)]

mod account_job_route_support;
#[allow(dead_code)]
mod support;

use account_job_route_support::*;
use futures::FutureExt;
use support::{Harness, route_counts};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use trove_management::{Error, api};
use weft_core::routes::RouteError;

#[test]
#[ignore = "SDK fixture subprocess entrypoint"]
fn fixture_plugin() {
    serve(TypedProvider);
}

#[test]
#[ignore = "SDK fixture subprocess entrypoint"]
fn account_plugin() {
    serve(AccountProvider::new());
}

#[test]
#[ignore = "SDK fixture subprocess entrypoint"]
fn local_plugin() {
    serve(LocalProvider);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ordinary_account_job_binds_route_to_claim_and_waits_for_release() {
    let gate = CompletionGate::new(false);
    let h = Harness::database_with_completion(None, Some(gate.observer())).await;
    register(&h, PROVIDER, "account_plugin", "complete").await;
    let account = account(&h, credentials()).await;
    let command = submit(&h, PROVIDER, TARGET).await;
    // Dropping the caller leaves the original accepted execution owned.
    drop(h.management.start(start(&command, &account)).await.unwrap());
    // weft-ingest resolves the uninspected root, then revalidates it before download.
    let (root, _) = observe(&h, &command, "resolve", 1).await;
    let (resolve, _) = observe(&h, &command, "resolve", 1).await;
    let (read, _) = observe(&h, &command, "read", 1).await;
    assert_eq!(root.route, resolve.route);
    assert_eq!(resolve.route, read.route);
    assert_ne!(root.invocation.lease_id, resolve.invocation.lease_id);
    assert_ne!(root.invocation.lease_id, read.invocation.lease_id);
    assert_ne!(resolve.invocation.lease_id, read.invocation.lease_id);
    let revoked = h
        .routes
        .watch_lease(resolve.route.lease_id.clone())
        .await
        .unwrap();
    assert!(!revoked.is_cancelled());
    // The observer is reached after CAS/SQL completion but before RunHandle joins.
    gate.without_observer().await;
    let job = h.management.job(&command).await.unwrap();
    assert_eq!(job.state, "completed");
    assert_eq!(
        (job.targets, job.published_files, job.published_bytes),
        (1, 1, CONTENT.len() as u64)
    );
    assert!(h.management.wait(&command).now_or_never().is_none());
    route_counts(&h, 1, 0).await;
    let snapshot = h
        .ingest
        .jobs()
        .query(&key(&command))
        .await
        .unwrap()
        .into_full()
        .unwrap();
    assert_eq!(snapshot.attempt, resolve.route.attempt);
    assert_eq!(snapshot.request.source, TARGET);
    assert!(snapshot.request.expected_root.is_none());
    gate.release();
    assert_eq!(bounded(h.management.wait(&command)).await.unwrap(), job);
    route_counts(&h, 0, 0).await;
    assert!(revoked.is_cancelled());
    assert!(matches!(
        h.routes.watch_lease(resolve.route.lease_id).await,
        Err(RouteError::Unavailable)
    ));
    let target = h
        .ingest
        .jobs()
        .targets(&key(&command), "", 2)
        .await
        .unwrap()
        .remove(0);
    let hash = target.intent.unwrap().file.unwrap().hash;
    assert_eq!(
        tokio::fs::read(h.files.ready_path(&hash).await.unwrap())
            .await
            .unwrap(),
        CONTENT
    );
    assert_eq!(h.finish().await, None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancel_close_and_revocation_join_provider_cleanup_and_ingest_before_release() {
    for action in ["cancel", "close", "revoke"] {
        let gate = CompletionGate::new(false);
        let h = Harness::database_with_completion(None, Some(gate.observer())).await;
        register(&h, PROVIDER, "account_plugin", "blocked").await;
        let account = account(&h, credentials()).await;
        let command = submit(&h, PROVIDER, TARGET).await;
        let execution = h.management.start(start(&command, &account)).await.unwrap();
        // Keep both actual Resolve calls; accepting arbitrary extra events
        // would hide changes to the ordinary file pipeline.
        let (root, _) = observe(&h, &command, "resolve", 1).await;
        let (resolve, _) = observe(&h, &command, "resolve", 1).await;
        let (read, mut cleanup) = observe(&h, &command, "read", 1).await;
        assert_eq!(root.route, resolve.route);
        assert_eq!(resolve.route, read.route);
        assert_ne!(root.invocation.lease_id, resolve.invocation.lease_id);
        assert_ne!(root.invocation.lease_id, read.invocation.lease_id);
        assert_ne!(resolve.invocation.lease_id, read.invocation.lease_id);
        route_counts(&h, 1, 0).await;
        let (management, routes, stop_command) =
            (h.management.clone(), h.routes.clone(), command.clone());
        let mut stopping = tokio::spawn(async move {
            match action {
                "cancel" => {
                    assert_eq!(
                        management.cancel(&stop_command).await.unwrap().state,
                        "cancelled"
                    );
                }
                "close" => management.close().await.unwrap(),
                "revoke" => routes.set_enabled("direct".into(), false).await.unwrap(),
                _ => unreachable!(),
            }
        });
        // Only the SDK's actual finish_call writes this, after cancellation.
        assert_eq!(bounded(cleanup.read_u8()).await.unwrap(), b'c');
        assert!(execution.wait().now_or_never().is_none());
        assert!(h.management.wait(&command).now_or_never().is_none());
        if action != "revoke" {
            assert!((&mut stopping).now_or_never().is_none());
            retained_after_actor_sweep(&h, &read.route.lease_id).await;
        }
        bounded(cleanup.write_all(b"d")).await.unwrap();
        assert_eq!(
            bounded(cleanup.read_u8()).await.unwrap_err().kind(),
            std::io::ErrorKind::UnexpectedEof
        );
        gate.wait(&execution).await;
        assert!(execution.wait().now_or_never().is_none());
        if action != "revoke" {
            retained_after_actor_sweep(&h, &read.route.lease_id).await;
        }
        gate.release();
        bounded(stopping).await.unwrap();
        let result = bounded(execution.wait()).await;
        let failure = if action == "revoke" {
            let failure = result.unwrap_err();
            assert!(matches!(failure.cause, Error::Route(RouteError::Cancelled)));
            Some(failure.id)
        } else {
            assert_eq!(
                result.unwrap().state,
                if action == "cancel" {
                    "cancelled"
                } else {
                    "paused"
                }
            );
            None
        };
        route_counts(&h, 0, 0).await;
        assert!(matches!(
            bounded(h.routes.watch_lease(read.route.lease_id)).await,
            Err(RouteError::Unavailable)
        ));
        assert_eq!(h.finish().await, failure);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn preparation_capacity_keeps_typed_primary_completion_failure_and_release() {
    let gate = CompletionGate::new(true);
    let h = Harness::database_with_completion(None, Some(gate.observer())).await;
    register(&h, PROVIDER, "account_plugin", "complete").await;
    let mut payload = credentials();
    payload["padding"] = serde_json::Value::String(String::new());
    let remaining = 65536 - serde_json::to_vec(&payload).unwrap().len();
    payload["padding"] = serde_json::Value::String("p".repeat(remaining));
    assert_eq!(serde_json::to_vec(&payload).unwrap().len(), 65536);
    let account = account(&h, payload).await;
    let command = submit(&h, PROVIDER, TARGET).await;
    let execution = h.management.start(start(&command, &account)).await.unwrap();
    gate.wait(&execution).await;
    assert!(
        h.events.accept().now_or_never().is_none(),
        "encoding failure must never call the provider"
    );
    route_counts(&h, 1, 0).await;
    assert!(execution.wait().now_or_never().is_none());
    gate.release();
    let failure = bounded(execution.wait()).await.unwrap_err();
    assert_eq!(
        failure.connect_error().code,
        connectrpc::ErrorCode::ResourceExhausted
    );
    assert!(matches!(&failure.cause, Error::Cleanup { cause, cleanup }
        if matches!(cause.as_ref(), Error::Capacity)
        && matches!(cleanup.as_ref(), Error::Ingest(weft_ingest::Error::Completion(_)))));
    route_counts(&h, 0, 0).await;
    assert_eq!(h.finish().await, Some(failure.id));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn current_provider_dto_and_anonymous_local_root_dispatch_remain_intact() {
    let h = Harness::open().await;
    let command = submit(&h, "management-fixture", "ordinary").await;
    let ordinary = h.management.start(support::start(&command)).await.unwrap();
    assert_eq!(
        bounded(ordinary.wait()).await.unwrap().published_bytes,
        support::CONTENT.len() as u64
    );
    route_counts(&h, 0, 0).await;
    register(&h, "weft.local-import", "local_plugin", "complete").await;
    tokio::fs::write(h.root.path().join("fixture.bin"), CONTENT)
        .await
        .unwrap();
    h.routes.set_enabled("direct".into(), false).await.unwrap();
    let command = submit(&h, "weft.local-import", "fixture.bin").await;
    let request = api::Start {
        route: Some(api::RouteChoice {
            selection: Some(api::route_choice::Selection::Local(true)),
            ..Default::default()
        })
        .into(),
        context_json: serde_json::to_vec(&serde_json::json!({"root":h.root.path()})).unwrap(),
        ..support::start(&command)
    };
    let execution = h.management.start(request).await.unwrap();
    let job = bounded(execution.wait()).await.unwrap();
    assert_eq!(
        (job.state.as_str(), job.published_files, job.published_bytes),
        ("completed", 1, CONTENT.len() as u64)
    );
    route_counts(&h, 0, 0).await;
    let target = h
        .ingest
        .jobs()
        .targets(&key(&command), "", 2)
        .await
        .unwrap()
        .remove(0);
    let hash = target.intent.unwrap().file.unwrap().hash;
    assert_eq!(
        tokio::fs::read(h.files.ready_path(&hash).await.unwrap())
            .await
            .unwrap(),
        CONTENT
    );
    assert_eq!(h.finish().await, None);
}
