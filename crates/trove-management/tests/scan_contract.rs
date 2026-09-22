#![cfg(unix)]
mod scan_support;
use scan_support::*;
use tokio::io::AsyncWriteExt;
use trove_management::{
    api, rpc,
    scan::{ScanDetails, ScanState},
};
use weft_plugin_sdk::{CancellationToken, Server};
use weft_storage::jobs::JobRecord;

#[test]
#[ignore = "original UDS plugin child entrypoint, not a standalone acceptance test"]
fn scan_fixture_plugin() {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let socket =
                tokio::net::UnixListener::bind(std::env::var_os("WEFT_PLUGIN_SOCKET").unwrap())
                    .unwrap();
            Server::new(Provider::default())
                .unwrap()
                .serve(socket, CancellationToken::new())
                .await
                .unwrap();
        });
}

// Keep the original event's 15-second gate while exposing a publication
// failure that would otherwise be hidden behind that gate's timeout.
async fn read_event(
    h: &Harness,
    execution: &trove_management::ScanExecution,
) -> tokio::net::UnixStream {
    tokio::select! { biased;
        event = h.event(b'r') => event,
        result = execution.wait() => {
            let routes = h.routes.status().borrow().clone();
            panic!("scan finished before its required Read event: {result:?}; routes: {routes:?}");
        },
    }
}

// Compaction has its own owned completion notification after the run's.
// Surface an early scan result while awaiting this notification.
async fn compaction_event(
    reached: &tokio::sync::Semaphore,
    execution: &trove_management::ScanExecution,
) {
    tokio::select! { biased;
        permit = reached.acquire() => permit.unwrap().forget(),
        result = execution.wait() => panic!("scan finished before its required compaction event: {result:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn original_management_uds_prepare_has_no_p12_and_commit_saves_complete_tree_before_head() {
    let h = Harness::open().await;
    let request = h.request().await;
    let id = request.command_id;
    let scope = request.heads[0].scope_id;
    let client = rpc::connect(&h.socket).await.unwrap();
    let prepared = client
        .prepare_scan(wire_request(request.clone(), "blocked_read"))
        .await
        .unwrap()
        .into_owned();
    assert_eq!(prepared.state.to_i32(), 2);
    assert!(
        h.ingest
            .jobs()
            .list("trove", "", 128)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        h.management.store.checkpoint(scope).await.unwrap().revision,
        0
    );
    let commit = h
        .management
        .commit_scan(id, options("blocked_read"))
        .await
        .unwrap();
    let mut event = read_event(&h, &commit).await;
    assert_eq!(
        h.management.get_scan(id).await.unwrap().state,
        ScanState::Publishing
    );
    assert_eq!(
        h.management.store.checkpoint(scope).await.unwrap().revision,
        0
    );
    assert!(h.routes.status().borrow().active_leases > 0);
    drop(commit);
    event.write_all(&[1]).await.unwrap();
    let done = h.management.wait_scan(id).await.unwrap();
    assert_eq!(done.state, ScanState::Committed);
    assert_eq!(done.outcomes, 1);
    assert_eq!(
        h.management.store.checkpoint(scope).await.unwrap().revision,
        1
    );
    let jobs = h.ingest.jobs().list("trove", "", 128).await.unwrap();
    assert_eq!(jobs.len(), 1);
    let JobRecord::Compacted(proof) = &jobs[0] else {
        panic!("scan must save all original proofs before compact")
    };
    assert_eq!(proof.targets, 3);
    assert_eq!(proof.published_files, 2);
    assert_eq!(proof.published_bytes, 2 * CONTENT.len() as u64);
    let repeated = h
        .management
        .commit_scan(id, options("blocked_read"))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(repeated, done);
    assert_eq!(
        h.ingest.jobs().list("trove", "", 128).await.unwrap().len(),
        1
    );
    let archived = h
        .management
        .archive_scan(id)
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(archived.details, ScanDetails::Archived);
    assert_eq!(archived.committed_heads, done.committed_heads);
    let got = client
        .get_scan(api::ScanId {
            command_id: id.to_string(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(got.details.to_i32(), 3);
    drop(client);
    assert!(h.finish().await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn original_action_owned_finish_keeps_one_first_failure_for_wait_cancel_and_close() {
    let h = Harness::open().await;
    let request = h.request().await;
    let id = request.command_id;
    let execution = h
        .management
        .prepare_scan(request, options("owned_error"))
        .await
        .unwrap();
    let mut event = h.event(b'f').await;
    let mut wait = Box::pin(execution.wait());
    assert!(futures::poll!(wait.as_mut()).is_pending());
    event.write_all(&[1]).await.unwrap();
    let failure = wait.await.unwrap_err();
    // The original RPC and finish causes remain typed through the SDK carrier.
    let trove_management::Error::IntegrationCall(call) = &failure.cause else {
        panic!("scan must retain the SDK call error");
    };
    let trove_integration_sdk::CallFailure::Transport(weft_plugin_host::Error::CallCleanup {
        cause,
        cleanup,
    }) = &call.source
    else {
        panic!("both original Host causes must be retained");
    };
    assert!(matches!(cause.as_ref(), weft_plugin_host::Error::Rpc(error)
        if error.code == connectrpc::ErrorCode::Unauthenticated));
    assert!(
        matches!(cleanup.as_ref(), weft_plugin_host::Error::Rpc(error)
        if error.code == connectrpc::ErrorCode::Internal)
    );
    assert_eq!(
        failure.connect_error().code,
        connectrpc::ErrorCode::Unauthenticated
    );
    let repeated = execution.wait().await.unwrap_err();
    let trove_management::Error::IntegrationCall(repeated_call) = &repeated.cause else {
        panic!("repeated wait must retain the same SDK correlation");
    };
    assert!(std::sync::Arc::ptr_eq(call, repeated_call));
    assert_eq!(h.management.wait_scan(id).await.unwrap_err().id, failure.id);
    assert_eq!(
        h.management.get_scan(id).await.unwrap().state,
        ScanState::Interrupted
    );
    assert_eq!(
        h.management.cancel_scan(id).await.unwrap_err().id,
        failure.id
    );
    assert_eq!(h.management.wait_scan(id).await.unwrap_err().id, failure.id);
    assert_eq!(
        h.management.get_scan(id).await.unwrap().state,
        ScanState::Cancelled
    );
    assert_eq!(h.management.close().await.unwrap_err().id, failure.id);
    assert_eq!(
        h.finish_with_host_cleanup(true).await.as_deref(),
        Some(failure.id.as_str())
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn product_close_joins_p12_read_and_releases_route_without_advancing_head() {
    let h = Harness::open().await;
    let request = h.request().await;
    let id = request.command_id;
    let scope = request.heads[0].scope_id;
    h.management
        .prepare_scan(request, options("blocked_read"))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    let execution = h
        .management
        .commit_scan(id, options("blocked_read"))
        .await
        .unwrap();
    let _event = read_event(&h, &execution).await;
    let failure = h.management.close().await.unwrap_err();
    assert_eq!(execution.wait().await.unwrap_err().id, failure.id);
    assert_eq!(
        h.management.store.checkpoint(scope).await.unwrap().revision,
        0
    );
    assert_eq!(
        h.management.get_scan(id).await.unwrap().state,
        ScanState::Prepared
    );
    assert_eq!(h.routes.status().borrow().active_leases, 0);
    assert_eq!(h.finish().await.as_deref(), Some(failure.id.as_str()));
}

async fn published_before_product_commit(database: Option<String>) {
    use std::sync::Arc;
    use trove_integration_protocol as p;
    let reached = Arc::new(tokio::sync::Semaphore::new(0));
    let released = Arc::new(tokio::sync::Semaphore::new(0));
    let observed = reached.clone();
    let release = released.clone();
    let completion: weft_ingest::CompletionObserver = Arc::new(move || {
        let observed = observed.clone();
        let release = release.clone();
        Box::pin(async move {
            observed.add_permits(1);
            release.acquire().await.unwrap().forget();
            Ok(())
        })
    });
    let h = Harness::with_completion(database, Some(completion)).await;
    let request = h.request().await;
    let id = request.command_id;
    let scope = request.heads[0].scope_id;
    h.management
        .prepare_scan(request.clone(), options("publish"))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    let publishing = h
        .management
        .commit_scan(id, options("publish"))
        .await
        .unwrap();
    reached.acquire().await.unwrap().forget();
    let original = h.ingest.jobs().list("trove", "", 128).await.unwrap();
    let JobRecord::Full(full) = &original[0] else {
        panic!("original proof must still exist")
    };
    if full.state != weft_storage::jobs::JobState::Completed {
        let routes_before = h.routes.status().borrow().clone();
        // The observer also receives failed runs. Release its original gate
        // before joining, so the assertion can report the typed owned result.
        released.add_permits(1);
        let result = publishing.wait().await;
        let routes_after = h.routes.status().borrow().clone();
        eprintln!(
            "P12 completion state={:?}, failure={:?}; execution={result:?}; routes_before={routes_before:?}; routes_after={routes_after:?}",
            full.state, full.failure,
        );
    }
    assert_eq!(full.state, weft_storage::jobs::JobState::Completed);
    assert_eq!(full.targets, 3);
    assert_eq!(
        h.management.store.checkpoint(scope).await.unwrap().revision,
        0
    );
    assert_eq!(h.management.get_scan(id).await.unwrap().outcomes, 0);
    assert!(
        h.routes.status().borrow().active_leases > 0,
        "route must survive the P12 completion observer"
    );
    let mut source = h
        .management
        .store
        .get(api::Key {
            kind: "source".into(),
            id: request.execution.binding.source.id.to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
    let Some(api::record::Value::Source(value)) = &mut source.value else {
        unreachable!()
    };
    value.label = "changed after P12 committed".into();
    h.management
        .store
        .mutate(api::Mutation {
            command_id: uuid::Uuid::new_v4().to_string(),
            expected_revision: 1,
            record: Some(source).into(),
            ..Default::default()
        })
        .await
        .unwrap();
    released.add_permits(1);
    compaction_event(&reached, &publishing).await;
    released.add_permits(1);
    let failure = publishing.wait().await.unwrap_err();
    assert_eq!(
        h.management.store.checkpoint(scope).await.unwrap().revision,
        0
    );
    assert_eq!(
        h.management.get_scan(id).await.unwrap().state,
        ScanState::Prepared
    );
    let JobRecord::Compacted(proof) = h.ingest.jobs().query(&full.request.key).await.unwrap()
    else {
        panic!("exact target proofs precede compaction and the rejected product CAS")
    };
    assert_eq!(proof.targets, 3);
    assert_eq!(proof.published_files, 2);
    let retry = h
        .management
        .commit_scan(id, options("publish"))
        .await
        .unwrap()
        .wait()
        .await;
    assert!(retry.is_err());
    assert_eq!(
        h.ingest.jobs().list("trove", "", 128).await.unwrap().len(),
        1
    );
    let mut next = request.clone();
    next.command_id = uuid::Uuid::new_v4();
    next.execution.binding.source.revision = 2;
    let scope_digest = p::binding_digest(&next.execution.binding).unwrap();
    next.execution.source = p::StatePart::new(
        next.execution.source.format.clone(),
        scope_digest,
        next.execution.source.bytes.clone(),
    )
    .unwrap();
    next.execution.selection = p::StatePart::new(
        next.execution.selection.format.clone(),
        scope_digest,
        next.execution.selection.bytes.clone(),
    )
    .unwrap();
    h.management
        .prepare_scan(next.clone(), options("publish"))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    let second = h
        .management
        .commit_scan(next.command_id, options("publish"))
        .await
        .unwrap();
    reached.acquire().await.unwrap().forget();
    released.add_permits(1);
    compaction_event(&reached, &second).await;
    released.add_permits(1);
    assert_eq!(second.wait().await.unwrap().state, ScanState::Committed);
    let jobs = h.ingest.jobs().list("trove", "", 128).await.unwrap();
    assert_eq!(jobs.len(), 2);
    for job in jobs {
        let JobRecord::Compacted(receipt) = job else {
            unreachable!()
        };
        assert_eq!(receipt.root_item_id, proof.root_item_id);
        assert_eq!(receipt.root_object_revision, proof.root_object_revision);
    }
    assert_eq!(h.finish().await.as_deref(), Some(failure.id.as_str()));
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sqlite_p12_completed_before_product_cas_saves_proofs_and_reuses_stable_objects() {
    published_before_product_commit(None).await;
}
#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires a new isolated PostgreSQL database from the central queue"]
async fn postgres_p12_completed_before_product_cas_saves_proofs_and_reuses_stable_objects() {
    let url = std::env::var("TROVE_TEST_DATABASE_URL").expect("isolated database URL");
    weft_storage::Store::migrate(&url).await.unwrap();
    published_before_product_commit(Some(url)).await;
}
