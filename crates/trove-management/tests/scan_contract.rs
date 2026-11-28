#![cfg(unix)]
mod scan_support;
use scan_support::*;
use tokio::io::AsyncWriteExt;
use trove_management::{
    api, rpc,
    scan::{self, ScanDetails, ScanState},
};
use weft_ingest::jobs::{JobRecord, JobSnapshot, JobState};
use weft_plugin_sdk::{CancellationToken, Server};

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

fn publication_query(id: uuid::Uuid, targets: Option<(&str, u32)>) -> api::ScanPublicationQuery {
    api::ScanPublicationQuery {
        command_id: id.to_string(),
        record_ordinal: 0,
        targets: targets
            .map(|(after, limit)| api::ScanPublicationTargetPage {
                after: after.into(),
                limit,
                ..Default::default()
            })
            .into(),
        ..Default::default()
    }
}

async fn publication(
    client: &rpc::UnixClient,
    id: uuid::Uuid,
    targets: Option<(&str, u32)>,
) -> api::ScanPublication {
    client
        .get_scan_publication(publication_query(id, targets))
        .await
        .unwrap()
        .into_owned()
}

#[derive(Debug, PartialEq)]
struct PublicationState {
    scan: scan::Scan,
    jobs: Vec<JobRecord>,
    heads: Vec<scan::Checkpoint>,
    objects: Vec<scan::SourceObject>,
}

async fn publication_state(
    h: &Harness,
    request: &scan::PrepareScan,
    publication_scope: &str,
) -> PublicationState {
    let mut heads = Vec::new();
    for head in &request.heads {
        heads.push(h.management.store.checkpoint(head.scope_id).await.unwrap());
    }
    PublicationState {
        scan: h.management.get_scan(request.command_id).await.unwrap(),
        jobs: h.ingest.jobs().list("trove", "", 128).await.unwrap(),
        heads,
        objects: h
            .management
            .store
            .source_objects(
                request.execution.binding.source.id,
                publication_scope,
                "",
                128,
            )
            .await
            .unwrap(),
    }
}

// Call only at the completion gate or after joining the failed execution.
// This freezes the fixture's writers, not the RPC's live keyset semantics.
async fn assert_full_publication_queries(
    h: &Harness,
    client: &rpc::UnixClient,
    request: &scan::PrepareScan,
    full: &JobSnapshot,
) -> api::ScanPublication {
    let id = request.command_id;
    let before = publication_state(h, request, &full.request.publication_scope).await;
    let original = publication(client, id, None).await;
    assert_eq!(
        original.scan.as_option(),
        Some(&api::ScanReceipt::try_from(before.scan.clone()).unwrap())
    );
    assert_eq!(original.record_ordinal, 0);
    assert_eq!(
        original.request.as_option(),
        Some(&api::PublicationSubmitJob::from(full.request.clone()))
    );
    assert_eq!(
        original.request_digest.as_deref(),
        Some(full.request_digest.as_str())
    );
    assert!(original.submission_recorded);
    assert_eq!(
        original.job.as_option(),
        Some(&api::PublicationJobRecord::from(JobRecord::Full(Box::new(
            full.clone()
        ))))
    );
    assert!(original.targets.is_unset());
    let targets = h
        .ingest
        .jobs()
        .targets(&full.request.key, "", 128)
        .await
        .unwrap();
    assert_eq!(targets.len() as u64, full.targets);
    assert_eq!(targets.len(), 3);
    let expected = targets
        .iter()
        .map(|target| api::ScanPublicationTarget {
            key: target.key.clone(),
            size: target.source.size,
            staged_bytes: target.staged_bytes,
            directory: target.source.directory,
            enumerated: target.enumerated,
            sealed: target.sealed,
            has_intent: target.intent.is_some(),
            published: target.publication.is_some(),
            ..Default::default()
        })
        .collect::<Vec<_>>();
    let mut maximum = publication(client, id, Some(("", 128))).await;
    assert_eq!(maximum.targets.as_option().unwrap().targets, expected);
    maximum.targets = None.into();
    assert_eq!(maximum, original);
    let mut after = String::new();
    for chunk in expected.chunks(2) {
        let mut page = publication(client, id, Some((&after, 2))).await;
        assert_eq!(page.targets.as_option().unwrap().targets, chunk);
        for target in chunk {
            assert!(target.key > after);
            after = target.key.clone();
        }
        page.targets = None.into();
        assert_eq!(page, original);
    }
    let mut end = publication(client, id, Some((&after, 2))).await;
    assert!(end.targets.as_option().unwrap().targets.is_empty());
    end.targets = None.into();
    assert_eq!(end, original);
    assert_eq!(
        publication_state(h, request, &full.request.publication_scope).await,
        before
    );
    assert_eq!(
        h.ingest
            .jobs()
            .targets(&full.request.key, "", 128)
            .await
            .unwrap(),
        targets
    );
    original
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn commit_scan_respects_download_admission_and_reuses_the_pending_job() {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };

    let ready = Arc::new(AtomicBool::new(false));
    let probe = ready.clone();
    let h = Harness::with_hooks(
        None,
        None,
        Default::default(),
        Some(Arc::new(move || {
            if probe.load(Ordering::Acquire) {
                Ok(())
            } else {
                Err(weft_core::ConnectError::resource_exhausted(
                    "volume below reserve",
                ))
            }
        })),
    )
    .await;
    let request = h.request().await;
    let id = request.command_id;
    let scope = request.heads[0].scope_id;
    let client = rpc::connect(&h.socket).await.unwrap();
    client
        .prepare_scan(wire_request(request, "blocked_read"))
        .await
        .unwrap();
    let rejected = h
        .management
        .commit_scan(id, options("blocked_read"))
        .await
        .unwrap();
    let error = rejected.wait().await.unwrap_err();
    assert_eq!(
        error.connect_error().code,
        weft_core::ErrorCode::ResourceExhausted
    );
    let pending = h.ingest.jobs().list("trove", "", 2).await.unwrap();
    let [JobRecord::Full(job)] = pending.as_slice() else {
        panic!("one pending scan job")
    };
    assert_eq!(job.state, JobState::Pending);
    assert_eq!((job.attempt, job.published_bytes, job.targets), (0, 0, 0));
    assert_eq!(
        h.management.store.checkpoint(scope).await.unwrap().revision,
        0
    );

    ready.store(true, Ordering::Release);
    let retry = h
        .management
        .commit_scan(id, options("blocked_read"))
        .await
        .unwrap();
    let mut read = read_event(&h, &retry).await;
    read.write_all(&[1]).await.unwrap();
    assert_eq!(retry.wait().await.unwrap().state, ScanState::Committed);
    let completed = h.ingest.jobs().query(&job.request.key).await.unwrap();
    assert!(matches!(completed, JobRecord::Compacted(_)));
    assert_eq!(h.finish().await, None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn original_management_uds_prepare_has_no_ingest_and_commit_saves_complete_tree_before_head()
{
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
    let intent = publication(&client, id, None).await;
    assert_eq!(intent.scan.as_option(), Some(&prepared));
    assert_eq!(intent.record_ordinal, 0);
    assert!(!intent.submission_recorded);
    assert!(intent.job.is_unset());
    assert!(intent.targets.is_unset());
    let original_request = intent.request.as_option().unwrap();
    assert_eq!(original_request.key.namespace, "trove");
    assert_eq!(original_request.source, "root");
    assert_eq!(original_request.expected_root.id, "root");
    assert!(original_request.expected_root.directory);
    assert_eq!(original_request.max_file_bytes, request.max_file_bytes);
    assert!(intent.request_digest.is_some());
    let before = publication_state(&h, &request, &original_request.publication_scope).await;
    assert!(before.jobs.is_empty());
    assert_eq!(before.objects.len(), 1);
    assert!(before.objects[0].item_id.is_none());
    assert!(before.objects[0].publication_ref.is_none());
    assert_eq!(publication(&client, id, Some(("", 1))).await, intent);
    let mut missing = publication_query(id, None);
    missing.record_ordinal = 1;
    assert_eq!(
        client.get_scan_publication(missing).await.unwrap_err().code,
        connectrpc::ErrorCode::NotFound
    );
    let oversized_cursor = "x".repeat(65);
    for (after, limit) in [
        ("", 0),
        ("", 129),
        ("", u32::MAX),
        (oversized_cursor.as_str(), 1),
        ("invalid\0cursor", 1),
    ] {
        assert_eq!(
            client
                .get_scan_publication(publication_query(id, Some((after, limit))))
                .await
                .unwrap_err()
                .code,
            connectrpc::ErrorCode::InvalidArgument
        );
    }
    assert_eq!(
        publication_state(&h, &request, &original_request.publication_scope).await,
        before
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
    let before = publication_state(&h, &request, &original_request.publication_scope).await;
    let completed = publication(&client, id, None).await;
    assert_eq!(
        completed.scan.as_option(),
        Some(&api::ScanReceipt::try_from(done.clone()).unwrap())
    );
    assert_eq!(completed.record_ordinal, 0);
    assert_eq!(completed.request, intent.request);
    assert_eq!(completed.request_digest, intent.request_digest);
    assert_eq!(
        completed.request_digest.as_deref(),
        Some(proof.request_digest.as_str())
    );
    assert!(completed.submission_recorded);
    assert_eq!(
        completed.job.as_option(),
        Some(&api::PublicationJobRecord::from(jobs[0].clone()))
    );
    assert!(completed.targets.is_unset());
    assert_eq!(publication(&client, id, Some(("", 2))).await, completed);
    assert_eq!(
        publication_state(&h, &request, &original_request.publication_scope).await,
        before
    );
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
    let before = publication_state(&h, &request, &original_request.publication_scope).await;
    for targets in [None, Some(("", 2))] {
        assert_eq!(
            client
                .get_scan_publication(publication_query(id, targets))
                .await
                .unwrap_err()
                .code,
            connectrpc::ErrorCode::InvalidArgument
        );
    }
    assert_eq!(
        publication_state(&h, &request, &original_request.publication_scope).await,
        before
    );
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
async fn product_close_joins_ingest_read_and_releases_route_without_advancing_head() {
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

fn expected_size_limit_detail(failure: &trove_management::Failure, limit: u64) -> String {
    let trove_management::Error::Ingest(error) = &failure.cause else {
        panic!("unexpected management failure: {:?}", failure.cause);
    };
    let file_detail = |error: &weft_ingest::Error| {
        let weft_ingest::Error::Job(weft_ingest::jobs::JobError::FileSizeLimit {
            observed,
            limit: actual,
        }) = error
        else {
            panic!("unexpected ingest failure: {error:?}");
        };
        assert_eq!((*observed, *actual), (CONTENT.len() as u64, limit));
        format!("reason=file_size_limit observed_bytes={observed} limit_bytes={actual}")
    };
    // Both files can hit the limit before cancellation reaches the second one.
    match error {
        weft_ingest::Error::Cleanup { cause, cleanup } => {
            format!("{}; cleanup: {}", file_detail(cause), file_detail(cleanup))
        }
        single => file_detail(single),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scan_publication_uds_failed_full_survives_credential_revision_change_without_retry() {
    let h = Harness::open().await;
    let mut request = h.request().await;
    // The existing provider discovers two real files. Reject their declared
    // size before Read, leaving the original Failed/Full publication queryable.
    let limit = CONTENT.len() as u64 - 1;
    request.max_file_bytes = limit;
    let id = request.command_id;
    let client = rpc::connect(&h.socket).await.unwrap();
    client
        .prepare_scan(wire_request(request.clone(), "publish"))
        .await
        .unwrap();
    let failure = h
        .management
        .commit_scan(id, options("publish"))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap_err();
    let jobs = h.ingest.jobs().list("trove", "", 128).await.unwrap();
    assert_eq!(jobs.len(), 1);
    let JobRecord::Full(full) = &jobs[0] else {
        panic!("failed publication must retain its original full job")
    };
    assert_eq!(full.state, JobState::Failed);
    let persisted = full.failure.as_ref().unwrap();
    assert_eq!(persisted.kind, weft_ingest::jobs::FailureKind::Capacity);
    assert_eq!(persisted.operation, "ingest");
    assert_eq!(
        persisted.detail,
        expected_size_limit_detail(&failure, limit)
    );
    assert_eq!(
        failure.connect_error().code,
        connectrpc::ErrorCode::ResourceExhausted
    );
    assert_eq!(full.published_files, 0);
    assert_eq!(
        h.management.get_scan(id).await.unwrap().state,
        ScanState::Prepared
    );
    assert_eq!(
        h.management
            .store
            .checkpoint(request.heads[0].scope_id)
            .await
            .unwrap()
            .revision,
        0
    );
    let original = assert_full_publication_queries(&h, &client, &request, full).await;
    let Some(api::publication_job_record::Record::Full(wire_full)) =
        original.job.as_option().unwrap().record.as_ref()
    else {
        panic!("UDS query must retain the original full job");
    };
    let wire_failure = wire_full.failure.as_option().unwrap();
    assert_eq!(wire_failure.kind.to_i32(), 9);
    assert_eq!(wire_failure.operation, "ingest");
    assert_eq!(wire_failure.detail, persisted.detail);
    let credential = h
        .management
        .store
        .put_credential(
            &request.execution.binding.account.id.to_string(),
            request.execution.binding.credential_revision,
            br#"{"session":"new credential revision"}"#.to_vec(),
            &uuid::Uuid::now_v7().to_string(),
        )
        .await
        .unwrap();
    assert_eq!(credential.revision, 2);
    assert_eq!(
        assert_full_publication_queries(&h, &client, &request, full).await,
        original
    );
    assert_eq!(h.management.wait_scan(id).await.unwrap_err().id, failure.id);
    drop(client);
    assert_eq!(h.finish().await.as_deref(), Some(failure.id.as_str()));

    // An ordinary fresh Job must expose the same persisted capacity detail
    // through GetJob; it has no ScanPublication intent to query.
    let h = Harness::open().await;
    let request = h.request().await;
    let client = rpc::connect(&h.socket).await.unwrap();
    let command_id = uuid::Uuid::now_v7().to_string();
    let key = api::JobKey {
        command_id: command_id.clone(),
        ..Default::default()
    };
    let submitted = client
        .submit_job(api::Submit {
            start: Some(false),
            command_id: command_id.clone(),
            source_id: request.execution.binding.source.id.to_string(),
            artifact: request.execution.binding.provider.artifact.clone(),
            max_file_bytes: limit,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(submitted.state, "pending");
    assert!(submitted.failure.is_unset());
    assert!(submitted.failure_kind.is_none());
    assert_eq!(
        client.get_job(key.clone()).await.unwrap().into_owned(),
        submitted
    );
    let start_failure = client
        .start_job(api::Start {
            command_id: command_id.clone(),
            account_id: Some(request.execution.binding.account.id.to_string()),
            route: Some(api::RouteChoice {
                selection: Some(api::route_choice::Selection::Direct(true)),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(start_failure.code, connectrpc::ErrorCode::ResourceExhausted);
    let failure = h.management.wait(&command_id).await.unwrap_err();
    let waited = client.wait_job(key.clone()).await.unwrap_err();
    assert_eq!(waited.code, start_failure.code);
    assert_eq!(waited.message, start_failure.message);
    let durable_key = weft_ingest::jobs::JobKey {
        namespace: "trove".into(),
        command_id: command_id.clone(),
    };
    let full = h
        .ingest
        .jobs()
        .query(&durable_key)
        .await
        .unwrap()
        .into_full()
        .unwrap();
    assert_eq!(full.state, JobState::Failed);
    assert_eq!((full.published_files, full.published_bytes), (0, 0));
    let persisted = full.failure.as_ref().unwrap();
    assert_eq!(persisted.kind, weft_ingest::jobs::FailureKind::Capacity);
    assert_eq!(persisted.operation, "ingest");
    assert_eq!(
        persisted.detail,
        expected_size_limit_detail(&failure, limit)
    );
    let actual = client.get_job(key).await.unwrap().into_owned();
    assert_eq!(
        actual,
        api::Job {
            command_id,
            source_id: submitted.source_id,
            state: "failed".into(),
            attempt: Some(full.attempt),
            revision: Some(full.revision),
            targets: full.targets,
            published_files: full.published_files,
            published_bytes: full.published_bytes,
            failure_kind: Some("Capacity".into()),
            error_id: Some(failure.id.clone()),
            failure: Some(api::PublicationFailure::from(persisted.clone())).into(),
            ..Default::default()
        }
    );
    let json = serde_json::to_value(&actual).unwrap();
    assert_eq!(json["failureKind"], "Capacity");
    assert_eq!(json["failure"]["kind"], "PUBLICATION_FAILURE_KIND_CAPACITY");
    assert_eq!(json["failure"]["operation"], "ingest");
    assert_eq!(json["failure"]["detail"], persisted.detail);
    assert_eq!(
        h.ingest
            .jobs()
            .query(&durable_key)
            .await
            .unwrap()
            .into_full()
            .unwrap(),
        full
    );
    assert_eq!(h.routes.status().borrow().active_leases, 0);
    drop(client);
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
    let client = rpc::connect(&h.socket).await.unwrap();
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
    if full.state != weft_ingest::jobs::JobState::Completed {
        let routes_before = h.routes.status().borrow().clone();
        // The observer also receives failed runs. Release its original gate
        // before joining, so the assertion can report the typed owned result.
        released.add_permits(1);
        let result = publishing.wait().await;
        let routes_after = h.routes.status().borrow().clone();
        eprintln!(
            "ingest completion state={:?}, failure={:?}; execution={result:?}; routes_before={routes_before:?}; routes_after={routes_after:?}",
            full.state, full.failure,
        );
    }
    assert_eq!(full.state, weft_ingest::jobs::JobState::Completed);
    assert_eq!(full.targets, 3);
    assert_eq!(
        h.management.store.checkpoint(scope).await.unwrap().revision,
        0
    );
    assert_eq!(h.management.get_scan(id).await.unwrap().outcomes, 0);
    assert!(
        h.routes.status().borrow().active_leases > 0,
        "route must survive the ingest completion observer"
    );
    let original_publication = assert_full_publication_queries(&h, &client, &request, full).await;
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
            command_id: uuid::Uuid::now_v7().to_string(),
            expected_revision: 1,
            record: Some(source).into(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(
        assert_full_publication_queries(&h, &client, &request, full).await,
        original_publication
    );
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
    next.command_id = uuid::Uuid::now_v7();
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
    drop(client);
    assert_eq!(h.finish().await.as_deref(), Some(failure.id.as_str()));
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sqlite_ingest_completed_before_product_cas_saves_proofs_and_reuses_stable_objects() {
    published_before_product_commit(None).await;
}
#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires a new isolated PostgreSQL database from the central queue"]
async fn postgres_ingest_completed_before_product_cas_saves_proofs_and_reuses_stable_objects() {
    let url = std::env::var("TROVE_TEST_DATABASE_URL").expect("isolated database URL");
    weft_storage::Store::migrate(&url).await.unwrap();
    published_before_product_commit(Some(url)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scan_admission_uses_the_configured_host_capacity() {
    let capacity = weft_ingest::ProviderCapacity::new(1, 1).unwrap();
    let h = Harness::with_capacity(None, None, capacity).await;
    let client = rpc::connect(&h.socket).await.unwrap();
    let mut request = h.request().await;
    client
        .prepare_scan(wire_request(request.clone(), "blocked_read"))
        .await
        .unwrap();
    let running = h
        .management
        .commit_scan(request.command_id, options("blocked_read"))
        .await
        .unwrap();
    let mut read = read_event(&h, &running).await;

    request.command_id = uuid::Uuid::now_v7();
    request.heads[0].old_revision = 1;
    let next = wire_request(request, "publish");
    let id = api::ScanId {
        command_id: next.command_id.clone(),
        ..Default::default()
    };
    let commit = api::ScanCommit {
        command_id: next.command_id.clone(),
        call: next.call.clone(),
        ..Default::default()
    };
    for result in [
        client.prepare_scan(next.clone()).await,
        client.commit_scan(commit).await,
        client.cancel_scan(id.clone()).await,
        client.archive_scan(id.clone()).await,
    ] {
        assert_eq!(
            result.unwrap_err().code,
            connectrpc::ErrorCode::ResourceExhausted
        );
    }
    assert_eq!(
        client.get_scan(id).await.unwrap_err().code,
        connectrpc::ErrorCode::NotFound
    );

    read.write_all(&[1]).await.unwrap();
    assert_eq!(running.wait().await.unwrap().state, ScanState::Committed);
    let prepared = client.prepare_scan(next).await.unwrap().into_owned();
    assert_eq!(
        prepared.state.as_known(),
        Some(api::ScanStatus::SCAN_STATUS_PREPARED)
    );
    drop(client);
    assert!(h.finish().await.is_none());
}
