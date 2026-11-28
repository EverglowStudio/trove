#![cfg(all(unix, not(target_os = "ios")))]
//! Source-only direct contracts; central assembly must generate/build/run these.
mod placement_control_support;
#[allow(dead_code)]
mod placement_support;
use placement_control_support::{Server, call, raw, reopened, run_options};
use placement_support::{CONTENT, Harness, WAIT, id};
use std::sync::atomic::Ordering;
use trove_host::execution_placement::{
    ExecutionPlacement,
    control::{self, Finished, PlacementClient, api},
};
use trove_management::{api as common, placement::*};
use weft_core::ErrorCode;

#[test]
#[ignore = "actual SDK fixture subprocess entrypoint"]
fn placement_fixture() {
    placement_support::serve();
}

async fn rejected_run(server: &Server, request: api::RunRequest) -> weft_core::ConnectError {
    match server.raw().run_with_options(request, call()).await {
        Err(e) => e,
        Ok(mut stream) => match stream.message().await {
            Err(e) => e,
            _ => panic!("rejected Run must not be accepted"),
        },
    }
}
fn request(server: &Server, key: &PlacementKey) -> api::RunRequest {
    api::RunRequest {
        placement: Some(server.key(key)).into(),
        options: Some(run_options().try_into().unwrap()).into(),
        ..Default::default()
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn actual_connect_authorization_scope_source_revision_and_idempotency() {
    let h = Harness::open(CONTENT).await;
    let intent = h.intent("file", Processing::Original).await;
    let server = Server::start(&h.host, &h.root.path().join("control.sock")).await;
    let submit = api::SubmitRequest {
        expected: Some(server.scope.clone().try_into().unwrap()).into(),
        intent: Some(intent.clone().try_into().unwrap()).into(),
        ..Default::default()
    };
    server.allow.store(false, Ordering::SeqCst);
    assert_eq!(
        server
            .raw()
            .submit_with_options(submit.clone(), call())
            .await
            .unwrap_err()
            .code,
        ErrorCode::PermissionDenied
    );
    assert_eq!(
        server
            .raw()
            .get_with_options(server.key(&intent.key), call())
            .await
            .unwrap_err()
            .code,
        ErrorCode::PermissionDenied
    );
    assert_eq!(
        server
            .raw()
            .cancel_and_wait_with_options(server.key(&intent.key), call())
            .await
            .unwrap_err()
            .code,
        ErrorCode::PermissionDenied
    );
    assert_eq!(
        rejected_run(&server, request(&server, &intent.key))
            .await
            .code,
        ErrorCode::PermissionDenied
    );
    assert!(
        h.host
            .management()
            .store
            .placement(&intent.key)
            .await
            .is_err()
    );
    server.allow.store(true, Ordering::SeqCst);
    let mut retired = submit.clone();
    buffa::ExtensionSet::unknown_fields_mut(retired.intent.as_option_mut().unwrap()).push(
        buffa::UnknownField {
            number: 4,
            data: buffa::UnknownFieldData::LengthDelimited(id().into_bytes()),
        },
    );
    assert_eq!(
        server
            .raw()
            .submit_with_options(retired, call())
            .await
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument
    );
    for field in ["associationId", "association_id"] {
        let mut json = serde_json::to_value(&submit).unwrap();
        json["intent"][field] = id().into();
        assert!(serde_json::from_value::<api::SubmitRequest>(json).is_err());
    }
    assert!(
        h.host
            .management()
            .store
            .placement(&intent.key)
            .await
            .is_err()
    );
    for mutate in [0, 1, 2] {
        let mut wrong = submit.clone();
        match mutate {
            0 => wrong.expected.as_option_mut().unwrap().execution_node_id = "other".into(),
            1 => {
                wrong
                    .expected
                    .as_option_mut()
                    .unwrap()
                    .space
                    .as_option_mut()
                    .unwrap()
                    .workspace_id = "other".into()
            }
            _ => wrong.intent.as_option_mut().unwrap().save_node_ids = vec!["unauthorized".into()],
        }
        assert_eq!(
            server
                .raw()
                .submit_with_options(wrong, call())
                .await
                .unwrap_err()
                .code,
            ErrorCode::PermissionDenied
        );
    }
    let mut wrong_revision = intent.clone();
    wrong_revision.expected_source_revision += 1;
    assert!(server.control.submit(wrong_revision).await.is_err());
    let source = h
        .host
        .management()
        .store
        .get(common::Key {
            kind: "source".into(),
            id: intent.source_id.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    let mut other = source;
    let other_id = id();
    if let Some(common::record::Value::Source(source)) = &mut other.value {
        source.id = other_id.clone();
        source.workspace_id = "other".into();
    }
    h.host
        .management()
        .store
        .mutate(common::Mutation {
            command_id: id(),
            record: Some(other).into(),
            ..Default::default()
        })
        .await
        .unwrap();
    let mut wrong_source = submit.clone();
    wrong_source.intent.as_option_mut().unwrap().source_id = other_id;
    assert_eq!(
        server
            .raw()
            .submit_with_options(wrong_source, call())
            .await
            .unwrap_err()
            .code,
        ErrorCode::PermissionDenied
    );
    let forwarded = server.client.via_remote("http://127.0.0.1:1").unwrap();
    assert!(PlacementClient::new(forwarded.clone(), server.scope.clone()).is_err());
    assert_eq!(
        raw(&forwarded)
            .submit_with_options(submit.clone(), call())
            .await
            .unwrap_err()
            .code,
        ErrorCode::PermissionDenied
    );
    forwarded.close().await;
    let mut oversized = submit.clone();
    oversized.intent.as_option_mut().unwrap().artifact = "x".repeat(control::MAX_CONTROL_BYTES + 1);
    assert_eq!(
        server
            .raw()
            .submit_with_options(oversized, call())
            .await
            .unwrap_err()
            .code,
        ErrorCode::ResourceExhausted
    );
    let pending = server.control.submit(intent.clone()).await.unwrap();
    assert_eq!(
        server.control.submit(intent.clone()).await.unwrap(),
        pending
    );
    assert_eq!(
        server.placement.snapshot(&intent.key).await.unwrap(),
        pending
    );
    let mut conflict = intent.clone();
    conflict.max_file_bytes -= 1;
    assert!(server.control.submit(conflict).await.is_err());
    assert_eq!(h.count("read"), 0);
    assert_eq!(
        server.control.get(&intent.key).await.unwrap().placement,
        pending
    );
    server.close().await;
    h.host.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropped_run_observer_finishes_saves_and_reopens_without_provider_reprocessing() {
    let h = Harness::open(CONTENT).await;
    let intent = h.intent("file", Processing::Original).await;
    let server = Server::start(&h.host, &h.root.path().join("control.sock")).await;
    server.control.submit(intent.clone()).await.unwrap();
    server.gate.hold.store(true, Ordering::SeqCst);
    let mut stream = server
        .raw()
        .run_with_options(request(&server, &intent.key), call())
        .await
        .unwrap();
    assert!(matches!(
        stream
            .message()
            .await
            .unwrap()
            .unwrap()
            .to_owned_message()
            .event,
        Some(api::event::Event::Accepted(_))
    ));
    tokio::time::timeout(WAIT, server.gate.entered.cancelled())
        .await
        .unwrap();
    drop(stream);
    assert!(
        tokio::time::timeout(
            std::time::Duration::from_millis(50),
            h.host.management().wait(&intent.key.job.command_id)
        )
        .await
        .is_err()
    );
    server.gate.release.cancel();
    tokio::time::timeout(WAIT, h.host.management().wait(&intent.key.job.command_id))
        .await
        .unwrap()
        .unwrap();
    let fixed = server.control.get(&intent.key).await.unwrap();
    assert_eq!(fixed.job.state, "completed");
    assert!(
        fixed
            .placement
            .saves
            .iter()
            .all(|s| s.state == SaveState::Retained)
    );
    assert_eq!(fixed.placement.release, ReleaseState::Pending);
    let artifact = fixed.placement.artifact().unwrap();
    assert_eq!(
        artifact.output.file.hash,
        blake3::hash(CONTENT).to_hex().to_string()
    );
    let bytes = h
        .host
        .read_file(
            "p25".into(),
            artifact.output.item_id.clone(),
            0,
            CONTENT.len() as u32,
        )
        .await
        .unwrap();
    assert_eq!(bytes.bytes, CONTENT);
    assert!(bytes.eof);
    assert_eq!(h.count("read"), 1);
    let before = std::fs::read(&h.events).unwrap();
    server
        .control
        .run(&intent.key, run_options())
        .await
        .unwrap()
        .into_result()
        .unwrap();
    assert_eq!(std::fs::read(&h.events).unwrap(), before);
    server.close().await;
    h.host.close().await.unwrap();
    let opened = reopened(h.root.path()).await;
    assert!(opened.management().plugins().await.plugins.is_empty());
    let server = Server::start(&opened, &h.root.path().join("reopened.sock")).await;
    assert_eq!(
        server.control.submit(intent.clone()).await.unwrap(),
        fixed.placement
    );
    server
        .control
        .run(&intent.key, run_options())
        .await
        .unwrap()
        .into_result()
        .unwrap();
    assert_eq!(
        server.control.get(&intent.key).await.unwrap().placement,
        fixed.placement
    );
    assert_eq!(std::fs::read(&h.events).unwrap(), before);
    server.close().await;
    opened.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn explicit_cancel_joins_original_provider_and_cancelled_state_survives_query() {
    let h = Harness::open(CONTENT).await;
    let intent = h.intent("blocked", Processing::Original).await;
    let server = Server::start(&h.host, &h.root.path().join("control.sock")).await;
    server.control.submit(intent.clone()).await.unwrap();
    let mut stream = server
        .raw()
        .run_with_options(request(&server, &intent.key), call())
        .await
        .unwrap();
    stream.message().await.unwrap().unwrap();
    h.wait_event("read").await;
    let cancelled = server.control.cancel_and_wait(&intent.key).await.unwrap();
    assert_eq!(cancelled.clone().into_result().unwrap().state, "cancelled");
    let Some(api::event::Event::Finished(value)) = stream
        .message()
        .await
        .unwrap()
        .unwrap()
        .to_owned_message()
        .event
    else {
        panic!("Finished required");
    };
    assert_eq!(Finished::try_from(*value).unwrap(), cancelled);
    assert!(stream.message().await.unwrap().is_none());
    assert_eq!(h.count("read_cancelled"), 1);
    let status = weft_route::routes(&h.host.files().owner())
        .unwrap()
        .status()
        .borrow()
        .clone();
    assert_eq!(status.active_leases, 0);
    assert_eq!(status.queued_leases, 0);
    let snapshot = server.control.get(&intent.key).await.unwrap();
    assert_eq!(snapshot.job.state, "cancelled");
    assert!(snapshot.placement.artifact().is_none());
    server.close().await;
    h.host.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn original_failure_primary_and_all_cleanup_survive_wire_and_reopen_query() {
    let h = Harness::open(CONTENT).await;
    let intent = h.intent("file", Processing::Original).await;
    let server = Server::start(&h.host, &h.root.path().join("control.sock")).await;
    server.gate.fail.store(true, Ordering::SeqCst);
    server.gate.hold.store(true, Ordering::SeqCst);
    server.control.submit(intent.clone()).await.unwrap();
    let mut stream = server
        .raw()
        .run_with_options(request(&server, &intent.key), call())
        .await
        .unwrap();
    stream.message().await.unwrap().unwrap();
    tokio::time::timeout(WAIT, server.gate.entered.cancelled())
        .await
        .unwrap();
    drop(stream);
    server.gate.release.cancel();
    let disconnected =
        tokio::time::timeout(WAIT, h.host.management().wait(&intent.key.job.command_id))
            .await
            .unwrap()
            .unwrap_err();
    let queried = server.control.get(&intent.key).await.unwrap();
    let queried_failure = queried.execution_failure.unwrap();
    assert_eq!(queried_failure.error_id, disconnected.id);
    assert_eq!(queried_failure.cleanup.len(), 2);
    assert_eq!(queried.placement.saves[0].state, SaveState::Failed);
    // A second explicit same-command Run exercises the normal Finished wire,
    // while already fixed processing stays reused by the original owner.
    let finished = server
        .control
        .run(&intent.key, run_options())
        .await
        .unwrap();
    let failure = finished.outcome.as_ref().unwrap_err();
    assert_eq!(
        failure.primary,
        retention::RetentionFailure::Unauthenticated
    );
    assert_eq!(
        failure.cleanup,
        vec![
            retention::RetentionFailure::DeadlineExceeded,
            retention::RetentionFailure::Storage
        ]
    );
    let original = h
        .host
        .management()
        .wait(&intent.key.job.command_id)
        .await
        .unwrap_err();
    assert_eq!(failure.error_id, original.id);
    assert!(matches!(
        finished.clone().into_result(),
        Err(trove_management::Error::Cleanup { .. })
    ));
    let wire = api::Finished::try_from(finished.clone()).unwrap();
    let json = serde_json::to_string(&wire).unwrap();
    assert!(!json.contains("synthetic private"));
    assert_eq!(Finished::try_from(wire).unwrap(), finished);
    let snapshot = server.control.get(&intent.key).await.unwrap();
    assert_eq!(
        snapshot.job.state, "completed",
        "ingest completion is distinct from failed retention/owned completion"
    );
    assert_eq!(snapshot.job.error_id.as_deref(), Some(original.id.as_str()));
    assert_eq!(snapshot.placement.saves[0].state, SaveState::Failed);
    assert_eq!(
        snapshot.placement.saves[0].first_error,
        Some(retention::RetentionFailure::Unauthenticated)
    );
    let before = std::fs::read(&h.events).unwrap();
    server.close().await;
    assert!(h.host.close().await.is_err());
    let opened = reopened(h.root.path()).await;
    let server = Server::start(&opened, &h.root.path().join("reopened.sock")).await;
    let durable = server.control.get(&intent.key).await.unwrap();
    assert_eq!(durable.placement, snapshot.placement);
    assert_eq!(
        durable.job.error_id, None,
        "the original in-memory Failure is not invented after restart"
    );
    assert_eq!(durable.execution_failure, None);
    server
        .control
        .run(&intent.key, run_options())
        .await
        .unwrap()
        .into_result()
        .unwrap();
    assert_eq!(
        server
            .control
            .get(&intent.key)
            .await
            .unwrap()
            .placement
            .saves[0]
            .state,
        SaveState::Retained
    );
    assert_eq!(std::fs::read(&h.events).unwrap(), before);
    server.close().await;
    opened.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nas_constructor_is_real_provenance_and_never_enables_source_release() {
    let h = Harness::open(CONTENT).await;
    let intent = h.intent("file", Processing::Original).await;
    let nas = ExecutionPlacement::for_nas(
        h.host.management(),
        h.host.files().owner(),
        h.host.files().ingest(),
        None,
    );
    let result = nas.release(&intent.key).await;
    assert!(matches!(
        result,
        Err(trove_management::Error::Evidence(
            "release coverage is unproven"
        ))
    ));
    assert_eq!(h.count("read"), 0);
    h.host.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn revised_source_before_run_fails_on_original_owner_without_new_provider_calls() {
    let h = Harness::open(CONTENT).await;
    let intent = h.intent("file", Processing::Original).await;
    let server = Server::start(&h.host, &h.root.path().join("control.sock")).await;
    server.control.submit(intent.clone()).await.unwrap();
    let mut source = h
        .host
        .management()
        .store
        .get(common::Key {
            kind: "source".into(),
            id: intent.source_id.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    if let Some(common::record::Value::Source(source)) = &mut source.value {
        source.label = "revised".into();
    }
    h.host
        .management()
        .store
        .mutate(common::Mutation {
            command_id: id(),
            expected_revision: 1,
            record: Some(source).into(),
            ..Default::default()
        })
        .await
        .unwrap();
    let before = h.count("resolve");
    let finished = server
        .control
        .run(&intent.key, run_options())
        .await
        .unwrap();
    assert_eq!(
        finished.outcome.unwrap_err().primary,
        retention::RetentionFailure::Conflict
    );
    assert_eq!(h.count("resolve"), before);
    assert_eq!(h.count("read"), 0);
    assert!(
        server
            .control
            .get(&intent.key)
            .await
            .unwrap()
            .placement
            .artifact()
            .is_none()
    );
    server.close().await;
    assert!(h.host.close().await.is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn actual_narrow_cli_submits_runs_and_queries_the_same_command() {
    let h = Harness::open(CONTENT).await;
    let intent = h.intent("file", Processing::Original).await;
    let socket = h.root.path().join("control.sock");
    let server = Server::start(&h.host, &socket).await;
    let base = vec![
        "--socket".into(),
        socket.to_str().unwrap().into(),
        "--execution-node".into(),
        intent.key.execution_node_id.clone(),
        "--workspace".into(),
        "p25".into(),
        "--command-id".into(),
        intent.key.job.command_id.clone(),
    ];
    let mut submit = base.clone();
    submit.extend([
        "submit".into(),
        "--source-id".into(),
        intent.source_id.clone(),
        "--expected-source-revision".into(),
        "1".into(),
        "--artifact".into(),
        intent.artifact.clone(),
        "--max-file-bytes".into(),
        intent.max_file_bytes.to_string(),
        "--target-id".into(),
        intent.expected_root.id.clone(),
        "--target-name".into(),
        intent.expected_root.name.clone(),
        "--target-version".into(),
        intent.expected_root.version.clone(),
        "--target-size".into(),
        intent.expected_root.size.unwrap().to_string(),
        "--save-node".into(),
        intent.save_node_ids[0].clone(),
    ]);
    let rejected = tokio::process::Command::new(env!("CARGO_BIN_EXE_trove-placement"))
        .args(&submit)
        .arg("--association-id")
        .arg(id())
        .output()
        .await
        .unwrap();
    assert_eq!(rejected.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&rejected.stderr).contains("--association-id"));
    let submitted: api::PlacementSnapshot =
        serde_json::from_slice(&placement_control_support::cli(&submit).await).unwrap();
    assert_eq!(
        PlacementSnapshot::try_from(submitted).unwrap().intent,
        intent
    );
    let mut run = base.clone();
    run.extend([
        "run".into(),
        "--anonymous".into(),
        "--route".into(),
        "direct".into(),
    ]);
    let finished: api::Finished =
        serde_json::from_slice(&placement_control_support::cli(&run).await).unwrap();
    assert_eq!(
        Finished::try_from(finished)
            .unwrap()
            .into_result()
            .unwrap()
            .state,
        "completed"
    );
    let mut get = base;
    get.push("get".into());
    let snapshot: api::Snapshot =
        serde_json::from_slice(&placement_control_support::cli(&get).await).unwrap();
    let snapshot = control::Snapshot::try_from(snapshot).unwrap();
    assert_eq!(snapshot.placement.intent, intent);
    assert!(
        snapshot
            .placement
            .saves
            .iter()
            .all(|save| save.state == SaveState::Retained)
    );
    let replay: api::PlacementSnapshot =
        serde_json::from_slice(&placement_control_support::cli(&submit).await).unwrap();
    assert_eq!(
        PlacementSnapshot::try_from(replay).unwrap(),
        snapshot.placement
    );
    assert_eq!(h.count("read"), 1);
    server.close().await;
    h.host.close().await.unwrap();
}
