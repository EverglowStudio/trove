#![cfg(unix)]
//! Source-only contracts; central B/C/control wiring and controlled execution required.
#[allow(dead_code)]
mod placement_support;
mod retention_control_support;
#[allow(dead_code)]
mod retention_support;
use placement_support::WAIT;
use retention_control_support::{Server, options, raw, tokens};
use retention_support::Fixture;
use std::sync::{Arc, atomic::Ordering};
use trove_host::execution_placement::replication::{
    RetentionTarget,
    control::{Accepted, Finished, RemoteRetentionTarget, api},
};
use trove_management::{
    Error,
    placement::{ReleaseState, retention::*},
};
use weft_core::{ConnectError, ErrorCode, client::Client, transport::Transport};

async fn metadata_observer_active(f: &Fixture) {
    tokio::time::timeout(WAIT, async {
        while f
            .target
            .files()
            .owner()
            .stats
            .watches
            .load(Ordering::SeqCst)
            == 0
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(matches!(
        f.receiver().get_retention(&f.request.key()).await,
        Err(Error::NotFound)
    ));
}

async fn metadata_observers_closed(f: &Fixture, server: &Server) {
    tokio::time::timeout(WAIT, async {
        while f
            .target
            .files()
            .owner()
            .stats
            .watches
            .load(Ordering::SeqCst)
            != 0
            || server.client.stats.watches.load(Ordering::SeqCst) != 0
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn metadata_admission_waits_for_real_pair_sync_before_the_only_ensure() {
    let f = Fixture::new(false, false).await;
    let server = Server::start(&f, false).await;
    let state = f
        .target
        .files()
        .owner()
        .item_state(f.access().space)
        .await
        .unwrap();
    assert!(!covers(
        &state.applied_version,
        &f.request.artifact.output.required_applied
    ));
    let target = server.target();
    let (cancel, shutdown) = tokens();
    let wait = target.ensure(f.request.clone(), cancel, shutdown);
    let pair = async {
        metadata_observer_active(&f).await;
        // The real metadata synchronization Pair supplies metadata only after Ensure is waiting.
        // No Item or completion is manufactured, and Ensure is never retried.
        f.lan
            .pair(&f.target.files().owner(), retention_support::TOKEN)
            .await;
    };
    let (result, ()) = tokio::join!(wait, pair);
    let record = result.unwrap();
    record.current_receipt().unwrap();
    assert_eq!(record.request, f.request);
    f.verify_bytes().await;
    assert_eq!(server.client.stats.watches.load(Ordering::SeqCst), 0);
    // The real Pair still owns its outgoing metadata watch. Verify that watch
    // after the original target Owner has actually closed, not before.
    let stats = f.target.files().owner().stats.clone();
    server.close().await;
    f.close(false, false).await;
    assert_eq!(stats.watches.load(Ordering::SeqCst), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn metadata_admission_cancel_shutdown_and_client_close_never_admit_retention() {
    for signal in 0..3 {
        let f = Fixture::new(false, false).await;
        let server = Server::start(&f, false).await;
        let target = server.target();
        let (cancel, shutdown) = tokens();
        let wait = target.ensure(f.request.clone(), cancel.clone(), shutdown.clone());
        let stop = async {
            metadata_observer_active(&f).await;
            match signal {
                0 => cancel.cancel(),
                1 => shutdown.cancel(),
                _ => {
                    assert!(!server.client.close().await);
                }
            }
        };
        let (result, ()) = tokio::join!(wait, stop);
        match signal {
            0 => assert!(matches!(
                result,
                Err(Error::Ingest(weft_ingest::Error::Cancelled))
            )),
            _ => assert!(matches!(result, Err(Error::Closed))),
        }
        assert!(matches!(
            f.receiver().get_retention(&f.request.key()).await,
            Err(Error::NotFound)
        ));
        metadata_observers_closed(&f, &server).await;
        server.close().await;
        f.close(false, false).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn metadata_admission_preserves_tls_authentication_error_without_ensure() {
    let f = Fixture::new(false, false).await;
    let server = Server::start(&f, true).await;
    let (url, cert) = server.tls.as_ref().unwrap();
    let client = Client::peer(url, cert, "p25-retention-wrong-synthetic-token-0123456789").unwrap();
    let target = RemoteRetentionTarget::new(client.clone(), server.scope.clone()).unwrap();
    let (cancel, shutdown) = tokens();
    let error = target
        .ensure(f.request.clone(), cancel, shutdown)
        .await
        .unwrap_err();
    assert!(
        matches!(error, Error::Plugin(weft_plugin_host::Error::Rpc(ref error))
        if error.code == ErrorCode::Unauthenticated)
    );
    assert!(matches!(
        f.receiver().get_retention(&f.request.key()).await,
        Err(Error::NotFound)
    ));
    assert_eq!(client.stats.watches.load(Ordering::SeqCst), 0);
    assert!(!client.close().await);
    server.close().await;
    f.close(false, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn metadata_admission_uses_original_deadline_without_ensure_or_retry() {
    let f = Fixture::new(false, false).await;
    let server = Server::start(&f, false).await;
    let error = ensure(&server, &f).await.unwrap_err();
    assert!(
        matches!(error, Error::Plugin(weft_plugin_host::Error::Rpc(ref error))
        if error.code == ErrorCode::DeadlineExceeded)
    );
    assert!(matches!(
        f.receiver().get_retention(&f.request.key()).await,
        Err(Error::NotFound)
    ));
    metadata_observers_closed(&f, &server).await;
    server.close().await;
    f.close(false, false).await;
}

#[test]
#[ignore = "SDK fixture child process, invoked only by the real Host"]
fn placement_fixture() {
    placement_support::serve();
}

async fn ensure(server: &Server, f: &Fixture) -> trove_management::Result<RetentionRecord> {
    let (cancel, shutdown) = tokens();
    server
        .target()
        .ensure(f.request.clone(), cancel, shutdown)
        .await
}
async fn reject(
    client: &api::RetentionControlClient<Transport>,
    request: api::RetentionRequest,
) -> ConnectError {
    match client.ensure_with_options(request, options()).await {
        Err(error) => error,
        Ok(mut stream) => match stream.message().await {
            Err(error) => error,
            Ok(_) => panic!("rejected control must never be Accepted"),
        },
    }
}
fn accepted(event: api::Event) -> Accepted {
    match event.event.unwrap() {
        api::event::Event::Accepted(v) => (*v).try_into().unwrap(),
        _ => panic!("expected Accepted"),
    }
}
fn finished(event: api::Event) -> Finished {
    match event.event.unwrap() {
        api::event::Event::Finished(v) => (*v).try_into().unwrap(),
        _ => panic!("expected Finished"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn uds_fresh_ensure_rechecks_while_get_remains_history() {
    let f = Fixture::new(false, true).await;
    let server = Server::start(&f, false).await;
    let first = ensure(&server, &f).await.unwrap();
    first.current_receipt().unwrap();
    f.verify_bytes().await;
    assert_eq!(server.target().get(f.request.key()).await.unwrap(), first);
    let second = ensure(&server, &f).await.unwrap();
    assert!(second.revision > first.revision);
    let path = f
        .target
        .files()
        .files()
        .ready_path(&f.request.artifact.output.file.hash)
        .await
        .unwrap();
    std::fs::write(&path, b"real CAS corruption").unwrap();
    assert_eq!(
        server.target().get(f.request.key()).await.unwrap(),
        second,
        "Get must not masquerade as a new verification"
    );
    assert!(ensure(&server, &f).await.is_err());
    let failed = server.target().get(f.request.key()).await.unwrap();
    assert_eq!(failed.phase, RetentionPhase::Failed);
    assert_eq!(failed.retained, second.retained);
    assert!(failed.current_receipt().is_err());
    server.close().await;
    f.close(false, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tls_pair_control_runs_inside_original_replication_owner_without_reprocessing() {
    let f = Fixture::new(false, true).await;
    let server = Server::start(&f, true).await;
    let provider = (f.e.count("resolve"), f.e.count("read"));
    f.replicate(Arc::new(server.target()))
        .await
        .wait()
        .await
        .unwrap();
    f.verify_bytes().await;
    let snapshot =
        f.e.host
            .management()
            .store
            .placement(&f.request.artifact.key)
            .await
            .unwrap();
    assert_eq!(snapshot.release, ReleaseState::Pending);
    assert!(
        snapshot
            .saves
            .iter()
            .all(|v| v.state == SaveState::Retained)
    );
    assert_eq!(provider, (f.e.count("resolve"), f.e.count("read")));
    assert_eq!(f.processing_calls.load(Ordering::SeqCst), 0);
    server.close().await;
    f.close(false, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn captured_completion_survives_same_key_retry_and_old_cancel_never_targets_new_run() {
    let f = Fixture::new(false, true).await;
    let server = Server::start(&f, false).await;
    server.faults.hold_finished.store(true, Ordering::SeqCst);
    let mut events = server
        .raw()
        .ensure_with_options(f.request.clone().try_into().unwrap(), options())
        .await
        .unwrap();
    let first = accepted(events.message().await.unwrap().unwrap().to_owned_message());
    let run = f
        .receiver()
        .accepted_run(&f.request, &first.run_id)
        .unwrap();
    let first_record = run.wait().await.unwrap();
    tokio::time::timeout(WAIT, server.faults.entered.cancelled())
        .await
        .unwrap();
    // Finish a genuinely new verification before polling the old server stream.
    let second = f.receiver().start(f.request.clone()).await.unwrap();
    assert_ne!(second.id(), first.run_id);
    let second_record = second.wait().await.unwrap();
    assert!(second_record.revision > first_record.revision);
    let error = server
        .raw()
        .cancel_and_wait_with_options(first.clone().try_into().unwrap(), options())
        .await
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::NotFound);
    assert_eq!(second.wait().await.unwrap(), second_record);
    server.faults.release.cancel();
    let completed = finished(events.message().await.unwrap().unwrap().to_owned_message());
    assert_eq!(completed.accepted, first);
    assert_eq!(
        completed.outcome.unwrap(),
        first_record,
        "must use the captured original completion"
    );
    assert!(events.message().await.unwrap().is_none());
    assert_eq!(run.wait().await.unwrap(), first_record);
    server.close().await;
    f.close(false, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn active_same_key_shares_admission_and_changed_request_is_rejected() {
    let f = Fixture::new(true, true).await;
    let server = Server::start(&f, false).await;
    let raw = server.raw();
    let mut a = raw
        .ensure_with_options(f.request.clone().try_into().unwrap(), options())
        .await
        .unwrap();
    let mut b = raw
        .ensure_with_options(f.request.clone().try_into().unwrap(), options())
        .await
        .unwrap();
    let first = accepted(a.message().await.unwrap().unwrap().to_owned_message());
    let duplicate = accepted(b.message().await.unwrap().unwrap().to_owned_message());
    assert_eq!(first, duplicate);
    let changed = retention_support::changed(f.request.clone());
    assert_eq!(
        reject(&raw, changed.try_into().unwrap()).await.code,
        ErrorCode::Aborted
    );
    let gate = f.lan.gate.as_ref().unwrap();
    tokio::time::timeout(WAIT, gate.entered.cancelled())
        .await
        .unwrap();
    gate.release.cancel();
    let a_done = finished(a.message().await.unwrap().unwrap().to_owned_message());
    let b_done = finished(b.message().await.unwrap().unwrap().to_owned_message());
    assert_eq!(a_done, b_done);
    assert!(a_done.outcome.is_ok());
    assert!(a.message().await.unwrap().is_none());
    assert!(b.message().await.unwrap().is_none());
    // A committed exact run wins a late explicit cancellation.
    assert_eq!(
        server.target().cancel_and_wait(&first).await.unwrap(),
        a_done
    );
    server.close().await;
    f.close(false, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn lost_real_finished_or_accepted_ack_never_changes_failed_ensure_into_success() {
    for accepted_loss in [false, true] {
        let f = Fixture::new(false, true).await;
        let server = Server::start(&f, true).await;
        if accepted_loss {
            server.faults.lose_accepted.store(true, Ordering::SeqCst);
        } else {
            server.faults.lose_finished.store(true, Ordering::SeqCst);
        }
        let error = f
            .replicate(Arc::new(server.target()))
            .await
            .wait()
            .await
            .unwrap_err();
        assert_eq!(
            RetentionFailure::from_error(&error.cause),
            RetentionFailure::Unavailable
        );
        let history = server.target().get(f.request.key()).await.unwrap();
        assert_eq!(history.phase, RetentionPhase::Retained);
        f.verify_bytes().await;
        let snapshot =
            f.e.host
                .management()
                .store
                .placement(&f.request.artifact.key)
                .await
                .unwrap();
        let target = snapshot
            .saves
            .iter()
            .find(|v| v.node_id == f.request.target_node_id)
            .unwrap();
        assert_eq!(target.state, SaveState::Failed);
        assert!(target.receipt.is_some(), "Get may reconcile history only");
        assert_eq!(snapshot.release, ReleaseState::Pending);
        if accepted_loss {
            assert!(
                matches!(error.cause, Error::Cleanup { .. }),
                "remote completion without Accepted is unknown to this caller"
            );
        }
        let fresh = ensure(&server, &f).await.unwrap();
        assert!(fresh.revision > history.revision);
        server.close().await;
        f.close(true, false).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn explicit_cancel_joins_real_transfer_and_keeps_primary_when_cancel_ack_is_lost() {
    for lose_cancel in [false, true] {
        let f = Fixture::new(true, true).await;
        let server = Server::start(&f, false).await;
        server
            .faults
            .lose_cancel
            .store(lose_cancel, Ordering::SeqCst);
        let (cancel, shutdown) = tokens();
        let running = tokio::spawn(server.target().ensure(
            f.request.clone(),
            cancel.clone(),
            shutdown,
        ));
        let gate = f.lan.gate.as_ref().unwrap();
        tokio::time::timeout(WAIT, gate.entered.cancelled())
            .await
            .unwrap();
        cancel.cancel();
        let error = tokio::time::timeout(WAIT, running)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err();
        gate.release.cancel();
        assert_eq!(
            RetentionFailure::from_error(&error),
            RetentionFailure::Cancelled
        );
        if lose_cancel {
            assert!(matches!(error, Error::Cleanup { .. }));
        }
        let history = server.target().get(f.request.key()).await.unwrap();
        assert_eq!(history.phase, RetentionPhase::Cancelled);
        assert!(history.retained.is_none());
        let closed = f.target.management().close().await.unwrap_err();
        assert_eq!(
            RetentionFailure::from_error(&closed.cause),
            RetentionFailure::Cancelled
        );
        assert_eq!(
            f.target.management().close().await.unwrap_err().id,
            closed.id
        );
        server.close().await;
        f.close(false, true).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropping_execution_observer_keeps_owner_and_close_signals_then_joins_both_nodes() {
    let f = Fixture::new(true, true).await;
    let server = Server::start(&f, true).await;
    let execution = f.replicate(Arc::new(server.target())).await;
    let gate = f.lan.gate.as_ref().unwrap();
    tokio::time::timeout(WAIT, gate.entered.cancelled())
        .await
        .unwrap();
    drop(execution);
    assert_eq!(
        f.receiver()
            .get_retention(&f.request.key())
            .await
            .unwrap()
            .phase,
        RetentionPhase::Receiving
    );
    let host = f.e.host.clone();
    let closing = tokio::spawn(async move { host.close().await });
    assert!(
        tokio::time::timeout(WAIT, closing)
            .await
            .unwrap()
            .unwrap()
            .is_err()
    );
    gate.release.cancel();
    let record = f.receiver().get_retention(&f.request.key()).await.unwrap();
    assert!(matches!(
        record.phase,
        RetentionPhase::Cancelled | RetentionPhase::Failed
    ));
    assert!(record.retained.is_none());
    server.close().await;
    f.close(true, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn explicit_authorization_scope_forwarding_and_tls_bearer_are_independent_boundaries() {
    let f = Fixture::new(false, true).await;
    let server = Server::start(&f, true).await;
    server.allow.store(false, Ordering::SeqCst);
    assert_eq!(
        reject(&server.raw(), f.request.clone().try_into().unwrap())
            .await
            .code,
        ErrorCode::PermissionDenied
    );
    assert!(matches!(
        f.receiver().get_retention(&f.request.key()).await,
        Err(Error::NotFound)
    ));
    server.allow.store(true, Ordering::SeqCst);
    let mut wrong = f.request.clone();
    wrong.target_node_id = f.request.artifact.key.execution_node_id.clone();
    assert_eq!(
        reject(&server.raw(), wrong.try_into().unwrap()).await.code,
        ErrorCode::PermissionDenied
    );
    let mut wrong: api::RetentionRequest = f.request.clone().try_into().unwrap();
    wrong
        .artifact
        .as_option_mut()
        .unwrap()
        .original
        .as_option_mut()
        .unwrap()
        .publication
        .as_option_mut()
        .unwrap()
        .space
        .as_option_mut()
        .unwrap()
        .workspace_id = "another".into();
    wrong
        .artifact
        .as_option_mut()
        .unwrap()
        .output
        .as_option_mut()
        .unwrap()
        .publication
        .as_option_mut()
        .unwrap()
        .space
        .as_option_mut()
        .unwrap()
        .workspace_id = "another".into();
    assert_eq!(
        reject(&server.raw(), wrong).await.code,
        ErrorCode::PermissionDenied
    );
    let forwarded = server.client.via_remote("http://127.0.0.1:1").unwrap();
    assert!(RemoteRetentionTarget::new(forwarded.clone(), server.scope.clone()).is_err());
    assert_eq!(
        reject(&raw(&forwarded), f.request.clone().try_into().unwrap())
            .await
            .code,
        ErrorCode::PermissionDenied
    );
    forwarded.close().await;
    let forwarded_pair = server
        .client
        .via_pair("trove", "p25", "not-resolved-on-wire")
        .await
        .unwrap();
    assert!(RemoteRetentionTarget::new(forwarded_pair.clone(), server.scope.clone()).is_err());
    assert_eq!(
        reject(&raw(&forwarded_pair), f.request.clone().try_into().unwrap())
            .await
            .code,
        ErrorCode::PermissionDenied
    );
    forwarded_pair.close().await;
    let (url, cert) = server.tls.as_ref().unwrap();
    let wrong_bearer =
        Client::peer(url, cert, "wrong-synthetic-token-01234567890123456789").unwrap();
    assert_eq!(
        reject(&raw(&wrong_bearer), f.request.clone().try_into().unwrap())
            .await
            .code,
        ErrorCode::Unauthenticated
    );
    wrong_bearer.close().await;
    let other = rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).unwrap();
    let wrong_trust = Client::peer(url, &other.cert.pem(), retention_support::TOKEN).unwrap();
    let _ = reject(&raw(&wrong_trust), f.request.clone().try_into().unwrap()).await;
    wrong_trust.close().await;
    assert!(matches!(
        f.receiver().get_retention(&f.request.key()).await,
        Err(Error::NotFound)
    ));
    server.close().await;
    f.close(false, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn typed_wire_bounds_reject_bad_save_sets_unknown_fields_and_oversize_without_admission() {
    use buffa::Message;
    let f = Fixture::new(false, true).await;
    let server = Server::start(&f, false).await;
    let original: api::RetentionRequest = f.request.clone().try_into().unwrap();
    assert_eq!(
        RetentionRequest::try_from(original.clone()).unwrap(),
        f.request
    );
    for count in [0, 9] {
        let mut bad = original.clone();
        bad.save_node_ids = (0..count).map(|i| format!("node-{i}")).collect();
        assert!(RetentionRequest::try_from(bad.clone()).is_err());
        let _ = reject(&server.raw(), bad).await;
    }
    let mut bytes = original.encode_to_vec();
    bytes.extend_from_slice(&[0xfa, 0x07, 0x01, 0x00]); // Unknown field 127, length 1.
    let bad = api::RetentionRequest::decode_from_slice(&bytes).unwrap();
    assert!(RetentionRequest::try_from(bad.clone()).is_err());
    let _ = reject(&server.raw(), bad).await;
    let mut bad = original.clone();
    bad.space_epoch =
        "x".repeat(trove_host::execution_placement::replication::control::MAX_CONTROL_BYTES + 1);
    assert!(RetentionRequest::try_from(bad.clone()).is_err());
    let _ = reject(&server.raw(), bad).await;
    let mut get = api::GetRequest {
        space: Some(f.request.artifact.output.space().clone().into()).into(),
        key: Some(f.request.key().try_into().unwrap()).into(),
        ..Default::default()
    };
    get.space.as_option_mut().unwrap().workspace_id = "wrong".into();
    assert_eq!(
        server
            .raw()
            .get_with_options(get, options())
            .await
            .unwrap_err()
            .code,
        ErrorCode::PermissionDenied
    );
    assert!(matches!(
        f.receiver().get_retention(&f.request.key()).await,
        Err(Error::NotFound)
    ));
    server.close().await;
    f.close(false, false).await;
}

#[test]
fn failure_wire_preserves_original_id_primary_and_cleanup_without_raw_error_text() {
    use trove_host::execution_placement::replication::control::ControlFailure;
    let failure = ControlFailure {
        error_id: placement_support::id(),
        primary: RetentionFailure::Cancelled,
        cleanup: vec![RetentionFailure::Storage, RetentionFailure::Unavailable],
    };
    let wire: api::Failure = failure.clone().try_into().unwrap();
    assert_eq!(ControlFailure::try_from(wire.clone()).unwrap(), failure);
    let mut unknown = wire.clone();
    unknown.primary = 999.into();
    assert!(ControlFailure::try_from(unknown).is_err());
    let mut too_many = wire;
    too_many.cleanup = vec![10.into(); 32];
    assert!(ControlFailure::try_from(too_many).is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn target_management_close_joins_captured_run_and_repeated_wait_keeps_failure() {
    let f = Fixture::new(true, true).await;
    let server = Server::start(&f, false).await;
    let mut events = server
        .raw()
        .ensure_with_options(f.request.clone().try_into().unwrap(), options())
        .await
        .unwrap();
    let original = accepted(events.message().await.unwrap().unwrap().to_owned_message());
    let run = f
        .receiver()
        .accepted_run(&f.request, &original.run_id)
        .unwrap();
    let gate = f.lan.gate.as_ref().unwrap();
    tokio::time::timeout(WAIT, gate.entered.cancelled())
        .await
        .unwrap();
    let closed = tokio::time::timeout(WAIT, f.target.management().close())
        .await
        .unwrap()
        .unwrap_err();
    gate.release.cancel();
    let completion = finished(events.message().await.unwrap().unwrap().to_owned_message());
    assert_eq!(completion.accepted, original);
    let failure = completion.outcome.as_ref().unwrap_err();
    assert_eq!(failure.error_id, run.wait().await.unwrap_err().id);
    assert_eq!(failure.error_id, closed.id);
    assert!(events.message().await.unwrap().is_none());
    assert_eq!(
        f.target.management().close().await.unwrap_err().id,
        closed.id
    );
    assert_eq!(
        server.target().cancel_and_wait(&original).await.unwrap(),
        completion
    );
    assert_eq!(
        reject(&server.raw(), f.request.clone().try_into().unwrap())
            .await
            .code,
        ErrorCode::Unavailable
    );
    server.close().await;
    f.close(false, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disconnected_control_never_acknowledges_remote_join_and_original_owner_still_drains() {
    let f = Fixture::new(true, true).await;
    let server = Server::start(&f, false).await;
    let (cancel, shutdown) = tokens();
    let running = tokio::spawn(server.target().ensure(f.request.clone(), cancel, shutdown));
    let gate = f.lan.gate.as_ref().unwrap();
    tokio::time::timeout(WAIT, gate.entered.cancelled())
        .await
        .unwrap();
    server.disconnect().await;
    let error = tokio::time::timeout(WAIT, running)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert!(
        matches!(error, Error::Cleanup { .. }),
        "transport loss must retain unknown cleanup instead of an ACK"
    );
    assert!(
        tokio::time::timeout(WAIT, f.target.management().close())
            .await
            .unwrap()
            .is_err()
    );
    gate.release.cancel();
    let record = f.receiver().get_retention(&f.request.key()).await.unwrap();
    assert!(matches!(
        record.phase,
        RetentionPhase::Cancelled | RetentionPhase::Failed
    ));
    assert!(record.retained.is_none());
    f.close(false, true).await;
}
