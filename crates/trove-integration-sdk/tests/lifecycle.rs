#![cfg(all(unix, feature = "client"))]
mod support;
use support::*;
use trove_integration_protocol as p;
use trove_integration_sdk::CallFailure;
use weft_plugin_host::Attempt;
use weft_plugin_sdk::*;

#[tokio::test]
async fn file_and_typed_action_share_instance_and_ack_only_after_child_pipes_scratch_finish() {
    let mut h = Harness::new(Behavior::Success).await;
    let client = h.client.clone();
    let mut call = tokio::spawn(async move {
        client
            .session(
                &Attempt::new("session", 1).unwrap(),
                session(),
                b"private context".to_vec(),
                DEADLINE,
            )
            .await
    });
    let mut started = h.started().await;
    assert_eq!(
        started.invocation.instance_id,
        h.client.handle().manifest().instance_id
    );
    assert_ne!(started.invocation.lease_id, 0);
    assert_eq!(h.finishing.recv().await.unwrap(), started.invocation);
    pending(&mut call).await;
    release(&mut started).await;
    h.reaped(&started).await;
    call.await.unwrap().unwrap();
    let mut stream = h
        .client
        .handle()
        .discover_stream(
            &Attempt::new("file", 1).unwrap(),
            DiscoverRequest {
                target: "file".into(),
                page_size: 1,
                describe_only: true,
                ..Default::default()
            },
            DEADLINE,
        )
        .unwrap();
    let file = stream.message().await.unwrap().unwrap();
    assert!(stream.message().await.unwrap().is_none());
    assert_eq!(file.entry.id, "file");
    assert_eq!(
        file.invocation.as_option().unwrap().instance_id,
        started.invocation.instance_id
    );
    assert_eq!(
        h.provider
            .hooks()
            .iter()
            .filter(|i| key(i) == key(&started.invocation))
            .count(),
        1
    );
    h.close(false).await;
}

#[tokio::test]
async fn observer_loss_duplicate_cancel_and_finishing_open_wait_without_replaying() {
    let mut h = Harness::new(Behavior::Pending).await;
    let client = h.client.clone();
    let observer = tokio::spawn(async move {
        client
            .session(
                &Attempt::new("abandoned", 1).unwrap(),
                session(),
                vec![],
                DEADLINE,
            )
            .await
    });
    let mut started = h.started().await;
    observer.abort();
    assert!(observer.await.unwrap_err().is_cancelled());
    assert_eq!(h.finishing.recv().await.unwrap(), started.invocation);
    let raw = h.raw.clone();
    let invocation = started.invocation.clone();
    let mut cancel = tokio::spawn(async move { raw.cancel(invocation).await.map(|_| ()) });
    let raw = h.raw.clone();
    let mut invocation = started.invocation.clone();
    invocation.lease_id = 0;
    let mut open = tokio::spawn(async move { raw.open(invocation).await.map(|v| v.into_owned()) });
    pending(&mut cancel).await;
    pending(&mut open).await;
    assert!(started.scratch.exists());
    release(&mut started).await;
    h.reaped(&started).await;
    cancel.await.unwrap().unwrap();
    assert_eq!(open.await.unwrap().unwrap_err().code, ErrorCode::Aborted);
    h.raw.cancel(started.invocation.clone()).await.unwrap();
    assert_eq!(
        h.provider
            .hooks()
            .iter()
            .filter(|i| key(i) == key(&started.invocation))
            .count(),
        1
    );
    assert!(h.started.try_recv().is_err());
    h.close(false).await;
}

#[tokio::test]
async fn business_error_does_not_become_sticky_cleanup_error() {
    let mut h = Harness::new(Behavior::BusinessError).await;
    let client = h.client.clone();
    let call = tokio::spawn(async move {
        client
            .session(
                &Attempt::new("denied", 1).unwrap(),
                session(),
                vec![],
                DEADLINE,
            )
            .await
    });
    let mut started = h.started().await;
    h.finishing.recv().await.unwrap();
    release(&mut started).await;
    h.reaped(&started).await;
    let error = call.await.unwrap().unwrap_err();
    assert!(
        matches!(error.source, CallFailure::Transport(weft_plugin_host::Error::Rpc(ref e)) if e.code == ErrorCode::PermissionDenied)
    );
    h.raw.cancel(started.invocation).await.unwrap();
    trove_integration_sdk::Client::attach(
        h.client.handle().clone(),
        &Attempt::new("describe-again", 1).unwrap(),
        DEADLINE,
    )
    .await
    .unwrap();
    h.close(false).await;
}

#[tokio::test]
async fn real_unlink_failure_survives_active_removal_cancel_new_open_and_close() {
    let mut h = Harness::new(Behavior::Success).await;
    let client = h.client.clone();
    let call = tokio::spawn(async move {
        client
            .session(
                &Attempt::new("unlink-error", 1).unwrap(),
                session(),
                vec![],
                DEADLINE,
            )
            .await
    });
    let mut started = h.started().await;
    h.finishing.recv().await.unwrap();
    std::fs::remove_file(started.scratch.join("partial")).unwrap();
    std::fs::create_dir(started.scratch.join("partial")).unwrap(); // Actual remove_file failure.
    release(&mut started).await;
    h.reaped(&started).await;
    let error = call.await.unwrap().unwrap_err();
    assert!(matches!(
        error.source,
        CallFailure::Transport(weft_plugin_host::Error::Cleanup(_))
    ));
    assert_eq!(
        h.raw
            .cancel(started.invocation.clone())
            .await
            .map(|_| ())
            .unwrap_err()
            .code,
        ErrorCode::Internal
    );
    let mut open = started.invocation;
    open.request_id = "after-failure".into();
    open.lease_id = 0;
    assert_eq!(
        h.raw
            .open(open)
            .await
            .map(|value| value.into_owned())
            .unwrap_err()
            .code,
        ErrorCode::Internal
    );
    h.close(true).await;
}

#[tokio::test]
async fn shutdown_joins_accepted_cleanup_after_action_observer_is_gone() {
    let mut h = Harness::new(Behavior::Pending).await;
    let client = h.client.clone();
    let call = tokio::spawn(async move {
        client
            .session(
                &Attempt::new("closing", 1).unwrap(),
                session(),
                vec![],
                DEADLINE,
            )
            .await
    });
    let mut started = h.started().await;
    call.abort();
    let _ = call.await;
    h.finishing.recv().await.unwrap();
    let raw = h.raw.clone();
    let mut shutdown =
        tokio::spawn(async move { raw.shutdown(Empty::default()).await.map(|_| ()) });
    pending(&mut shutdown).await;
    release(&mut started).await;
    h.reaped(&started).await;
    shutdown.await.unwrap().unwrap();
    h.close(false).await;
}

#[tokio::test]
async fn dispatch_outer_error_preserves_fence_and_is_not_retried_or_classified_not_sent() {
    let mut h = Harness::new(Behavior::Success).await;
    let request = dispatch_request();
    let expected = request.dispatch.clone();
    let client = h.client.clone();
    let call = tokio::spawn(async move {
        client
            .dispatch(
                &Attempt::new("external-once", 1).unwrap(),
                request,
                b"credentials".to_vec(),
                DEADLINE,
            )
            .await
    });
    let mut started = h.started().await;
    h.finishing.recv().await.unwrap();
    release(&mut started).await;
    h.reaped(&started).await;
    let error = call.await.unwrap().unwrap_err();
    assert_eq!(error.correlation.dispatch, Some(expected));
    assert!(error.correlation.request_digest.is_some());
    assert_eq!(
        error.correlation.requested_invocation.request_id,
        "external-once"
    );
    assert!(
        matches!(error.source, CallFailure::Transport(weft_plugin_host::Error::Rpc(ref e)) if e.code == ErrorCode::Unavailable)
    );
    assert_eq!(
        h.provider
            .hooks()
            .iter()
            .filter(|i| key(i) == key(&started.invocation))
            .count(),
        1
    );
    assert!(h.started.try_recv().is_err());
    h.close(false).await;
}

#[tokio::test]
async fn context_digest_and_unknown_version_fail_before_provider_dispatch() {
    let h = Harness::new(Behavior::Success).await;
    for (name, version, context) in [
        ("bad-context", p::VERSION, b"different".to_vec()),
        ("bad-version", 2, vec![]),
    ] {
        let invocation = h
            .raw
            .open(Invocation {
                request_id: name.into(),
                attempt: 1,
                instance_id: h.client.handle().manifest().instance_id.clone(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_owned();
        let envelope = p::RequestEnvelope {
            version,
            context_digest: p::digest_bytes(&[]),
            request: p::Request::Session(session()),
        };
        let payload = p::encode_bounded(&envelope, p::MAX_PAYLOAD_BYTES).unwrap();
        let error = h
            .raw
            .action(ActionRequest {
                invocation: Some(invocation.clone()).into(),
                action: p::ACTION.into(),
                payload,
                context,
                ..Default::default()
            })
            .await
            .map(|_| ())
            .unwrap_err();
        assert!(matches!(
            error.code,
            ErrorCode::FailedPrecondition | ErrorCode::Unimplemented
        ));
        h.raw.cancel(invocation.clone()).await.unwrap();
        assert_eq!(
            h.provider
                .hooks()
                .iter()
                .filter(|i| key(i) == key(&invocation))
                .count(),
            1
        );
    }
    assert_eq!(h.provider.hooks().len(), 3); // Describe plus two begun invalid calls.
    h.close(false).await;
}
