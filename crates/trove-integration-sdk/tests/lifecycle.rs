#![cfg(all(unix, feature = "client"))]
mod native_lookup;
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

async fn route_runtime() -> (
    std::sync::Arc<weft_core::service::Owner>,
    std::sync::Arc<weft_route::RouteRuntime>,
) {
    let owner = weft_core::service::Owner::open("sqlite::memory:")
        .await
        .unwrap();
    owner
        .storage(|s| {
            Box::pin(async move {
                weft_route::ensure_schema(s.connection())
                    .await
                    .map_err(weft_core::service::Owner::storage_error)
            })
        })
        .await
        .unwrap();
    let routes = weft_route::attach_routes(&owner, None, Default::default())
        .await
        .unwrap();
    (owner, routes)
}

async fn acquire_direct_permit(
    routes: &weft_route::RouteRuntime,
    request_id: &str,
    attempt: u64,
    cancel: &CancellationToken,
) -> weft_route::RoutePermit {
    routes
        .acquire(
            weft_route::AcquireRoute {
                plugin_id: descriptor().provider.provider_id,
                request_id: request_id.into(),
                attempt,
                selection: weft_route::RouteSelection::Direct,
            },
            cancel.clone(),
        )
        .await
        .unwrap()
}

#[tokio::test]
async fn metadata_lookup_supports_anonymous_and_account_leases_with_byte_bounded_continuation() {
    let h = Harness::new(Behavior::Success).await;
    let (owner, routes) = route_runtime().await;
    let route_cancel = CancellationToken::new();

    // 1. Anonymous lookup with a live host-issued RoutePermit + byte-bounded continuation.
    let attempt1 = Attempt::new("meta-anon-1", 1).unwrap();
    let permit1 = acquire_direct_permit(&routes, "meta-anon-1", 1, &route_cancel).await;
    let (anon_ctx1, route_digest1) =
        trove_integration_sdk::encode_anonymous_route_context(permit1.lease()).unwrap();
    let queries: Vec<p::MetadataLookupQuery> = (0..4)
        .map(|i| p::MetadataLookupQuery {
            query_id: format!("q-{i}"),
            key: p::MetadataLookupKey::ReleaseCode {
                code: "LARGE".into(),
                hints: None,
            },
            requested_fields: vec!["title".into(), "body_text".into()],
            max_candidates: 2,
        })
        .collect();
    let page1 = h
        .client
        .lookup_metadata(
            &attempt1,
            &permit1,
            p::MetadataLookupRequest {
                binding: p::ExecutionBinding::Anonymous(p::AnonymousBinding {
                    workspace_id: "workspace".into(),
                    route_digest: route_digest1,
                    capability_version: p::VERSION,
                }),
                queries: queries.clone(),
                max_response_bytes: p::MIN_METADATA_RESPONSE_BYTES,
            },
            anon_ctx1,
            DEADLINE,
        )
        .await
        .unwrap();
    permit1.release().await.unwrap();
    assert!(page1.truncated);
    let next_idx = page1.next_query_index.expect("next_query_index set") as usize;
    assert_eq!(next_idx, page1.entries.len());
    assert!((1..queries.len()).contains(&next_idx));
    assert_eq!(
        page1.entries[0].candidates[0].provenance.endpoint_kind,
        "anon:direct"
    );

    // Continue from `next_idx` on a fresh attempt and live RoutePermit.
    let attempt2 = Attempt::new("meta-anon-2", 1).unwrap();
    let permit2 = acquire_direct_permit(&routes, "meta-anon-2", 1, &route_cancel).await;
    let (anon_ctx2, route_digest2) =
        trove_integration_sdk::encode_anonymous_route_context(permit2.lease()).unwrap();
    let page2 = h
        .client
        .lookup_metadata(
            &attempt2,
            &permit2,
            p::MetadataLookupRequest {
                binding: p::ExecutionBinding::Anonymous(p::AnonymousBinding {
                    workspace_id: "workspace".into(),
                    route_digest: route_digest2,
                    capability_version: p::VERSION,
                }),
                queries: queries[next_idx..].to_vec(),
                max_response_bytes: p::MIN_METADATA_RESPONSE_BYTES,
            },
            anon_ctx2,
            DEADLINE,
        )
        .await
        .unwrap();
    permit2.release().await.unwrap();
    assert!(!page2.truncated);
    assert_eq!(page2.next_query_index, None);
    assert_eq!(page1.entries.len() + page2.entries.len(), queries.len());

    // 2. Single oversized entry truncates body_text safely at index 0 rather than failing framing.
    let attempt_huge = Attempt::new("meta-anon-huge", 1).unwrap();
    let permit_huge = acquire_direct_permit(&routes, "meta-anon-huge", 1, &route_cancel).await;
    let (huge_ctx, huge_digest) =
        trove_integration_sdk::encode_anonymous_route_context(permit_huge.lease()).unwrap();
    let huge_reply = h
        .client
        .lookup_metadata(
            &attempt_huge,
            &permit_huge,
            p::MetadataLookupRequest {
                binding: p::ExecutionBinding::Anonymous(p::AnonymousBinding {
                    workspace_id: "workspace".into(),
                    route_digest: huge_digest,
                    capability_version: p::VERSION,
                }),
                queries: vec![p::MetadataLookupQuery {
                    query_id: "huge-0".into(),
                    key: p::MetadataLookupKey::ReleaseCode {
                        code: "HUGE".into(),
                        hints: None,
                    },
                    requested_fields: vec![],
                    max_candidates: 1,
                }],
                max_response_bytes: p::MIN_METADATA_RESPONSE_BYTES,
            },
            huge_ctx,
            DEADLINE,
        )
        .await
        .unwrap();
    permit_huge.release().await.unwrap();
    assert!(!huge_reply.truncated);
    assert_eq!(huge_reply.entries.len(), 1);
    assert!(
        huge_reply.entries[0].candidates[0]
            .metadata
            .body_text
            .as_deref()
            .is_some_and(|s| !s.is_empty() && s.len() < p::MIN_METADATA_RESPONSE_BYTES as usize)
    );

    // 3. Client rejects revoked, mismatched, or spoofed-context RoutePermits before IPC.
    let revoked_cancel = CancellationToken::new();
    let revoked_permit = acquire_direct_permit(&routes, "meta-revoked", 1, &revoked_cancel).await;
    let (revoked_ctx, revoked_digest) =
        trove_integration_sdk::encode_anonymous_route_context(revoked_permit.lease()).unwrap();
    revoked_cancel.cancel();
    tokio::time::timeout(DEADLINE, revoked_permit.cancellation().cancelled())
        .await
        .unwrap();
    let revoked_err = h
        .client
        .lookup_metadata(
            &Attempt::new("meta-revoked", 1).unwrap(),
            &revoked_permit,
            p::MetadataLookupRequest {
                binding: p::ExecutionBinding::Anonymous(p::AnonymousBinding {
                    workspace_id: "workspace".into(),
                    route_digest: revoked_digest,
                    capability_version: p::VERSION,
                }),
                queries: vec![queries[0].clone()],
                max_response_bytes: p::DEFAULT_METADATA_RESPONSE_BYTES,
            },
            revoked_ctx,
            DEADLINE,
        )
        .await
        .unwrap_err();
    assert!(matches!(
        revoked_err.source,
        CallFailure::Protocol(p::Error::Mismatch("route permit cancelled"))
    ));
    assert!(revoked_err.correlation.request_digest.is_none());
    assert!(revoked_err.correlation.delivered_invocation.is_none());
    revoked_permit.release().await.unwrap();

    // Spoofed route JSON in context differing from live permit must be rejected.
    let live_permit = acquire_direct_permit(&routes, "meta-spoof", 1, &route_cancel).await;
    let mut spoofed_lease = live_permit.lease().clone();
    spoofed_lease.lease_id = uuid::Uuid::now_v7().to_string();
    let (spoofed_ctx, spoofed_digest) =
        trove_integration_sdk::encode_anonymous_route_context(&spoofed_lease).unwrap();
    let spoof_err = h
        .client
        .lookup_metadata(
            &Attempt::new("meta-spoof", 1).unwrap(),
            &live_permit,
            p::MetadataLookupRequest {
                binding: p::ExecutionBinding::Anonymous(p::AnonymousBinding {
                    workspace_id: "workspace".into(),
                    route_digest: spoofed_digest,
                    capability_version: p::VERSION,
                }),
                queries: vec![queries[0].clone()],
                max_response_bytes: p::DEFAULT_METADATA_RESPONSE_BYTES,
            },
            spoofed_ctx,
            DEADLINE,
        )
        .await
        .unwrap_err();
    assert!(matches!(
        spoof_err.source,
        CallFailure::Protocol(p::Error::Mismatch(_))
    ));
    // Mismatched RoutePermit (issued for a different request_id) must be rejected.
    let mismatch_err = h
        .client
        .lookup_metadata(
            &Attempt::new("meta-different-req", 1).unwrap(),
            &live_permit,
            p::MetadataLookupRequest {
                binding: p::ExecutionBinding::Anonymous(p::AnonymousBinding {
                    workspace_id: "workspace".into(),
                    route_digest: trove_integration_sdk::route_lease_digest(live_permit.lease())
                        .unwrap(),
                    capability_version: p::VERSION,
                }),
                queries: vec![queries[0].clone()],
                max_response_bytes: p::DEFAULT_METADATA_RESPONSE_BYTES,
            },
            trove_integration_sdk::encode_anonymous_route_context(live_permit.lease())
                .unwrap()
                .0,
            DEADLINE,
        )
        .await
        .unwrap_err();
    assert!(matches!(
        mismatch_err.source,
        CallFailure::Protocol(p::Error::Mismatch("route lease invocation"))
    ));
    assert!(mismatch_err.correlation.request_digest.is_none());
    assert!(mismatch_err.correlation.delivered_invocation.is_none());
    live_permit.release().await.unwrap();

    // 4. Account-bound lookup requires matching account_ref and live RoutePermit.
    let acct_exec = execution(p::Capability::MetadataLookup);
    let acct_id = acct_exec.binding.account.id.to_string();
    let acct_attempt = Attempt::new("meta-acct-1", 1).unwrap();
    acct_attempt.bind_account_ref(Some(&acct_id)).unwrap();
    let acct_permit = acquire_direct_permit(&routes, "meta-acct-1", 1, &route_cancel).await;
    let acct_ctx = serde_json::to_vec(&serde_json::json!({
        "token": "secret-token",
        "route": acct_permit.lease(),
    }))
    .unwrap();
    let acct_reply = h
        .client
        .lookup_metadata(
            &acct_attempt,
            &acct_permit,
            p::MetadataLookupRequest {
                binding: p::ExecutionBinding::Account(acct_exec.binding.clone()),
                queries: vec![p::MetadataLookupQuery {
                    query_id: "acct-q0".into(),
                    key: p::MetadataLookupKey::CanonicalExternalId {
                        provider: descriptor().provider.provider_id,
                        key: "work:42".into(),
                    },
                    requested_fields: vec!["title".into()],
                    max_candidates: 1,
                }],
                max_response_bytes: p::DEFAULT_METADATA_RESPONSE_BYTES,
            },
            acct_ctx,
            DEADLINE,
        )
        .await
        .unwrap();
    acct_permit.release().await.unwrap();
    assert_eq!(acct_reply.entries.len(), 1);
    assert_eq!(
        acct_reply.entries[0].candidates[0].provenance.endpoint_kind,
        format!("acct:{acct_id}:direct")
    );

    // 5. Server-side dispatch rejects anonymous calls that smuggle credentials.
    let bad_permit = acquire_direct_permit(&routes, "meta-raw-creds", 1, &route_cancel).await;
    let bad_digest = trove_integration_sdk::route_lease_digest(bad_permit.lease()).unwrap();
    let smuggled_ctx = serde_json::to_vec(&serde_json::json!({
        "route": bad_permit.lease(),
        "cookie": "should-be-rejected",
    }))
    .unwrap();
    let raw_inv = h
        .raw
        .open(Invocation {
            request_id: "meta-raw-creds".into(),
            attempt: 1,
            instance_id: h.client.handle().manifest().instance_id.clone(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    let raw_env = p::RequestEnvelope {
        version: p::VERSION,
        context_digest: p::digest_bytes(&smuggled_ctx),
        request: p::Request::LookupMetadata(p::MetadataLookupRequest {
            binding: p::ExecutionBinding::Anonymous(p::AnonymousBinding {
                workspace_id: "workspace".into(),
                route_digest: bad_digest,
                capability_version: p::VERSION,
            }),
            queries: vec![p::MetadataLookupQuery {
                query_id: "q-bad".into(),
                key: p::MetadataLookupKey::Url {
                    url: "https://catalog.example.test/works/1".into(),
                },
                requested_fields: vec![],
                max_candidates: 1,
            }],
            max_response_bytes: p::DEFAULT_METADATA_RESPONSE_BYTES,
        }),
    };
    let err = h
        .raw
        .action(ActionRequest {
            invocation: Some(raw_inv.clone()).into(),
            action: p::ACTION.into(),
            payload: p::encode_request(&raw_env).unwrap(),
            context: smuggled_ctx,
            ..Default::default()
        })
        .await
        .map(|_| ())
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::FailedPrecondition);
    h.raw.cancel(raw_inv).await.unwrap();
    bad_permit.release().await.unwrap();

    // Server-side dispatch rejects account-bound lookup when invocation lacks matching account_ref.
    let no_acct_permit = acquire_direct_permit(&routes, "meta-raw-no-acct", 1, &route_cancel).await;
    let no_acct_ctx = serde_json::to_vec(&serde_json::json!({
        "route": no_acct_permit.lease(),
        "token": "secret",
    }))
    .unwrap();
    let no_acct_inv = h
        .raw
        .open(Invocation {
            request_id: "meta-raw-no-acct".into(),
            attempt: 1,
            instance_id: h.client.handle().manifest().instance_id.clone(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    let no_acct_env = p::RequestEnvelope {
        version: p::VERSION,
        context_digest: p::digest_bytes(&no_acct_ctx),
        request: p::Request::LookupMetadata(p::MetadataLookupRequest {
            binding: p::ExecutionBinding::Account(acct_exec.binding),
            queries: vec![p::MetadataLookupQuery {
                query_id: "q-no-acct".into(),
                key: p::MetadataLookupKey::Url {
                    url: "https://catalog.example.test/works/2".into(),
                },
                requested_fields: vec![],
                max_candidates: 1,
            }],
            max_response_bytes: p::DEFAULT_METADATA_RESPONSE_BYTES,
        }),
    };
    let err = h
        .raw
        .action(ActionRequest {
            invocation: Some(no_acct_inv.clone()).into(),
            action: p::ACTION.into(),
            payload: p::encode_request(&no_acct_env).unwrap(),
            context: no_acct_ctx,
            ..Default::default()
        })
        .await
        .map(|_| ())
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::Unauthenticated);
    h.raw.cancel(no_acct_inv).await.unwrap();
    no_acct_permit.release().await.unwrap();

    drop(routes);
    owner.close().await.unwrap();
    h.close(false).await;
}
