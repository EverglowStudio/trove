//! End-to-end security & semantic parity integration tests for Track W1B-1:
//! - Portable `trove-management` / `driver/management.rs` + `RestrictedManagementTransport`
//! - Endpoint normalization & URL credential / non-HTTPS / query / fragment rejection
//! - HTTP redirect rejection (301/302/303/307/308) against a real local HTTP Connect server
//! - Zero ambient cookies/credentials & distinct dual-token (`Authorization: Bearer` +
//!   `x-trove-management`) header binding
//! - Strict upstream error body & token redaction across snapshots, envelopes, errors, and proofs
//! - Mid-stream authorization revocation abort + post-revocation pre-flight rejection
//! - Cross-workspace isolation (reject mismatched workspace & filter foreign rows)
//! - Uniform `pending, targets=0`, explicit `queued`, and live-authorized `can_retry` semantics
//! - `TroveUiPortableManagement` ordered `UiSnapshotEnvelope` streams (`states_json`,
//!   `observe_states`, pure-pending out-of-commit updates) and sanitized R3 lifecycle proof export

#![cfg(unix)]

use bytes::Bytes;
use connectrpc::{
    ConnectError, ErrorCode,
    client::{ClientTransport, HttpClient},
};
use futures::StreamExt;
use http::{
    HeaderMap, Request, Response, StatusCode,
    header::{AUTHORIZATION, COOKIE, PROXY_AUTHORIZATION, REFERER},
};
use http_body::Frame;
use http_body_util::{BodyExt, Empty, Full, StreamBody, combinators::UnsyncBoxBody};
use hyper::{body::Incoming, service::service_fn};
use hyper_util::{
    rt::{TokioExecutor, TokioIo},
    server::conn::auto::Builder as ServerBuilder,
};
use serde_json::Value;
use std::{
    convert::Infallible,
    net::SocketAddr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::{
    net::TcpListener,
    sync::{mpsc, oneshot},
    task::JoinHandle,
};
use trove_ffi::{TroveLibrary, TroveUiApp, UiFfiError, UiSnapshotEnvelope, UiTaskRef};
use trove_management::api;
use trove_ui::{
    ActivityIntent, JobObservationKey, ObservedJobState, PortableManagementSnapshot,
    RouteChoiceValue, RouteOpsIntent, RouteOpsReply, SubscriptionOpsIntent, UiErrorCode,
    WaitingReason,
    driver::{
        MANAGEMENT_HEADER_NAME, RestrictedManagementFetchConfig, RestrictedManagementTransport,
    },
    management_ops::portable::PortableManagementLifecycleProof,
};

struct LocalHost {
    app: Arc<TroveUiApp>,
    library: Arc<TroveLibrary>,
    _dir: tempfile::TempDir,
}

impl LocalHost {
    async fn open(workspace_id: &str) -> Self {
        let dir = tempfile::tempdir().expect("create tempdir");
        let root = dir.path().join("lib").display().to_string();
        let library = TroveLibrary::initialize_local(root, workspace_id.to_owned())
            .await
            .expect("initialize local library");
        let app = TroveUiApp::from_library(library.clone(), "node-local".into(), None)
            .expect("create TroveUiApp");
        Self {
            app,
            library,
            _dir: dir,
        }
    }

    async fn close(self) {
        let _ = self.app.close().await;
        let report = self.library.close().await;
        assert!(
            report.first_error.is_none(),
            "library close failed: {:?}",
            report.first_error
        );
    }
}

fn connect_envelope(flags: u8, payload: &[u8]) -> Bytes {
    let mut out = Vec::with_capacity(5 + payload.len());
    out.push(flags);
    out.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    out.extend_from_slice(payload);
    Bytes::from(out)
}

type ServerBody = UnsyncBoxBody<Bytes, Infallible>;

fn json_ok<T: serde::Serialize>(msg: &T) -> Response<ServerBody> {
    let bytes = serde_json::to_vec(msg).expect("serialize Connect JSON message");
    Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "application/json")
        .body(
            Full::new(Bytes::from(bytes))
                .map_err(|never| match never {})
                .boxed_unsync(),
        )
        .unwrap()
}

struct TestServer {
    addr: SocketAddr,
    handle: JoinHandle<()>,
}

impl TestServer {
    async fn start<F, Fut>(handler: F) -> Self
    where
        F: Fn(Request<Incoming>) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Response<ServerBody>> + Send + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind tcp");
        let addr = listener.local_addr().expect("local addr");
        let handler = Arc::new(handler);
        let handle = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let handler = Arc::clone(&handler);
                tokio::spawn(async move {
                    let io = TokioIo::new(stream);
                    let svc = service_fn(move |req| {
                        let handler = Arc::clone(&handler);
                        async move { Ok::<_, Infallible>(handler(req).await) }
                    });
                    let _ = ServerBuilder::new(TokioExecutor::new())
                        .serve_connection(io, svc)
                        .await;
                });
            }
        });
        Self { addr, handle }
    }

    fn base_url(&self) -> String {
        format!("http://{}", self.addr)
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

async fn wait_envelope_matching(
    stream: &mut rust_runtime::BoxStream<'static, Result<String, UiFfiError>>,
    predicate: impl Fn(&UiSnapshotEnvelope, &PortableManagementSnapshot) -> bool,
) -> (UiSnapshotEnvelope, PortableManagementSnapshot) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(item) = stream.next().await {
            let raw = item.expect("stream envelope ok");
            let env: UiSnapshotEnvelope =
                serde_json::from_str(&raw).expect("parse UiSnapshotEnvelope");
            let snap: PortableManagementSnapshot =
                serde_json::from_str(&env.json).expect("parse PortableManagementSnapshot");
            if predicate(&env, &snap) {
                return (env, snap);
            }
        }
        panic!("portable management states stream closed before condition matched");
    })
    .await
    .expect("timed out waiting for portable management envelope")
}

#[tokio::test]
async fn endpoint_and_token_security_validation_rejects_unsafe_configs() {
    let host = LocalHost::open("ws-sec-val").await;

    // 1. Unsafe endpoints rejected by browser_fetch entrypoint without leaking secrets.
    for bad_endpoint in [
        "http://nas.example.invalid:8443",
        "http://127.0.0.2:8443",
        "ws://127.0.0.1:8443",
        "file:///tmp/management.sock",
        concat!("https://admin:URL_CRED_SECRET_999", "@nas.example.invalid"),
        "https://nas.example.invalid?token=QUERY_SECRET_888",
        "https://nas.example.invalid#frag",
    ] {
        let err = host
            .app
            .open_portable_management_browser_fetch(
                bad_endpoint.into(),
                "node-remote".into(),
                "ws-sec-val".into(),
                "bearer-distinct-1".into(),
                "mgmt-distinct-2".into(),
            )
            .err()
            .unwrap_or_else(|| panic!("must reject unsafe endpoint `{bad_endpoint}`"));
        assert!(
            matches!(err, UiFfiError::InvalidInput { .. }),
            "expected InvalidInput for `{bad_endpoint}`, got {err:?}"
        );
        let msg = format!("{err:?}");
        assert!(!msg.contains("URL_CRED_SECRET_999"));
        assert!(!msg.contains("QUERY_SECRET_888"));
    }

    // 2. Identical or missing tokens rejected.
    for (bearer, mgmt) in [
        ("", "mgmt-tok"),
        ("bearer-tok", ""),
        ("identical-tok", "identical-tok"),
        ("bad\r\ntok", "mgmt-tok"),
    ] {
        assert!(
            host.app
                .open_portable_management_browser_fetch(
                    "https://nas.example.invalid".into(),
                    "node-remote".into(),
                    "ws-sec-val".into(),
                    bearer.into(),
                    mgmt.into(),
                )
                .is_err(),
            "must reject invalid token pair"
        );
    }

    // 3. Cross-workspace mismatch rejected with PermissionDenied.
    let cross_ws = host
        .app
        .open_portable_management_browser_fetch(
            "https://nas.example.invalid".into(),
            "node-remote".into(),
            "ws-foreign".into(),
            "bearer-distinct-1".into(),
            "mgmt-distinct-2".into(),
        )
        .err()
        .expect("cross-workspace must fail");
    assert!(
        matches!(cross_ws, UiFfiError::PermissionDenied { .. }),
        "expected PermissionDenied, got {cross_ws:?}"
    );

    // 4. Explicitly disabled remote management rejected with PermissionDenied.
    host.app
        .set_management_authorization(false, false, None)
        .await
        .expect("disable management authorization");
    let disabled = host
        .app
        .open_portable_management_browser_fetch(
            "https://nas.example.invalid".into(),
            "node-remote".into(),
            "ws-sec-val".into(),
            "bearer-distinct-1".into(),
            "mgmt-distinct-2".into(),
        )
        .err()
        .expect("disabled remote management must fail");
    assert!(
        matches!(disabled, UiFfiError::PermissionDenied { .. }),
        "expected PermissionDenied, got {disabled:?}"
    );

    host.close().await;
}

#[tokio::test]
async fn real_http_connect_redirect_rejection_zero_ambient_headers_dual_tokens_and_redaction() {
    let bearer_secret = "BEARER_SECRET_TOKEN_ALPHA_777";
    let mgmt_secret = "MGMT_SECRET_TOKEN_BETA_888";

    let captured_headers: Arc<Mutex<Vec<HeaderMap>>> = Arc::new(Mutex::new(Vec::new()));
    let redirect_target_hits = Arc::new(AtomicU64::new(0));
    let server_mode: Arc<Mutex<String>> = Arc::new(Mutex::new("ok".into()));

    let captured_srv = Arc::clone(&captured_headers);
    let hits_srv = Arc::clone(&redirect_target_hits);
    let mode_srv = Arc::clone(&server_mode);

    let server = TestServer::start(move |req| {
        let captured = Arc::clone(&captured_srv);
        let hits = Arc::clone(&hits_srv);
        let mode = Arc::clone(&mode_srv);
        async move {
            let path = req.uri().path().to_owned();
            if path.starts_with("/redirect-target") {
                hits.fetch_add(1, Ordering::AcqRel);
                return json_ok(&api::RouteList::default());
            }
            captured.lock().unwrap().push(req.headers().clone());
            let current_mode = mode.lock().unwrap().clone();
            match current_mode.as_str() {
                "301" | "302" | "303" | "307" | "308" => {
                    let code = StatusCode::from_u16(current_mode.parse().unwrap()).unwrap();
                    Response::builder()
                        .status(code)
                        .header(
                            "location",
                            "/redirect-target?steal=LOCATION_LEAK_SECRET_555",
                        )
                        .body(Empty::new().map_err(|never| match never {}).boxed_unsync())
                        .unwrap()
                }
                "403_leaky" => Response::builder()
                    .status(StatusCode::FORBIDDEN)
                    .header("content-type", "application/json")
                    .body(
                        Full::new(Bytes::from(format!(
                            r#"{{"code":"permission_denied","message":"UPSTREAM_LEAK_BODY {bearer_secret} {mgmt_secret}"}}"#
                        )))
                        .map_err(|never| match never {})
                        .boxed_unsync(),
                    )
                    .unwrap(),
                "500_raw" => Response::builder()
                    .status(StatusCode::INTERNAL_SERVER_ERROR)
                    .header("content-type", "text/plain")
                    .body(
                        Full::new(Bytes::from_static(
                            b"RAW_STACK_TRACE_SECRET_999 https://internal.nas/secret",
                        ))
                        .map_err(|never| match never {})
                        .boxed_unsync(),
                    )
                    .unwrap(),
                _ => json_ok(&api::RouteList::default()),
            }
        }
    })
    .await;

    let (cfg, auth) = RestrictedManagementFetchConfig::new(
        &server.base_url(),
        "node-remote",
        "ws-sec-http",
        bearer_secret,
        mgmt_secret,
    )
    .expect("valid loopback config");
    let cfg = cfg.with_json(true);
    let transport = RestrictedManagementTransport::new(
        cfg.clone(),
        auth.clone(),
        HttpClient::plaintext(),
    )
    .expect("construct restricted transport");

    // 1. Verify ambient cookies/credentials are stripped and exact dual tokens reach the server.
    let req = Request::builder()
        .method(http::Method::POST)
        .uri(format!(
            "{}/trove.management.v1.ManagementService/ListRoutes",
            server.base_url()
        ))
        .header("content-type", "application/json")
        .header(COOKIE, "sid=AMBIENT_COOKIE_SHOULD_NOT_SEND")
        .header(PROXY_AUTHORIZATION, "Basic AMBIENT_PROXY")
        .header(REFERER, "https://app.invalid/private")
        .header("x-weft-pair", "AMBIENT_PAIR")
        .header("x-weft-remote", "AMBIENT_REMOTE")
        .body(connectrpc::client::full_body(Bytes::from_static(b"{}")))
        .unwrap();
    let resp = transport.send(req).await.expect("200 OK");
    assert_eq!(resp.status(), StatusCode::OK);
    let last_headers = captured_headers.lock().unwrap().last().unwrap().clone();
    assert!(last_headers.get(COOKIE).is_none());
    assert!(last_headers.get(PROXY_AUTHORIZATION).is_none());
    assert!(last_headers.get(REFERER).is_none());
    assert!(last_headers.get("x-weft-pair").is_none());
    assert!(last_headers.get("x-weft-remote").is_none());
    assert_eq!(
        last_headers.get(AUTHORIZATION).unwrap().to_str().unwrap(),
        format!("Bearer {bearer_secret}")
    );
    assert_eq!(
        last_headers
            .get(MANAGEMENT_HEADER_NAME)
            .unwrap()
            .to_str()
            .unwrap(),
        mgmt_secret
    );

    // 2. Verify ALL 3xx redirects (301/302/303/307/308) are rejected without following or leaking Location.
    for code in ["301", "302", "303", "307", "308"] {
        *server_mode.lock().unwrap() = code.into();
        let req = Request::builder()
            .method(http::Method::POST)
            .uri(format!(
                "{}/trove.management.v1.ManagementService/ListRoutes",
                server.base_url()
            ))
            .header("content-type", "application/json")
            .body(connectrpc::client::full_body(Bytes::from_static(b"{}")))
            .unwrap();
        let err = transport
            .send(req)
            .await
            .expect_err(&format!("HTTP {code} must be rejected"));
        assert_eq!(err.code, ErrorCode::PermissionDenied);
        let text = format!("{err:?} {err}");
        assert!(!text.contains("LOCATION_LEAK_SECRET_555"));
        assert!(!text.contains("/redirect-target"));
    }
    assert_eq!(
        redirect_target_hits.load(Ordering::Acquire),
        0,
        "redirect target MUST NEVER be contacted"
    );

    // 3. Verify upstream error bodies (403 JSON & 500 raw) are strictly redacted in UI snapshots & proofs.
    let host = LocalHost::open("ws-sec-http").await;
    host.app
        .set_management_authorization(false, true, Some("node-remote".into()))
        .await
        .expect("authorize remote");
    let (cfg2, auth2) = RestrictedManagementFetchConfig::new(
        &server.base_url(),
        "node-remote",
        "ws-sec-http",
        bearer_secret,
        mgmt_secret,
    )
    .unwrap();
    let mgmt = host
        .app
        .open_portable_management_with_restricted_transport(
            cfg2.with_json(true),
            auth2,
            HttpClient::plaintext(),
        )
        .expect("open restricted management");
    let mut states = mgmt.states_json();
    let _initial = states.next().await.unwrap().unwrap();

    for err_mode in ["403_leaky", "500_raw"] {
        *server_mode.lock().unwrap() = err_mode.into();
        mgmt.dispatch_subscriptions_json(
            serde_json::to_string(&SubscriptionOpsIntent::LoadProviderGroups).unwrap(),
        )
        .await
        .expect("dispatch load provider groups");
        let (env, snap) = wait_envelope_matching(&mut states, |_, s| {
            s.subscriptions.last_error.is_some()
        })
        .await;
        let expected_code = if err_mode == "403_leaky" {
            UiErrorCode::PermissionDenied
        } else {
            UiErrorCode::Unavailable
        };
        assert_eq!(
            snap.subscriptions.last_error.as_ref().unwrap().code,
            expected_code
        );
        let env_json = serde_json::to_string(&env).unwrap();
        let proof_json = mgmt.export_sanitized_lifecycle_proof_json().unwrap();
        for blob in [&env_json, &proof_json] {
            assert!(!blob.contains("UPSTREAM_LEAK_BODY"), "leaked body: {blob}");
            assert!(!blob.contains(bearer_secret), "leaked bearer: {blob}");
            assert!(!blob.contains(mgmt_secret), "leaked mgmt token: {blob}");
            assert!(
                !blob.contains("RAW_STACK_TRACE_SECRET_999"),
                "leaked raw 500: {blob}"
            );
            assert!(!blob.contains("internal.nas"), "leaked url: {blob}");
        }
    }

    drop(states);
    assert!(mgmt.close().await.clean);
    host.close().await;
}

#[tokio::test]
async fn real_http_connect_uniform_activity_semantics_cross_workspace_isolation_and_live_retry_auth()
{
    let target_page_calls = Arc::new(AtomicU64::new(0));
    let target_calls_srv = Arc::clone(&target_page_calls);

    let server = TestServer::start(move |req| {
        let target_calls = Arc::clone(&target_calls_srv);
        async move {
            match req.uri().path() {
                "/trove.management.v1.ManagementService/GetStatusDigest" => {
                    json_ok(&api::StatusDigest::default())
                }
                "/trove.management.v1.ManagementService/GetSubscriptionCapabilities" => {
                    json_ok(&api::SubscriptionCapabilities {
                        node_id: "node-parity".into(),
                        ..Default::default()
                    })
                }
                "/trove.management.v1.ManagementService/ListSubscriptionProviderGroups" => {
                    json_ok(&api::SubscriptionProviderGroups {
                        node_id: "node-parity".into(),
                        groups: Vec::new(),
                        ..Default::default()
                    })
                }
                "/trove.management.v1.ManagementService/ListJobs" => json_ok(&api::Jobs {
                    jobs: vec![
                        // 1. Plain `pending` with `targets == 0`: MUST be WaitingReason::None + has_more_targets == true!
                        api::Job {
                            command_id: "cmd-pending-zero".into(),
                            workspace_id: "ws-allowed".into(),
                            provider_id: "prov-a".into(),
                            state: "pending".into(),
                            targets: 0,
                            can_pause: true,
                            can_resume: false,
                            can_retry: true,
                            replaced_by_command_id: None,
                            ..Default::default()
                        },
                        // 2. Explicit `queued`: MUST be WaitingReason::Queued!
                        api::Job {
                            command_id: "cmd-explicit-queued".into(),
                            workspace_id: "ws-allowed".into(),
                            provider_id: "prov-a".into(),
                            state: "queued".into(),
                            targets: 0,
                            can_pause: true,
                            ..Default::default()
                        },
                        // 3. Failed + retryable + NOT replaced -> supports_retry == true while authorized!
                        api::Job {
                            command_id: "cmd-failed-retryable".into(),
                            workspace_id: "ws-allowed".into(),
                            provider_id: "prov-a".into(),
                            state: "failed".into(),
                            can_retry: true,
                            replaced_by_command_id: None,
                            ..Default::default()
                        },
                        // 4. Failed + replaced -> supports_retry == false!
                        api::Job {
                            command_id: "cmd-failed-replaced".into(),
                            workspace_id: "ws-allowed".into(),
                            provider_id: "prov-a".into(),
                            state: "failed".into(),
                            can_retry: true,
                            replaced_by_command_id: Some("cmd-replacement".into()),
                            ..Default::default()
                        },
                        // 5. Foreign workspace job -> MUST be filtered out (zero cross-workspace echo)!
                        api::Job {
                            command_id: "cmd-foreign-ws".into(),
                            workspace_id: "ws-other-secret".into(),
                            provider_id: "prov-a".into(),
                            state: "running".into(),
                            ..Default::default()
                        },
                    ],
                    next: String::new(),
                    ..Default::default()
                }),
                "/trove.management.v1.ManagementService/ListJobTargets" => {
                    target_calls.fetch_add(1, Ordering::AcqRel);
                    json_ok(&api::ListJobTargetsResponse {
                        targets: vec![api::JobTarget {
                            target_key: "tgt-1".into(),
                            name: "First Discovered Target.png".into(),
                            ..Default::default()
                        }],
                        next_target_key: String::new(),
                        ..Default::default()
                    })
                }
                _ => json_ok(&api::Empty::default()),
            }
        }
    })
    .await;

    let host = LocalHost::open("ws-allowed").await;
    host.app
        .set_management_authorization(false, true, Some("node-parity".into()))
        .await
        .expect("authorize remote");

    let (cfg, auth) = RestrictedManagementFetchConfig::new(
        &server.base_url(),
        "node-parity",
        "ws-allowed",
        "bearer-parity-1",
        "mgmt-parity-2",
    )
    .unwrap();
    let mgmt = host
        .app
        .open_portable_management_with_restricted_transport(
            cfg.with_json(true),
            auth,
            HttpClient::plaintext(),
        )
        .expect("open restricted management");

    // Host-claim bypass MUST be disabled when direct Rust Connect transport is active.
    assert!(matches!(
        mgmt.claim_ready_json("activity".into()),
        Err(UiFfiError::FailedPrecondition { .. })
    ));

    let mut states = mgmt.states_json();
    let _initial = states.next().await.unwrap().unwrap();

    mgmt.dispatch_activity_json(
        serde_json::to_string(&ActivityIntent::LoadJobs {
            status_filter: None,
            provider_filter: None,
            origin_filter: None,
            reset: true,
        })
        .unwrap(),
    )
    .await
    .expect("load jobs");

    let (_env, snap) = wait_envelope_matching(&mut states, |_, s| s.activity.jobs.len() == 4).await;

    // Cross-workspace isolation: `cmd-foreign-ws` MUST NEVER appear!
    assert!(
        snap.activity
            .jobs
            .iter()
            .all(|j| j.run_command_id != "cmd-foreign-ws" && j.workspace_id == "ws-allowed"),
        "foreign workspace job leaked into snapshot: {:?}",
        snap.activity.jobs
    );

    let pending_zero = snap
        .activity
        .jobs
        .iter()
        .find(|j| j.run_command_id == "cmd-pending-zero")
        .expect("cmd-pending-zero");
    assert_eq!(pending_zero.progress.state, ObservedJobState::Pending);
    assert_eq!(
        pending_zero.progress.waiting_reason,
        WaitingReason::None,
        "plain `pending` MUST NOT infer `queued`"
    );
    assert!(
        pending_zero.has_more_targets,
        "before first page load, `targets == 0` MUST still allow reading page 1"
    );

    let explicit_queued = snap
        .activity
        .jobs
        .iter()
        .find(|j| j.run_command_id == "cmd-explicit-queued")
        .expect("cmd-explicit-queued");
    assert_eq!(explicit_queued.progress.state, ObservedJobState::Pending);
    assert_eq!(
        explicit_queued.progress.waiting_reason,
        WaitingReason::Queued,
        "explicit `queued` MUST mark WaitingReason::Queued"
    );

    let retryable = snap
        .activity
        .jobs
        .iter()
        .find(|j| j.run_command_id == "cmd-failed-retryable")
        .expect("cmd-failed-retryable");
    assert!(retryable.supports_retry);

    let replaced = snap
        .activity
        .jobs
        .iter()
        .find(|j| j.run_command_id == "cmd-failed-replaced")
        .expect("cmd-failed-replaced");
    assert!(!replaced.supports_retry);

    // Expanding `cmd-pending-zero` MUST actually fetch page 1 via `ListJobTargets`!
    mgmt.dispatch_activity_json(
        serde_json::to_string(&ActivityIntent::SetJobExpanded {
            run_command_id: "cmd-pending-zero".into(),
            expanded: true,
        })
        .unwrap(),
    )
    .await
    .expect("expand pending-zero");
    let (_env2, expanded_snap) = wait_envelope_matching(&mut states, |_, s| {
        s.activity
            .jobs
            .iter()
            .find(|j| j.run_command_id == "cmd-pending-zero")
            .is_some_and(|j| j.targets.contains_key("tgt-1"))
    })
    .await;
    assert_eq!(target_page_calls.load(Ordering::Acquire), 1);
    assert!(
        !expanded_snap
            .activity
            .jobs
            .iter()
            .find(|j| j.run_command_id == "cmd-pending-zero")
            .unwrap()
            .has_more_targets
    );

    // Enabling read-only ceiling disables ALL job controls including `supports_retry`!
    host.app
        .set_read_only_ceiling(true)
        .await
        .expect("enable read-only ceiling");
    let (_env3, ro_snap) = wait_envelope_matching(&mut states, |_, s| {
        !s.capabilities.remote_management
            && s.activity
                .jobs
                .iter()
                .all(|j| !j.supports_retry && !j.supports_pause && !j.supports_cancel)
    })
    .await;
    assert!(!ro_snap.capabilities.remote_management);

    drop(states);
    assert!(mgmt.close().await.clean);
    host.close().await;
}

#[tokio::test]
async fn real_http_connect_mid_stream_revocation_aborts_watch_and_blocks_subsequent_calls() {
    let total_requests = Arc::new(AtomicU64::new(0));
    let (stream_dropped_tx, stream_dropped_rx) = oneshot::channel::<()>();
    let stream_dropped_slot = Arc::new(Mutex::new(Some(stream_dropped_tx)));
    let (_hold_tx, hold_rx) = mpsc::channel::<Bytes>(4);
    let hold_rx_slot = Arc::new(Mutex::new(Some(hold_rx)));

    let reqs_srv = Arc::clone(&total_requests);
    let dropped_srv = Arc::clone(&stream_dropped_slot);
    let hold_srv = Arc::clone(&hold_rx_slot);

    let server = TestServer::start(move |req| {
        let reqs = Arc::clone(&reqs_srv);
        let dropped = Arc::clone(&dropped_srv);
        let hold = Arc::clone(&hold_srv);
        async move {
            reqs.fetch_add(1, Ordering::AcqRel);
            match req.uri().path() {
                "/trove.management.v1.ManagementService/GetStatusDigest" => {
                    json_ok(&api::StatusDigest::default())
                }
                "/trove.management.v1.ManagementService/GetSubscriptionCapabilities" => {
                    json_ok(&api::SubscriptionCapabilities {
                        node_id: "node-stream".into(),
                        ..Default::default()
                    })
                }
                "/trove.management.v1.ManagementService/ListSubscriptionProviderGroups" => {
                    json_ok(&api::SubscriptionProviderGroups {
                        node_id: "node-stream".into(),
                        groups: Vec::new(),
                        ..Default::default()
                    })
                }
                "/trove.management.v1.ManagementService/ListJobs" => json_ok(&api::Jobs {
                    jobs: vec![api::Job {
                        command_id: "job-stream-1".into(),
                        workspace_id: "ws-stream".into(),
                        provider_id: "prov-a".into(),
                        state: "running".into(),
                        can_pause: true,
                        can_resume: false,
                        can_retry: false,
                        ..Default::default()
                    }],
                    next: String::new(),
                    ..Default::default()
                }),
                "/trove.management.v1.ManagementService/WatchJobProgress" => {
                    let first_frame = api::JobProgress {
                        namespace: "trove".into(),
                        command_id: "job-stream-1".into(),
                        execution_node_id: "node-stream".into(),
                        attempt: Some(1),
                        generation: 1,
                        sequence: 1,
                        state: api::TaskState::Running.into(),
                        observation_status: api::ProgressObservationStatus::Live.into(),
                        bytes_done_total: 4096,
                        bytes_total: Some(8192),
                        total_kind: api::TaskTotalKind::Exact.into(),
                        ..Default::default()
                    };
                    let frame_bytes = connect_envelope(
                        0x00,
                        &serde_json::to_vec(&first_frame).expect("encode progress frame"),
                    );
                    let drop_tx = dropped.lock().unwrap().take();
                    let rx = hold.lock().unwrap().take();

                    struct StreamDropSignal(Option<oneshot::Sender<()>>);
                    impl Drop for StreamDropSignal {
                        fn drop(&mut self) {
                            if let Some(tx) = self.0.take() {
                                let _ = tx.send(());
                            }
                        }
                    }
                    let drop_guard = StreamDropSignal(drop_tx);
                    let body_stream = futures::stream::unfold(
                        (Some(frame_bytes), rx, drop_guard),
                        |(first, mut rx_opt, guard)| async move {
                            if let Some(bytes) = first {
                                return Some((
                                    Ok::<Frame<Bytes>, Infallible>(Frame::data(bytes)),
                                    (None, rx_opt, guard),
                                ));
                            }
                            if let Some(ref mut rx) = rx_opt {
                                if let Some(more) = rx.recv().await {
                                    return Some((
                                        Ok::<Frame<Bytes>, Infallible>(Frame::data(more)),
                                        (None, rx_opt, guard),
                                    ));
                                }
                            }
                            None
                        },
                    );
                    Response::builder()
                        .status(StatusCode::OK)
                        .header("content-type", "application/connect+json")
                        .body(StreamBody::new(body_stream).boxed_unsync())
                        .unwrap()
                }
                _ => json_ok(&api::Empty::default()),
            }
        }
    })
    .await;

    let host = LocalHost::open("ws-stream").await;
    host.app
        .set_management_authorization(false, true, Some("node-stream".into()))
        .await
        .expect("authorize remote");

    let (cfg, auth) = RestrictedManagementFetchConfig::new(
        &server.base_url(),
        "node-stream",
        "ws-stream",
        "bearer-stream-secret-1",
        "mgmt-stream-secret-2",
    )
    .unwrap();
    let cfg = cfg.with_json(true);
    let direct_probe_transport =
        RestrictedManagementTransport::new(cfg.clone(), auth.clone(), HttpClient::plaintext())
            .unwrap();

    let mgmt = host
        .app
        .open_portable_management_with_restricted_transport(
            cfg,
            auth,
            HttpClient::plaintext(),
        )
        .expect("open restricted management");

    let mut states = mgmt.states_json();
    let _initial = states.next().await.unwrap().unwrap();

    mgmt.dispatch_activity_json(
        serde_json::to_string(&ActivityIntent::LoadJobs {
            status_filter: None,
            provider_filter: None,
            origin_filter: None,
            reset: true,
        })
        .unwrap(),
    )
    .await
    .expect("load jobs");
    let _ = wait_envelope_matching(&mut states, |_, s| !s.activity.jobs.is_empty()).await;

    // Acquire live observation stream -> receives first progress frame (`completed == 4096`).
    mgmt.dispatch_activity_json(
        serde_json::to_string(&ActivityIntent::AcquireObservation {
            observer_id: "panel-1".into(),
            key: JobObservationKey {
                node_id: "node-stream".into(),
                workspace_id: "ws-stream".into(),
                namespace: "trove".into(),
                run_command_id: "job-stream-1".into(),
            },
        })
        .unwrap(),
    )
    .await
    .expect("acquire observation");

    let (_live_env, live_snap) = wait_envelope_matching(&mut states, |_, s| {
        s.activity
            .jobs
            .iter()
            .find(|j| j.run_command_id == "job-stream-1")
            .is_some_and(|j| j.progress.completed == 4096)
    })
    .await;
    assert!(live_snap.activity.jobs[0].supports_pause);
    assert!(live_snap.activity.jobs[0].supports_cancel);

    // Revoke authorization mid-stream!
    mgmt.revoke_authorization();

    // 1. Server-side open streaming response MUST observe immediate abort/drop!
    tokio::time::timeout(Duration::from_secs(2), stream_dropped_rx)
        .await
        .expect("revocation MUST abort in-flight WatchJobProgress HTTP stream")
        .expect("stream drop signal");

    // 2. Snapshot stream immediately publishes disabled controls + bumped route_generation!
    let (_rev_env, rev_snap) = wait_envelope_matching(&mut states, |_, s| {
        !s.capabilities.remote_management
            && s.route_generation >= 2
            && s.activity
                .jobs
                .iter()
                .all(|j| !j.supports_pause && !j.supports_cancel && !j.supports_retry)
    })
    .await;
    assert_eq!(rev_snap.capabilities.remote_management, false);

    // 3. Mutating job control is rejected with PermissionDenied!
    let pause_err = mgmt
        .dispatch_activity_json(
            serde_json::to_string(&ActivityIntent::PauseJob {
                run_command_id: "job-stream-1".into(),
            })
            .unwrap(),
        )
        .await
        .expect_err("pause after revocation must fail");
    assert!(matches!(pause_err, UiFfiError::PermissionDenied { .. }));

    // 4. Subsequent transport calls are rejected BEFORE touching the HTTP server!
    let reqs_before = total_requests.load(Ordering::Acquire);
    let post_revoke_req = Request::builder()
        .method(http::Method::POST)
        .uri(format!(
            "{}/trove.management.v1.ManagementService/ListRoutes",
            server.base_url()
        ))
        .header("content-type", "application/json")
        .body(connectrpc::client::full_body(Bytes::from_static(b"{}")))
        .unwrap();
    let err: ConnectError = direct_probe_transport
        .send(post_revoke_req)
        .await
        .expect_err("revoked transport must reject pre-flight");
    assert_eq!(err.code, ErrorCode::PermissionDenied);
    assert_eq!(
        total_requests.load(Ordering::Acquire),
        reqs_before,
        "revoked transport MUST NOT send any network request"
    );

    drop(states);
    let close_report = mgmt.close().await;
    assert!(close_report.clean, "close report: {close_report:?}");

    // 5. Post-close sanitized R3 lifecycle proof MUST record revocation & settlement without faking replay integrity!
    let proof_json = mgmt
        .export_sanitized_lifecycle_proof_json()
        .expect("export post-close lifecycle proof");
    assert!(!proof_json.contains("bearer-stream-secret-1"));
    assert!(!proof_json.contains("mgmt-stream-secret-2"));
    let proof: PortableManagementLifecycleProof =
        serde_json::from_str(&proof_json).expect("parse PortableManagementLifecycleProof");
    assert_eq!(proof.proof_kind, "r3_sanitized_lifecycle_proof");
    assert_eq!(proof.recording_policy, "metadata_only");
    assert!(
        !proof.replay_integrity_verified,
        "R3 MetadataOnly proof MUST NEVER fake integrity_verified"
    );
    assert!(proof.revoked);
    assert!(proof.closed);
    assert!(proof.revocation_generation >= 2);
    assert!(proof.sequence_monotonic);
    assert!(proof.zero_eviction);
    assert!(proof.cursor_aligned);
    assert!(proof.terminal_receipts_settled);

    host.close().await;
}

#[tokio::test]
async fn published_session_pure_pending_out_of_commit_updates_and_atomic_observe_streams() {
    let host = LocalHost::open("ws-pub-pending").await;
    host.app
        .set_management_authorization(true, false, Some("node-local".into()))
        .await
        .expect("authorize local management");
    let mgmt = host
        .app
        .open_portable_management(Some("node-local".into()))
        .expect("open portable management host claim");

    // Atomic observe cut + unified states_json stream.
    let observed = mgmt.observe_states().expect("observe_states");
    let initial_env = observed.initial_envelope();
    assert_eq!(initial_env.instance_id, mgmt.management_instance_id());
    assert_eq!(initial_env.revision, 0);
    assert_eq!(initial_env.pending_revision, 0);
    let mut obs_updates = observed.updates().expect("observed updates");
    let mut states = mgmt.states_json();
    let _first = states.next().await.unwrap().unwrap();

    // Enqueue a sensitive SubscribeRouteFeed containing a secret token.
    let secret_feed_url = "https://feed.example.invalid/list?token=SUPER_SECRET_VAULT_TOKEN_321";
    mgmt.dispatch_routes_json(
        serde_json::to_string(&RouteOpsIntent::SubscribeRouteFeed {
            subscription_id: "feed-sec".into(),
            url: secret_feed_url.into(),
            first_port: 10800,
            fetch_route: RouteChoiceValue::Direct,
        })
        .unwrap(),
    )
    .await
    .expect("dispatch subscribe route feed");

    let commit_env = tokio::time::timeout(Duration::from_secs(2), obs_updates.next())
        .await
        .expect("commit envelope timeout")
        .expect("stream open")
        .expect("commit env ok");
    let commit_json = states.next().await.unwrap().unwrap();
    assert!(!commit_json.contains("SUPER_SECRET_VAULT_TOKEN_321"));
    assert_eq!(commit_env.pending_revision, 1);

    // Pure-pending out-of-commit update #1: `claim_ready_json` advances `pending_revision` without a Store commit!
    let claimed_raw = mgmt.claim_ready_json("routes".into()).expect("claim routes");
    assert!(claimed_raw.contains("SUPER_SECRET_VAULT_TOKEN_321"));
    let claimed: Vec<Value> = serde_json::from_str(&claimed_raw).unwrap();
    let route_task: UiTaskRef = serde_json::from_value(claimed[0]["task"].clone()).unwrap();
    assert_eq!(route_task.instance_id, mgmt.management_instance_id());
    assert_eq!(route_task.session_id, "routes");

    let after_claim_env = tokio::time::timeout(Duration::from_millis(500), obs_updates.next())
        .await
        .expect("pure-pending claim MUST publish immediately on observe_states()")
        .expect("stream open")
        .expect("after claim ok");
    let after_claim_json = tokio::time::timeout(Duration::from_millis(500), states.next())
        .await
        .expect("pure-pending claim MUST publish immediately on states_json()")
        .expect("stream open")
        .expect("after claim json ok");
    assert!(!after_claim_json.contains("SUPER_SECRET_VAULT_TOKEN_321"));
    assert_eq!(after_claim_env.sequence, commit_env.sequence);
    assert!(after_claim_env.revision > commit_env.revision);
    assert!(after_claim_env.pending_revision > commit_env.pending_revision);

    // Complete claimed route task cleanly via full 4-tuple UiTaskRef.
    mgmt.complete_work_json(
        route_task,
        serde_json::to_string(&RouteOpsReply::MutationSucceeded {
            subscription_id: Some("feed-sec".into()),
        })
        .unwrap(),
    )
    .await
    .expect("complete route work");
    let _after_complete = tokio::time::timeout(Duration::from_secs(2), obs_updates.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let _after_complete_json = tokio::time::timeout(Duration::from_secs(2), states.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();

    // Pure-pending out-of-commit update #2: two-phase `acknowledge_activity_batch` on `StartWatchJobProgress`!
    mgmt.dispatch_activity_json(
        serde_json::to_string(&ActivityIntent::AcquireObservation {
            observer_id: "obs-1".into(),
            key: JobObservationKey {
                node_id: "node-local".into(),
                workspace_id: "ws-pub-pending".into(),
                namespace: "trove".into(),
                run_command_id: "job-watch-ack".into(),
            },
        })
        .unwrap(),
    )
    .await
    .expect("acquire observation");
    let watch_claimed: Vec<Value> =
        serde_json::from_str(&mgmt.claim_ready_json("activity".into()).unwrap()).unwrap();
    assert_eq!(watch_claimed.len(), 1);
    let watch_task: UiTaskRef = serde_json::from_value(watch_claimed[0]["task"].clone()).unwrap();
    mgmt.complete_work_json(
        watch_task.clone(),
        serde_json::to_string(&trove_ui::ActivityReply::WatchAcknowledged {
            key: JobObservationKey {
                node_id: "node-local".into(),
                workspace_id: "ws-pub-pending".into(),
                namespace: "trove".into(),
                run_command_id: "job-watch-ack".into(),
            },
        })
        .unwrap(),
    )
    .await
    .expect("complete watch task");

    // Drain frames up to current snapshot before calling `acknowledge_activity_batch`.
    let pre_ack_env = mgmt.snapshot_envelope().unwrap();
    let acked = mgmt
        .acknowledge_activity_batch(vec![watch_task])
        .expect("acknowledge_activity_batch");
    assert_eq!(acked, 1);
    let post_ack_env = mgmt.snapshot_envelope().unwrap();
    assert!(post_ack_env.revision > pre_ack_env.revision);
    assert!(post_ack_env.pending_revision > pre_ack_env.pending_revision);

    // Release observation and settle `StopWatchJobProgress` cleanly.
    mgmt.dispatch_activity_json(
        serde_json::to_string(&ActivityIntent::ReleaseObservation {
            observer_id: "obs-1".into(),
            key: JobObservationKey {
                node_id: "node-local".into(),
                workspace_id: "ws-pub-pending".into(),
                namespace: "trove".into(),
                run_command_id: "job-watch-ack".into(),
            },
        })
        .unwrap(),
    )
    .await
    .expect("release observation");
    let stop_claimed: Vec<Value> =
        serde_json::from_str(&mgmt.claim_ready_json("activity".into()).unwrap()).unwrap();
    assert_eq!(stop_claimed.len(), 1);
    let stop_task: UiTaskRef = serde_json::from_value(stop_claimed[0]["task"].clone()).unwrap();
    mgmt.complete_work_json(
        stop_task,
        serde_json::to_string(&trove_ui::ActivityReply::WatchAcknowledged {
            key: JobObservationKey {
                node_id: "node-local".into(),
                workspace_id: "ws-pub-pending".into(),
                namespace: "trove".into(),
                run_command_id: "job-watch-ack".into(),
            },
        })
        .unwrap(),
    )
    .await
    .expect("complete stop watch");

    // Pure-pending out-of-commit update #3: `acknowledge_cancelled_batch` on a cancelled claimed task!
    mgmt.dispatch_routes_json(serde_json::to_string(&RouteOpsIntent::LoadRoutes).unwrap())
        .await
        .expect("dispatch first LoadRoutes");
    let load1_claimed: Vec<Value> =
        serde_json::from_str(&mgmt.claim_ready_json("routes".into()).unwrap()).unwrap();
    assert_eq!(load1_claimed.len(), 1);
    let load1_task: UiTaskRef = serde_json::from_value(load1_claimed[0]["task"].clone()).unwrap();
    // Issuing a second `LoadRoutes` cancels the first claimed task (`CancelRequested`).
    mgmt.dispatch_routes_json(serde_json::to_string(&RouteOpsIntent::LoadRoutes).unwrap())
        .await
        .expect("dispatch second LoadRoutes to supersede first");
    let pre_cancel_ack = mgmt.snapshot_envelope().unwrap();
    let cancel_acked = mgmt
        .acknowledge_cancelled_batch(vec![load1_task])
        .expect("acknowledge_cancelled_batch");
    assert_eq!(cancel_acked, 1);
    let post_cancel_ack = mgmt.snapshot_envelope().unwrap();
    assert_eq!(post_cancel_ack.sequence, pre_cancel_ack.sequence);
    assert!(post_cancel_ack.revision > pre_cancel_ack.revision);
    assert!(post_cancel_ack.pending_revision > pre_cancel_ack.pending_revision);

    // Complete the second `LoadRoutes` so all pending host work is settled before close.
    let load2_claimed: Vec<Value> =
        serde_json::from_str(&mgmt.claim_ready_json("routes".into()).unwrap()).unwrap();
    assert_eq!(load2_claimed.len(), 1);
    let load2_task: UiTaskRef = serde_json::from_value(load2_claimed[0]["task"].clone()).unwrap();
    mgmt.complete_work_json(
        load2_task,
        serde_json::to_string(&RouteOpsReply::RoutesLoaded {
            catalog: trove_ui::RouteCatalogSnapshot::default(),
            provider_overrides: None,
            frozen_active_routes: None,
        })
        .unwrap(),
    )
    .await
    .expect("complete second LoadRoutes");

    drop(obs_updates);
    drop(states);
    let close_report = mgmt.close().await;
    assert!(close_report.clean, "close report: {close_report:?}");

    let proof_json = mgmt.export_sanitized_lifecycle_proof_json().unwrap();
    assert!(!proof_json.contains("SUPER_SECRET_VAULT_TOKEN_321"));
    let proof: PortableManagementLifecycleProof = serde_json::from_str(&proof_json).unwrap();
    assert_eq!(proof.proof_kind, "r3_sanitized_lifecycle_proof");
    assert_eq!(proof.recording_policy, "metadata_only");
    assert!(!proof.replay_integrity_verified);
    assert!(proof.closed);
    assert!(proof.sequence_monotonic);
    assert!(proof.zero_eviction);
    assert!(proof.cursor_aligned);
    assert!(proof.terminal_receipts_settled);

    host.close().await;
}

#[tokio::test]
async fn p1_10_retained_management_sessions_with_colliding_numeric_task_ids_isolate_by_4_tuple() {
    let host = LocalHost::open("ws-p1-10-collide").await;
    host.app
        .set_management_authorization(true, false, Some("node-local".into()))
        .await
        .expect("authorize local management");

    // Open TWO independent portable management sessions A and B -> distinct UUIDv7 instance_ids!
    let mgmt_a = host
        .app
        .open_portable_management(Some("node-local".into()))
        .expect("open mgmt A");
    let mgmt_b = host
        .app
        .open_portable_management(Some("node-local".into()))
        .expect("open mgmt B");
    assert_ne!(
        mgmt_a.management_instance_id(),
        mgmt_b.management_instance_id()
    );

    // Enqueue and claim ONE route task in EACH session -> BOTH get numeric task_id == 1!
    for mgmt in [&mgmt_a, &mgmt_b] {
        mgmt.dispatch_routes_json(
            serde_json::to_string(&RouteOpsIntent::EnableRouteNode {
                node_id: "edge-collide".into(),
                enabled: true,
            })
            .unwrap(),
        )
        .await
        .expect("dispatch EnableRouteNode");
    }
    let claimed_a: Vec<Value> =
        serde_json::from_str(&mgmt_a.claim_ready_json("routes".into()).unwrap()).unwrap();
    let claimed_b: Vec<Value> =
        serde_json::from_str(&mgmt_b.claim_ready_json("routes".into()).unwrap()).unwrap();
    let task_a: UiTaskRef = serde_json::from_value(claimed_a[0]["task"].clone()).unwrap();
    let task_b: UiTaskRef = serde_json::from_value(claimed_b[0]["task"].clone()).unwrap();
    assert_eq!(
        task_a.task_id, task_b.task_id,
        "regression setup requires colliding numeric task IDs"
    );
    assert_ne!(task_a.instance_id, task_b.instance_id);

    // Cross-instance completion/ack directly on live handle B with A's UiTaskRef MUST be rejected!
    assert!(
        mgmt_b
            .complete_work_json(
                task_a.clone(),
                serde_json::to_string(&RouteOpsReply::MutationSucceeded {
                    subscription_id: None,
                })
                .unwrap(),
            )
            .await
            .is_err()
    );
    assert!(mgmt_b.acknowledge_cancelled_batch(vec![task_a.clone()]).is_err());

    // Drop BOTH handles without settling so BOTH are retained in ChildRegistry!
    drop(mgmt_a);
    drop(mgmt_b);

    let unsettled: Vec<UiTaskRef> =
        serde_json::from_str(&host.app.unsettled_management_tasks_json().unwrap()).unwrap();
    assert!(unsettled.contains(&task_a), "task_a must be retained: {unsettled:?}");
    assert!(unsettled.contains(&task_b), "task_b must be retained: {unsettled:?}");

    // Wrong-instance cancellation ack MUST be rejected!
    let forged_instance = UiTaskRef {
        instance_id: "00000000-0000-7000-8000-deadbeefcafe".into(),
        ..task_a.clone()
    };
    assert!(matches!(
        host.app
            .acknowledge_retained_management_cancellation(forged_instance),
        Err(UiFfiError::NotFound { .. })
    ));

    // Wrong-generation cancellation ack for session B MUST NOT settle session B or session A!
    let wrong_gen_b = UiTaskRef {
        generation: task_b.generation + 99,
        ..task_b.clone()
    };
    assert_eq!(
        host.app
            .acknowledge_retained_management_cancellation(wrong_gen_b)
            .unwrap(),
        false
    );

    // Acknowledging session B's exact 4-tuple UiTaskRef MUST settle ONLY session B, NEVER session A!
    assert_eq!(
        host.app
            .acknowledge_retained_management_cancellation(task_b.clone())
            .unwrap(),
        true
    );
    let after_ack_b: Vec<UiTaskRef> =
        serde_json::from_str(&host.app.unsettled_management_tasks_json().unwrap()).unwrap();
    assert!(!after_ack_b.contains(&task_b));
    assert!(
        after_ack_b.contains(&task_a),
        "P1-10: acknowledging session B MUST NEVER settle session A's colliding task_id!"
    );

    // Now acknowledge session A's exact 4-tuple UiTaskRef -> drains cleanly!
    assert_eq!(
        host.app
            .acknowledge_retained_management_cancellation(task_a.clone())
            .unwrap(),
        true
    );
    let after_ack_a: Vec<UiTaskRef> =
        serde_json::from_str(&host.app.unsettled_management_tasks_json().unwrap()).unwrap();
    assert!(after_ack_a.is_empty());

    host.close().await;
}
