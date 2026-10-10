use std::{
    future::{Future, poll_fn},
    sync::{Arc, Barrier},
    time::Duration,
};

use reqwest::{Client, Method, Response, StatusCode};
use serde_json::{Value, json};
use tokio::{net::TcpListener, sync::oneshot, task::JoinHandle, time::timeout};
use trove_browser_contract::{
    CredentialRefresh, CredentialRefreshCode, CredentialRefreshOutcome, CredentialRefreshReceipt,
    CredentialTarget, credential::MAX_CREDENTIAL_BYTES, unix_ms,
};
use trove_browser_helper::{
    CREDENTIAL_PATH, CREDENTIAL_TARGET_PATH, CancellationToken, Config, Error, Receiver, serve,
};

const CAPTURE_TOKEN: &str = "synthetic-capture-token-never-a-real-secret";
const CONSUMER_TOKEN: &str = "synthetic-consumer-token-never-a-real-secret";
const ORIGIN: &str = "chrome-extension://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const REQUEST_ID: &str = "33333333-3333-4333-8333-333333333333";
const OTHER_ID: &str = "44444444-4444-4444-8444-444444444444";
const COOKIE: &str = "auth_token=synthetic_auth_only; ct0=synthetic_csrf_only";
const USER_AGENT: &str = "Synthetic browser/1.0";
const WAIT_BUDGET: Duration = Duration::from_secs(5);

fn target(now_ms: u64) -> CredentialTarget {
    let declaration = declaration();
    CredentialTarget {
        rule_ref: declaration.rule_ref("synthetic-artifact").unwrap(),
        collection: declaration.collection.clone(),
        version: 1,
        session_id: "11111111-1111-4111-8111-111111111111".into(),
        provider: "trove.alpha".into(),
        account_id: "22222222-2222-4222-8222-222222222222".into(),
        account_label: "Explicit Alpha account".into(),
        remote_id: "selected-remote".into(),
        node_id: "selected-node".into(),
        account_revision: "7".into(),
        credential_revision: "9".into(),
        expires_at_ms: now_ms + 300_000,
    }
}

fn config(now_ms: u64) -> Config {
    Config {
        capture_token: CAPTURE_TOKEN.into(),
        consumer_token: CONSUMER_TOKEN.into(),
        extension_origin: ORIGIN.into(),
        authorized_until_ms: now_ms + 300_000,
    }
}

fn request(now_ms: u64) -> CredentialRefresh {
    CredentialRefresh {
        version: 1,
        request_id: REQUEST_ID.into(),
        session_id: target(now_ms).session_id,
        provider: "trove.alpha".into(),
        origin: "https://alpha.example".into(),
        captured_at_ms: now_ms,
        expires_at_ms: now_ms + 60_000,
        rule_ref: target(now_ms).rule_ref,
        materials: materials(COOKIE, USER_AGENT),
    }
}

fn updated() -> CredentialRefreshOutcome {
    CredentialRefreshOutcome::Updated {
        credential_revision: "10".into(),
    }
}

struct Server {
    receiver: Arc<Receiver>,
    client: Client,
    base: String,
    stop: CancellationToken,
    task: JoinHandle<std::io::Result<()>>,
}

impl Server {
    async fn start(receiver: Arc<Receiver>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let stop = CancellationToken::new();
        let task = tokio::spawn(serve(listener, receiver.clone(), stop.clone()));
        Self {
            receiver,
            client: Client::builder()
                .no_proxy()
                .timeout(WAIT_BUDGET)
                .build()
                .unwrap(),
            base,
            stop,
            task,
        }
    }

    fn operation(&self, method: Method, path: &str) -> reqwest::RequestBuilder {
        self.client
            .request(method, format!("{}{path}", self.base))
            .bearer_auth(CAPTURE_TOKEN)
            .header("origin", ORIGIN)
    }

    async fn submit(&self, value: &CredentialRefresh) -> Response {
        self.operation(Method::POST, CREDENTIAL_PATH)
            .json(value)
            .send()
            .await
            .unwrap()
    }

    async fn receipt(&self) -> CredentialRefreshReceipt {
        let response = self
            .operation(Method::GET, &format!("{CREDENTIAL_PATH}/{REQUEST_ID}"))
            .send()
            .await
            .unwrap();
        read_receipt(response, StatusCode::OK).await
    }

    async fn close(self) {
        self.receiver.seal().unwrap();
        self.receiver.cancel_pending_credentials().unwrap();
        self.stop.cancel();
        timeout(WAIT_BUDGET, self.task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
}

fn sanitized(value: &Value) {
    let text = value.to_string();
    for secret in [
        "synthetic_auth_only",
        "synthetic_csrf_only",
        USER_AGENT,
        CAPTURE_TOKEN,
        CONSUMER_TOKEN,
    ] {
        assert!(!text.contains(secret));
    }
}

async fn read_receipt(response: Response, status: StatusCode) -> CredentialRefreshReceipt {
    assert_eq!(response.status(), status);
    assert_eq!(response.headers()["cache-control"], "no-store");
    assert_eq!(response.headers()["access-control-allow-origin"], ORIGIN);
    let value: Value = response.json().await.unwrap();
    assert_eq!(value.as_object().unwrap().len(), 5);
    sanitized(&value);
    serde_json::from_value(value).unwrap()
}

async fn private_error(response: Response, status: StatusCode) {
    assert_eq!(response.status(), status);
    assert_eq!(response.headers()["cache-control"], "no-store");
    let value: Value = response.json().await.unwrap();
    assert_eq!(value.as_object().unwrap().len(), 1);
    assert!(value["error"].is_string());
    sanitized(&value);
}

async fn next(
    receiver: &Receiver,
    stop: &CancellationToken,
) -> Result<Option<CredentialRefreshReceipt>, Error> {
    timeout(WAIT_BUDGET, receiver.next_credentials(stop))
        .await
        .expect("credential waiter timed out")
}

// Acknowledge suspension rather than relying on a sleep to register the waiter.
async fn waiting(
    receiver: &Arc<Receiver>,
    stop: &CancellationToken,
) -> JoinHandle<Result<Option<CredentialRefreshReceipt>, Error>> {
    let receiver = receiver.clone();
    let stop = stop.clone();
    let (started, ready) = oneshot::channel();
    let task = tokio::spawn(async move {
        let next = receiver.next_credentials(&stop);
        tokio::pin!(next);
        let mut started = Some(started);
        poll_fn(|cx| {
            let result = next.as_mut().poll(cx);
            if result.is_pending()
                && let Some(started) = started.take()
            {
                started.send(()).unwrap();
            }
            result
        })
        .await
    });
    timeout(WAIT_BUDGET, ready).await.unwrap().unwrap();
    task
}

#[tokio::test]
async fn every_credential_http_endpoint_requires_capture_bearer_and_checks_origin() {
    let now = unix_ms().unwrap();
    let fixed = target(now);
    let receiver = Receiver::new_credentials(config(now), fixed.clone()).unwrap();
    let server = Server::start(receiver).await;
    let receipt_path = format!("{CREDENTIAL_PATH}/{REQUEST_ID}");
    for (method, path) in [
        (Method::GET, CREDENTIAL_TARGET_PATH),
        (Method::POST, CREDENTIAL_PATH),
        (Method::GET, receipt_path.as_str()),
    ] {
        for origin in [
            "https://untrusted.invalid",
            "chrome-extension://bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
            "null",
        ] {
            let operation = server
                .client
                .request(method.clone(), format!("{}{path}", server.base))
                .bearer_auth(CAPTURE_TOKEN)
                .header("origin", origin);
            let response = operation.json(&request(now)).send().await.unwrap();
            assert!(
                !response
                    .headers()
                    .contains_key("access-control-allow-origin")
            );
            private_error(response, StatusCode::FORBIDDEN).await;
        }
        for second_origin in [ORIGIN, "https://untrusted.invalid"] {
            private_error(
                server
                    .operation(method.clone(), path)
                    .header("origin", second_origin)
                    .json(&request(now))
                    .send()
                    .await
                    .unwrap(),
                StatusCode::FORBIDDEN,
            )
            .await;
        }
        for token in [
            None,
            Some(CONSUMER_TOKEN),
            Some("synthetic-wrong-capture-token"),
        ] {
            let mut operation = server
                .client
                .request(method.clone(), format!("{}{path}", server.base))
                .header("origin", ORIGIN);
            if let Some(token) = token {
                operation = operation.bearer_auth(token);
            }
            private_error(
                operation.json(&request(now)).send().await.unwrap(),
                StatusCode::UNAUTHORIZED,
            )
            .await;
        }
        let preflight = server
            .client
            .request(Method::OPTIONS, format!("{}{path}", server.base))
            .header("origin", ORIGIN)
            .header("access-control-request-method", method.as_str())
            .send()
            .await
            .unwrap();
        assert_eq!(preflight.status(), StatusCode::NO_CONTENT);
        assert_eq!(preflight.headers()["access-control-allow-origin"], ORIGIN);
        assert_eq!(
            preflight.headers()["access-control-allow-methods"],
            method.as_str()
        );
        assert_eq!(preflight.headers()["cache-control"], "no-store");
        for origins in [
            vec![],
            vec!["https://untrusted.invalid"],
            vec!["chrome-extension://bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"],
            vec!["null"],
            vec![ORIGIN, ORIGIN],
            vec![ORIGIN, "https://untrusted.invalid"],
        ] {
            let mut preflight = server
                .client
                .request(Method::OPTIONS, format!("{}{path}", server.base))
                .header("access-control-request-method", method.as_str());
            for origin in origins {
                preflight = preflight.header("origin", origin);
            }
            private_error(preflight.send().await.unwrap(), StatusCode::FORBIDDEN).await;
        }
        private_error(
            server
                .client
                .request(Method::OPTIONS, format!("{}{path}", server.base))
                .header("origin", ORIGIN)
                .header("access-control-request-method", "DELETE")
                .send()
                .await
                .unwrap(),
            StatusCode::FORBIDDEN,
        )
        .await;
    }
    let missing_origin_post = server
        .client
        .post(format!("{}{CREDENTIAL_PATH}", server.base))
        .bearer_auth(CAPTURE_TOKEN)
        .json(&request(now))
        .send()
        .await
        .unwrap();
    assert!(
        !missing_origin_post
            .headers()
            .contains_key("access-control-allow-origin")
    );
    private_error(missing_origin_post, StatusCode::FORBIDDEN).await;
    private_error(
        server
            .operation(Method::GET, CREDENTIAL_TARGET_PATH)
            .header("origin", "https://untrusted.invalid")
            .send()
            .await
            .unwrap(),
        StatusCode::FORBIDDEN,
    )
    .await;
    let response = server
        .operation(Method::GET, CREDENTIAL_TARGET_PATH)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["cache-control"], "no-store");
    let body: Value = response.json().await.unwrap();
    sanitized(&body);
    assert_eq!(body, serde_json::to_value(fixed).unwrap());
    private_error(
        server
            .operation(
                Method::POST,
                &format!("{CREDENTIAL_PATH}/{REQUEST_ID}/claim"),
            )
            .send()
            .await
            .unwrap(),
        StatusCode::NOT_FOUND,
    )
    .await;
    private_error(
        server
            .operation(Method::POST, "/v1/browser/captures")
            .json(&request(now))
            .send()
            .await
            .unwrap(),
        StatusCode::NOT_FOUND,
    )
    .await;
    private_error(
        server
            .operation(
                Method::GET,
                &format!("{CREDENTIAL_TARGET_PATH}?secret=synthetic_auth_only"),
            )
            .send()
            .await
            .unwrap(),
        StatusCode::BAD_REQUEST,
    )
    .await;
    server.close().await;
}

#[tokio::test]
async fn credential_gets_without_origin_require_the_live_capture_bearer_and_exact_paths() {
    let now = unix_ms().unwrap();
    let fixed = target(now);
    let receiver = Receiver::new_credentials(config(now), fixed.clone()).unwrap();
    let server = Server::start(receiver).await;
    let accepted = read_receipt(server.submit(&request(now)).await, StatusCode::ACCEPTED).await;
    let receipt_path = format!("{CREDENTIAL_PATH}/{REQUEST_ID}");
    // The real Chrome extension with host permission sent its target GET with
    // Authorization but no Origin or Cookie. Neither read may treat omission as
    // authorization; the same capture bearer and fixed session still apply.
    for (path, expected) in [
        (
            CREDENTIAL_TARGET_PATH,
            serde_json::to_value(&fixed).unwrap(),
        ),
        (
            receipt_path.as_str(),
            serde_json::to_value(&accepted).unwrap(),
        ),
    ] {
        let response = server
            .client
            .get(format!("{}{path}", server.base))
            .bearer_auth(CAPTURE_TOKEN)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()["cache-control"], "no-store");
        assert!(
            !response
                .headers()
                .contains_key("access-control-allow-origin")
        );
        let body: Value = response.json().await.unwrap();
        sanitized(&body);
        assert_eq!(body, expected);
        for token in [
            None,
            Some(CONSUMER_TOKEN),
            Some("synthetic-wrong-capture-token"),
        ] {
            let mut operation = server.client.get(format!("{}{path}", server.base));
            if let Some(token) = token {
                operation = operation.bearer_auth(token);
            }
            private_error(operation.send().await.unwrap(), StatusCode::UNAUTHORIZED).await;
        }
        private_error(
            server
                .operation(Method::POST, path)
                .json(&request(now))
                .send()
                .await
                .unwrap(),
            StatusCode::FORBIDDEN,
        )
        .await;
    }
    for (path, status) in [
        (
            format!("{CREDENTIAL_PATH}/{OTHER_ID}"),
            StatusCode::NOT_FOUND,
        ),
        (
            format!("{CREDENTIAL_PATH}/not-a-uuid"),
            StatusCode::NOT_FOUND,
        ),
        (CREDENTIAL_PATH.to_owned(), StatusCode::FORBIDDEN),
        (
            format!("{CREDENTIAL_TARGET_PATH}?secret=synthetic_auth_only"),
            StatusCode::BAD_REQUEST,
        ),
    ] {
        private_error(
            server
                .client
                .get(format!("{}{path}", server.base))
                .bearer_auth(CAPTURE_TOKEN)
                .send()
                .await
                .unwrap(),
            status,
        )
        .await;
    }
    assert_eq!(server.receipt().await, accepted);
    server.close().await;
}

#[tokio::test]
async fn malformed_or_wrong_session_requests_cannot_fill_the_slot_or_echo_secrets() {
    let now = unix_ms().unwrap();
    let receiver = Receiver::new_credentials(config(now), target(now)).unwrap();
    let server = Server::start(receiver.clone()).await;
    let original = serde_json::to_value(request(now)).unwrap();
    for (field, value, status) in [
        ("session_id", json!(OTHER_ID), StatusCode::FORBIDDEN),
        ("version", json!(2), StatusCode::BAD_REQUEST),
        ("provider", json!("trove.other"), StatusCode::BAD_REQUEST),
        ("account_id", json!(OTHER_ID), StatusCode::BAD_REQUEST),
        (
            "origin",
            json!("https://alpha.example.evil.invalid"),
            StatusCode::FORBIDDEN,
        ),
        (
            "materials",
            json!([{ "id":"cookie", "value":{"kind":"text","value":COOKIE}, "extra":"synthetic_auth_only" }]),
            StatusCode::BAD_REQUEST,
        ),
        (
            "materials",
            serde_json::to_value(materials(
                "auth_token=synthetic_auth_only; other=synthetic_csrf_only",
                USER_AGENT,
            ))
            .unwrap(),
            StatusCode::FORBIDDEN,
        ),
        (
            "materials",
            serde_json::to_value(materials(COOKIE, "synthetic_auth_only\r\nInjected: true"))
                .unwrap(),
            StatusCode::BAD_REQUEST,
        ),
        ("request_id", json!(7), StatusCode::BAD_REQUEST),
        ("expires_at_ms", json!(now), StatusCode::UNAUTHORIZED),
    ] {
        let mut changed = original.clone();
        changed[field] = value;
        private_error(
            server
                .operation(Method::POST, CREDENTIAL_PATH)
                .json(&changed)
                .send()
                .await
                .unwrap(),
            status,
        )
        .await;
        assert!(matches!(
            receiver.credential_receipt(REQUEST_ID, now),
            Err(Error::NotFound)
        ));
    }
    private_error(
        server
            .operation(Method::POST, CREDENTIAL_PATH)
            .header("content-type", "application/json")
            .body("synthetic_auth_only")
            .send()
            .await
            .unwrap(),
        StatusCode::BAD_REQUEST,
    )
    .await;
    private_error(
        server
            .operation(Method::POST, CREDENTIAL_PATH)
            .header("content-type", "text/plain")
            .body(original.to_string())
            .send()
            .await
            .unwrap(),
        StatusCode::BAD_REQUEST,
    )
    .await;
    private_error(
        server
            .operation(Method::POST, CREDENTIAL_PATH)
            .header("content-type", "application/json")
            .body(" ".repeat(MAX_CREDENTIAL_BYTES + 1))
            .send()
            .await
            .unwrap(),
        StatusCode::PAYLOAD_TOO_LARGE,
    )
    .await;
    let mut too_late = request(now);
    too_late.captured_at_ms = now + 30_000;
    too_late.expires_at_ms = now + 300_001;
    private_error(server.submit(&too_late).await, StatusCode::UNAUTHORIZED).await;
    assert_eq!(
        read_receipt(server.submit(&request(now)).await, StatusCode::ACCEPTED)
            .await
            .outcome,
        CredentialRefreshOutcome::Accepted
    );
    server.close().await;
}

#[tokio::test]
async fn duplicate_is_the_original_receipt_and_finish_is_one_exact_owner_result() {
    let now = unix_ms().unwrap();
    let receiver = Receiver::new_credentials(config(now), target(now)).unwrap();
    let server = Server::start(receiver.clone()).await;
    let value = request(now);
    let stop = CancellationToken::new();
    let wake = waiting(&receiver, &stop).await;
    let accepted = read_receipt(server.submit(&value).await, StatusCode::ACCEPTED).await;
    assert_eq!(accepted.expires_at_ms, target(now).expires_at_ms);
    assert_eq!(
        timeout(WAIT_BUDGET, wake).await.unwrap().unwrap().unwrap(),
        Some(accepted.clone())
    );
    assert_eq!(
        next(&receiver, &stop).await.unwrap(),
        Some(accepted.clone())
    );
    assert!(matches!(
        receiver.finish_credentials(REQUEST_ID, updated()),
        Err(Error::Conflict)
    ));
    let reordered = serde_json::to_value(&value).unwrap();
    let duplicate = server
        .operation(Method::POST, CREDENTIAL_PATH)
        .json(&reordered)
        .send()
        .await
        .unwrap();
    assert_eq!(
        read_receipt(duplicate, StatusCode::ACCEPTED).await,
        accepted
    );
    let mut changed = value.clone();
    changed.request_id = OTHER_ID.into();
    private_error(server.submit(&changed).await, StatusCode::CONFLICT).await;
    changed = value.clone();
    *text_material_mut(&mut changed, "cookie") = "auth_token=another_synthetic".into();
    private_error(server.submit(&changed).await, StatusCode::CONFLICT).await;
    changed = value.clone();
    changed.session_id = OTHER_ID.into();
    private_error(server.submit(&changed).await, StatusCode::CONFLICT).await;
    let claimed = receiver.claim_credentials(REQUEST_ID, now).unwrap();
    assert_eq!(text_material(&claimed, "cookie"), COOKIE);
    assert_eq!(text_material(&claimed, "user_agent"), USER_AGENT);
    assert!(matches!(
        receiver.claim_credentials(REQUEST_ID, now),
        Err(Error::Conflict)
    ));
    assert_eq!(next(&receiver, &stop).await.unwrap(), None);
    private_error(
        server
            .operation(Method::GET, &format!("{CREDENTIAL_PATH}/{OTHER_ID}"))
            .send()
            .await
            .unwrap(),
        StatusCode::NOT_FOUND,
    )
    .await;
    let writing = server.receipt().await;
    assert_eq!(writing.outcome, CredentialRefreshOutcome::Writing);
    assert_eq!(
        read_receipt(server.submit(&value).await, StatusCode::ACCEPTED).await,
        writing
    );
    for outcome in [
        CredentialRefreshOutcome::Accepted,
        CredentialRefreshOutcome::Writing,
        CredentialRefreshOutcome::Updated {
            credential_revision: "9".into(),
        },
        CredentialRefreshOutcome::Updated {
            credential_revision: "11".into(),
        },
        CredentialRefreshOutcome::Updated {
            credential_revision: "010".into(),
        },
    ] {
        assert!(matches!(
            receiver.finish_credentials(REQUEST_ID, outcome),
            Err(Error::Capture(_))
        ));
        assert_eq!(server.receipt().await, writing);
    }
    assert!(matches!(
        receiver.finish_credentials(OTHER_ID, updated()),
        Err(Error::NotFound)
    ));
    drop(claimed);
    let finished = receiver.finish_credentials(REQUEST_ID, updated()).unwrap();
    assert_eq!(server.receipt().await, finished);
    assert_eq!(finished.outcome, updated());
    receiver.expire(value.expires_at_ms).unwrap();
    assert_eq!(
        receiver
            .accept_credentials(value.clone(), value.expires_at_ms)
            .unwrap(),
        finished
    );
    assert_eq!(
        read_receipt(server.submit(&value).await, StatusCode::ACCEPTED).await,
        finished
    );
    assert!(matches!(
        receiver.finish_credentials(REQUEST_ID, updated()),
        Err(Error::Conflict)
    ));
    assert!(matches!(
        receiver.claim_credentials(REQUEST_ID, now),
        Err(Error::Conflict)
    ));
    server.close().await;
}

#[tokio::test]
async fn pending_close_seals_cancels_and_keeps_a_queryable_tombstone_until_cleanup() {
    let now = unix_ms().unwrap();
    let receiver = Receiver::new_credentials(config(now), target(now)).unwrap();
    let server = Server::start(receiver.clone()).await;
    let value = request(now);
    read_receipt(server.submit(&value).await, StatusCode::ACCEPTED).await;
    receiver.seal().unwrap();
    receiver.seal().unwrap();
    assert_eq!(
        server.receipt().await.outcome,
        CredentialRefreshOutcome::Accepted
    );
    receiver.cancel_pending_credentials().unwrap();
    receiver.cancel_pending_credentials().unwrap();
    let cancelled = server.receipt().await;
    assert_eq!(cancelled.outcome, CredentialRefreshOutcome::Cancelled);
    assert_eq!(
        read_receipt(server.submit(&value).await, StatusCode::ACCEPTED).await,
        cancelled
    );
    assert_eq!(
        next(&receiver, &CancellationToken::new()).await.unwrap(),
        None
    );
    assert!(matches!(
        receiver.claim_credentials(REQUEST_ID, now),
        Err(Error::Conflict)
    ));
    assert!(matches!(
        receiver.finish_credentials(REQUEST_ID, updated()),
        Err(Error::Conflict)
    ));
    let mut changed = value.clone();
    changed.request_id = OTHER_ID.into();
    private_error(server.submit(&changed).await, StatusCode::CONFLICT).await;
    server.close().await;
    assert!(matches!(
        receiver.credential_receipt(REQUEST_ID, now),
        Err(Error::NotFound)
    ));
    assert!(matches!(
        receiver.accept_credentials(value, now),
        Err(Error::Closed)
    ));
}

#[tokio::test]
async fn writing_close_waits_for_the_existing_owner_before_transport_cleanup() {
    let now = unix_ms().unwrap();
    let receiver = Receiver::new_credentials(config(now), target(now)).unwrap();
    let server = Server::start(receiver.clone()).await;
    read_receipt(server.submit(&request(now)).await, StatusCode::ACCEPTED).await;
    let (claimed_tx, claimed_rx) = oneshot::channel();
    let (ack_tx, ack_rx) = oneshot::channel();
    let owner_receiver = receiver.clone();
    // This represents an already owned RPC. It is test code, not a receiver worker.
    let owner = tokio::spawn(async move {
        let request = owner_receiver
            .claim_credentials(REQUEST_ID, unix_ms().unwrap())
            .unwrap();
        assert_eq!(text_material(&request, "cookie"), COOKIE);
        claimed_tx.send(()).unwrap();
        let outcome = timeout(WAIT_BUDGET, ack_rx).await.unwrap().unwrap();
        drop(request);
        owner_receiver
            .finish_credentials(REQUEST_ID, outcome)
            .unwrap()
    });
    timeout(WAIT_BUDGET, claimed_rx).await.unwrap().unwrap();
    receiver.seal().unwrap();
    receiver.cancel_pending_credentials().unwrap();
    assert_eq!(
        server.receipt().await.outcome,
        CredentialRefreshOutcome::Writing
    );
    assert!(!owner.is_finished());
    assert!(!server.task.is_finished());
    let actual = CredentialRefreshOutcome::Unconfirmed {
        code: CredentialRefreshCode::Unavailable,
    };
    ack_tx.send(actual.clone()).unwrap();
    let receipt = timeout(WAIT_BUDGET, owner).await.unwrap().unwrap();
    assert_eq!(receipt.outcome, actual);
    assert_eq!(server.receipt().await, receipt);
    assert!(matches!(
        receiver.finish_credentials(REQUEST_ID, updated()),
        Err(Error::Conflict)
    ));
    server.close().await;
    assert!(matches!(
        receiver.credential_receipt(REQUEST_ID, now),
        Err(Error::NotFound)
    ));
}

#[test]
fn request_expiry_rejects_only_unclaimed_data_and_does_not_reopen_the_slot() {
    let now = unix_ms().unwrap();
    let receiver = Receiver::new_credentials(config(now), target(now)).unwrap();
    let value = request(now);
    receiver.accept_credentials(value.clone(), now).unwrap();
    receiver.expire(value.expires_at_ms).unwrap();
    let expired = receiver
        .credential_receipt(REQUEST_ID, value.expires_at_ms)
        .unwrap();
    assert_eq!(
        expired.outcome,
        CredentialRefreshOutcome::Rejected {
            code: CredentialRefreshCode::DeadlineExceeded
        }
    );
    assert_eq!(
        receiver
            .accept_credentials(value.clone(), value.expires_at_ms)
            .unwrap(),
        expired
    );
    assert!(matches!(
        receiver.claim_credentials(REQUEST_ID, value.expires_at_ms),
        Err(Error::Conflict)
    ));
    receiver.cancel_pending_credentials().unwrap();
    assert_eq!(
        receiver
            .credential_receipt(REQUEST_ID, value.expires_at_ms)
            .unwrap(),
        expired
    );
    let mut changed = value.clone();
    changed.request_id = OTHER_ID.into();
    assert!(matches!(
        receiver.accept_credentials(changed, value.expires_at_ms),
        Err(Error::Conflict)
    ));
    assert!(matches!(
        receiver.credential_receipt(REQUEST_ID, target(now).expires_at_ms),
        Err(Error::Unauthorized)
    ));
    assert!(matches!(
        receiver.finish_credentials(REQUEST_ID, updated()),
        Err(Error::Conflict)
    ));
    // Claim itself checks expiry even when serve has never run a sweep.
    let unswept = Receiver::new_credentials(config(now), target(now)).unwrap();
    unswept.accept_credentials(value.clone(), now).unwrap();
    assert!(matches!(
        unswept.claim_credentials(REQUEST_ID, value.expires_at_ms),
        Err(Error::Conflict)
    ));
    assert_eq!(
        unswept
            .credential_receipt(REQUEST_ID, value.expires_at_ms)
            .unwrap(),
        expired
    );
}

#[tokio::test]
async fn authorization_expiry_stops_access_but_never_erases_or_completes_writing() {
    let now = unix_ms().unwrap();
    let mut fixed = target(now);
    fixed.expires_at_ms = now + 1_000;
    let receiver = Receiver::new_credentials(config(now), fixed.clone()).unwrap();
    let mut value = request(now);
    value.expires_at_ms = fixed.expires_at_ms;
    receiver.accept_credentials(value, now).unwrap();
    let owned = receiver.claim_credentials(REQUEST_ID, now).unwrap();
    let server = Server::start(receiver.clone()).await;
    timeout(
        WAIT_BUDGET,
        tokio::time::sleep(Duration::from_millis(
            fixed.expires_at_ms.saturating_sub(unix_ms().unwrap()) + 1,
        )),
    )
    .await
    .unwrap();
    receiver.expire(unix_ms().unwrap()).unwrap();
    receiver.seal().unwrap();
    receiver.cancel_pending_credentials().unwrap();
    private_error(
        server
            .operation(Method::GET, CREDENTIAL_TARGET_PATH)
            .send()
            .await
            .unwrap(),
        StatusCode::UNAUTHORIZED,
    )
    .await;
    private_error(
        server
            .operation(Method::GET, &format!("{CREDENTIAL_PATH}/{REQUEST_ID}"))
            .send()
            .await
            .unwrap(),
        StatusCode::UNAUTHORIZED,
    )
    .await;
    for path in [
        CREDENTIAL_TARGET_PATH.to_owned(),
        format!("{CREDENTIAL_PATH}/{REQUEST_ID}"),
    ] {
        private_error(
            server
                .client
                .get(format!("{}{path}", server.base))
                .bearer_auth(CAPTURE_TOKEN)
                .send()
                .await
                .unwrap(),
            StatusCode::UNAUTHORIZED,
        )
        .await;
    }
    assert!(matches!(
        receiver.claim_credentials(REQUEST_ID, unix_ms().unwrap()),
        Err(Error::Unauthorized)
    ));
    assert!(matches!(
        next(&receiver, &CancellationToken::new()).await,
        Err(Error::Unauthorized)
    ));
    assert!(!server.task.is_finished());
    drop(owned);
    let actual = CredentialRefreshOutcome::Rejected {
        code: CredentialRefreshCode::Conflict,
    };
    assert_eq!(
        receiver
            .finish_credentials(REQUEST_ID, actual.clone())
            .unwrap()
            .outcome,
        actual
    );
    server.close().await;
}

#[tokio::test]
async fn premature_http_stop_reports_an_error_and_retains_the_unjoined_write() {
    let now = unix_ms().unwrap();
    let receiver = Receiver::new_credentials(config(now), target(now)).unwrap();
    let server = Server::start(receiver.clone()).await;
    receiver.accept_credentials(request(now), now).unwrap();
    let owned = receiver.claim_credentials(REQUEST_ID, now).unwrap();
    server.stop.cancel();
    let failure = timeout(WAIT_BUDGET, server.task)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert_eq!(failure.to_string(), "browser helper cleanup failed");
    assert_eq!(
        receiver
            .credential_receipt(REQUEST_ID, now)
            .unwrap()
            .outcome,
        CredentialRefreshOutcome::Writing
    );
    receiver.expire(target(now).expires_at_ms).unwrap();
    assert!(matches!(receiver.clear(), Err(Error::Conflict)));
    drop(owned);
    receiver.finish_credentials(REQUEST_ID, updated()).unwrap();
    receiver.clear().unwrap();
    assert!(matches!(
        receiver.credential_receipt(REQUEST_ID, now),
        Err(Error::NotFound)
    ));
}

#[tokio::test]
async fn idle_wait_cancellation_seal_and_authorization_expiry_need_no_http_sweep() {
    let now = unix_ms().unwrap();
    let receiver = Receiver::new_credentials(config(now), target(now)).unwrap();
    let stop = CancellationToken::new();
    let waiter = waiting(&receiver, &stop).await;
    stop.cancel();
    assert_eq!(
        timeout(WAIT_BUDGET, waiter)
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
        None
    );
    receiver.cancel_pending_credentials().unwrap();
    // Neither cancelling observation nor cancelling an empty slot seals admission.
    receiver.accept_credentials(request(now), now).unwrap();
    assert_eq!(next(&receiver, &stop).await.unwrap(), None);
    receiver.seal().unwrap();
    receiver.claim_credentials(REQUEST_ID, now).unwrap();
    receiver
        .finish_credentials(REQUEST_ID, CredentialRefreshOutcome::Cancelled)
        .unwrap();
    receiver.clear().unwrap();

    let idle = Receiver::new_credentials(config(now), target(now)).unwrap();
    let first = waiting(&idle, &CancellationToken::new()).await;
    let second = waiting(&idle, &CancellationToken::new()).await;
    idle.seal().unwrap();
    for waiter in [first, second] {
        assert_eq!(
            timeout(WAIT_BUDGET, waiter)
                .await
                .unwrap()
                .unwrap()
                .unwrap(),
            None
        );
    }
    assert!(matches!(
        idle.accept_credentials(request(now), now),
        Err(Error::Closed)
    ));
    let now = unix_ms().unwrap();
    let mut fixed = target(now);
    fixed.expires_at_ms = now + 1_000;
    let expiring = Receiver::new_credentials(config(now), fixed).unwrap();
    assert!(matches!(
        timeout(
            WAIT_BUDGET,
            expiring.next_credentials(&CancellationToken::new())
        )
        .await
        .unwrap(),
        Err(Error::Unauthorized)
    ));
}

#[test]
fn competing_claims_and_pending_close_have_only_one_winner() {
    let now = unix_ms().unwrap();
    let receiver = Receiver::new_credentials(config(now), target(now)).unwrap();
    receiver.accept_credentials(request(now), now).unwrap();
    let gate = Barrier::new(4);
    let (claims, cancelled) = std::thread::scope(|scope| {
        let first = scope.spawn(|| {
            gate.wait();
            receiver.claim_credentials(REQUEST_ID, now).map(|_| ())
        });
        let second = scope.spawn(|| {
            gate.wait();
            receiver.claim_credentials(REQUEST_ID, now).map(|_| ())
        });
        let cancel = scope.spawn(|| {
            gate.wait();
            receiver.cancel_pending_credentials()
        });
        gate.wait();
        (
            [first.join().unwrap(), second.join().unwrap()],
            cancel.join().unwrap(),
        )
    });
    cancelled.unwrap();
    let receipt = receiver.credential_receipt(REQUEST_ID, now).unwrap();
    let winners = claims.iter().filter(|result| result.is_ok()).count();
    match receipt.outcome {
        CredentialRefreshOutcome::Cancelled => assert_eq!(winners, 0),
        CredentialRefreshOutcome::Writing => {
            assert_eq!(winners, 1);
            receiver.finish_credentials(REQUEST_ID, updated()).unwrap();
        }
        _ => panic!("claim/cancel race left an unexpected state"),
    }
    for failure in claims.iter().filter_map(|result| result.as_ref().err()) {
        assert!(matches!(failure, Error::Conflict));
    }
    assert!(matches!(
        receiver.claim_credentials(REQUEST_ID, now),
        Err(Error::Conflict)
    ));
}

#[test]
fn configuration_and_modes_keep_the_fixed_target_outside_webpage_control() {
    let now = unix_ms().unwrap();
    let mut fixed = target(now);
    fixed.expires_at_ms += 1;
    assert!(matches!(
        Receiver::new_credentials(config(now), fixed),
        Err(Error::Invalid)
    ));
    let mut wrong = config(now);
    wrong.consumer_token = CAPTURE_TOKEN.into();
    assert!(matches!(
        Receiver::new_credentials(wrong, target(now)),
        Err(Error::Invalid)
    ));
    let media = Receiver::new(config(now)).unwrap();
    assert!(matches!(
        media.credential_target(now),
        Err(Error::Forbidden)
    ));
    assert!(matches!(
        media.accept_credentials(request(now), now),
        Err(Error::Forbidden)
    ));
    assert!(matches!(
        media.cancel_pending_credentials(),
        Err(Error::Forbidden)
    ));
    let credentials = Receiver::new_credentials(config(now), target(now)).unwrap();
    assert!(matches!(
        credentials.claim("media-capture", now),
        Err(Error::Forbidden)
    ));
    assert!(matches!(
        credentials.revoke("media-capture", now),
        Err(Error::Forbidden)
    ));
    assert_eq!(credentials.credential_target(now).unwrap(), target(now));
    credentials.accept_credentials(request(now), now).unwrap();
    let restarted = Receiver::new_credentials(config(now), target(now)).unwrap();
    assert!(matches!(
        restarted.credential_receipt(REQUEST_ID, now),
        Err(Error::NotFound)
    ));
}

fn declaration_json() -> Value {
    json!({
        "version": 1,
        "provider": "trove.alpha",
        "collection": {
            "page_scopes": [
                {"origin": "https://alpha.example", "include_subdomains": false},
                {"origin": "https://alt-alpha.example", "include_subdomains": false}
            ],
            "collector": {
                "capability": "cookies_v1",
                "parameters": {"root": "alpha.example", "names": ["auth_token", "ct0"]}
            },
            "fields": [
                {
                    "id": "cookie",
                    "source": {"kind": "cookie_header"},
                    "required": true,
                    "validation": {
                        "kind": "cookie",
                        "required": ["auth_token"],
                        "allowed": ["auth_token", "ct0"],
                        "token_values": true
                    }
                },
                {
                    "id": "user_agent",
                    "source": {"kind": "user_agent"},
                    "required": false,
                    "validation": {"kind": "header", "max_bytes": 1024}
                }
            ]
        },
        "context": {
            "initial": {"version": 1},
            "guards": [
                {"kind": "equals", "path": ["version"], "value": 1},
                {"kind": "cookie_session", "path": ["credentials"], "allow_anonymous": false}
            ],
            "replace": [
                {
                    "path": ["credentials"],
                    "value": {
                        "kind": "object",
                        "fields": {
                            "kind": {"kind": "constant", "value": "session"},
                            "cookie": {"kind": "field", "id": "cookie"},
                            "user_agent": {"kind": "field", "id": "user_agent"}
                        }
                    },
                    "if_absent": false
                }
            ]
        }
    })
}

fn declaration() -> trove_browser_contract::rules::Declaration {
    trove_browser_contract::rules::Declaration::parse(
        &serde_json::to_vec(&declaration_json()).unwrap(),
    )
    .unwrap()
}

fn materials(cookie: &str, user_agent: &str) -> Vec<trove_browser_contract::rules::Material> {
    use trove_browser_contract::rules::{Material, MaterialValue};
    [("cookie", cookie), ("user_agent", user_agent)]
        .into_iter()
        .map(|(id, value)| Material {
            id: id.into(),
            value: MaterialValue::Text(value.into()),
        })
        .collect()
}

fn text_material<'a>(value: &'a CredentialRefresh, id: &str) -> &'a str {
    let material = value
        .materials
        .iter()
        .find(|material| material.id == id)
        .unwrap();
    let trove_browser_contract::rules::MaterialValue::Text(text) = &material.value else {
        panic!("text fixture required")
    };
    text
}

fn text_material_mut<'a>(value: &'a mut CredentialRefresh, id: &str) -> &'a mut String {
    let material = value
        .materials
        .iter_mut()
        .find(|material| material.id == id)
        .unwrap();
    let trove_browser_contract::rules::MaterialValue::Text(text) = &mut material.value else {
        panic!("text fixture required")
    };
    text
}

#[tokio::test]
async fn a_declared_new_provider_uses_the_same_authenticated_slot_without_a_site_registry() {
    let now = unix_ms().unwrap();
    let source = serde_json::to_string(&declaration_json())
        .unwrap()
        .replace("trove.alpha", "trove.new-site-fixture")
        .replace("alt-alpha.example", "alternate.new-site.example")
        .replace("alpha.example", "new-site.example");
    let declaration = trove_browser_contract::rules::Declaration::parse(source.as_bytes()).unwrap();
    let mut fixed = target(now);
    fixed.provider = declaration.provider.clone();
    fixed.rule_ref = declaration.rule_ref("new-site-fixture-artifact").unwrap();
    fixed.collection = declaration.collection.clone();
    let receiver = Receiver::new_credentials(config(now), fixed.clone()).unwrap();
    let server = Server::start(receiver.clone()).await;
    let mut value = request(now);
    value.provider = fixed.provider.clone();
    value.origin = "https://new-site.example".into();
    value.rule_ref = fixed.rule_ref.clone();

    // The authorization binds both the exact artifact and the registered rule.
    for field in ["artifact", "declaration_digest"] {
        let mut different = serde_json::to_value(&value).unwrap();
        different["rule_ref"][field] = json!(if field == "artifact" {
            "another-artifact".to_owned()
        } else {
            "0".repeat(64)
        });
        let different: CredentialRefresh = serde_json::from_value(different).unwrap();
        assert!(receiver.accept_credentials(different, now).is_err());
        assert!(matches!(
            receiver.credential_receipt(REQUEST_ID, now),
            Err(Error::NotFound)
        ));
    }
    let accepted = read_receipt(server.submit(&value).await, StatusCode::ACCEPTED).await;
    assert_eq!(accepted.outcome, CredentialRefreshOutcome::Accepted);
    let claimed = receiver.claim_credentials(REQUEST_ID, now).unwrap();
    assert_eq!(claimed.rule_ref, fixed.rule_ref);
    assert_eq!(claimed.provider, "trove.new-site-fixture");
    assert_eq!(text_material(&claimed, "cookie"), COOKIE);
    let updated = receiver.finish_credentials(REQUEST_ID, updated()).unwrap();
    assert_eq!(
        updated.outcome,
        CredentialRefreshOutcome::Updated {
            credential_revision: "10".into()
        }
    );
    server.close().await;
}
