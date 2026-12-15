use reqwest::{Client, StatusCode};
use std::{
    future::{Future, poll_fn},
    sync::{Arc, Barrier},
    time::Duration,
};
use tokio::{net::TcpListener, sync::oneshot, task::JoinHandle, time::timeout};
use trove_browser_contract::{
    Capture, CaptureReceipt, CapturedMedia, CapturedPage, ReceiptState, ScopedHeaders, unix_ms,
};
use trove_browser_helper::{CancellationToken, Config, Error, Receiver, serve};

const CAPTURE_TOKEN: &str = "synthetic-capture-token-never-a-real-secret";
const CONSUMER_TOKEN: &str = "synthetic-consumer-token-never-a-real-secret";
const ORIGIN: &str = "chrome-extension://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const WAIT_BUDGET: Duration = Duration::from_secs(5);

fn receiver(now: u64) -> Arc<Receiver> {
    Receiver::new(Config {
        capture_token: CAPTURE_TOKEN.into(),
        consumer_token: CONSUMER_TOKEN.into(),
        extension_origin: ORIGIN.into(),
        authorized_until_ms: now + 300_000,
    })
    .unwrap()
}

fn capture(now: u64) -> Capture {
    Capture {
        version: 1,
        capture_id: "loopback-capture".into(),
        provider: "browser".into(),
        captured_at_ms: now,
        expires_at_ms: now + 60_000,
        page: CapturedPage {
            url: "http://127.0.0.1/watch?id=7".into(),
            title: "Synthetic fixture".into(),
            source_key: None,
            headers: None,
        },
        media: vec![CapturedMedia {
            url: "http://127.0.0.1/file".into(),
            display_name: "Synthetic media".into(),
            source_key: None,
            headers: ScopedHeaders {
                origin: "http://127.0.0.1".into(),
                values: vec![],
            },
        }],
        page_metadata: None,
        selected_asset_ids: Vec::new(),
        observed_snapshot: None,
    }
}

// Acknowledge only after the receiver has actually suspended with the task's
// waker. Subsequent acceptance/sealing/cancellation must wake that same task.
async fn start_waiting(
    receiver: &Arc<Receiver>,
    stop: &CancellationToken,
) -> JoinHandle<Result<Option<CaptureReceipt>, Error>> {
    let receiver = receiver.clone();
    let stop = stop.clone();
    let (started, ready) = oneshot::channel();
    let waiter = tokio::spawn(async move {
        let next = receiver.next_pending(&stop);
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
    waiter
}

#[tokio::test]
async fn real_http_requires_auth_and_keeps_consumer_claim_separate() {
    let now = unix_ms().unwrap();
    let receiver = receiver(now);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!(
        "http://{}/v1/browser/captures",
        listener.local_addr().unwrap()
    );
    let stop = CancellationToken::new();
    let server = tokio::spawn(serve(listener, receiver.clone(), stop.clone()));
    let client = Client::builder().no_proxy().build().unwrap();
    let value = capture(now);
    assert_eq!(
        client
            .post(&endpoint)
            .json(&value)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        client
            .post(&endpoint)
            .bearer_auth(CAPTURE_TOKEN)
            .header("origin", "https://untrusted.invalid")
            .json(&value)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
    let preflight = client
        .request(reqwest::Method::OPTIONS, &endpoint)
        .header("origin", ORIGIN)
        .header("access-control-request-method", "POST")
        .send()
        .await
        .unwrap();
    assert_eq!(preflight.status(), StatusCode::NO_CONTENT);
    assert_eq!(preflight.headers()["access-control-allow-origin"], ORIGIN);
    let consumer_stop = CancellationToken::new();
    let waiting = start_waiting(&receiver, &consumer_stop).await;
    let response = client
        .post(&endpoint)
        .bearer_auth(CAPTURE_TOKEN)
        .header("origin", ORIGIN)
        .json(&value)
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    assert_eq!(response.headers()["cache-control"], "no-store");
    let receipt: CaptureReceipt = response.json().await.unwrap();
    assert_eq!(receipt.state, ReceiptState::Accepted);
    assert_eq!(
        timeout(WAIT_BUDGET, waiting)
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
        Some(receipt.clone())
    );
    let repeated: CaptureReceipt = client
        .post(&endpoint)
        .bearer_auth(CAPTURE_TOKEN)
        .json(&value)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(receipt, repeated);
    let claim = format!("{endpoint}/{}/claim", value.capture_id);
    assert_eq!(
        client
            .post(&claim)
            .bearer_auth(CAPTURE_TOKEN)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        client
            .post(&claim)
            .bearer_auth(CONSUMER_TOKEN)
            .header("origin", ORIGIN)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::FORBIDDEN
    );
    let claimed: Capture = client
        .post(&claim)
        .bearer_auth(CONSUMER_TOKEN)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(claimed.capture_id, value.capture_id);
    assert_eq!(
        client
            .post(&claim)
            .bearer_auth(CONSUMER_TOKEN)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::CONFLICT
    );
    let mut changed = value.clone();
    changed.page.title = "Different payload".into();
    assert_eq!(
        client
            .post(&endpoint)
            .bearer_auth(CAPTURE_TOKEN)
            .json(&changed)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::CONFLICT
    );
    stop.cancel();
    server.await.unwrap().unwrap();
    assert!(matches!(
        receiver.claim(&value.capture_id, now),
        Err(Error::NotFound)
    ));
}

#[test]
fn expiry_revocation_and_restart_do_not_replay_a_capture() {
    let now = unix_ms().unwrap();
    let first = receiver(now);
    let value = capture(now);
    first.accept(value.clone(), now).unwrap();
    first.revoke(&value.capture_id, now).unwrap();
    first.revoke(&value.capture_id, now).unwrap();
    assert!(matches!(
        first.claim(&value.capture_id, now),
        Err(Error::Conflict)
    ));
    assert_eq!(
        first.accept(value.clone(), now).unwrap().state,
        ReceiptState::Revoked
    );
    assert!(matches!(
        first.accept(value.clone(), now + 60_000),
        Err(Error::Capture(_))
    ));
    first.expire(now + 60_000).unwrap();
    assert!(matches!(
        first.claim(&value.capture_id, now + 60_000),
        Err(Error::NotFound)
    ));
    let restarted = receiver(now);
    assert!(matches!(
        restarted.claim(&value.capture_id, now),
        Err(Error::NotFound)
    ));
    assert!(matches!(
        first.accept(value, now + 300_000),
        Err(Error::Unauthorized)
    ));
}

#[test]
fn the_inbox_and_tombstones_share_the_same_capacity() {
    let now = unix_ms().unwrap();
    let receiver = receiver(now);
    for index in 0..trove_browser_helper::MAX_CAPTURES {
        let mut value = capture(now);
        value.capture_id = format!("capture-{index}");
        receiver.accept(value.clone(), now).unwrap();
        receiver.claim(&value.capture_id, now).unwrap();
    }
    assert!(matches!(
        receiver.accept(capture(now), now),
        Err(Error::Capacity)
    ));
}

#[tokio::test]
async fn pending_before_wait_is_ordered_and_observation_does_not_claim() {
    let now = unix_ms().unwrap();
    let receiver = receiver(now);
    let stop = CancellationToken::new();
    for (id, accepted_at_ms) in [("0-newer", now), ("z-first", now - 1), ("a-first", now - 1)] {
        let mut value = capture(now - 2);
        value.capture_id = id.into();
        receiver.accept(value, accepted_at_ms).unwrap();
    }
    for id in ["a-first", "z-first", "0-newer"] {
        let receipt = timeout(WAIT_BUDGET, receiver.next_pending(&stop))
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(receipt.capture_id, id);
        assert_eq!(receipt.state, ReceiptState::Accepted);
        assert_eq!(
            timeout(WAIT_BUDGET, receiver.next_pending(&stop))
                .await
                .unwrap()
                .unwrap(),
            Some(receipt)
        );
        assert_eq!(receiver.claim(id, now).unwrap().capture_id, id);
        assert!(matches!(receiver.claim(id, now), Err(Error::Conflict)));
    }
    receiver.seal().unwrap();
    assert_eq!(
        timeout(WAIT_BUDGET, receiver.next_pending(&stop))
            .await
            .unwrap()
            .unwrap(),
        None
    );
}

#[tokio::test]
async fn duplicate_accepts_and_competing_claims_or_revoke_never_replay() {
    let now = unix_ms().unwrap();
    let receiver = receiver(now);
    let stop = CancellationToken::new();
    let first = start_waiting(&receiver, &stop).await;
    let second = start_waiting(&receiver, &stop).await;
    let value = capture(now);
    let accept_gate = Barrier::new(3);
    let receipts = std::thread::scope(|scope| {
        let first = scope.spawn(|| {
            accept_gate.wait();
            receiver.accept(value.clone(), now).unwrap()
        });
        let second = scope.spawn(|| {
            accept_gate.wait();
            receiver.accept(value.clone(), now).unwrap()
        });
        accept_gate.wait();
        [first.join().unwrap(), second.join().unwrap()]
    });
    assert_eq!(receipts[0], receipts[1]);
    for waiter in [first, second] {
        assert_eq!(
            timeout(WAIT_BUDGET, waiter)
                .await
                .unwrap()
                .unwrap()
                .unwrap(),
            Some(receipts[0].clone())
        );
    }
    let claim_gate = Barrier::new(4);
    let outcomes = std::thread::scope(|scope| {
        let first = scope.spawn(|| {
            claim_gate.wait();
            receiver
                .claim(&value.capture_id, now)
                .map(|_| ReceiptState::Claimed)
        });
        let second = scope.spawn(|| {
            claim_gate.wait();
            receiver
                .claim(&value.capture_id, now)
                .map(|_| ReceiptState::Claimed)
        });
        let revoke = scope.spawn(|| {
            claim_gate.wait();
            receiver
                .revoke(&value.capture_id, now)
                .map(|()| ReceiptState::Revoked)
        });
        claim_gate.wait();
        [
            first.join().unwrap(),
            second.join().unwrap(),
            revoke.join().unwrap(),
        ]
    });
    assert_eq!(outcomes.iter().filter(|outcome| outcome.is_ok()).count(), 1);
    assert_eq!(
        outcomes
            .iter()
            .filter(|outcome| matches!(outcome, Err(Error::Conflict)))
            .count(),
        2
    );
    let winner = outcomes
        .iter()
        .find_map(|outcome| outcome.as_ref().ok())
        .unwrap();
    assert_eq!(&receiver.accept(value, now).unwrap().state, winner);
    let drained = start_waiting(&receiver, &stop).await;
    receiver.seal().unwrap();
    assert_eq!(
        timeout(WAIT_BUDGET, drained)
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
        None
    );
}

#[tokio::test]
async fn pending_filters_expiry_and_cancellation_preserves_unclaimed_data() {
    let now = unix_ms().unwrap();
    let receiver = receiver(now);
    let expired = capture(now - 60_000);
    receiver.accept(expired.clone(), now - 60_000).unwrap();
    let stop = CancellationToken::new();
    let waiting = start_waiting(&receiver, &stop).await;
    stop.cancel();
    assert_eq!(
        timeout(WAIT_BUDGET, waiting)
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
        None
    );
    assert!(matches!(
        receiver.claim(&expired.capture_id, now),
        Err(Error::NotFound)
    ));
    let live = capture(now);
    receiver.accept(live.clone(), now).unwrap();
    assert_eq!(receiver.next_pending(&stop).await.unwrap(), None);
    assert_eq!(
        receiver.claim(&live.capture_id, now).unwrap().capture_id,
        live.capture_id
    );
}

#[tokio::test]
async fn authorization_expiry_ends_an_idle_wait_without_a_server_sweep() {
    let now = unix_ms().unwrap();
    let receiver = Receiver::new(Config {
        capture_token: CAPTURE_TOKEN.into(),
        consumer_token: CONSUMER_TOKEN.into(),
        extension_origin: ORIGIN.into(),
        authorized_until_ms: now + 1_000,
    })
    .unwrap();
    let stop = CancellationToken::new();
    assert!(matches!(
        timeout(WAIT_BUDGET, receiver.next_pending(&stop))
            .await
            .unwrap(),
        Err(Error::Unauthorized)
    ));
    stop.cancel();
    assert_eq!(receiver.next_pending(&stop).await.unwrap(), None);
}

#[tokio::test]
async fn sealing_wakes_all_idle_waiters_and_preserves_expiry() {
    let now = unix_ms().unwrap();
    let receiver = receiver(now);
    let value = capture(now - 60_000);
    receiver.accept(value.clone(), now - 60_000).unwrap();
    let stop = CancellationToken::new();
    let first = start_waiting(&receiver, &stop).await;
    let second = start_waiting(&receiver, &stop).await;
    receiver.seal().unwrap();
    receiver.seal().unwrap();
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
        receiver.accept(capture(now), now),
        Err(Error::Closed)
    ));
    assert!(matches!(
        receiver.claim(&value.capture_id, now),
        Err(Error::NotFound)
    ));
    assert!(matches!(
        receiver.revoke(&value.capture_id, now),
        Err(Error::NotFound)
    ));
    assert!(matches!(
        receiver.claim(&value.capture_id, now + 300_000),
        Err(Error::Unauthorized)
    ));
}

#[tokio::test]
async fn seal_rejects_http_admission_and_preserves_claim_and_revoke_until_drained() {
    let now = unix_ms().unwrap();
    let receiver = receiver(now);
    let value = capture(now);
    let accepted = receiver.accept(value.clone(), now).unwrap();
    let mut revoked = value.clone();
    revoked.capture_id = "z-revoke".into();
    receiver.accept(revoked.clone(), now).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!(
        "http://{}/v1/browser/captures",
        listener.local_addr().unwrap()
    );
    let server_stop = CancellationToken::new();
    let server = tokio::spawn(serve(listener, receiver.clone(), server_stop.clone()));
    let client = Client::builder().no_proxy().build().unwrap();
    receiver.seal().unwrap();
    let mut rejected = value.clone();
    rejected.capture_id = "rejected-after-seal".into();
    for submission in [&rejected, &value] {
        let response = client
            .post(&endpoint)
            .bearer_auth(CAPTURE_TOKEN)
            .header("origin", ORIGIN)
            .json(submission)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(response.headers()["cache-control"], "no-store");
        assert_eq!(response.headers()["access-control-allow-origin"], ORIGIN);
        assert_eq!(
            response.json::<serde_json::Value>().await.unwrap(),
            serde_json::json!({"error": "browser capture inbox is closed"})
        );
    }
    let stop = CancellationToken::new();
    assert_eq!(
        timeout(WAIT_BUDGET, receiver.next_pending(&stop))
            .await
            .unwrap()
            .unwrap(),
        Some(accepted)
    );
    let claim = client
        .post(format!("{endpoint}/{}/claim", value.capture_id))
        .bearer_auth(CONSUMER_TOKEN)
        .send()
        .await
        .unwrap();
    assert_eq!(claim.status(), StatusCode::OK);
    assert_eq!(
        claim.json::<Capture>().await.unwrap().capture_id,
        value.capture_id
    );
    let remaining = timeout(WAIT_BUDGET, receiver.next_pending(&stop))
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(remaining.capture_id, revoked.capture_id);
    assert_eq!(
        client
            .delete(format!("{endpoint}/{}", revoked.capture_id))
            .bearer_auth(CAPTURE_TOKEN)
            .header("origin", ORIGIN)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NO_CONTENT
    );
    assert_eq!(
        timeout(WAIT_BUDGET, receiver.next_pending(&stop))
            .await
            .unwrap()
            .unwrap(),
        None
    );
    assert!(matches!(
        receiver.claim(&value.capture_id, now),
        Err(Error::Conflict)
    ));
    assert!(matches!(
        receiver.claim(&revoked.capture_id, now),
        Err(Error::Conflict)
    ));
    server_stop.cancel();
    server.await.unwrap().unwrap();
    assert!(matches!(
        receiver.claim(&value.capture_id, now),
        Err(Error::NotFound)
    ));
}

#[tokio::test]
async fn seal_linearizes_with_accept() {
    let now = unix_ms().unwrap();
    let receiver = receiver(now);
    let value = capture(now);
    let gate = Barrier::new(3);
    let admitted = std::thread::scope(|scope| {
        let accept = scope.spawn(|| {
            gate.wait();
            receiver.accept(value.clone(), now)
        });
        let seal = scope.spawn(|| {
            gate.wait();
            receiver.seal()
        });
        gate.wait();
        seal.join().unwrap().unwrap();
        accept.join().unwrap()
    });
    assert!(matches!(
        receiver.accept(value.clone(), now),
        Err(Error::Closed)
    ));
    let stop = CancellationToken::new();
    match admitted {
        Ok(receipt) => {
            assert_eq!(
                timeout(WAIT_BUDGET, receiver.next_pending(&stop))
                    .await
                    .unwrap()
                    .unwrap(),
                Some(receipt)
            );
            assert_eq!(
                receiver.claim(&value.capture_id, now).unwrap().capture_id,
                value.capture_id
            );
        }
        Err(Error::Closed) => {
            assert!(matches!(
                receiver.claim(&value.capture_id, now),
                Err(Error::NotFound)
            ));
        }
        Err(error) => panic!("unexpected acceptance result: {error}"),
    }
    assert_eq!(
        timeout(WAIT_BUDGET, receiver.next_pending(&stop))
            .await
            .unwrap()
            .unwrap(),
        None
    );
}
