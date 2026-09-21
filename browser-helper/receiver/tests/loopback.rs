use reqwest::{Client, StatusCode};
use std::sync::Arc;
use tokio::net::TcpListener;
use trove_browser_contract::{
    Capture, CaptureReceipt, CapturedMedia, CapturedPage, ReceiptState, ScopedHeaders, unix_ms,
};
use trove_browser_helper::{CancellationToken, Config, Error, Receiver, serve};

const CAPTURE_TOKEN: &str = "synthetic-capture-token-never-a-real-secret";
const CONSUMER_TOKEN: &str = "synthetic-consumer-token-never-a-real-secret";
const ORIGIN: &str = "chrome-extension://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";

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
    }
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
