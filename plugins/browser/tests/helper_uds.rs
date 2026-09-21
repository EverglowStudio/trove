mod support;

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use support::*;
use trove_browser_contract::{Capture, CaptureReceipt, media_id, unix_ms};
use trove_browser_helper::{Config, Receiver, serve};
use trove_plugin_browser::BrowserContext;
use weft_plugin_host::{Attempt, Host, Registration};
use weft_plugin_sdk::{CancellationToken, ReadRequest, ResolveRequest};
use weft_route_client::RouteEndpoint;

const TIMEOUT: Duration = Duration::from_secs(10);

fn registration() -> Registration {
    let artifact = env!(
        "TROVE_BROWSER_ARTIFACT",
        "central validation must set TROVE_BROWSER_ARTIFACT when compiling this real-process contract"
    );
    Registration::executable(
        "trove.browser",
        artifact,
        env!("CARGO_BIN_EXE_trove-plugin-browser"),
    )
}

#[tokio::test]
async fn helper_http_claim_becomes_a_real_uds_download_and_restart_has_a_new_instance() {
    let fixture = Fixture::start(vec![
        Reply::redirect("/same-origin-file"),
        Reply::head(4),
        Reply::redirect("/same-origin-file"),
        Reply::head(4),
        Reply::redirect("/same-origin-file"),
        Reply::range(0, 4, b"data"),
        Reply::redirect("/same-origin-file"),
        Reply::head(4),
    ])
    .await;
    let original = context(&fixture.url(), RouteEndpoint::Direct);
    let receiver = Receiver::new(Config {
        capture_token: "fixture-capture-token-no-private-data".into(),
        consumer_token: "fixture-consumer-token-no-private-data".into(),
        extension_origin: "chrome-extension://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(),
        authorized_until_ms: unix_ms().unwrap() + 300_000,
    })
    .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!(
        "http://{}/v1/browser/captures",
        listener.local_addr().unwrap()
    );
    let stop = CancellationToken::new();
    let server = tokio::spawn(serve(listener, receiver, stop.clone()));
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let receipt: CaptureReceipt = client
        .post(&endpoint)
        .bearer_auth("fixture-capture-token-no-private-data")
        .json(&original.capture)
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let capture: Capture = client
        .post(format!("{endpoint}/{}/claim", receipt.capture_id))
        .bearer_auth("fixture-consumer-token-no-private-data")
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    let mut context = BrowserContext {
        version: 1,
        capture,
        route: lease(RouteEndpoint::Direct, 1),
    };
    let host = Host::new();
    let plugin = host.register(registration()).await.unwrap();
    let first_instance = plugin.manifest().instance_id.clone();
    let attempt = Attempt::new("browser-fixture", 1).unwrap();
    let resolved = plugin
        .resolve(
            &attempt,
            ResolveRequest {
                target: receipt.media_ids[0].clone(),
                context: serde_json::to_vec(&context).unwrap(),
                ..Default::default()
            },
            TIMEOUT,
        )
        .await
        .unwrap();
    let mut stream = plugin
        .read(
            &attempt,
            ReadRequest {
                target: resolved.target.clone(),
                context: serde_json::to_vec(&context).unwrap(),
                ..Default::default()
            },
            TIMEOUT,
        )
        .unwrap();
    let mut bytes = Vec::new();
    let mut complete = false;
    while let Some(frame) = stream.message().await.unwrap() {
        bytes.extend_from_slice(&frame.data);
        complete |= frame.complete;
    }
    assert_eq!(bytes, b"data");
    assert!(complete);
    drop(stream);
    let exit = host.remove("trove.browser").await.unwrap();
    assert!(!exit.forced);
    assert!(exit.status.unwrap().success());
    let restarted = host.register(registration()).await.unwrap();
    assert_ne!(first_instance, restarted.manifest().instance_id);
    let newer = attempt.supersede(2).unwrap();
    // Old context cannot be reused under the new host attempt.
    let stale = restarted
        .resolve(
            &newer,
            ResolveRequest {
                target: receipt.media_ids[0].clone(),
                context: serde_json::to_vec(&context).unwrap(),
                ..Default::default()
            },
            TIMEOUT,
        )
        .await;
    assert!(stale.is_err());
    context.route = lease(RouteEndpoint::Direct, 2);
    let resolved_again = restarted
        .resolve(
            &newer,
            ResolveRequest {
                target: receipt.media_ids[0].clone(),
                context: serde_json::to_vec(&context).unwrap(),
                ..Default::default()
            },
            TIMEOUT,
        )
        .await
        .unwrap();
    assert_eq!(resolved.target.id, resolved_again.target.id);
    assert_eq!(resolved.target.version, resolved_again.target.version);
    host.close().await.unwrap();
    stop.cancel();
    server.await.unwrap().unwrap();
    let requests = fixture.requests.lock().unwrap();
    assert_eq!(requests.len(), 8);
    for request in requests.iter().skip(1).step_by(2) {
        assert!(
            request
                .lines()
                .next()
                .unwrap()
                .contains(" /same-origin-file HTTP/1.1")
        );
    }
    fixture.drained();
}

#[tokio::test]
async fn sdk_cancel_drains_the_real_http_body_before_process_close() {
    let dropped = Arc::new(AtomicBool::new(false));
    let mut stalled = Reply::raw(format!(
        "HTTP/1.1 206 Partial Content\r\nETag: {ETAG}\r\nContent-Length: 8\r\nContent-Range: bytes 0-7/8\r\nConnection: close\r\n\r\nabc"
    ));
    stalled.stalled = Some(dropped.clone());
    let fixture = Fixture::start(vec![Reply::head(8), Reply::head(8), stalled]).await;
    let context = context(&fixture.url(), RouteEndpoint::Direct);
    let host = Host::new();
    let plugin = host.register(registration()).await.unwrap();
    let attempt = Attempt::new("browser-fixture", 1).unwrap();
    let resolved = plugin
        .resolve(
            &attempt,
            ResolveRequest {
                target: media_id(&context.capture, &context.capture.media[0]).unwrap(),
                context: serde_json::to_vec(&context).unwrap(),
                ..Default::default()
            },
            TIMEOUT,
        )
        .await
        .unwrap();
    let mut stream = plugin
        .read(
            &attempt,
            ReadRequest {
                target: resolved.target,
                context: serde_json::to_vec(&context).unwrap(),
                ..Default::default()
            },
            TIMEOUT,
        )
        .unwrap();
    assert_eq!(stream.message().await.unwrap().unwrap().data, b"abc");
    stream.cancel_and_wait().await.unwrap();
    tokio::time::timeout(TIMEOUT, async {
        while !dropped.load(Ordering::Acquire) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    host.close().await.unwrap();
    fixture.drained();
}
