mod support;

use futures_util::StreamExt;
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use support::*;
use trove_browser_contract::{media_id, page_id};
use trove_plugin_browser::{BrowserContext, BrowserPlugin};
use weft_plugin_sdk::{
    Call, CancellationToken, ConnectError, DiscoverRequest, ErrorCode, Invocation, MAX_CHUNK_BYTES,
    Plugin, ReadRequest, ResolveRequest, Target,
};
use weft_route_client::RouteEndpoint;

fn plugin() -> BrowserPlugin {
    BrowserPlugin::new("fixture-v11").unwrap()
}
fn call() -> Call {
    let invocation = Invocation {
        request_id: "browser-fixture".into(),
        attempt: 1,
        lease_id: 1,
        instance_id: "fixture-instance".into(),
        ..Default::default()
    };
    Call {
        progress: weft_plugin_sdk::ProgressReporter::new(invocation.clone()).unwrap(),
        invocation,
        cancelled: CancellationToken::new(),
    }
}
fn bytes(context: &BrowserContext) -> Vec<u8> {
    serde_json::to_vec(context).unwrap()
}

async fn resolve(context: &BrowserContext, call: Call) -> Result<Target, ConnectError> {
    let result = plugin()
        .resolve(
            call,
            ResolveRequest {
                target: media_id(&context.capture, &context.capture.media[0]).unwrap(),
                context: bytes(context),
                ..Default::default()
            },
        )
        .await?;
    Ok(result.target.as_option().unwrap().clone())
}

fn read_request(
    context: &BrowserContext,
    target: Target,
    offset: u64,
    length: Option<u64>,
) -> ReadRequest {
    ReadRequest {
        target: target.into(),
        offset,
        length,
        context: bytes(context),
        ..Default::default()
    }
}

#[tokio::test]
async fn page_title_is_metadata_and_never_replaces_the_filename_or_content_pin() {
    let fixture = Fixture::start(vec![Reply::head(4), Reply::head(4), Reply::head(4)]).await;
    let mut context = context(&fixture.url(), RouteEndpoint::Direct);
    context.capture.media[0].display_name = "original-file.mp4".into();
    context.capture.page.title = "  A page title / with  spaces  ".into();
    let named = resolve(&context, call()).await.unwrap();
    let metadata: serde_json::Value = serde_json::from_slice(&named.metadata).unwrap();
    assert_eq!(metadata["page_title"], "A page title / with spaces");
    assert_eq!(metadata["page_id"], page_id(&context.capture).unwrap());

    context.capture.page.title = "Changed title".into();
    let renamed = resolve(&context, call()).await.unwrap();
    let metadata: serde_json::Value = serde_json::from_slice(&renamed.metadata).unwrap();
    assert_eq!(metadata["page_title"], "Changed title");

    context.capture.page.title = "   ".into();
    let untitled = resolve(&context, call()).await.unwrap();
    let metadata: serde_json::Value = serde_json::from_slice(&untitled.metadata).unwrap();
    assert!(metadata["page_title"].is_null());
    for target in [&named, &renamed, &untitled] {
        assert_eq!(target.display_name, "original-file.mp4");
        assert_eq!(target.id, named.id);
        assert_eq!(target.version, named.version);
        assert_eq!(target.size, Some(4));
    }
    let requests = fixture.requests.lock().unwrap();
    assert_eq!(requests.len(), 3);
    assert!(requests.iter().all(|request| request.starts_with("HEAD ")));
    fixture.drained();
}

#[tokio::test]
async fn real_head_range_and_bounded_frames_do_not_leak_context_into_targets() {
    let content = vec![0x5a; MAX_CHUNK_BYTES * 2 + 17];
    let size = content.len() as u64;
    let fixture = Fixture::start(vec![
        Reply::head(size),
        Reply::head(size),
        Reply::range(0, size, &content),
    ])
    .await;
    let context = context(&fixture.url(), RouteEndpoint::Direct);
    let target = resolve(&context, call()).await.unwrap();
    let metadata = String::from_utf8(target.metadata.clone()).unwrap();
    for secret in ["synthetic-only", "127.0.0.1", "cookie", "authorization"] {
        assert!(!metadata.contains(secret));
    }
    let invocation = call();
    let mut stream = plugin()
        .read(invocation.clone(), read_request(&context, target, 0, None))
        .await
        .unwrap();
    let mut observed = Vec::new();
    let mut sequence = 0;
    let mut complete = 0;
    while let Some(frame) = stream.next().await {
        let frame = frame.unwrap();
        sequence += 1;
        assert_eq!(frame.sequence, sequence);
        assert_eq!(frame.invocation.as_option(), Some(&invocation.invocation));
        assert_eq!(frame.offset, observed.len() as u64);
        assert!(frame.data.len() <= MAX_CHUNK_BYTES);
        if frame.complete {
            complete += 1;
        } else {
            assert!(!frame.data.is_empty());
        }
        observed.extend_from_slice(&frame.data);
    }
    assert_eq!(complete, 1);
    assert_eq!(observed, content);
    let requests = fixture.requests.lock().unwrap();
    assert!(requests[0].starts_with("HEAD "));
    let get = requests[2].to_ascii_lowercase();
    assert!(get.contains(&format!("range: bytes=0-{}", size - 1)));
    assert!(get.contains("if-match: \"fixture-v1\""));
    fixture.drained();
}

#[tokio::test]
async fn final_resource_scope_rejects_get_drift_with_the_same_etag_and_length() {
    // Both final resources are on the same origin and legally reuse the strong
    // tag and length. The first read proves A's bytes; a later GET lands on B.
    let a = "/asset?resource=a&signature=synthetic-a";
    let b = "/asset?resource=b&signature=synthetic-b";
    let fixture = Fixture::start(vec![
        Reply::redirect(a),
        Reply::head(4),
        Reply::redirect(a),
        Reply::head(4),
        Reply::redirect(a),
        Reply::range(0, 4, b"AAAA"),
        Reply::redirect(a),
        Reply::head(4),
        Reply::redirect(b),
        Reply::range(0, 4, b"BBBB"),
    ])
    .await;
    let context = context(&fixture.url(), RouteEndpoint::Direct);
    let target = resolve(&context, call()).await.unwrap();
    for private_locator in ["signature", "synthetic-a", "127.0.0.1", "/asset"] {
        assert!(!target.version.contains(private_locator));
        assert!(
            !String::from_utf8(target.metadata.clone())
                .unwrap()
                .contains(private_locator)
        );
    }
    let mut stable = plugin()
        .read(call(), read_request(&context, target.clone(), 0, None))
        .await
        .unwrap();
    let mut original = Vec::new();
    let mut complete = 0;
    while let Some(frame) = stable.next().await {
        let frame = frame.unwrap();
        original.extend_from_slice(&frame.data);
        complete += usize::from(frame.complete);
    }
    assert_eq!(original, b"AAAA");
    assert_eq!(complete, 1);
    let mut changed = plugin()
        .read(call(), read_request(&context, target, 0, None))
        .await
        .unwrap();
    // No B byte or completion may escape, even though its ETag/length/Range match.
    assert_eq!(
        changed.next().await.unwrap().unwrap_err().code,
        ErrorCode::Aborted
    );
    assert!(changed.next().await.is_none());
    let requests = fixture.requests.lock().unwrap();
    assert_eq!(requests.len(), 10);
    assert!(requests[5].starts_with(&format!("GET {a} HTTP/1.1")));
    assert!(requests[9].starts_with(&format!("GET {b} HTTP/1.1")));
    fixture.drained();
}

#[tokio::test]
async fn final_resource_scope_changes_the_resolved_version_and_rejects_probe_drift() {
    let fixture = Fixture::start(vec![
        Reply::redirect("/asset-a"),
        Reply::head(4),
        Reply::redirect("/asset-b"),
        Reply::head(4),
        Reply::redirect("/asset-b"),
        Reply::head(4),
    ])
    .await;
    let context = context(&fixture.url(), RouteEndpoint::Direct);
    let a = resolve(&context, call()).await.unwrap();
    let b = resolve(&context, call()).await.unwrap();
    assert_eq!(a.id, b.id);
    assert_eq!(a.size, b.size);
    assert_ne!(a.version, b.version);
    let mut changed = plugin()
        .read(call(), read_request(&context, a, 0, None))
        .await
        .unwrap();
    assert_eq!(
        changed.next().await.unwrap().unwrap_err().code,
        ErrorCode::Aborted
    );
    assert!(changed.next().await.is_none());
    let requests = fixture.requests.lock().unwrap();
    assert_eq!(requests.len(), 6);
    assert!(requests.iter().all(|request| request.starts_with("HEAD ")));
    assert!(requests[1].starts_with("HEAD /asset-a HTTP/1.1"));
    assert!(requests[5].starts_with("HEAD /asset-b HTTP/1.1"));
    fixture.drained();
}

#[tokio::test]
async fn selected_proxy_survives_redirect_and_strips_all_captured_headers() {
    // Child process avoids mutating another test's proxy environment.
    if std::env::var_os("TROVE_BROWSER_PROXY_FIXTURE").is_none() {
        let status = tokio::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "selected_proxy_survives_redirect_and_strips_all_captured_headers",
                "--nocapture",
            ])
            .env("TROVE_BROWSER_PROXY_FIXTURE", "1")
            .env("NO_PROXY", "*")
            .env("no_proxy", "*")
            .env("HTTP_PROXY", "http://127.0.0.1:1")
            .env("HTTPS_PROXY", "http://127.0.0.1:1")
            .status()
            .await
            .unwrap();
        assert!(status.success());
        return;
    }
    let proxy = Fixture::start(vec![
        Reply::redirect("http://cdn.invalid/file"),
        Reply::head(4),
        Reply::redirect("http://cdn.invalid/file"),
        Reply::head(4),
        Reply::redirect("http://cdn.invalid/file"),
        Reply::range(0, 4, b"data"),
    ])
    .await;
    let context = context(
        "http://origin.invalid/file",
        RouteEndpoint::Mixed {
            address: proxy.address,
        },
    );
    let target = resolve(&context, call()).await.unwrap();
    let mut stream = plugin()
        .read(call(), read_request(&context, target, 0, None))
        .await
        .unwrap();
    let mut data = Vec::new();
    while let Some(frame) = stream.next().await {
        data.extend_from_slice(&frame.unwrap().data);
    }
    assert_eq!(data, b"data");
    let requests = proxy.requests.lock().unwrap();
    assert_eq!(requests.len(), 6);
    for (index, request) in requests.iter().enumerate() {
        let request = request.to_ascii_lowercase();
        if index % 2 == 0 {
            assert!(request.contains("http://origin.invalid/file"));
            assert!(request.contains("cookie: session=synthetic-only"));
            assert!(request.contains("x-site-auth: synthetic-only"));
        } else {
            assert!(request.contains("http://cdn.invalid/file"));
            for header in ["cookie:", "authorization:", "x-site-auth:"] {
                assert!(!request.contains(header));
            }
        }
    }
    proxy.drained();
}

#[tokio::test]
async fn failed_selected_proxy_never_dials_an_available_origin() {
    let origin = Fixture::start(vec![Reply::head(4)]).await;
    let unused = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = unused.local_addr().unwrap();
    drop(unused);
    let context = context(&origin.url(), RouteEndpoint::Mixed { address });
    assert_eq!(
        resolve(&context, call()).await.unwrap_err().code,
        ErrorCode::Unavailable
    );
    assert!(origin.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn cursor_is_bound_to_capture_page_size_and_content() {
    let fixture = Fixture::start(vec![Reply::head(3), Reply::head(4)]).await;
    let mut context = context(&fixture.url(), RouteEndpoint::Direct);
    let mut second = context.capture.media[0].clone();
    second.url.push_str("?asset=2");
    context.capture.media.push(second);
    let page = page_id(&context.capture).unwrap();
    let first = plugin()
        .discover(
            call(),
            DiscoverRequest {
                target: page.clone(),
                page_size: 1,
                context: bytes(&context),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(first.targets.len(), 1);
    assert!(!first.next_cursor.is_empty());
    let request = DiscoverRequest {
        target: page.clone(),
        page_size: 1,
        cursor: first.next_cursor.clone(),
        context: bytes(&context),
        ..Default::default()
    };
    let last = plugin().discover(call(), request.clone()).await.unwrap();
    assert_eq!(last.targets.len(), 1);
    assert!(last.next_cursor.is_empty());
    assert_ne!(first.targets[0].id, last.targets[0].id);
    let mut changed = request.clone();
    changed.page_size = 2;
    assert_eq!(
        plugin().discover(call(), changed).await.unwrap_err().code,
        ErrorCode::Aborted
    );
    context.capture.media[0].url.push_str("?changed=1");
    let mut changed = request;
    changed.context = bytes(&context);
    assert_eq!(
        plugin().discover(call(), changed).await.unwrap_err().code,
        ErrorCode::Aborted
    );
    fixture.drained();
}

#[tokio::test]
async fn invalid_context_expiry_lease_and_target_fail_before_network() {
    let fixture = Fixture::start(vec![]).await;
    let base = context(&fixture.url(), RouteEndpoint::Direct);
    for (field, expected) in [
        ("version", ErrorCode::FailedPrecondition),
        ("attempt", ErrorCode::PermissionDenied),
        ("expired", ErrorCode::Unauthenticated),
        ("old", ErrorCode::Unauthenticated),
        ("origin", ErrorCode::PermissionDenied),
    ] {
        let mut value: BrowserContext = serde_json::from_slice(&bytes(&base)).unwrap();
        match field {
            "version" => value.version = 2,
            "attempt" => value.route.attempt = 2,
            "expired" => value.capture.expires_at_ms = value.capture.captured_at_ms,
            "old" => {
                value.capture.captured_at_ms -= 600_000;
                value.capture.expires_at_ms -= 600_000;
            }
            "origin" => value.capture.media[0].headers.origin = "http://other.invalid".into(),
            _ => unreachable!(),
        }
        assert_eq!(resolve(&value, call()).await.unwrap_err().code, expected);
    }
    let mut value = serde_json::to_value(&base).unwrap();
    value.as_object_mut().unwrap().remove("route");
    assert!(
        BrowserContext::parse(&serde_json::to_vec(&value).unwrap(), &call(), "browser").is_err()
    );
    assert_eq!(
        plugin()
            .resolve(
                call(),
                ResolveRequest {
                    target: "not-captured".into(),
                    context: bytes(&base),
                    ..Default::default()
                }
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::NotFound
    );
    let stopped = call();
    stopped.cancelled.cancel();
    assert_eq!(
        resolve(&base, stopped).await.unwrap_err().code,
        ErrorCode::Canceled
    );
    assert!(fixture.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn changed_version_and_short_or_ignored_ranges_never_complete() {
    for bad in [
        format!("HTTP/1.1 200 OK\r\nETag: {ETAG}\r\nContent-Length: 4\r\nConnection: close\r\n\r\ndata"),
        format!("HTTP/1.1 206 Partial Content\r\nETag: {ETAG}\r\nContent-Length: 4\r\nContent-Range: bytes 0-3/4\r\nConnection: close\r\n\r\nab"),
        "HTTP/1.1 206 Partial Content\r\nETag: \"changed\"\r\nContent-Length: 4\r\nContent-Range: bytes 0-3/4\r\nConnection: close\r\n\r\ndata".into(),
        format!("HTTP/1.1 206 Partial Content\r\nETag: {ETAG}\r\nContent-Length: 4\r\nContent-Range: bytes 1-4/5\r\nConnection: close\r\n\r\ndata"),
    ] {
        let fixture = Fixture::start(vec![Reply::head(4), Reply::head(4), Reply::raw(bad)]).await;
        let context = context(&fixture.url(), RouteEndpoint::Direct);
        let target = resolve(&context, call()).await.unwrap();
        let mut stream = plugin().read(call(), read_request(&context, target, 0, None)).await.unwrap();
        let mut error = false;
        while let Some(frame) = stream.next().await {
            match frame { Ok(frame) => assert!(!frame.complete), Err(_) => { error = true; break; } }
        }
        assert!(error);
    }
    let fixture = Fixture::start(vec![Reply::head(4), Reply::head(5)]).await;
    let context = context(&fixture.url(), RouteEndpoint::Direct);
    let target = resolve(&context, call()).await.unwrap();
    let mut stream = plugin()
        .read(call(), read_request(&context, target, 0, None))
        .await
        .unwrap();
    assert_eq!(
        stream.next().await.unwrap().unwrap_err().code,
        ErrorCode::Aborted
    );
}

#[tokio::test]
async fn zero_length_range_auth_failure_and_redirect_budget_are_explicit() {
    let fixture = Fixture::start(vec![Reply::head(0), Reply::head(0)]).await;
    let context = context(&fixture.url(), RouteEndpoint::Direct);
    let target = resolve(&context, call()).await.unwrap();
    let mut stream = plugin()
        .read(call(), read_request(&context, target, 0, None))
        .await
        .unwrap();
    let frame = stream.next().await.unwrap().unwrap();
    assert!(frame.complete);
    assert_eq!(frame.offset, 0);
    assert!(stream.next().await.is_none());
    for code in [401, 403] {
        let fixture = Fixture::start(vec![Reply::raw(format!(
            "HTTP/1.1 {code} Rejected\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        ))])
        .await;
        let value = support::context(&fixture.url(), RouteEndpoint::Direct);
        assert_eq!(
            resolve(&value, call()).await.unwrap_err().code,
            if code == 401 {
                ErrorCode::Unauthenticated
            } else {
                ErrorCode::PermissionDenied
            }
        );
    }
    let fixture = Fixture::start((0..=5).map(|_| Reply::redirect("/loop")).collect()).await;
    let value = support::context(&fixture.url(), RouteEndpoint::Direct);
    assert_eq!(
        resolve(&value, call()).await.unwrap_err().code,
        ErrorCode::FailedPrecondition
    );
    assert_eq!(fixture.requests.lock().unwrap().len(), 6);
}

#[tokio::test]
async fn cancellation_drops_a_stalled_body_and_a_new_invocation_can_read() {
    let dropped = Arc::new(AtomicBool::new(false));
    let mut stalled = Reply::raw(format!(
        "HTTP/1.1 206 Partial Content\r\nETag: {ETAG}\r\nContent-Length: 8\r\nContent-Range: bytes 0-7/8\r\nConnection: close\r\n\r\nabc"
    ));
    stalled.stalled = Some(dropped.clone());
    let fixture = Fixture::start(vec![
        Reply::head(8),
        Reply::head(8),
        stalled,
        Reply::head(8),
    ])
    .await;
    let mut context = context(&fixture.url(), RouteEndpoint::Direct);
    let target = resolve(&context, call()).await.unwrap();
    let stopped = call();
    let mut stream = plugin()
        .read(stopped.clone(), read_request(&context, target, 0, None))
        .await
        .unwrap();
    assert_eq!(stream.next().await.unwrap().unwrap().data, b"abc");
    stopped.cancelled.cancel();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), stream.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap_err()
            .code,
        ErrorCode::Canceled
    );
    drop(stream);
    tokio::time::timeout(Duration::from_secs(2), async {
        while !dropped.load(Ordering::Acquire) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let mut newer = call();
    newer.invocation.attempt = 2;
    context.route = lease(RouteEndpoint::Direct, 2);
    resolve(&context, newer).await.unwrap();
    fixture.drained();
}

#[tokio::test]
async fn stored_media_expiry_closes_the_original_body() {
    let dropped = Arc::new(AtomicBool::new(false));
    let mut stalled = Reply::raw(format!(
        "HTTP/1.1 206 Partial Content\r\nETag: {ETAG}\r\nContent-Length: 8\r\nContent-Range: bytes 0-7/8\r\nConnection: close\r\n\r\nabc"
    ));
    stalled.stalled = Some(dropped.clone());
    let fixture = Fixture::start(vec![Reply::head(8), Reply::head(8), stalled]).await;
    let mut context = context(&fixture.url(), RouteEndpoint::Direct);
    context.capture.captured_at_ms -= 600_000;
    context.capture.expires_at_ms -= 600_000;
    let before = bytes(&context);
    assert!(context.validate(&call(), "browser").is_err());
    context.validate_stored(&call(), "browser").unwrap();
    assert_eq!(bytes(&context), before);
    let target_id = media_id(&context.capture, &context.capture.media[0]).unwrap();
    let resolve_request = || ResolveRequest {
        target: target_id.clone(),
        ..Default::default()
    };
    let clone_context = || serde_json::from_slice::<BrowserContext>(&before).unwrap();
    let now = trove_browser_contract::unix_ms().unwrap();
    assert_eq!(
        plugin()
            .resolve_with_media_expiry(call(), resolve_request(), clone_context(), now)
            .await
            .unwrap_err()
            .code,
        ErrorCode::FailedPrecondition
    );
    assert!(fixture.requests.lock().unwrap().is_empty());
    let target = plugin()
        .resolve_with_media_expiry(call(), resolve_request(), clone_context(), now + 5000)
        .await
        .unwrap()
        .target
        .into_option()
        .unwrap();
    // One real link deadline, retained across HEAD/GET and all body polling.
    let expiry = trove_browser_contract::unix_ms().unwrap() + 1000;
    let mut stream = plugin()
        .read_with_media_expiry(
            call(),
            ReadRequest {
                target: target.into(),
                ..Default::default()
            },
            context,
            expiry,
        )
        .unwrap();
    assert_eq!(stream.next().await.unwrap().unwrap().data, b"abc");
    let error = tokio::time::timeout(Duration::from_secs(3), stream.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::FailedPrecondition);
    assert!(trove_browser_contract::unix_ms().unwrap() >= expiry);
    assert!(stream.next().await.is_none());
    drop(stream);
    tokio::time::timeout(Duration::from_secs(2), async {
        while !dropped.load(Ordering::Acquire) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(fixture.requests.lock().unwrap().len(), 3);
    fixture.drained();
}
