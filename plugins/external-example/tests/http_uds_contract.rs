#![cfg(unix)]

#[path = "support/route_host.rs"]
mod route_calls;
#[path = "support/route.rs"]
mod route_fixture;

use crate::route_calls::RoutedHost as _;

mod support;

use std::{collections::HashSet, process::Stdio, time::Duration};

use serde_json::json;
use support::{ETAG, Fault, Fixture, HUGE_SIZE, MEDIA_SIZE, TIMEOUT, eventually, expected_bytes};
use weft_external_example::{ARTIFACT, PLUGIN_ID};
use weft_plugin_host::{Attempt, Endpoint, Error, Host, PluginHandle, Registration};
use weft_plugin_sdk::*;

struct Process {
    host: Host,
    plugin: PluginHandle,
    cwd: tempfile::TempDir,
}

impl Process {
    async fn start() -> Self {
        Self::start_with_no_proxy("").await
    }

    async fn start_with_no_proxy(no_proxy: &str) -> Self {
        let host = Host::new();
        let cwd = tempfile::tempdir().unwrap();
        let plugin = host
            .register(registration(cwd.path(), no_proxy))
            .await
            .unwrap();
        assert_eq!(plugin.manifest().protocol_version, PROTOCOL_VERSION);
        assert_eq!(plugin.manifest().plugin_id, PLUGIN_ID);
        assert_eq!(plugin.manifest().artifact, ARTIFACT);
        assert_eq!(
            plugin.manifest().capabilities,
            ["discover", "resolve", "read"]
        );
        assert!(!plugin.manifest().instance_id.is_empty());
        Self { host, plugin, cwd }
    }

    async fn resolve(&self, fixture: &Fixture, id: &str) -> Target {
        self.plugin
            .resolve_routed(
                &attempt("resolve"),
                ResolveRequest {
                    target: id.into(),
                    context: fixture.context(),
                    ..Default::default()
                },
                TIMEOUT,
            )
            .await
            .unwrap()
            .target
            .as_option()
            .unwrap()
            .clone()
    }

    async fn close(self) {
        let report = self.plugin.close().await.unwrap();
        assert!(!report.forced);
        assert!(report.status.unwrap().success());
        self.host.close().await.unwrap();
        assert_eq!(
            std::fs::read_dir(self.cwd.path()).unwrap().count(),
            0,
            "plugin must not write to its working directory"
        );
    }

    async fn close_after(self, code: ErrorCode) {
        if matches!(code, ErrorCode::DataLoss | ErrorCode::ResourceExhausted) {
            assert_code(self.plugin.close().await.unwrap_err(), code);
            assert_code(self.host.close().await.unwrap_err(), code);
        } else {
            self.close().await;
        }
    }
}

fn registration(cwd: &std::path::Path, no_proxy: &str) -> Registration {
    let mut registration = Registration::executable(
        PLUGIN_ID,
        ARTIFACT,
        env!("CARGO_BIN_EXE_weft-external-example"),
    );
    let Endpoint::Executable(executable) = &mut registration.endpoint else {
        unreachable!()
    };
    executable.cwd = Some(cwd.into());
    // The explicit direct route must ignore ambient proxy configuration.
    for name in [
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "ALL_PROXY",
        "http_proxy",
        "https_proxy",
        "all_proxy",
    ] {
        executable
            .env
            .insert(name.into(), "http://127.0.0.1:1".into());
    }
    for name in ["NO_PROXY", "no_proxy"] {
        executable.env.insert(name.into(), no_proxy.into());
    }
    registration
}

fn attempt(id: &str) -> Attempt {
    Attempt::new(id, 1).unwrap()
}

fn assert_code(error: Error, expected: ErrorCode) {
    match error {
        Error::Rpc(error) | Error::Protocol(error) => {
            assert_eq!(error.code, expected);
            let message = error.to_string();
            assert!(!message.contains("synthetic-test-token"));
            assert!(!message.contains("http://"));
        }
        other => panic!("expected {expected:?}, received {other:?}"),
    }
}

fn discover(context: Vec<u8>, cursor: Vec<u8>, page_size: u32) -> DiscoverRequest {
    DiscoverRequest {
        target: "root".into(),
        context,
        cursor,
        page_size,
        ..Default::default()
    }
}

async fn consume(
    process: &Process,
    context: Vec<u8>,
    target: Target,
    offset: u64,
    length: u64,
) -> usize {
    let mut stream = process
        .plugin
        .read_routed(
            &attempt("read"),
            ReadRequest {
                target: target.into(),
                context,
                offset,
                length: Some(length),
                ..Default::default()
            },
            TIMEOUT,
        )
        .unwrap();
    let mut position = offset;
    let mut sequence = 0;
    let mut completed = false;
    let mut lease = None;
    while let Some(frame) = stream.message().await.unwrap() {
        assert!(!completed, "nothing follows the completion frame");
        sequence += 1;
        assert_eq!(frame.sequence, sequence);
        assert_eq!(frame.offset, position);
        let invocation = frame.invocation.as_option().unwrap();
        assert_eq!(invocation.request_id, "read");
        assert_eq!(invocation.attempt, 1);
        assert_eq!(
            invocation.instance_id,
            process.plugin.manifest().instance_id
        );
        assert_ne!(invocation.lease_id, 0);
        assert_eq!(
            *lease.get_or_insert(invocation.lease_id),
            invocation.lease_id
        );
        assert!(!frame.progress.is_set());
        if frame.complete {
            assert!(frame.data.is_empty());
            completed = true;
        } else {
            assert!(!frame.data.is_empty() && frame.data.len() <= MAX_CHUNK_BYTES);
            assert_eq!(frame.data, expected_bytes(position, frame.data.len()));
            position += frame.data.len() as u64;
        }
    }
    assert!(
        completed,
        "application completion and clean EOS are both required"
    );
    assert_eq!(position, offset + length);
    assert!(stream.message().await.unwrap().is_none());
    sequence as usize
}

#[tokio::test]
async fn public_host_reads_real_pages_pinned_ranges_and_empty_files_from_an_unrelated_cwd() {
    let fixture = Fixture::start().await;
    let process = Process::start().await;
    let mut cursor = Vec::new();
    let mut ids = HashSet::new();
    let mut sizes = Vec::new();
    let mut discovered_media = None;
    loop {
        let page = process
            .plugin
            .discover_routed(
                &attempt("walk"),
                discover(fixture.context(), cursor, 128),
                TIMEOUT,
            )
            .await
            .unwrap();
        let invocation = page.invocation.as_option().unwrap();
        assert_eq!(invocation.request_id, "walk");
        assert_eq!(
            invocation.instance_id,
            process.plugin.manifest().instance_id
        );
        assert_ne!(invocation.lease_id, 0);
        sizes.push(page.targets.len());
        for target in page.targets {
            assert!(ids.insert(target.id.clone()));
            assert!(
                target.metadata.is_empty(),
                "context and source URLs never become target metadata"
            );
            if target.id == "media" {
                discovered_media = Some(target);
            }
        }
        cursor = page.next_cursor;
        if cursor.is_empty() {
            break;
        }
    }
    assert_eq!(sizes, [128, 2]);
    assert_eq!(ids.len(), 130);
    let target = process.resolve(&fixture, "media").await;
    assert_eq!(target, discovered_media.unwrap());
    assert_eq!(target.version, ETAG);
    assert!(
        consume(
            &process,
            fixture.context(),
            target.clone(),
            19,
            MEDIA_SIZE - 31
        )
        .await
            > MAX_IN_FLIGHT
    );
    let before = fixture.content_requests();
    assert_eq!(
        consume(&process, fixture.context(), target, MEDIA_SIZE, 0).await,
        1
    );
    let empty = process.resolve(&fixture, "empty").await;
    assert_eq!(consume(&process, fixture.context(), empty, 0, 0).await, 1);
    assert_eq!(
        fixture.content_requests(),
        before,
        "empty reads revalidate metadata without a Range GET"
    );
    let huge = process.resolve(&fixture, "huge").await;
    consume(&process, fixture.context(), huge, HUGE_SIZE - 111, 111).await;
    let folder = process.resolve(&fixture, "folder").await;
    assert!(folder.directory && folder.size.is_none());
    let page = process
        .plugin
        .discover_routed(
            &attempt("empty-directory"),
            DiscoverRequest {
                target: folder.id,
                page_size: 128,
                context: fixture.context(),
                ..Default::default()
            },
            TIMEOUT,
        )
        .await
        .unwrap();
    assert!(page.targets.is_empty() && page.next_cursor.is_empty());
    let requests = fixture.requests();
    assert_eq!(requests[0].query.get("limit").unwrap(), "128");
    assert_eq!(requests[1].query.get("cursor").unwrap(), "page:128");
    for request in &requests {
        assert_eq!(request.method, "GET");
        assert_eq!(
            request.headers.get("authorization").unwrap(),
            "Bearer synthetic-test-token"
        );
        assert_eq!(request.headers.get("accept-encoding").unwrap(), "identity");
        if request.path.ends_with("/content") {
            assert_eq!(request.headers.get("if-match").unwrap(), ETAG);
        }
    }
    assert!(requests.iter().any(|request| request.headers.get("range")
        == Some(&format!("bytes={}-{}", HUGE_SIZE - 111, HUGE_SIZE - 1))));
    process.close().await;
    fixture.close().await;
}

#[tokio::test]
async fn malformed_pages_and_http_statuses_remain_typed_failures() {
    for (fault, code) in [
        (Fault::DuplicatePage, ErrorCode::DataLoss),
        (Fault::OversizedPage, ErrorCode::ResourceExhausted),
        (Fault::OversizedJson, ErrorCode::ResourceExhausted),
        (Fault::WeakVersion, ErrorCode::DataLoss),
        (Fault::Status(401), ErrorCode::Unauthenticated),
        (Fault::Status(403), ErrorCode::PermissionDenied),
        (Fault::Status(404), ErrorCode::NotFound),
        (Fault::Status(429), ErrorCode::Unavailable),
        (Fault::Status(503), ErrorCode::Unavailable),
    ] {
        let fixture = Fixture::start().await;
        fixture.fault(fault);
        let process = Process::start().await;
        let error = process
            .plugin
            .discover_routed(
                &attempt("bad-page"),
                discover(fixture.context(), Vec::new(), 2),
                TIMEOUT,
            )
            .await
            .unwrap_err();
        assert_code(error, code);
        process.close_after(code).await;
        fixture.close().await;
    }
}

#[tokio::test]
async fn cursors_are_query_scoped_and_repeated_tokens_are_rejected() {
    let fixture = Fixture::start().await;
    let process = Process::start().await;
    let page = process
        .plugin
        .discover_routed(
            &attempt("first"),
            discover(fixture.context(), Vec::new(), 2),
            TIMEOUT,
        )
        .await
        .unwrap();
    let error = process
        .plugin
        .discover_routed(
            &attempt("wrong-query"),
            discover(fixture.context(), page.next_cursor.clone(), 3),
            TIMEOUT,
        )
        .await
        .unwrap_err();
    assert_code(error, ErrorCode::InvalidArgument);
    assert_eq!(fixture.requests().len(), 1);
    fixture.fault(Fault::RepeatedCursor);
    let error = process
        .plugin
        .discover_routed(
            &attempt("repeat"),
            discover(fixture.context(), page.next_cursor, 2),
            TIMEOUT,
        )
        .await
        .unwrap_err();
    assert_code(error, ErrorCode::DataLoss);
    process.close_after(ErrorCode::DataLoss).await;
    fixture.close().await;
}

#[tokio::test]
async fn range_failures_never_emit_completion_or_retry_another_version() {
    for (fault, code, blocks) in [
        (Fault::IgnoreRange, ErrorCode::FailedPrecondition, 0),
        (Fault::WrongRange, ErrorCode::DataLoss, 0),
        (Fault::MissingEtag, ErrorCode::FailedPrecondition, 0),
        (Fault::ChangedVersion, ErrorCode::Aborted, 0),
        (Fault::ChangedAfterFirst, ErrorCode::Aborted, 1),
        (Fault::ShortBody, ErrorCode::DataLoss, 0),
        (Fault::TruncatedBody, ErrorCode::DataLoss, 0),
        (Fault::ExcessBody, ErrorCode::ResourceExhausted, 0),
        (Fault::Encoded, ErrorCode::FailedPrecondition, 0),
        (Fault::Status(412), ErrorCode::Aborted, 0),
        (Fault::Status(416), ErrorCode::OutOfRange, 0),
    ] {
        let fixture = Fixture::start().await;
        let process = Process::start().await;
        let target = process.resolve(&fixture, "media").await;
        fixture.fault(fault);
        let mut stream = process
            .plugin
            .read_routed(
                &attempt("bad-range"),
                ReadRequest {
                    target: target.into(),
                    context: fixture.context(),
                    length: Some(2 * MAX_CHUNK_BYTES as u64),
                    ..Default::default()
                },
                TIMEOUT,
            )
            .unwrap();
        for index in 0..blocks {
            let frame = stream.message().await.unwrap().unwrap();
            assert!(!frame.complete);
            assert_eq!(
                frame.data,
                expected_bytes(index * MAX_CHUNK_BYTES as u64, MAX_CHUNK_BYTES)
            );
        }
        assert_code(stream.message().await.unwrap_err(), code);
        assert_eq!(
            fixture.content_requests(),
            blocks as usize + 1,
            "no automatic retries or version switching"
        );
        process.close_after(code).await;
        fixture.close().await;
    }
}

#[tokio::test]
async fn invalid_inputs_do_not_send_http_and_empty_reads_still_validate_the_pin() {
    let fixture = Fixture::start().await;
    let process = Process::start().await;
    let target = process.resolve(&fixture, "media").await;
    for (offset, length, code) in [
        (MEDIA_SIZE, Some(1), ErrorCode::OutOfRange),
        (u64::MAX, Some(1), ErrorCode::InvalidArgument),
    ] {
        let error = match process.plugin.read_routed(
            &attempt("invalid-range"),
            ReadRequest {
                target: target.clone().into(),
                offset,
                length,
                context: fixture.context(),
                ..Default::default()
            },
            TIMEOUT,
        ) {
            Err(error) => error,
            Ok(mut stream) => stream.message().await.unwrap_err(),
        };
        assert_code(error, code);
    }
    let before = fixture.requests().len();
    for context in [
        json!({"version":1, "base_url":fixture.base()}),
        json!({"version":1, "base_url":fixture.base(), "route":{"kind":"automatic"}}),
        json!({"version":1, "base_url":"http://example.test/", "route":crate::route_fixture::direct("example.http-directory")}),
    ] {
        let error = process
            .plugin
            .resolve_routed(
                &attempt("invalid-context"),
                ResolveRequest {
                    target: "media".into(),
                    context: serde_json::to_vec(&context).unwrap(),
                    ..Default::default()
                },
                TIMEOUT,
            )
            .await
            .unwrap_err();
        assert_code(error, ErrorCode::InvalidArgument);
    }
    assert_eq!(fixture.requests().len(), before);
    assert_eq!(fixture.content_requests(), 0);
    fixture.fault(Fault::ChangedVersion);
    let mut empty = process
        .plugin
        .read_routed(
            &attempt("empty-stale"),
            ReadRequest {
                target: target.into(),
                context: fixture.context(),
                length: Some(0),
                ..Default::default()
            },
            TIMEOUT,
        )
        .unwrap();
    assert_code(empty.message().await.unwrap_err(), ErrorCode::Aborted);
    assert_eq!(fixture.content_requests(), 0);
    process.close().await;
    fixture.close().await;

    let fixture = Fixture::start().await;
    fixture.fault(Fault::WrongIdentity);
    let process = Process::start().await;
    let error = process
        .plugin
        .resolve_routed(
            &attempt("wrong-id"),
            ResolveRequest {
                target: "media".into(),
                context: fixture.context(),
                ..Default::default()
            },
            TIMEOUT,
        )
        .await
        .unwrap_err();
    assert_code(error, ErrorCode::DataLoss);
    process.close_after(ErrorCode::DataLoss).await;
    fixture.close().await;
}

#[tokio::test]
async fn explicit_proxy_forwards_http_and_failure_or_redirect_never_falls_back() {
    let fixture = Fixture::start().await;
    let proxy = Fixture::proxy(fixture.address).await;
    let sink = Fixture::start().await;
    let process = Process::start_with_no_proxy("*").await;
    let context = fixture.routed_context(json!(crate::route_fixture::mixed(
        "example.http-directory",
        &(proxy.base())
    )));
    let response = process
        .plugin
        .resolve_routed(
            &attempt("proxy-resolve"),
            ResolveRequest {
                target: "media".into(),
                context: context.clone(),
                ..Default::default()
            },
            TIMEOUT,
        )
        .await
        .unwrap();
    consume(
        &process,
        context.clone(),
        response.target.as_option().unwrap().clone(),
        0,
        333,
    )
    .await;
    assert_eq!(proxy.requests().len(), 2);
    assert_eq!(fixture.requests().len(), 2);
    assert!(
        proxy
            .requests()
            .iter()
            .all(|request| request.uri.starts_with(&fixture.base()))
    );
    proxy.close().await;
    let before = fixture.requests().len();
    let error = process
        .plugin
        .resolve_routed(
            &attempt("proxy-offline"),
            ResolveRequest {
                target: "media".into(),
                context,
                ..Default::default()
            },
            TIMEOUT,
        )
        .await
        .unwrap_err();
    assert_code(error, ErrorCode::Unavailable);
    assert_eq!(
        fixture.requests().len(),
        before,
        "proxy failure must not contact the origin directly"
    );
    fixture.fault(Fault::Redirect(format!(
        "{}entries/media?private=synthetic",
        sink.base()
    )));
    let error = process
        .plugin
        .resolve_routed(
            &attempt("redirect"),
            ResolveRequest {
                target: "media".into(),
                context: fixture.context(),
                ..Default::default()
            },
            TIMEOUT,
        )
        .await
        .unwrap_err();
    assert_code(error, ErrorCode::FailedPrecondition);
    assert!(
        sink.requests().is_empty(),
        "redirect must not forward bearer credentials"
    );
    process.close().await;
    fixture.close().await;
    sink.close().await;
}

#[tokio::test]
async fn cancellation_drop_and_close_release_http_and_restart_assigns_a_new_instance() {
    let fixture = Fixture::start().await;
    let process = Process::start().await;
    let target = process.resolve(&fixture, "media").await;
    fixture.fault(Fault::Stall);
    for explicit in [true, false] {
        let before = fixture.stalled();
        let disconnected = fixture.disconnected();
        let mut stream = process
            .plugin
            .read_routed(
                &attempt("cancel"),
                ReadRequest {
                    target: target.clone().into(),
                    context: fixture.context(),
                    ..Default::default()
                },
                TIMEOUT,
            )
            .unwrap();
        eventually(|| fixture.stalled() > before).await;
        if explicit {
            stream.cancel_and_wait().await.unwrap();
        }
        drop(stream);
        eventually(|| fixture.disconnected() > disconnected).await;
    }
    let mut stale = process
        .plugin
        .read_routed(
            &attempt("close-pending"),
            ReadRequest {
                target: target.clone().into(),
                context: fixture.context(),
                ..Default::default()
            },
            TIMEOUT,
        )
        .unwrap();
    eventually(|| fixture.stalled() == 3).await;
    let old_instance = process.plugin.manifest().instance_id.clone();
    let report = process.host.remove(PLUGIN_ID).await.unwrap();
    assert!(!report.forced && report.status.unwrap().success());
    eventually(|| fixture.disconnected() == 3).await;
    assert!(stale.message().await.is_err());
    fixture.fault(Fault::None);
    let replacement = process
        .host
        .register(registration(process.cwd.path(), ""))
        .await
        .unwrap();
    assert_ne!(old_instance, replacement.manifest().instance_id);
    let error = process
        .plugin
        .resolve_routed(
            &attempt("old-handle"),
            ResolveRequest {
                target: "media".into(),
                context: fixture.context(),
                ..Default::default()
            },
            TIMEOUT,
        )
        .await
        .unwrap_err();
    assert!(matches!(error, Error::Closed));
    let fresh = replacement
        .resolve_routed(
            &attempt("after-restart"),
            ResolveRequest {
                target: "media".into(),
                context: fixture.context(),
                ..Default::default()
            },
            TIMEOUT,
        )
        .await
        .unwrap();
    assert_eq!(fresh.target.as_option().unwrap(), &target);
    let report = replacement.close().await.unwrap();
    assert!(!report.forced && report.status.unwrap().success());
    process.close().await;
    fixture.close().await;
}

#[tokio::test]
async fn sdk_credit_window_stops_the_ninth_real_http_range_until_ack() {
    let fixture = Fixture::start().await;
    let directory = tempfile::tempdir().unwrap();
    let socket = directory.path().join("p.sock");
    let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_weft-external-example"))
        .env_clear()
        .env("WEFT_PLUGIN_SOCKET", &socket)
        .env("WEFT_PLUGIN_PROTOCOL_VERSION", PROTOCOL_VERSION.to_string())
        .current_dir(directory.path())
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let client = tokio::time::timeout(TIMEOUT, async {
        loop {
            if let Ok(client) = connect(&socket).await {
                break client;
            }
            assert!(
                child.try_wait().unwrap().is_none(),
                "provider exited before handshake"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let manifest = client
        .handshake(Hello {
            protocol_version: PROTOCOL_VERSION,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(manifest.artifact, ARTIFACT);
    let resolve_lease = client
        .open(Invocation {
            request_id: "raw-resolve".into(),
            attempt: 1,
            instance_id: manifest.instance_id.clone(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    let resolved = client
        .resolve(crate::route_fixture::wire_resolve(ResolveRequest {
            invocation: resolve_lease.clone().into(),
            target: "media".into(),
            context: fixture.context(),
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_owned();
    assert_eq!(resolved.invocation.as_option().unwrap(), &resolve_lease);
    client.cancel(resolve_lease).await.unwrap();
    let invocation = client
        .open(Invocation {
            request_id: "credit".into(),
            attempt: 1,
            instance_id: manifest.instance_id,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    let request = ReadRequest {
        invocation: invocation.clone().into(),
        target: resolved.target,
        context: fixture.context(),
        ..Default::default()
    };
    let mut stream = client
        .read(crate::route_fixture::wire_read(request.clone()))
        .await
        .unwrap();
    for sequence in 1..=MAX_IN_FLIGHT as u64 {
        let frame = tokio::time::timeout(TIMEOUT, stream.message())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .to_owned_message();
        assert_eq!(frame.sequence, sequence);
        assert_eq!(frame.invocation.as_option().unwrap(), &invocation);
        assert_eq!(frame.offset, (sequence - 1) * MAX_CHUNK_BYTES as u64);
        assert_eq!(frame.data, expected_bytes(frame.offset, MAX_CHUNK_BYTES));
        assert!(!frame.complete);
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(150), stream.message())
            .await
            .is_err()
    );
    assert_eq!(
        fixture.content_requests(),
        MAX_IN_FLIGHT,
        "no HTTP producer runs ahead of SDK credit"
    );
    let error = client
        .acknowledge(AcknowledgeRequest {
            invocation: invocation.clone().into(),
            sequence: 9,
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::OutOfRange);
    client
        .acknowledge(AcknowledgeRequest {
            invocation: invocation.clone().into(),
            sequence: 1,
            ..Default::default()
        })
        .await
        .unwrap();
    let ninth = tokio::time::timeout(TIMEOUT, stream.message())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .to_owned_message();
    assert_eq!(ninth.sequence, 9);
    assert_eq!(
        ninth.data,
        expected_bytes(8 * MAX_CHUNK_BYTES as u64, MAX_CHUNK_BYTES)
    );
    assert_eq!(fixture.content_requests(), 9);
    assert!(
        tokio::time::timeout(Duration::from_millis(100), stream.message())
            .await
            .is_err()
    );
    client.cancel(invocation).await.unwrap();
    assert_eq!(
        stream.message().await.unwrap_err().code,
        ErrorCode::Canceled
    );
    let error = match client.read(crate::route_fixture::wire_read(request)).await {
        Err(error) => error,
        Ok(mut stream) => stream.message().await.unwrap_err(),
    };
    assert_eq!(error.code, ErrorCode::Aborted);
    client.shutdown(Empty::default()).await.unwrap();
    assert!(
        tokio::time::timeout(TIMEOUT, child.wait())
            .await
            .unwrap()
            .unwrap()
            .success()
    );
    fixture.close().await;
}
