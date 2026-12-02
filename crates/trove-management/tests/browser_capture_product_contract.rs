#![cfg(unix)]
#[cfg(target_os = "macos")]
#[path = "browser_rule_support/provider.rs"]
mod adapter;
mod browser_capture_support;
mod support;

use browser_capture_support::{
    CONTENT, Gate, Peer, TIMEOUT, capture, finish, register, start, submit,
};
use futures::FutureExt;
use support::{Harness, id, route_counts};
use trove_browser_contract::{CapturedHeader, ScopedHeaders};
use trove_management::{Error, api::*};
use weft_plugin_sdk::{CancellationToken, Server};

#[test]
#[ignore = "existing ordinary-Start fixture subprocess entrypoint"]
fn fixture_plugin() {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let listener =
                tokio::net::UnixListener::bind(std::env::var_os("WEFT_PLUGIN_SOCKET").unwrap())
                    .unwrap();
            Server::new(support::Fixture)
                .unwrap()
                .serve(listener, CancellationToken::new())
                .await
                .unwrap();
        });
}

fn key(command_id: &str) -> weft_ingest::JobKey {
    weft_ingest::JobKey {
        namespace: "trove".into(),
        command_id: command_id.into(),
    }
}

#[cfg(target_os = "macos")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn capture_stdin_adapter_enrolls_its_exact_single_file_publication() {
    let h = Harness::open().await;
    let mut envelope = capture("https://adapter.invalid");
    envelope.provider = "site-variants".into();
    envelope.page.source_key = Some("page".into());
    envelope.media[0].source_key = Some("single-file".into());
    let provider = format!("trove.{}", envelope.provider);
    let server =
        adapter::Registered::start(&h.management, h.root.path(), &provider, "v1", None).await;
    let (source, command) = submit(&h, &envelope, "v1").await;
    let response = h
        .cli(
            &[
                "job",
                "start",
                &command,
                "--anonymous",
                "--direct",
                "--capture-stdin",
                "--media-id",
                &source.remote_id,
            ],
            &envelope
                .encode(trove_browser_contract::unix_ms().unwrap())
                .unwrap(),
        )
        .await;
    assert!(response.status.success());
    let completed: Job = serde_json::from_slice(&response.stdout).unwrap();
    assert_eq!(
        (completed.state.as_str(), completed.published_files),
        ("completed", 1)
    );
    let mappings = h
        .management
        .mappings(MappingPage {
            command_id: command.clone(),
            limit: 2,
            ..Default::default()
        })
        .await
        .unwrap()
        .mappings;
    assert_eq!(mappings.len(), 1);
    assert_eq!(mappings[0].provider, provider);
    assert_eq!(mappings[0].remote_id, source.remote_id);
    let library = trove_core::library::Library::local(h.route_owner.clone(), &source.workspace_id);
    let artifacts = library
        .query(
            trove_core::library::ItemQuery {
                scope: trove_core::library::ItemQueryScope::Parents {
                    child: mappings[0].item_id.clone(),
                    relation: trove_core::library::catalog::ARTIFACT_FILE_RELATION.into(),
                },
                predicate: Default::default(),
                order: Vec::new(),
            },
            String::new(),
            2,
        )
        .await
        .unwrap();
    assert_eq!(artifacts.entries.len(), 1);
    let artifact = library
        .catalog()
        .get(artifacts.entries[0].item.id.clone())
        .await
        .unwrap();
    use trove_core::library::catalog::facts::TimeField;
    assert!(
        artifact.properties[TimeField::LatestImport.property()]
            .as_i64()
            .unwrap()
            > 0
    );
    let compact = h.ingest.compact_completed(&key(&command)).await.unwrap();
    let space = weft_storage::items::ItemSpaceKey {
        app_id: "trove".into(),
        workspace_id: source.workspace_id,
    };
    let page = h
        .management
        .store
        .pending_capture_writebacks(&space, "", 1)
        .await
        .unwrap();
    let [(session, receipt)] = page.entries.as_slice() else {
        panic!("one pending adapter capture")
    };
    assert_eq!(session, &command);
    assert_eq!(receipt.canonical_item_id, mappings[0].item_id);
    assert_eq!(receipt.catalog_revision, compact.root_object_revision);
    assert_eq!(
        receipt.file.hash,
        blake3::hash(adapter::CONTENT).to_hex().as_str()
    );
    assert_eq!(receipt.file.size, adapter::CONTENT.len() as u64);
    h.management.remove_plugin(&provider).await.unwrap();
    server.close().await;
    assert!(h.finish().await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central supplies an already built browser ELF, SHA256 and actual artifact; no nested build"]
async fn typed_capture_actual_claim_publishes_one_file_and_retains_route_through_join() {
    let gate = Gate::new(false);
    let h = Harness::database_with_completion(None, Some(gate.observer())).await;
    let artifact = register(&h).await;
    let peer = Peer::open(false).await;
    let capture = capture(&peer.origin);
    let (source, command) = submit(&h, &capture, &artifact).await;
    drop(h.management.start(start(&command, &capture)).await.unwrap());
    gate.without_observer().await;
    route_counts(&h, 1, 0).await;
    assert!(h.management.wait(&command).now_or_never().is_none());
    let original = h
        .ingest
        .jobs()
        .query(&key(&command))
        .await
        .unwrap()
        .into_full()
        .unwrap();
    assert_eq!(original.state, weft_ingest::JobState::Completed);
    assert_eq!(
        (original.attempt, original.targets, original.published_files),
        (1, 1, 1)
    );
    assert!(original.request.expected_root.is_none());
    gate.release();
    let job = h.management.wait(&command).await.unwrap();
    assert_eq!(
        (
            job.state.as_str(),
            job.targets,
            job.published_files,
            job.published_bytes
        ),
        ("completed", 1, 1, CONTENT.len() as u64)
    );
    route_counts(&h, 0, 0).await;
    let mappings = h
        .management
        .mappings(MappingPage {
            command_id: command.clone(),
            limit: 2,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(mappings.mappings.len(), 1);
    assert!(mappings.next.is_empty());
    let mapping = &mappings.mappings[0];
    assert_eq!(
        (&mapping.source_id, &mapping.remote_id, mapping.directory),
        (&source.id, &source.remote_id, false)
    );
    assert_eq!(mapping.provider, "trove.browser");
    let fact = h
        .platform
        .item_local_file(
            &weft_storage::items::ItemSpaceKey {
                app_id: "trove".into(),
                workspace_id: source.workspace_id,
            },
            &mapping.item_id,
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(fact.status, weft_storage::items::LocalFileStatus::Ready);
    assert_eq!(fact.verified_bytes, CONTENT.len() as u64);
    let target = h
        .ingest
        .jobs()
        .targets(&key(&command), "", 2)
        .await
        .unwrap()
        .remove(0);
    assert_eq!(target.source.version, mapping.version);
    let hash = target.intent.unwrap().file.unwrap().hash;
    assert_eq!(
        tokio::fs::read(h.files.ready_path(&hash).await.unwrap())
            .await
            .unwrap(),
        CONTENT
    );
    let requests = peer.count();
    assert_eq!(
        h.management
            .start(start(&command, &capture))
            .await
            .unwrap()
            .wait()
            .await
            .unwrap(),
        job
    );
    assert_eq!(
        peer.count(),
        requests,
        "completed lookup must not acquire or call the provider again"
    );

    // Keep the pre-existing normal Start/CLI path as an actual regression case.
    let ordinary = Source {
        id: id(),
        workspace_id: "capture-contract".into(),
        provider: "management-fixture".into(),
        remote_id: "ordinary".into(),
        label: "Ordinary".into(),
        entry_name: "ordinary.bin".into(),
        enabled: true,
        execution_node_id: h.platform.identity().await.unwrap(),
        ..Default::default()
    };
    h.management
        .store
        .mutate(support::mutation(ordinary.clone()))
        .await
        .unwrap();
    let normal = id();
    h.management
        .submit(Submit {
            start: Some(false),
            command_id: normal.clone(),
            source_id: ordinary.id,
            artifact: "v1".into(),
            max_file_bytes: 1024,
            ..Default::default()
        })
        .await
        .unwrap();
    let output = h
        .cli(&["job", "start", &normal, "--anonymous", "--direct"], &[])
        .await;
    assert!(output.status.success());
    assert_eq!(
        serde_json::from_slice::<Job>(&output.stdout)
            .unwrap()
            .published_bytes,
        support::CONTENT.len() as u64
    );
    assert_eq!(finish(h, peer).await, None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central supplies the real browser executable; no provider call is expected on encoder failure"]
async fn encoded_context_over_64k_preserves_primary_cleanup_and_explicit_release() {
    let gate = Gate::new(true);
    let h = Harness::database_with_completion(None, Some(gate.observer())).await;
    let artifact = register(&h).await;
    let peer = Peer::open(false).await;
    let mut capture = capture(&peer.origin);
    capture.page.headers = Some(ScopedHeaders {
        origin: peer.origin.clone(),
        values: vec![CapturedHeader {
            name: "cookie".into(),
            value: String::new(),
        }],
    });
    capture.media[0].headers.values[0].value.clear();
    let remaining = 65536 - serde_json::to_vec(&capture).unwrap().len();
    capture.page.headers.as_mut().unwrap().values[0].value = "a".repeat(32700);
    capture.media[0].headers.values[0].value = "b".repeat(remaining - 32700);
    assert_eq!(
        capture
            .encode(trove_browser_contract::unix_ms().unwrap())
            .unwrap()
            .len(),
        65536
    );
    let (_, command) = submit(&h, &capture, &artifact).await;
    let execution = h.management.start(start(&command, &capture)).await.unwrap();
    gate.wait(&execution).await;
    route_counts(&h, 1, 0).await;
    assert_eq!(peer.count(), 0);
    assert!(execution.wait().now_or_never().is_none());
    gate.release();
    let failure = execution.wait().await.unwrap_err();
    assert_eq!(
        failure.connect_error().code,
        connectrpc::ErrorCode::ResourceExhausted
    );
    assert!(matches!(&failure.cause, Error::Cleanup { cause, cleanup }
        if matches!(cause.as_ref(), Error::Capacity)
        && matches!(cleanup.as_ref(), Error::Ingest(weft_ingest::Error::Completion(_)))));
    route_counts(&h, 0, 0).await;
    assert!(matches!(
        h.management.start(start(&command, &capture)).await,
        Err(Error::Conflict)
    ));
    assert_eq!(finish(h, peer).await, Some(failure.id));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central supplies the real browser executable and serial resource queue"]
async fn cancel_revoke_and_close_join_the_actual_browser_body_before_completion() {
    for action in ["cancel", "revoke", "close"] {
        let gate = Gate::new(false);
        let h = Harness::database_with_completion(None, Some(gate.observer())).await;
        let artifact = register(&h).await;
        let peer = Peer::open(true).await;
        let capture = capture(&peer.origin);
        let (_, command) = submit(&h, &capture, &artifact).await;
        let execution = h.management.start(start(&command, &capture)).await.unwrap();
        peer.reading().await;
        route_counts(&h, 1, 0).await;
        let management = h.management.clone();
        let routes = h.routes.clone();
        let stopping = tokio::spawn(async move {
            match action {
                "cancel" => {
                    assert_eq!(
                        management.cancel(&command).await.unwrap().state,
                        "cancelled"
                    );
                }
                "revoke" => {
                    routes.set_enabled("direct".into(), false).await.unwrap();
                }
                "close" => {
                    management.close().await.unwrap();
                }
                _ => unreachable!(),
            }
        });
        peer.eof().await;
        gate.wait(&execution).await;
        assert!(execution.wait().now_or_never().is_none());
        if action != "revoke" {
            route_counts(&h, 1, 0).await;
        }
        gate.release();
        stopping.await.unwrap();
        let result = execution.wait().await;
        let failure = if action == "revoke" {
            let error = result.unwrap_err();
            assert!(matches!(
                error.cause,
                Error::Route(weft_route::RouteError::Cancelled)
            ));
            Some(error.id)
        } else {
            assert_eq!(
                result.unwrap().state,
                if action == "cancel" {
                    "cancelled"
                } else {
                    "paused"
                }
            );
            None
        };
        route_counts(&h, 0, 0).await;
        assert_eq!(finish(h, peer).await, failure);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central supplies the real browser executable; original route queue and Source storage are used"]
async fn source_revision_is_rechecked_after_acquire_and_queued_cancel_does_not_leak() {
    use weft_route::{AcquireRoute, RouteSelection};
    for cancel in [false, true] {
        let gate = Gate::new(false);
        let h = Harness::database_with_completion(None, Some(gate.observer())).await;
        let artifact = register(&h).await;
        let peer = Peer::open(false).await;
        let capture = capture(&peer.origin);
        let (mut source, command) = submit(&h, &capture, &artifact).await;
        let mut holds = Vec::new();
        for _ in 0..2 {
            holds.push(
                h.routes
                    .acquire(
                        AcquireRoute {
                            plugin_id: "trove.browser".into(),
                            request_id: id(),
                            attempt: 1,
                            selection: RouteSelection::Direct,
                        },
                        CancellationToken::new(),
                    )
                    .await
                    .unwrap(),
            );
        }
        let execution = h.management.start(start(&command, &capture)).await.unwrap();
        route_counts(&h, 2, 1).await;
        let cancelling = if cancel {
            let management = h.management.clone();
            let command = command.clone();
            Some(tokio::spawn(async move {
                management.cancel(&command).await.unwrap()
            }))
        } else {
            source.label = "Revision changed while waiting for original route".into();
            let mut mutation = support::mutation(source);
            mutation.expected_revision = 1;
            h.management.store.mutate(mutation).await.unwrap();
            holds.pop().unwrap().release().await.unwrap();
            None
        };
        gate.wait(&execution).await;
        assert_eq!(peer.count(), 0);
        route_counts(&h, 2, 0).await; // two blockers, or one blocker plus the retained Capture permit
        gate.release();
        let failure = if let Some(cancelling) = cancelling {
            assert_eq!(cancelling.await.unwrap().state, "cancelled");
            assert_eq!(execution.wait().await.unwrap().state, "cancelled");
            None
        } else {
            let error = execution.wait().await.unwrap_err();
            assert!(matches!(error.cause, Error::Conflict));
            Some(error.id)
        };
        for hold in holds {
            hold.release().await.unwrap();
        }
        route_counts(&h, 0, 0).await;
        assert_eq!(finish(h, peer).await, failure);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central supplies the real browser executable for the complete admission boundary"]
async fn invalid_capture_combinations_and_changed_bindings_never_start_a_claim() {
    let h = Harness::open().await;
    let artifact = register(&h).await;
    let peer = Peer::open(false).await;
    let capture = capture(&peer.origin);
    let (source, command) = submit(&h, &capture, &artifact).await;
    let good = start(&command, &capture);
    let mut bad = Vec::new();
    let mut r = good.clone();
    r.context_json = b"{}".to_vec();
    bad.push(r);
    let mut r = good.clone();
    r.account_id = Some(id());
    bad.push(r);
    let mut r = good.clone();
    r.anonymous = false;
    bad.push(r);
    let mut r = good.clone();
    r.route = Some(RouteChoice {
        selection: Some(route_choice::Selection::Local(true)),
        ..Default::default()
    })
    .into();
    bad.push(r);
    let mut r = good.clone();
    r.captured_file.as_option_mut().unwrap().media_id = "media:wrong".into();
    bad.push(r);
    for kind in ["expired", "multiple", "provider", "source_key", "budget"] {
        let mut value = capture.clone();
        match kind {
            "expired" => value.expires_at_ms = value.captured_at_ms,
            "multiple" => {
                let mut second = value.media[0].clone();
                second.url.push_str("?second");
                value.media.push(second);
            }
            "provider" => value.provider = "site-single-a".into(),
            "source_key" => value.media[0].source_key = Some("untrusted".into()),
            "budget" => value.page.title = "x".repeat(65536),
            _ => unreachable!(),
        }
        let mut r = good.clone();
        r.captured_file.as_option_mut().unwrap().capture_v1_json =
            serde_json::to_vec(&value).unwrap();
        bad.push(r);
    }
    for request in bad {
        assert!(h.management.start(request).await.is_err());
    }
    assert_eq!(
        h.ingest
            .jobs()
            .query(&key(&command))
            .await
            .unwrap()
            .into_full()
            .unwrap()
            .attempt,
        0
    );
    assert_eq!(peer.count(), 0);
    route_counts(&h, 0, 0).await;

    // A different registered artifact cannot reinterpret the original Submit.
    let mismatched = id();
    h.management
        .submit(Submit {
            start: Some(false),
            command_id: mismatched.clone(),
            source_id: source.id,
            artifact: "different-artifact".into(),
            max_file_bytes: CONTENT.len() as u64,
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(matches!(
        h.management.start(start(&mismatched, &capture)).await,
        Err(Error::Conflict)
    ));
    // Exercise the new CLI bytes field through the actual existing UDS service.
    let output = h
        .cli(
            &[
                "job",
                "start",
                &command,
                "--anonymous",
                "--direct",
                "--capture-stdin",
                "--media-id",
                &capture.receipt().unwrap().media_ids[0],
            ],
            &capture
                .encode(trove_browser_contract::unix_ms().unwrap())
                .unwrap(),
        )
        .await;
    assert!(output.status.success());
    assert_eq!(
        serde_json::from_slice::<Job>(&output.stdout)
            .unwrap()
            .targets,
        1
    );
    assert_eq!(finish(h, peer).await, None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn consumer_uses_one_real_receiver_claim_and_refuses_nonpipe_output_before_claim() {
    use std::process::Stdio;
    use tokio::io::AsyncWriteExt;
    use trove_browser_helper::{Config, Receiver, serve};
    const TOKEN: &str = "synthetic-consumer-token-at-least-32-bytes";
    let now = trove_browser_contract::unix_ms().unwrap();
    let receiver = Receiver::new(Config {
        capture_token: "synthetic-capture-token-at-least-32-bytes".into(),
        consumer_token: TOKEN.into(),
        extension_origin: "chrome-extension://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".into(),
        authorized_until_ms: now + 300_000,
    })
    .unwrap();
    // Fixed production endpoint: the central queue must ensure no live helper
    // occupies it. Bind failure is a refusal, never authority to stop another.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:19281")
        .await
        .unwrap();
    let stop = CancellationToken::new();
    let server = tokio::spawn(serve(listener, receiver.clone(), stop.clone()));
    for mode in [
        "valid",
        "nonpipe",
        "multiple",
        "oversized",
        "wrong-selection",
    ] {
        let mut capture = capture("http://fixture.invalid");
        if mode == "multiple" {
            let mut second = capture.media[0].clone();
            second.url.push_str("?second");
            capture.media.push(second);
        }
        if mode == "oversized" {
            capture.page.headers = Some(ScopedHeaders {
                origin: "http://fixture.invalid".into(),
                values: vec![CapturedHeader {
                    name: "cookie".into(),
                    value: "a".repeat(32700),
                }],
            });
            capture.media[0].headers.values[0].value = "b".repeat(32700);
            assert!(capture.encode(now).unwrap().len() > 65536);
        }
        let receipt = receiver.accept(capture, now).unwrap();
        let selected = if mode == "wrong-selection" {
            format!("media:{}", "0".repeat(64))
        } else {
            receipt.media_ids[0].clone()
        };
        let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_trove-browser-consume"))
            .args(["--capture-id", &receipt.capture_id, "--media-id", &selected])
            .env("HTTP_PROXY", "http://127.0.0.1:1")
            .env("ALL_PROXY", "http://127.0.0.1:1")
            .stdin(Stdio::piped())
            .stdout(if mode == "nonpipe" {
                Stdio::null()
            } else {
                Stdio::piped()
            })
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let written = child
            .stdin
            .take()
            .unwrap()
            .write_all(format!("{TOKEN}\n").as_bytes())
            .await;
        if mode != "nonpipe" {
            written.unwrap();
        } else if let Err(error) = written {
            assert_eq!(error.kind(), std::io::ErrorKind::BrokenPipe);
        }
        let output = tokio::time::timeout(TIMEOUT, child.wait_with_output())
            .await
            .unwrap()
            .unwrap();
        if mode == "valid" {
            assert!(output.status.success());
            assert!(output.stderr.is_empty());
            let decoded = trove_browser_contract::Capture::parse(
                &output.stdout,
                trove_browser_contract::unix_ms().unwrap(),
            )
            .unwrap();
            assert_eq!(decoded.capture_id, receipt.capture_id);
            assert_eq!(decoded.receipt().unwrap().media_ids, receipt.media_ids);
        } else {
            assert!(!output.status.success());
            assert!(output.stdout.is_empty());
            assert!(!String::from_utf8_lossy(&output.stderr).contains(TOKEN));
            assert!(
                !String::from_utf8_lossy(&output.stderr).contains(browser_capture_support::SECRET)
            );
        }
        let claimed = receiver.claim(
            &receipt.capture_id,
            trove_browser_contract::unix_ms().unwrap(),
        );
        if mode == "nonpipe" {
            assert!(claimed.is_ok());
        } else {
            assert!(matches!(
                claimed,
                Err(trove_browser_helper::Error::Conflict)
            ));
        }
    }
    stop.cancel();
    server.await.unwrap().unwrap();
}
