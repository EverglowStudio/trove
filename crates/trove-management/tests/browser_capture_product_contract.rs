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
        let capacity = h.host.capacity().per_provider();
        let mut holds = Vec::new();
        for _ in 0..capacity {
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
        route_counts(&h, capacity, 1).await;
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
        route_counts(&h, capacity, 0).await; // full blockers, or remaining blockers plus the retained Capture permit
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn single_entry_directory_capture_expands_children_and_honors_selected_asset_ids() {
    use std::{
        collections::HashSet,
        sync::{Arc, Mutex},
        time::Duration,
    };
    use tokio::net::UnixListener;
    use trove_browser_contract::{CapturedMedia, CapturedPage, ScopedHeaders, media_id, unix_ms};
    use weft_plugin_host::{Endpoint, Registration};
    use weft_plugin_sdk::{
        Call, ConnectError, DiscoverRequest, DiscoveryFrame, DiscoveryStream, Manifest,
        PROTOCOL_VERSION, Plugin, PluginStream, ReadFrame, ReadRequest, Target,
    };

    const CHILD_BYTES: &[(&str, &str, &[u8])] = &[
        ("p1", "page-01.png", b"directory capture child one"),
        ("p2", "page-02.png", b"directory capture child two"),
        ("p3", "page-03.png", b"directory capture child three"),
    ];

    struct DirectoryCapturePlugin {
        id: String,
        artifact: String,
        read_ids: Arc<Mutex<Vec<String>>>,
    }

    impl Plugin for DirectoryCapturePlugin {
        fn manifest(&self) -> Manifest {
            Manifest {
                plugin_id: self.id.clone(),
                artifact: self.artifact.clone(),
                protocol_version: PROTOCOL_VERSION,
                capabilities: vec!["discover".into(), "read".into()],
                ..Default::default()
            }
        }

        async fn discover_stream(
            &self,
            call: Call,
            request: DiscoverRequest,
        ) -> Result<DiscoveryStream, ConnectError> {
            let context: serde_json::Value = serde_json::from_slice(&request.context)
                .map_err(|_| ConnectError::invalid_argument("invalid capture context"))?;
            let route: weft_route::RouteLease =
                serde_json::from_value(context["route"].clone()).unwrap();
            route.validate().unwrap();
            assert_eq!(route.plugin_id, self.id);

            if request.target.starts_with("media:") {
                let root = Target {
                    id: request.target.clone(),
                    display_name: "Gallery Work".into(),
                    version: "work-v1".into(),
                    directory: true,
                    size: None,
                    ..Default::default()
                };
                let mut frame = DiscoveryFrame {
                    invocation: Some(call.invocation).into(),
                    sequence: 1,
                    r#final: true,
                    entry: Some(root).into(),
                    ..Default::default()
                };
                if !request.describe_only {
                    let selected: Option<HashSet<String>> = context["capture"]
                        .get("selected_asset_ids")
                        .and_then(|v| v.as_array())
                        .filter(|arr| !arr.is_empty())
                        .map(|arr| {
                            arr.iter()
                                .filter_map(|v| v.as_str().map(str::to_owned))
                                .collect()
                        });
                    for (asset_id, name, bytes) in CHILD_BYTES {
                        if selected
                            .as_ref()
                            .is_some_and(|wanted| !wanted.contains(*asset_id))
                        {
                            continue;
                        }
                        let public_meta = serde_json::json!({
                            "author": { "external_id": { "namespace": "provider-a", "value": "creator-1" } },
                            "work": { "external_id": { "namespace": "provider-a", "value": "work-dir-1" }, "title": "Gallery Work" },
                            "media": { "external_id": { "namespace": "provider-a", "value": asset_id }, "name": name, "kind": "image" }
                        });
                        frame.targets.push(Target {
                            id: format!("child:{asset_id}"),
                            display_name: (*name).into(),
                            version: "v1".into(),
                            directory: false,
                            size: Some(bytes.len() as u64),
                            public_metadata: serde_json::to_vec(&public_meta).unwrap(),
                            ..Default::default()
                        });
                    }
                }
                return Ok(Box::pin(futures::stream::iter([Ok(frame)])));
            }

            let asset_id = request
                .target
                .strip_prefix("child:")
                .ok_or_else(|| ConnectError::not_found("unknown target"))?;
            let (_, name, bytes) = CHILD_BYTES
                .iter()
                .find(|(id, _, _)| *id == asset_id)
                .ok_or_else(|| ConnectError::not_found("unknown child"))?;
            Ok(Box::pin(futures::stream::iter([Ok(DiscoveryFrame {
                invocation: Some(call.invocation).into(),
                sequence: 1,
                r#final: true,
                entry: Some(Target {
                    id: request.target,
                    display_name: (*name).into(),
                    version: "v1".into(),
                    directory: false,
                    size: Some(bytes.len() as u64),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            })])))
        }

        async fn read(
            &self,
            call: Call,
            request: ReadRequest,
        ) -> Result<PluginStream, ConnectError> {
            let asset_id = request
                .target
                .id
                .strip_prefix("child:")
                .ok_or_else(|| ConnectError::not_found("unknown child"))?
                .to_owned();
            self.read_ids.lock().unwrap().push(asset_id.clone());
            let (_, _, bytes) = CHILD_BYTES
                .iter()
                .find(|(id, _, _)| *id == asset_id)
                .ok_or_else(|| ConnectError::not_found("unknown child"))?;
            let data = bytes.to_vec();
            Ok(Box::pin(async_stream::try_stream! {
                yield ReadFrame {
                    invocation: Some(call.invocation.clone()).into(),
                    sequence: 1,
                    offset: 0,
                    data: data.clone(),
                    ..Default::default()
                };
                yield ReadFrame {
                    invocation: Some(call.invocation).into(),
                    sequence: 2,
                    offset: data.len() as u64,
                    complete: true,
                    ..Default::default()
                };
            }))
        }
    }

    let h = Harness::open().await;
    h.initialize_catalog("capture-contract").await;
    let provider = "trove.provider-a";
    let sock_path = h.root.path().join(format!("{}.sock", id()));
    let listener = UnixListener::bind(&sock_path).unwrap();
    let read_ids = Arc::new(Mutex::new(Vec::new()));
    let server = Server::new(DirectoryCapturePlugin {
        id: provider.into(),
        artifact: "v1".into(),
        read_ids: read_ids.clone(),
    })
    .unwrap();
    let stop = CancellationToken::new();
    let join = tokio::spawn(server.serve(listener, stop.clone()));
    h.management
        .register(
            Registration {
                plugin_id: provider.into(),
                artifact: "v1".into(),
                endpoint: Endpoint::DevelopmentSocket(sock_path.clone()),
                startup_timeout: Duration::from_secs(5),
                shutdown_timeout: Duration::from_secs(2),
            },
            None,
        )
        .await
        .unwrap();

    // Case 1: Full single-entry `media:<blake3>` directory expansion publishes all 3 child files.
    let now = unix_ms().unwrap();
    let full_capture = trove_browser_contract::Capture {
        version: 1,
        capture_id: id(),
        provider: "provider-a".into(),
        captured_at_ms: now,
        expires_at_ms: now + 300_000,
        page: CapturedPage {
            url: "https://origin-a.invalid/works/dir-1".into(),
            title: "Gallery Work".into(),
            source_key: Some("work-dir-1".into()),
            headers: None,
        },
        media: vec![CapturedMedia {
            url: "https://origin-a.invalid/works/dir-1".into(),
            display_name: "Gallery Work".into(),
            source_key: Some("work-dir-1".into()),
            headers: ScopedHeaders {
                origin: "https://origin-a.invalid".into(),
                values: Vec::new(),
            },
        }],
        page_metadata: None,
        selected_asset_ids: Vec::new(),
        observed_snapshot: None,
    };
    let full_remote = media_id(&full_capture, &full_capture.media[0]).unwrap();
    assert!(full_remote.starts_with("media:"));
    let (full_source, full_command) = submit(&h, &full_capture, "v1").await;
    let full_job = h
        .management
        .start(start(&full_command, &full_capture))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    let expected_full_bytes: u64 = CHILD_BYTES.iter().map(|(_, _, b)| b.len() as u64).sum();
    assert_eq!(
        (
            full_job.state.as_str(),
            full_job.targets,
            full_job.published_files,
            full_job.published_bytes,
        ),
        ("completed", 4, 3, expected_full_bytes)
    );
    let mappings = h
        .management
        .mappings(MappingPage {
            command_id: full_command.clone(),
            limit: 16,
            ..Default::default()
        })
        .await
        .unwrap()
        .mappings;
    assert_eq!(mappings.len(), 4);
    let dir_mapping = mappings.iter().find(|m| m.directory).unwrap();
    assert_eq!(dir_mapping.remote_id, full_remote);
    let file_mappings: Vec<_> = mappings.iter().filter(|m| !m.directory).collect();
    assert_eq!(file_mappings.len(), 3);
    for m in &file_mappings {
        assert_eq!(
            m.parent_item_id.as_deref(),
            Some(dir_mapping.item_id.as_str())
        );
    }
    let space = weft_storage::items::ItemSpaceKey {
        app_id: "trove".into(),
        workspace_id: full_source.workspace_id.clone(),
    };
    assert!(
        h.management
            .store
            .pending_capture_writebacks(&space, "", 16)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    let compacted = h
        .ingest
        .compact_completed(&key(&full_command))
        .await
        .unwrap();
    assert_eq!(compacted.published_files, 3);
    let mut after = String::new();
    let mut observed = Vec::new();
    for page_index in 0..2 {
        let output = h
            .cli(
                &[
                    "job",
                    "results",
                    &full_command,
                    "--limit",
                    "2",
                    "--after",
                    &after,
                ],
                &[],
            )
            .await;
        assert!(output.status.success());
        let page: trove_management::api::JobResults =
            serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(page.coverage, "complete");
        assert!(!page.gap);
        assert_eq!(page.total, 4);
        assert_eq!(page.retained, Some(4));
        assert_eq!(page.attempt, full_job.attempt);
        assert!(page.indexed_at_ms.is_some() && page.expires_at_ms > page.indexed_at_ms);
        assert_eq!(page.results.len(), 2);
        assert_eq!(page.next.is_empty(), page_index == 1);
        after = page.next;
        observed.extend(page.results);
    }
    for (result, mapping) in observed.iter().zip(&mappings) {
        assert_eq!(result.target_key, mapping.target_key);
        assert_eq!(result.item_id.as_ref(), Some(&mapping.item_id));
        assert_eq!(result.entry_id, mapping.entry_id);
        assert_eq!(result.parent_item_id, mapping.parent_item_id);
        assert_eq!(
            result.version_digest,
            blake3::hash(mapping.version.as_bytes()).to_hex().as_str()
        );
    }
    assert_eq!(
        observed.iter().filter_map(|r| r.bytes).sum::<u64>(),
        expected_full_bytes
    );

    // Case 2: Narrowed `selected_asset_ids` on single-entry `media:<blake3>` publishes ONLY `p2`.
    read_ids.lock().unwrap().clear();
    let partial_capture = trove_browser_contract::Capture {
        version: 1,
        capture_id: id(),
        provider: "provider-a".into(),
        captured_at_ms: now,
        expires_at_ms: now + 300_000,
        page: CapturedPage {
            url: "https://origin-a.invalid/works/dir-2".into(),
            title: "Gallery Work Partial".into(),
            source_key: Some("work-dir-2".into()),
            headers: None,
        },
        media: vec![CapturedMedia {
            url: "https://origin-a.invalid/works/dir-2".into(),
            display_name: "Gallery Work Partial".into(),
            source_key: Some("work-dir-2".into()),
            headers: ScopedHeaders {
                origin: "https://origin-a.invalid".into(),
                values: Vec::new(),
            },
        }],
        page_metadata: None,
        selected_asset_ids: vec!["p2".into()],
        observed_snapshot: None,
    };
    let (_, partial_command) = submit(&h, &partial_capture, "v1").await;
    let partial_job = h
        .management
        .start(start(&partial_command, &partial_capture))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(
        (
            partial_job.state.as_str(),
            partial_job.targets,
            partial_job.published_files,
            partial_job.published_bytes,
        ),
        ("completed", 2, 1, CHILD_BYTES[1].2.len() as u64)
    );
    assert_eq!(*read_ids.lock().unwrap(), vec!["p2".to_owned()]);
    let partial_mappings = h
        .management
        .mappings(MappingPage {
            command_id: partial_command.clone(),
            limit: 16,
            ..Default::default()
        })
        .await
        .unwrap()
        .mappings;
    let partial_files: Vec<_> = partial_mappings
        .iter()
        .filter(|m| !m.directory)
        .map(|m| m.remote_id.as_str())
        .collect();
    assert_eq!(partial_files, vec!["child:p2"]);
    let compacted_partial = h
        .ingest
        .compact_completed(&key(&partial_command))
        .await
        .unwrap();
    assert_eq!(compacted_partial.published_files, 1);

    h.management.remove_plugin(provider).await.unwrap();
    stop.cancel();
    join.await.unwrap().unwrap();
    std::fs::remove_file(sock_path).unwrap();
    assert!(h.finish().await.is_none());
}

fn synthetic_capture_declaration(
    provider: &str,
    origins: &[&str],
) -> trove_browser_contract::rules::Declaration {
    let page_scopes: Vec<serde_json::Value> = origins
        .iter()
        .map(|origin| serde_json::json!({ "origin": origin, "include_subdomains": false }))
        .collect();
    let root_host = origins[0]
        .strip_prefix("https://")
        .expect("https origin in synthetic declaration");
    let declaration = trove_browser_contract::rules::Declaration::parse(
        &serde_json::to_vec(&serde_json::json!({
            "version": 1,
            "provider": provider,
            "collection": {
                "page_scopes": page_scopes,
                "collector": {
                    "capability": "cookies_v1",
                    "parameters": {"root": root_host, "names": null}
                },
                "fields": [
                    {
                        "id": "cookie",
                        "source": {"kind": "cookie_header"},
                        "required": true,
                        "validation": {
                            "kind": "cookie",
                            "required": ["session_id"],
                            "allowed": null,
                            "token_values": false
                        }
                    }
                ]
            },
            "context": {
                "initial": {"version": 1},
                "guards": [
                    {"kind": "equals", "path": ["version"], "value": 1},
                    {"kind": "origin_matches", "path": ["site"]},
                    {"kind": "cookie_session", "path": ["credentials"], "allow_anonymous": false}
                ],
                "replace": [
                    {
                        "path": ["site"],
                        "value": {"kind": "origin"},
                        "if_absent": true
                    },
                    {
                        "path": ["credentials"],
                        "value": {
                            "kind": "object",
                            "fields": {
                                "kind": {"kind": "constant", "value": "session"},
                                "cookie": {"kind": "field", "id": "cookie"}
                            }
                        },
                        "if_absent": false
                    }
                ]
            }
        }))
        .unwrap(),
    )
    .unwrap();
    declaration.validate().unwrap();
    declaration
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn snapshotless_cookieless_capture_attaches_origin_bound_node_account_and_guards_secrets() {
    use std::{
        sync::{Arc, Mutex},
        time::Duration,
    };
    use tokio::net::UnixListener;
    use trove_browser_contract::{
        CapturedMedia, CapturedPage, ObservedAsset, ObservedAssetKind, ObservedSnapshot, unix_ms,
    };
    use weft_plugin_host::{Endpoint, Registration};
    use weft_plugin_sdk::{
        Call, ConnectError, DiscoverRequest, DiscoveryFrame, DiscoveryStream, Manifest,
        PROTOCOL_VERSION, Plugin, PluginStream, ReadFrame, ReadRequest, Target,
    };

    const BODY: &[u8] = b"account fallback observation body";
    const VAULT_SECRET: &str = "synthetic-vault-cookie-never-persisted";

    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct StrictDeclaredCaptureContext {
        version: u32,
        capture: serde_json::Value,
        route: weft_route::RouteLease,
        #[serde(default)]
        site: Option<String>,
        #[serde(default)]
        credentials: Option<serde_json::Value>,
    }

    type RecordedCalls = Arc<Mutex<Vec<(Option<String>, serde_json::Value)>>>;

    struct RecordingPlugin {
        id: String,
        artifact: String,
        seen: RecordedCalls,
    }

    impl Plugin for RecordingPlugin {
        fn manifest(&self) -> Manifest {
            Manifest {
                plugin_id: self.id.clone(),
                artifact: self.artifact.clone(),
                protocol_version: PROTOCOL_VERSION,
                capabilities: vec!["discover".into(), "read".into()],
                ..Default::default()
            }
        }

        async fn discover_stream(
            &self,
            call: Call,
            request: DiscoverRequest,
        ) -> Result<DiscoveryStream, ConnectError> {
            // Strict deserialization proves undeclared keys (`filters`, `since_id`, etc.) are stripped.
            let strict: StrictDeclaredCaptureContext = serde_json::from_slice(&request.context)
                .map_err(|_| ConnectError::invalid_argument("unexpected capture context field"))?;
            assert_eq!(strict.version, 1);
            strict.route.validate().unwrap();
            assert_eq!(strict.route.plugin_id, self.id);
            let _ = (&strict.capture, &strict.site, &strict.credentials);
            let context: serde_json::Value = serde_json::from_slice(&request.context).unwrap();
            self.seen
                .lock()
                .unwrap()
                .push((call.account_ref().map(str::to_owned), context));
            Ok(Box::pin(futures::stream::iter([Ok(DiscoveryFrame {
                invocation: Some(call.invocation).into(),
                sequence: 1,
                r#final: true,
                entry: Some(Target {
                    id: request.target,
                    display_name: "recorded.bin".into(),
                    version: "v1".into(),
                    directory: false,
                    size: Some(BODY.len() as u64),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            })])))
        }

        async fn read(
            &self,
            call: Call,
            _request: ReadRequest,
        ) -> Result<PluginStream, ConnectError> {
            Ok(Box::pin(async_stream::try_stream! {
                yield ReadFrame {
                    invocation: Some(call.invocation.clone()).into(),
                    sequence: 1,
                    offset: 0,
                    data: BODY.to_vec(),
                    ..Default::default()
                };
                yield ReadFrame {
                    invocation: Some(call.invocation).into(),
                    sequence: 2,
                    offset: BODY.len() as u64,
                    complete: true,
                    ..Default::default()
                };
            }))
        }
    }

    let h = Harness::open().await;
    let provider = "trove.provider-b";
    let sock_path = h.root.path().join(format!("{}.sock", id()));
    let listener = UnixListener::bind(&sock_path).unwrap();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let server = Server::new(RecordingPlugin {
        id: provider.into(),
        artifact: "v1".into(),
        seen: seen.clone(),
    })
    .unwrap();
    let stop = CancellationToken::new();
    let join = tokio::spawn(server.serve(listener, stop.clone()));
    h.management
        .register(
            Registration {
                plugin_id: provider.into(),
                artifact: "v1".into(),
                endpoint: Endpoint::DevelopmentSocket(sock_path.clone()),
                startup_timeout: Duration::from_secs(5),
                shutdown_timeout: Duration::from_secs(2),
            },
            Some(synthetic_capture_declaration(
                provider,
                &["https://origin-a.invalid", "https://origin-b.invalid"],
            )),
        )
        .await
        .unwrap();

    // Provision one origin-bound ready node account for `https://origin-a.invalid`,
    // including non-credential account selectors (`filters`, `since_id`) that must be stripped.
    let account = Account {
        id: id(),
        provider: provider.into(),
        remote_id: "node-user-1".into(),
        label: "Origin A Account".into(),
        enabled: true,
        ..Default::default()
    };
    h.management
        .store
        .mutate(Mutation {
            command_id: id(),
            expected_revision: 0,
            record: Some(Record {
                value: Some(record::Value::Account(account.clone().into())),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .await
        .unwrap();
    h.management
        .store
        .put_credential(
            &account.id,
            0,
            serde_json::to_vec(&serde_json::json!({
                "version": 1,
                "site": "https://origin-a.invalid",
                "credentials": {
                    "kind": "session",
                    "cookie": VAULT_SECRET
                },
                "filters": { "min_score": 10 },
                "since_id": "cursor-99",
                "undeclared_flag": true
            }))
            .unwrap(),
            &id(),
        )
        .await
        .unwrap();

    let make_capture = |origin: &str,
                        work_key: &str,
                        page_headers: Option<ScopedHeaders>,
                        observed_snapshot: Option<ObservedSnapshot>| {
        let now = unix_ms().unwrap();
        trove_browser_contract::Capture {
            version: 1,
            capture_id: id(),
            provider: "provider-b".into(),
            captured_at_ms: now,
            expires_at_ms: now + 300_000,
            page: CapturedPage {
                url: format!("{origin}/works/{work_key}"),
                title: format!("Work {work_key}"),
                source_key: Some(work_key.into()),
                headers: page_headers,
            },
            media: vec![CapturedMedia {
                url: format!("{origin}/media/{work_key}.bin"),
                display_name: format!("{work_key}.bin"),
                source_key: Some(format!("media-{work_key}")),
                headers: ScopedHeaders {
                    origin: origin.into(),
                    values: Vec::new(),
                },
            }],
            page_metadata: None,
            selected_asset_ids: Vec::new(),
            observed_snapshot,
        }
    };

    // 1. Snapshotless & cookieless capture on matching origin attaches sole node account credentials.
    let cap_match = make_capture(
        "https://origin-a.invalid",
        "w1",
        Some(ScopedHeaders {
            origin: "https://origin-a.invalid".into(),
            values: vec![CapturedHeader {
                name: "user-agent".into(),
                value: "TroveBrowser/1.0".into(),
            }],
        }),
        None,
    );
    let (_, cmd_match) = submit(&h, &cap_match, "v1").await;
    let job = h
        .management
        .start(start(&cmd_match, &cap_match))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!((job.state.as_str(), job.published_files), ("completed", 1));
    {
        let calls = seen.lock().unwrap();
        assert!(!calls.is_empty());
        let (account_ref, ctx) = &calls[0];
        assert_eq!(account_ref.as_deref(), Some(account.id.as_str()));
        assert_eq!(ctx["site"], "https://origin-a.invalid");
        assert_eq!(ctx["credentials"]["cookie"], VAULT_SECRET);
        assert_eq!(ctx["capture"]["capture_id"], cap_match.capture_id);
        assert_eq!(ctx["version"], 1);
        assert!(ctx.get("filters").is_none());
        assert!(ctx.get("since_id").is_none());
        assert!(ctx.get("undeclared_flag").is_none());
    }
    // Verify persisted Job wire record never leaks the secret.
    let job_json = serde_json::to_string(&job).unwrap();
    assert!(!job_json.contains(VAULT_SECRET));

    // 2. Cross-origin capture MUST NOT attach origin-a's account credentials.
    seen.lock().unwrap().clear();
    let cap_cross = make_capture("https://origin-b.invalid", "w2", None, None);
    let (_, cmd_cross) = submit(&h, &cap_cross, "v1").await;
    let job = h
        .management
        .start(start(&cmd_cross, &cap_cross))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(job.state.as_str(), "completed");
    {
        let calls = seen.lock().unwrap();
        let (account_ref, ctx) = &calls[0];
        assert_eq!(account_ref, &None);
        assert!(ctx.get("credentials").is_none());
        assert!(ctx.get("site").is_none());
    }

    // 3. Passive `observed_snapshot.is_some()` capture on matching origin MUST NEVER attach node credentials.
    seen.lock().unwrap().clear();
    let snapshot = ObservedSnapshot {
        references: None,
        schema: "work_snapshot_v1".into(),
        work_id: "w3".into(),
        canonical_url: "https://origin-a.invalid/works/w3".into(),
        author: None,
        title: Some("Observed Work".into()),
        body: None,
        published_at: None,
        tags: Vec::new(),
        assets: vec![ObservedAsset {
            asset_id: "media-w3".into(),
            kind: ObservedAssetKind::Image,
            url: "https://origin-a.invalid/media/w3.bin".into(),
            display_name: Some("w3.bin".into()),
            mime_type: None,
            width: None,
            height: None,
            duration_ms: None,
            bitrate_bps: None,
            size_bytes: None,
            index: Some(0),
        }],
    };
    let cap_snapshot = make_capture("https://origin-a.invalid", "w3", None, Some(snapshot));
    let (_, cmd_snapshot) = submit(&h, &cap_snapshot, "v1").await;
    let job = h
        .management
        .start(start(&cmd_snapshot, &cap_snapshot))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(job.state.as_str(), "completed");
    {
        let calls = seen.lock().unwrap();
        let (account_ref, ctx) = &calls[0];
        assert_eq!(account_ref, &None);
        assert!(ctx.get("credentials").is_none());
        assert!(ctx.get("site").is_none());
    }

    // 4. Page `cookie` header on matching origin MUST NEVER merge node credentials.
    seen.lock().unwrap().clear();
    let cap_cookie = make_capture(
        "https://origin-a.invalid",
        "w4",
        Some(ScopedHeaders {
            origin: "https://origin-a.invalid".into(),
            values: vec![CapturedHeader {
                name: "cookie".into(),
                value: "page-session=live".into(),
            }],
        }),
        None,
    );
    let (_, cmd_cookie) = submit(&h, &cap_cookie, "v1").await;
    let job = h
        .management
        .start(start(&cmd_cookie, &cap_cookie))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(job.state.as_str(), "completed");
    {
        let calls = seen.lock().unwrap();
        let (account_ref, ctx) = &calls[0];
        assert_eq!(account_ref, &None);
        assert!(ctx.get("credentials").is_none());
        assert!(ctx.get("site").is_none());
    }

    // A near-expired first start has a durable, account-backed selector. Give the
    // plugin a new bounded admission after waiting, without reusing browser secrets.
    seen.lock().unwrap().clear();
    let mut queued = make_capture(
        "https://origin-a.invalid",
        "queued",
        cap_cookie.page.headers.clone(),
        None,
    );
    queued.media[0].headers.values = cap_cookie.page.headers.as_ref().unwrap().values.clone();
    queued.selected_asset_ids = vec!["page-2".into(), "page-7".into()];
    queued.captured_at_ms -= 290_000;
    queued.expires_at_ms -= 290_000;
    let (_, cmd) = submit(&h, &queued, "v1").await;
    let job = h
        .management
        .start(start(&cmd, &queued))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(
        (job.state.as_str(), job.attempt, job.published_files),
        ("completed", Some(1), 1)
    );
    {
        let calls = seen.lock().unwrap();
        let (account_ref, ctx) = &calls[0];
        assert_ne!(ctx["capture"]["capture_id"], queued.capture_id);
        assert_eq!(account_ref.as_deref(), Some(account.id.as_str()));
        assert_eq!(ctx["credentials"]["cookie"], VAULT_SECRET);
        assert!(!ctx.to_string().contains("page-session=live"));
        let actual: trove_browser_contract::Capture =
            serde_json::from_value(ctx["capture"].clone()).unwrap();
        actual.validate(unix_ms().unwrap()).unwrap();
        assert_eq!(
            actual.expires_at_ms - actual.captured_at_ms,
            trove_browser_contract::MAX_LIFETIME_MS
        );
        assert_eq!(actual.selected_asset_ids, queued.selected_asset_ids);
        assert_eq!(actual.page.url, queued.page.url);
        assert_eq!(actual.media[0].url, queued.media[0].url);
    }

    // 5. Second matching ready account on `origin-a.invalid` triggers ambiguity fail-closed.
    let second_account = Account {
        id: id(),
        provider: provider.into(),
        remote_id: "node-user-2".into(),
        label: "Origin A Account 2".into(),
        enabled: true,
        ..Default::default()
    };
    h.management
        .store
        .mutate(Mutation {
            command_id: id(),
            expected_revision: 0,
            record: Some(Record {
                value: Some(record::Value::Account(second_account.clone().into())),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .await
        .unwrap();
    h.management
        .store
        .put_credential(
            &second_account.id,
            0,
            serde_json::to_vec(&serde_json::json!({
                "version": 1,
                "site": "https://origin-a.invalid",
                "credentials": { "kind": "session", "cookie": "second-vault-cookie" }
            }))
            .unwrap(),
            &id(),
        )
        .await
        .unwrap();

    seen.lock().unwrap().clear();
    let cap_ambig = make_capture("https://origin-a.invalid", "w5", None, None);
    let (_, cmd_ambig) = submit(&h, &cap_ambig, "v1").await;
    let job = h
        .management
        .start(start(&cmd_ambig, &cap_ambig))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(job.state.as_str(), "completed");
    {
        let calls = seen.lock().unwrap();
        let (account_ref, ctx) = &calls[0];
        assert_eq!(account_ref, &None);
        assert!(ctx.get("credentials").is_none());
        assert!(ctx.get("site").is_none());
    }

    h.management.remove_plugin(provider).await.unwrap();
    stop.cancel();
    join.await.unwrap().unwrap();
    std::fs::remove_file(sock_path).unwrap();
    assert!(h.finish().await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn strict_capture_provider_without_declaration_ignores_unrelated_accounts() {
    use std::{
        sync::{Arc, Mutex},
        time::Duration,
    };
    use tokio::net::UnixListener;
    use trove_browser_contract::{CapturedMedia, CapturedPage, unix_ms};
    use weft_plugin_host::{Endpoint, Registration};
    use weft_plugin_sdk::{
        Call, ConnectError, DiscoverRequest, DiscoveryFrame, DiscoveryStream, Manifest,
        PROTOCOL_VERSION, Plugin, PluginStream, ReadFrame, ReadRequest, Target,
    };

    const BODY: &[u8] = b"strict browser context body";

    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct StrictBrowserContext {
        version: u32,
        capture: serde_json::Value,
        route: weft_route::RouteLease,
    }

    struct StrictPlugin {
        id: String,
        artifact: String,
        account_refs: Arc<Mutex<Vec<Option<String>>>>,
    }

    impl Plugin for StrictPlugin {
        fn manifest(&self) -> Manifest {
            Manifest {
                plugin_id: self.id.clone(),
                artifact: self.artifact.clone(),
                protocol_version: PROTOCOL_VERSION,
                capabilities: vec!["discover".into(), "read".into()],
                ..Default::default()
            }
        }

        async fn discover_stream(
            &self,
            call: Call,
            request: DiscoverRequest,
        ) -> Result<DiscoveryStream, ConnectError> {
            let strict: StrictBrowserContext = serde_json::from_slice(&request.context)
                .map_err(|_| ConnectError::invalid_argument("unknown field in strict context"))?;
            assert_eq!(strict.version, 1);
            strict.route.validate().unwrap();
            let _ = strict.capture;
            self.account_refs
                .lock()
                .unwrap()
                .push(call.account_ref().map(str::to_owned));
            Ok(Box::pin(futures::stream::iter([Ok(DiscoveryFrame {
                invocation: Some(call.invocation).into(),
                sequence: 1,
                r#final: true,
                entry: Some(Target {
                    id: request.target,
                    display_name: "strict.bin".into(),
                    version: "v1".into(),
                    directory: false,
                    size: Some(BODY.len() as u64),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            })])))
        }

        async fn read(
            &self,
            call: Call,
            _request: ReadRequest,
        ) -> Result<PluginStream, ConnectError> {
            Ok(Box::pin(async_stream::try_stream! {
                yield ReadFrame {
                    invocation: Some(call.invocation.clone()).into(),
                    sequence: 1,
                    offset: 0,
                    data: BODY.to_vec(),
                    ..Default::default()
                };
                yield ReadFrame {
                    invocation: Some(call.invocation).into(),
                    sequence: 2,
                    offset: BODY.len() as u64,
                    complete: true,
                    ..Default::default()
                };
            }))
        }
    }

    let h = Harness::open().await;
    let provider = "trove.provider-strict";
    let sock_path = h.root.path().join(format!("{}.sock", id()));
    let listener = UnixListener::bind(&sock_path).unwrap();
    let account_refs = Arc::new(Mutex::new(Vec::new()));
    let server = Server::new(StrictPlugin {
        id: provider.into(),
        artifact: "v1".into(),
        account_refs: account_refs.clone(),
    })
    .unwrap();
    let stop = CancellationToken::new();
    let join = tokio::spawn(server.serve(listener, stop.clone()));
    // Registered WITHOUT a browser-credentials declaration (`None`).
    h.management
        .register(
            Registration {
                plugin_id: provider.into(),
                artifact: "v1".into(),
                endpoint: Endpoint::DevelopmentSocket(sock_path.clone()),
                startup_timeout: Duration::from_secs(5),
                shutdown_timeout: Duration::from_secs(2),
            },
            None,
        )
        .await
        .unwrap();

    // Provision a ready account for this provider; cookieless capture must NOT inject its fields.
    let account = Account {
        id: id(),
        provider: provider.into(),
        remote_id: "strict-user".into(),
        label: "Strict Provider Account".into(),
        enabled: true,
        ..Default::default()
    };
    h.management
        .store
        .mutate(Mutation {
            command_id: id(),
            expected_revision: 0,
            record: Some(Record {
                value: Some(record::Value::Account(account.clone().into())),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .await
        .unwrap();
    h.management
        .store
        .put_credential(
            &account.id,
            0,
            serde_json::to_vec(&serde_json::json!({
                "version": 1,
                "site": "https://origin-a.invalid",
                "credentials": { "kind": "session", "cookie": "never-inject=1" },
                "filters": { "tag": "x" },
                "since_id": "100"
            }))
            .unwrap(),
            &id(),
        )
        .await
        .unwrap();

    let now = unix_ms().unwrap();
    let cap = trove_browser_contract::Capture {
        version: 1,
        capture_id: id(),
        provider: "provider-strict".into(),
        captured_at_ms: now,
        expires_at_ms: now + 300_000,
        page: CapturedPage {
            url: "https://origin-a.invalid/works/strict-1".into(),
            title: "Strict Work".into(),
            source_key: Some("strict-1".into()),
            headers: None,
        },
        media: vec![CapturedMedia {
            url: "https://origin-a.invalid/media/strict-1.bin".into(),
            display_name: "strict-1.bin".into(),
            source_key: Some("media-strict-1".into()),
            headers: ScopedHeaders {
                origin: "https://origin-a.invalid".into(),
                values: Vec::new(),
            },
        }],
        page_metadata: None,
        selected_asset_ids: Vec::new(),
        observed_snapshot: None,
    };
    let (_, cmd) = submit(&h, &cap, "v1").await;
    let job = h
        .management
        .start(start(&cmd, &cap))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!((job.state.as_str(), job.published_files), ("completed", 1));
    {
        let refs = account_refs.lock().unwrap();
        assert!(!refs.is_empty());
        assert!(refs.iter().all(Option::is_none));
    }

    h.management.remove_plugin(provider).await.unwrap();
    stop.cancel();
    join.await.unwrap().unwrap();
    std::fs::remove_file(sock_path).unwrap();
    assert!(h.finish().await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn capture_fallback_node_account_rechecks_eligibility_after_route_acquisition() {
    use std::{
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
        time::Duration,
    };
    use tokio::net::UnixListener;
    use trove_browser_contract::{CapturedMedia, CapturedPage, unix_ms};
    use weft_plugin_host::{Endpoint, Registration};
    use weft_plugin_sdk::{
        Call, ConnectError, DiscoverRequest, DiscoveryStream, Manifest, PROTOCOL_VERSION, Plugin,
        PluginStream, ReadRequest,
    };
    use weft_route::{AcquireRoute, RouteSelection};

    struct CountingPlugin {
        id: String,
        artifact: String,
        discover_calls: Arc<AtomicUsize>,
    }

    impl Plugin for CountingPlugin {
        fn manifest(&self) -> Manifest {
            Manifest {
                plugin_id: self.id.clone(),
                artifact: self.artifact.clone(),
                protocol_version: PROTOCOL_VERSION,
                capabilities: vec!["discover".into(), "read".into()],
                ..Default::default()
            }
        }

        async fn discover_stream(
            &self,
            _call: Call,
            _request: DiscoverRequest,
        ) -> Result<DiscoveryStream, ConnectError> {
            self.discover_calls.fetch_add(1, Ordering::SeqCst);
            Err(ConnectError::internal("plugin must not be called"))
        }

        async fn read(
            &self,
            _call: Call,
            _request: ReadRequest,
        ) -> Result<PluginStream, ConnectError> {
            Err(ConnectError::internal("plugin must not be called"))
        }
    }

    for mutation_case in [
        "disable",
        "rotate_credential",
        "rotate_queued",
        "add_ambiguous",
    ] {
        let h = Harness::open().await;
        let provider = "trove.provider-recheck";
        let sock_path = h.root.path().join(format!("{}.sock", id()));
        let listener = UnixListener::bind(&sock_path).unwrap();
        let discover_calls = Arc::new(AtomicUsize::new(0));
        let server = Server::new(CountingPlugin {
            id: provider.into(),
            artifact: "v1".into(),
            discover_calls: discover_calls.clone(),
        })
        .unwrap();
        let stop = CancellationToken::new();
        let join = tokio::spawn(server.serve(listener, stop.clone()));
        h.management
            .register(
                Registration {
                    plugin_id: provider.into(),
                    artifact: "v1".into(),
                    endpoint: Endpoint::DevelopmentSocket(sock_path.clone()),
                    startup_timeout: Duration::from_secs(5),
                    shutdown_timeout: Duration::from_secs(2),
                },
                Some(synthetic_capture_declaration(
                    provider,
                    &["https://origin-a.invalid"],
                )),
            )
            .await
            .unwrap();

        let mut account = Account {
            id: id(),
            provider: provider.into(),
            remote_id: "recheck-user-1".into(),
            label: "Recheck Account".into(),
            enabled: true,
            ..Default::default()
        };
        h.management
            .store
            .mutate(Mutation {
                command_id: id(),
                expected_revision: 0,
                record: Some(Record {
                    value: Some(record::Value::Account(account.clone().into())),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            })
            .await
            .unwrap();
        h.management
            .store
            .put_credential(
                &account.id,
                0,
                serde_json::to_vec(&serde_json::json!({
                    "version": 1,
                    "site": "https://origin-a.invalid",
                    "credentials": { "kind": "session", "cookie": "rev1-secret=1" }
                }))
                .unwrap(),
                &id(),
            )
            .await
            .unwrap();

        let now = unix_ms().unwrap();
        let cap = trove_browser_contract::Capture {
            version: 1,
            capture_id: id(),
            provider: "provider-recheck".into(),
            captured_at_ms: now,
            expires_at_ms: now + 300_000,
            page: CapturedPage {
                url: "https://origin-a.invalid/works/recheck".into(),
                title: "Recheck Work".into(),
                source_key: Some("recheck-1".into()),
                headers: None,
            },
            media: vec![CapturedMedia {
                url: "https://origin-a.invalid/media/recheck.bin".into(),
                display_name: "recheck.bin".into(),
                source_key: Some("media-recheck".into()),
                headers: ScopedHeaders {
                    origin: "https://origin-a.invalid".into(),
                    values: Vec::new(),
                },
            }],
            page_metadata: None,
            selected_asset_ids: Vec::new(),
            observed_snapshot: None,
        };
        let mut cap = cap;
        if mutation_case == "rotate_queued" {
            cap.captured_at_ms -= 290_000;
            cap.expires_at_ms -= 290_000;
            cap.page.headers = Some(ScopedHeaders {
                origin: "https://origin-a.invalid".into(),
                values: vec![CapturedHeader {
                    name: "cookie".into(),
                    value: "synthetic=1".into(),
                }],
            });
        }
        let (_, command) = submit(&h, &cap, "v1").await;

        // Fill all direct route slots for this provider so the capture resolves the fallback account and waits in the route queue.
        let capacity = h.host.capacity().per_provider();
        let mut holds = Vec::with_capacity(capacity);
        for _ in 0..capacity {
            holds.push(
                h.routes
                    .acquire(
                        AcquireRoute {
                            plugin_id: provider.into(),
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
        route_counts(&h, capacity, 0).await;

        let execution = h.management.start(start(&command, &cap)).await.unwrap();
        route_counts(&h, capacity, 1).await;

        match mutation_case {
            "disable" => {
                account.enabled = false;
                h.management
                    .store
                    .mutate(Mutation {
                        command_id: id(),
                        expected_revision: 1,
                        record: Some(Record {
                            value: Some(record::Value::Account(account.clone().into())),
                            ..Default::default()
                        })
                        .into(),
                        ..Default::default()
                    })
                    .await
                    .unwrap();
            }
            "rotate_credential" | "rotate_queued" => {
                h.management
                    .store
                    .put_credential(
                        &account.id,
                        1,
                        serde_json::to_vec(&serde_json::json!({
                            "version": 1,
                            "site": "https://origin-a.invalid",
                            "credentials": { "kind": "session", "cookie": "rev2-secret=2" }
                        }))
                        .unwrap(),
                        &id(),
                    )
                    .await
                    .unwrap();
            }
            "add_ambiguous" => {
                let second = Account {
                    id: id(),
                    provider: provider.into(),
                    remote_id: "recheck-user-2".into(),
                    label: "Second Matching Account".into(),
                    enabled: true,
                    ..Default::default()
                };
                h.management
                    .store
                    .mutate(Mutation {
                        command_id: id(),
                        expected_revision: 0,
                        record: Some(Record {
                            value: Some(record::Value::Account(second.clone().into())),
                            ..Default::default()
                        })
                        .into(),
                        ..Default::default()
                    })
                    .await
                    .unwrap();
                h.management
                    .store
                    .put_credential(
                        &second.id,
                        0,
                        serde_json::to_vec(&serde_json::json!({
                            "version": 1,
                            "site": "https://origin-a.invalid",
                            "credentials": { "kind": "session", "cookie": "second-secret=2" }
                        }))
                        .unwrap(),
                        &id(),
                    )
                    .await
                    .unwrap();
            }
            _ => unreachable!(),
        }

        // Release one slot so the queued capture acquires its permit and runs its post-acquire recheck.
        holds.pop().unwrap().release().await.unwrap();
        let error = execution.wait().await.unwrap_err();
        assert!(
            matches!(error.cause, Error::Conflict),
            "case {mutation_case}: expected Error::Conflict, got {:?}",
            error.cause
        );
        assert_eq!(
            discover_calls.load(Ordering::SeqCst),
            0,
            "case {mutation_case}: plugin must never be called after failed recheck"
        );
        for hold in holds {
            hold.release().await.unwrap();
        }
        route_counts(&h, 0, 0).await;

        h.management.remove_plugin(provider).await.unwrap();
        stop.cancel();
        join.await.unwrap().unwrap();
        std::fs::remove_file(sock_path).unwrap();
        assert_eq!(h.finish().await, Some(error.id));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retry_job_resumes_same_artifact_and_upgrades_to_new_command_on_new_artifact() {
    use sea_orm::{
        ConnectionTrait,
        sea_query::{Alias, Expr, ExprTrait, Query},
    };
    use std::{
        sync::{
            Arc,
            atomic::{AtomicBool, AtomicUsize, Ordering},
        },
        time::Duration,
    };
    use tokio::net::UnixListener;
    use trove_browser_contract::{Capture, CapturedHeader, CapturedMedia, CapturedPage, unix_ms};
    use weft_plugin_host::{Endpoint, Registration};
    use weft_plugin_sdk::{
        Call, ConnectError, DiscoverRequest, DiscoveryFrame, DiscoveryStream, Manifest,
        PROTOCOL_VERSION, Plugin, PluginStream, ReadFrame, ReadRequest, Target,
    };

    const BODY: &[u8] = b"hello-retry";

    struct ToggleCapturePlugin {
        id: String,
        artifact: String,
        fail_reads: Arc<AtomicBool>,
        read_attempts: Arc<AtomicUsize>,
    }

    impl Plugin for ToggleCapturePlugin {
        fn manifest(&self) -> Manifest {
            Manifest {
                plugin_id: self.id.clone(),
                artifact: self.artifact.clone(),
                protocol_version: PROTOCOL_VERSION,
                capabilities: vec!["discover".into(), "read".into()],
                ..Default::default()
            }
        }

        async fn discover_stream(
            &self,
            call: Call,
            request: DiscoverRequest,
        ) -> Result<DiscoveryStream, ConnectError> {
            Ok(Box::pin(futures::stream::iter([Ok(DiscoveryFrame {
                invocation: Some(call.invocation).into(),
                sequence: 1,
                r#final: true,
                entry: Some(Target {
                    id: request.target,
                    display_name: "sample.bin".into(),
                    version: "v1".into(),
                    directory: false,
                    size: Some(BODY.len() as u64),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            })])))
        }

        async fn read(
            &self,
            call: Call,
            _request: ReadRequest,
        ) -> Result<PluginStream, ConnectError> {
            self.read_attempts.fetch_add(1, Ordering::SeqCst);
            if self.fail_reads.load(Ordering::SeqCst) {
                return Err(ConnectError::unavailable(
                    "synthetic transient upstream failure",
                ));
            }
            Ok(Box::pin(async_stream::try_stream! {
                yield ReadFrame {
                    invocation: Some(call.invocation.clone()).into(),
                    sequence: 1,
                    offset: 0,
                    data: BODY.to_vec(),
                    ..Default::default()
                };
                yield ReadFrame {
                    invocation: Some(call.invocation).into(),
                    sequence: 2,
                    offset: BODY.len() as u64,
                    complete: true,
                    ..Default::default()
                };
            }))
        }
    }

    let h = Harness::open().await;
    let provider = "trove.browser";
    let fail_v1 = Arc::new(AtomicBool::new(true));
    let attempts_v1 = Arc::new(AtomicUsize::new(0));
    let sock_v1 = h.root.path().join(format!("{}.sock", id()));
    let listener_v1 = UnixListener::bind(&sock_v1).unwrap();
    let stop_v1 = CancellationToken::new();
    let join_v1 = tokio::spawn(
        Server::new(ToggleCapturePlugin {
            id: provider.into(),
            artifact: "v1".into(),
            fail_reads: fail_v1.clone(),
            read_attempts: attempts_v1.clone(),
        })
        .unwrap()
        .serve(listener_v1, stop_v1.clone()),
    );
    h.management
        .register(
            Registration {
                plugin_id: provider.into(),
                artifact: "v1".into(),
                endpoint: Endpoint::DevelopmentSocket(sock_v1.clone()),
                startup_timeout: Duration::from_secs(5),
                shutdown_timeout: Duration::from_secs(2),
            },
            None,
        )
        .await
        .unwrap();

    // 1. Cookie-free capture fails on v1 -> can_retry == true.
    let now = unix_ms().unwrap();
    let cap = Capture {
        version: 1,
        capture_id: id(),
        provider: "browser".into(),
        captured_at_ms: now,
        expires_at_ms: now + 300_000,
        page: CapturedPage {
            url: "https://origin-a.invalid/video/1".into(),
            title: "Retry Fixture".into(),
            source_key: None,
            headers: Some(ScopedHeaders {
                origin: "https://origin-a.invalid".into(),
                values: vec![CapturedHeader {
                    name: "user-agent".into(),
                    value: "SyntheticAgent/1.0".into(),
                }],
            }),
        },
        media: vec![CapturedMedia {
            url: "https://origin-a.invalid/media/sample.bin".into(),
            display_name: "sample.bin".into(),
            source_key: None,
            headers: ScopedHeaders {
                origin: "https://origin-a.invalid".into(),
                values: vec![CapturedHeader {
                    name: "referer".into(),
                    value: "https://origin-a.invalid/video/1".into(),
                }],
            },
        }],
        page_metadata: None,
        selected_asset_ids: Vec::new(),
        observed_snapshot: None,
    };
    let (src1, cmd_same) = submit(&h, &cap, "v1").await;
    let first_err = h
        .management
        .start(start(&cmd_same, &cap))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap_err();
    let failed_job = h.management.job(&cmd_same).await.unwrap();
    assert_eq!(failed_job.state, "failed");
    assert!(failed_job.can_retry);
    assert_eq!(failed_job.attempt, Some(1));

    // 2. Same artifact retry resumes SAME command_id on attempt 2 and completes.
    fail_v1.store(false, Ordering::SeqCst);
    let (retried_id, exec) = h
        .management
        .retry_job(RetryJobRequest {
            command_id: cmd_same.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(retried_id, cmd_same);
    let completed = exec.wait().await.unwrap();
    assert_eq!(completed.command_id, cmd_same);
    assert_eq!(completed.state, "completed");
    assert_eq!(completed.attempt, Some(2));
    assert_eq!(completed.published_files, 1);
    assert!(!completed.can_retry);

    // 3. Submit a second failed capture on v1, then deploy fixed plugin v2.
    fail_v1.store(true, Ordering::SeqCst);
    let mut cap2 = cap.clone();
    cap2.capture_id = id();
    cap2.media[0].url = "https://origin-a.invalid/media/sample-2.bin".into();
    let (src2, cmd_old) = submit(&h, &cap2, "v1").await;
    assert_ne!(src2.id, src1.id);
    let _ = h
        .management
        .start(start(&cmd_old, &cap2))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap_err();
    assert!(h.management.job(&cmd_old).await.unwrap().can_retry);

    // Register upgraded v2 plugin (always succeeds).
    let fail_v2 = Arc::new(AtomicBool::new(false));
    let attempts_v2 = Arc::new(AtomicUsize::new(0));
    let sock_v2 = h.root.path().join(format!("{}.sock", id()));
    let listener_v2 = UnixListener::bind(&sock_v2).unwrap();
    let stop_v2 = CancellationToken::new();
    let join_v2 = tokio::spawn(
        Server::new(ToggleCapturePlugin {
            id: provider.into(),
            artifact: "v2".into(),
            fail_reads: fail_v2,
            read_attempts: attempts_v2.clone(),
        })
        .unwrap()
        .serve(listener_v2, stop_v2.clone()),
    );
    h.management.remove_plugin(provider).await.unwrap();
    h.management
        .register(
            Registration {
                plugin_id: provider.into(),
                artifact: "v2".into(),
                endpoint: Endpoint::DevelopmentSocket(sock_v2.clone()),
                startup_timeout: Duration::from_secs(5),
                shutdown_timeout: Duration::from_secs(2),
            },
            None,
        )
        .await
        .unwrap();

    // 3a. Invalid route (--local) on upgraded capture retry MUST fail BEFORE binding any orphan job (P1 #4).
    let before_jobs = h
        .management
        .jobs(JobPage {
            limit: 128,
            ..Default::default()
        })
        .await
        .unwrap()
        .jobs
        .len();
    assert!(matches!(
        h.management
            .retry_job(RetryJobRequest {
                command_id: cmd_old.clone(),
                route: Some(RouteChoice {
                    selection: Some(route_choice::Selection::Local(true)),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            })
            .await,
        Err(Error::Invalid(_))
    ));
    let after_invalid_jobs = h
        .management
        .jobs(JobPage {
            limit: 128,
            ..Default::default()
        })
        .await
        .unwrap()
        .jobs
        .len();
    assert_eq!(
        before_jobs, after_invalid_jobs,
        "rejected upgraded retry must never leave an orphaned pending binding"
    );

    // 3b. Concurrent upgraded retries on the same original command_id enforce exclusivity (P1 #5).
    let (res_a, res_b) = tokio::join!(
        h.management.retry_job(RetryJobRequest {
            command_id: cmd_old.clone(),
            ..Default::default()
        }),
        h.management.retry_job(RetryJobRequest {
            command_id: cmd_old.clone(),
            ..Default::default()
        }),
    );
    let ((new_cmd_id, exec_v2), competing_err) = match (res_a, res_b) {
        (Ok(ok), Err(err)) | (Err(err), Ok(ok)) => (ok, err),
        other => panic!(
            "expected exactly one winner and one Conflict for concurrent upgraded retries, got: ({}, {})",
            other.0.is_ok(),
            other.1.is_ok()
        ),
    };
    assert!(matches!(competing_err, Error::Conflict));
    assert_ne!(new_cmd_id, cmd_old);
    let completed_v2 = exec_v2.wait().await.unwrap();
    assert_eq!(completed_v2.command_id, new_cmd_id);
    assert_eq!(completed_v2.source_id, src2.id);
    assert_eq!(completed_v2.state, "completed");
    assert_eq!(completed_v2.published_files, 1);
    assert_eq!(attempts_v2.load(Ordering::SeqCst), 1);

    // 4. Secret-bearing generic browser capture MUST NOT persist cookies and MUST NOT be retryable.
    let mut secret_cap = cap.clone();
    secret_cap.capture_id = id();
    secret_cap.media[0].url = "https://origin-a.invalid/media/private.bin".into();
    secret_cap.media[0].headers.values.push(CapturedHeader {
        name: "cookie".into(),
        value: "private_session=NEVER_SAVE_THIS_COOKIE".into(),
    });
    let sock_v3 = h.root.path().join(format!("{}.sock", id()));
    let listener_v3 = UnixListener::bind(&sock_v3).unwrap();
    let stop_v3 = CancellationToken::new();
    let join_v3 = tokio::spawn(
        Server::new(ToggleCapturePlugin {
            id: provider.into(),
            artifact: "v3".into(),
            fail_reads: Arc::new(AtomicBool::new(true)),
            read_attempts: Arc::new(AtomicUsize::new(0)),
        })
        .unwrap()
        .serve(listener_v3, stop_v3.clone()),
    );
    h.management.remove_plugin(provider).await.unwrap();
    h.management
        .register(
            Registration {
                plugin_id: provider.into(),
                artifact: "v3".into(),
                endpoint: Endpoint::DevelopmentSocket(sock_v3.clone()),
                startup_timeout: Duration::from_secs(5),
                shutdown_timeout: Duration::from_secs(2),
            },
            None,
        )
        .await
        .unwrap();
    let (_, cmd_secret) = submit(&h, &secret_cap, "v3").await;
    let _ = h
        .management
        .start(start(&cmd_secret, &secret_cap))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap_err();
    let secret_job = h.management.job(&cmd_secret).await.unwrap();
    assert_eq!(secret_job.state, "failed");
    assert!(!secret_job.can_retry);
    assert!(matches!(
        h.management
            .retry_job(RetryJobRequest {
                command_id: cmd_secret.clone(),
                ..Default::default()
            })
            .await,
        Err(Error::Invalid(_))
    ));
    let row = h
        .platform
        .connection()
        .query_one(
            Query::select()
                .column(Alias::new("payload"))
                .from(Alias::new("trove_management_binding"))
                .and_where(Expr::col(Alias::new("command_id")).eq(&cmd_secret)),
        )
        .await
        .unwrap()
        .expect("binding row exists");
    let raw_payload: Vec<u8> = row.try_get("", "payload").unwrap();
    assert!(
        !String::from_utf8_lossy(&raw_payload).contains("NEVER_SAVE_THIS_COOKIE"),
        "secret cookie value must never be written to binding SQL"
    );

    h.management.remove_plugin(provider).await.unwrap();
    stop_v1.cancel();
    stop_v2.cancel();
    stop_v3.cancel();
    join_v1.await.unwrap().unwrap();
    join_v2.await.unwrap().unwrap();
    join_v3.await.unwrap().unwrap();
    std::fs::remove_file(sock_v1).unwrap();
    std::fs::remove_file(sock_v2).unwrap();
    std::fs::remove_file(sock_v3).unwrap();
    assert_eq!(h.finish().await, Some(first_err.id));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn repair_pending_projections_recovers_unprojected_targets_without_redownload() {
    use sea_orm::{
        ConnectionTrait,
        sea_query::{Alias, Expr, ExprTrait, Query},
    };
    use std::time::Duration;
    use tokio::net::UnixListener;
    use trove_browser_contract::{Capture, CapturedMedia, CapturedPage, unix_ms};
    use weft_plugin_host::{Endpoint, Registration};
    use weft_plugin_sdk::{
        Call, ConnectError, DiscoverRequest, DiscoveryFrame, DiscoveryStream, Manifest,
        PROTOCOL_VERSION, Plugin, PluginStream, ReadFrame, ReadRequest, Target,
    };

    const BODY: &[u8] = b"repair-bytes";

    struct OneFilePlugin;
    impl Plugin for OneFilePlugin {
        fn manifest(&self) -> Manifest {
            Manifest {
                plugin_id: "trove.browser".into(),
                artifact: "v1".into(),
                protocol_version: PROTOCOL_VERSION,
                capabilities: vec!["discover".into(), "read".into()],
                ..Default::default()
            }
        }
        async fn discover_stream(
            &self,
            call: Call,
            request: DiscoverRequest,
        ) -> Result<DiscoveryStream, ConnectError> {
            Ok(Box::pin(futures::stream::iter([Ok(DiscoveryFrame {
                invocation: Some(call.invocation).into(),
                sequence: 1,
                r#final: true,
                entry: Some(Target {
                    id: request.target,
                    display_name: "repair.bin".into(),
                    version: "v1".into(),
                    directory: false,
                    size: Some(BODY.len() as u64),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            })])))
        }
        async fn read(
            &self,
            call: Call,
            _request: ReadRequest,
        ) -> Result<PluginStream, ConnectError> {
            Ok(Box::pin(async_stream::try_stream! {
                yield ReadFrame {
                    invocation: Some(call.invocation.clone()).into(),
                    sequence: 1,
                    offset: 0,
                    data: BODY.to_vec(),
                    ..Default::default()
                };
                yield ReadFrame {
                    invocation: Some(call.invocation).into(),
                    sequence: 2,
                    offset: BODY.len() as u64,
                    complete: true,
                    ..Default::default()
                };
            }))
        }
    }

    let h = Harness::open().await;
    h.initialize_catalog("capture-contract").await;
    let sock = h.root.path().join(format!("{}.sock", id()));
    let listener = UnixListener::bind(&sock).unwrap();
    let stop = CancellationToken::new();
    let join = tokio::spawn(
        Server::new(OneFilePlugin)
            .unwrap()
            .serve(listener, stop.clone()),
    );
    h.management
        .register(
            Registration {
                plugin_id: "trove.browser".into(),
                artifact: "v1".into(),
                endpoint: Endpoint::DevelopmentSocket(sock.clone()),
                startup_timeout: Duration::from_secs(5),
                shutdown_timeout: Duration::from_secs(2),
            },
            None,
        )
        .await
        .unwrap();

    let now = unix_ms().unwrap();
    let cap = Capture {
        version: 1,
        capture_id: id(),
        provider: "browser".into(),
        captured_at_ms: now,
        expires_at_ms: now + 300_000,
        page: CapturedPage {
            url: "https://origin-a.invalid/repair".into(),
            title: "Repair Test".into(),
            source_key: None,
            headers: None,
        },
        media: vec![CapturedMedia {
            url: "https://origin-a.invalid/media/repair.bin".into(),
            display_name: "repair.bin".into(),
            source_key: None,
            headers: ScopedHeaders {
                origin: "https://origin-a.invalid".into(),
                values: Vec::new(),
            },
        }],
        page_metadata: None,
        selected_asset_ids: Vec::new(),
        observed_snapshot: None,
    };
    let (_, cmd_id) = submit(&h, &cap, "v1").await;
    let completed = h
        .management
        .start(start(&cmd_id, &cap))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(completed.state, "completed");

    // Simulate a target left unprojected after a transient CAS abort.
    assert_eq!(
        h.platform
            .connection()
            .execute(
                Query::update()
                    .table(Alias::new("weft_ingest_target"))
                    .value(Alias::new("projected"), false)
                    .and_where(Expr::col(Alias::new("command_id")).eq(&cmd_id))
                    .and_where(Expr::col(Alias::new("projected")).eq(true)),
            )
            .await
            .unwrap()
            .rows_affected(),
        1
    );

    // Remove the plugin to prove repair needs ZERO plugin calls / ZERO re-download.
    h.management.remove_plugin("trove.browser").await.unwrap();
    stop.cancel();
    join.await.unwrap().unwrap();
    std::fs::remove_file(sock).unwrap();

    let repaired = h.management.repair_pending_projections(None).await.unwrap();
    assert_eq!(repaired.jobs_scanned, 1);
    assert_eq!(repaired.jobs_repaired, 1);
    assert_eq!(repaired.targets_projected, 1);
    assert_eq!(repaired.targets_remaining, 0);
    assert_eq!(repaired.skipped_active, 0);

    // Second run is a clean zero-work no-op.
    let noop = h.management.repair_pending_projections(None).await.unwrap();
    assert_eq!(noop.jobs_scanned, 0);
    assert_eq!(noop.targets_projected, 0);

    assert!(h.finish().await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn p0_1_secret_query_variant_never_persists_or_retries_across_reopen() {
    use sea_orm::{
        ConnectionTrait,
        sea_query::{Alias, Expr, ExprTrait, Query},
    };
    use std::{
        sync::{
            Arc,
            atomic::{AtomicBool, AtomicUsize, Ordering},
        },
        time::Duration,
    };
    use tokio::net::UnixListener;
    use trove_browser_contract::{Capture, CapturedMedia, CapturedPage, unix_ms};
    use weft_plugin_host::{Endpoint, Registration};
    use weft_plugin_sdk::{
        Call, ConnectError, DiscoverRequest, DiscoveryFrame, DiscoveryStream, Manifest,
        PROTOCOL_VERSION, Plugin, PluginStream, ReadFrame, ReadRequest, Target,
    };

    const BODY: &[u8] = b"p0-1-single-shot-media";
    const SECRET_TOKEN: &str = "SYNTHETIC_ACCESS_TOKEN_P0_1";
    const SECRET_FRAGMENT: &str = "SYNTHETIC_FRAG_SECRET_P0_1";

    struct SingleShotPlugin {
        fail_reads: Arc<AtomicBool>,
        read_calls: Arc<AtomicUsize>,
    }
    impl Plugin for SingleShotPlugin {
        fn manifest(&self) -> Manifest {
            Manifest {
                plugin_id: "trove.browser".into(),
                artifact: "v1".into(),
                protocol_version: PROTOCOL_VERSION,
                capabilities: vec!["discover".into(), "read".into()],
                ..Default::default()
            }
        }
        async fn discover_stream(
            &self,
            call: Call,
            request: DiscoverRequest,
        ) -> Result<DiscoveryStream, ConnectError> {
            Ok(Box::pin(futures::stream::iter([Ok(DiscoveryFrame {
                invocation: Some(call.invocation).into(),
                sequence: 1,
                r#final: true,
                entry: Some(Target {
                    id: request.target,
                    display_name: "clip.mp4".into(),
                    version: "v1".into(),
                    directory: false,
                    size: Some(BODY.len() as u64),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            })])))
        }
        async fn read(
            &self,
            call: Call,
            _request: ReadRequest,
        ) -> Result<PluginStream, ConnectError> {
            self.read_calls.fetch_add(1, Ordering::SeqCst);
            if self.fail_reads.load(Ordering::SeqCst) {
                return Err(ConnectError::unavailable("synthetic upstream failure"));
            }
            Ok(Box::pin(async_stream::try_stream! {
                yield ReadFrame {
                    invocation: Some(call.invocation.clone()).into(),
                    sequence: 1,
                    offset: 0,
                    data: BODY.to_vec(),
                    ..Default::default()
                };
                yield ReadFrame {
                    invocation: Some(call.invocation).into(),
                    sequence: 2,
                    offset: BODY.len() as u64,
                    complete: true,
                    ..Default::default()
                };
            }))
        }
    }

    let db_dir = tempfile::Builder::new()
        .prefix("p0-1-db-")
        .tempdir_in("/tmp")
        .unwrap();
    let db_url = format!("sqlite:{}", db_dir.path().join("data.db").display());

    let h = Harness::database(Some(db_url.clone())).await;
    let fail_reads = Arc::new(AtomicBool::new(false));
    let read_calls = Arc::new(AtomicUsize::new(0));
    let sock = h.root.path().join(format!("{}.sock", id()));
    let listener = UnixListener::bind(&sock).unwrap();
    let stop = CancellationToken::new();
    let join = tokio::spawn(
        Server::new(SingleShotPlugin {
            fail_reads: fail_reads.clone(),
            read_calls: read_calls.clone(),
        })
        .unwrap()
        .serve(listener, stop.clone()),
    );
    h.management
        .register(
            Registration {
                plugin_id: "trove.browser".into(),
                artifact: "v1".into(),
                endpoint: Endpoint::DevelopmentSocket(sock.clone()),
                startup_timeout: Duration::from_secs(5),
                shutdown_timeout: Duration::from_secs(2),
            },
            None,
        )
        .await
        .unwrap();

    // 1. Live single-shot import with camelCase secret query param MUST still reach read and succeed.
    let now = unix_ms().unwrap();
    let cap_ok = Capture {
        version: 1,
        capture_id: id(),
        provider: "browser".into(),
        captured_at_ms: now,
        expires_at_ms: now + 300_000,
        page: CapturedPage {
            url: format!("https://origin-a.invalid/watch/1#token={SECRET_FRAGMENT}"),
            title: "Token Single Shot".into(),
            source_key: None,
            headers: None,
        },
        media: vec![CapturedMedia {
            url: format!("https://origin-a.invalid/media/clip.mp4?accessToken={SECRET_TOKEN}"),
            display_name: "clip.mp4".into(),
            source_key: None,
            headers: ScopedHeaders {
                origin: "https://origin-a.invalid".into(),
                values: Vec::new(),
            },
        }],
        page_metadata: None,
        selected_asset_ids: Vec::new(),
        observed_snapshot: None,
    };
    let (_, cmd_ok) = submit(&h, &cap_ok, "v1").await;
    let completed = h
        .management
        .start(start(&cmd_ok, &cap_ok))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(completed.state, "completed");
    assert_eq!(completed.published_files, 1);
    assert_eq!(read_calls.load(Ordering::SeqCst), 1);

    // 2. Failed imports with camelCase AND nested encoded secret query params ->
    //    can_retry == false, zero persisted secret bytes in SQLite!
    const NESTED_SECRET: &str = "SYNTHETIC_NESTED_SECRET_P0_1";
    fail_reads.store(true, Ordering::SeqCst);
    let mut cap_fail = cap_ok.clone();
    cap_fail.capture_id = id();
    cap_fail.media[0].url =
        format!("https://origin-a.invalid/media/clip-2.mp4?accessToken={SECRET_TOKEN}");
    let (_, cmd_fail) = submit(&h, &cap_fail, "v1").await;
    let err = h
        .management
        .start(start(&cmd_fail, &cap_fail))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap_err();
    let failed_job = h.management.job(&cmd_fail).await.unwrap();
    assert_eq!(failed_job.state, "failed");
    assert!(!failed_job.can_retry);
    assert!(matches!(
        h.management
            .retry_job(RetryJobRequest {
                command_id: cmd_fail.clone(),
                ..Default::default()
            })
            .await,
        Err(Error::Invalid(_))
    ));

    let mut cap_nested = cap_ok.clone();
    cap_nested.capture_id = id();
    cap_nested.page.url = "https://origin-a.invalid/watch/nested".into();
    cap_nested.media[0].url = format!(
        "https://origin-a.invalid/media/clip-3.mp4?next=options%3DaccessToken%253D{NESTED_SECRET}"
    );
    let (_, cmd_nested) = submit(&h, &cap_nested, "v1").await;
    let _ = h
        .management
        .start(start(&cmd_nested, &cap_nested))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap_err();
    let nested_job = h.management.job(&cmd_nested).await.unwrap();
    assert_eq!(nested_job.state, "failed");
    assert!(!nested_job.can_retry);
    assert!(matches!(
        h.management
            .retry_job(RetryJobRequest {
                command_id: cmd_nested.clone(),
                ..Default::default()
            })
            .await,
        Err(Error::Invalid(_))
    ));

    for cmd in [&cmd_ok, &cmd_fail, &cmd_nested] {
        let row = h
            .platform
            .connection()
            .query_one(
                Query::select()
                    .column(Alias::new("payload"))
                    .column(Alias::new("diagnostic_label"))
                    .from(Alias::new("trove_management_binding"))
                    .and_where(Expr::col(Alias::new("command_id")).eq(cmd)),
            )
            .await
            .unwrap()
            .expect("binding row exists");
        let payload: Vec<u8> = row.try_get("", "payload").unwrap();
        let diagnostic: Option<String> = row.try_get("", "diagnostic_label").unwrap();
        let payload_str = String::from_utf8_lossy(&payload);
        assert!(
            !payload_str.contains(SECRET_TOKEN)
                && !payload_str.contains(SECRET_FRAGMENT)
                && !payload_str.contains(NESTED_SECRET),
            "binding payload must contain zero secret query/fragment bytes for {cmd}"
        );
        if let Some(diag) = diagnostic {
            assert!(
                !diag.contains(SECRET_TOKEN)
                    && !diag.contains(SECRET_FRAGMENT)
                    && !diag.contains(NESTED_SECRET),
                "diagnostic_label must contain zero secret query/fragment bytes for {cmd}"
            );
        }
    }

    h.management.remove_plugin("trove.browser").await.unwrap();
    stop.cancel();
    join.await.unwrap().unwrap();
    std::fs::remove_file(sock).unwrap();
    assert_eq!(h.finish().await, Some(err.id));

    // 3. Reopen the SAME SQLite DB: BOTH failed jobs still have can_retry == false and reject retry.
    let h2 = Harness::database(Some(db_url)).await;
    for cmd in [&cmd_fail, &cmd_nested] {
        let reopened = h2.management.job(cmd).await.unwrap();
        assert_eq!(reopened.state, "failed");
        assert!(!reopened.can_retry);
        assert!(matches!(
            h2.management
                .retry_job(RetryJobRequest {
                    command_id: cmd.clone(),
                    ..Default::default()
                })
                .await,
            Err(Error::Invalid(_))
        ));
    }
    assert!(h2.finish().await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn p1_2_upgraded_retry_replacement_persists_across_reopen_without_duplicate_command() {
    use std::{
        sync::{
            Arc,
            atomic::{AtomicBool, AtomicUsize, Ordering},
        },
        time::Duration,
    };
    use tokio::net::UnixListener;
    use trove_browser_contract::{Capture, CapturedMedia, CapturedPage, unix_ms};
    use weft_plugin_host::{Endpoint, Registration};
    use weft_plugin_sdk::{
        Call, ConnectError, DiscoverRequest, DiscoveryFrame, DiscoveryStream, Manifest,
        PROTOCOL_VERSION, Plugin, PluginStream, ReadFrame, ReadRequest, Target,
    };

    const BODY: &[u8] = b"p1-2-upgraded-body";

    struct VersionedPlugin {
        artifact: String,
        fail_reads: Arc<AtomicBool>,
        read_attempts: Arc<AtomicUsize>,
    }
    impl Plugin for VersionedPlugin {
        fn manifest(&self) -> Manifest {
            Manifest {
                plugin_id: "trove.browser".into(),
                artifact: self.artifact.clone(),
                protocol_version: PROTOCOL_VERSION,
                capabilities: vec!["discover".into(), "read".into()],
                ..Default::default()
            }
        }
        async fn discover_stream(
            &self,
            call: Call,
            request: DiscoverRequest,
        ) -> Result<DiscoveryStream, ConnectError> {
            Ok(Box::pin(futures::stream::iter([Ok(DiscoveryFrame {
                invocation: Some(call.invocation).into(),
                sequence: 1,
                r#final: true,
                entry: Some(Target {
                    id: request.target,
                    display_name: "p1-2.bin".into(),
                    version: "v1".into(),
                    directory: false,
                    size: Some(BODY.len() as u64),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            })])))
        }
        async fn read(
            &self,
            call: Call,
            _request: ReadRequest,
        ) -> Result<PluginStream, ConnectError> {
            self.read_attempts.fetch_add(1, Ordering::SeqCst);
            if self.fail_reads.load(Ordering::SeqCst) {
                return Err(ConnectError::unavailable("v1 failure"));
            }
            Ok(Box::pin(async_stream::try_stream! {
                yield ReadFrame {
                    invocation: Some(call.invocation.clone()).into(),
                    sequence: 1,
                    offset: 0,
                    data: BODY.to_vec(),
                    ..Default::default()
                };
                yield ReadFrame {
                    invocation: Some(call.invocation).into(),
                    sequence: 2,
                    offset: BODY.len() as u64,
                    complete: true,
                    ..Default::default()
                };
            }))
        }
    }

    let db_dir = tempfile::Builder::new()
        .prefix("p1-2-db-")
        .tempdir_in("/tmp")
        .unwrap();
    let db_url = format!("sqlite:{}", db_dir.path().join("data.db").display());
    let attempts_v2 = Arc::new(AtomicUsize::new(0));

    let (cmd_a, cmd_b, jobs_before_reopen) = {
        let h = Harness::database(Some(db_url.clone())).await;
        let sock_v1 = h.root.path().join(format!("{}.sock", id()));
        let listener_v1 = UnixListener::bind(&sock_v1).unwrap();
        let stop_v1 = CancellationToken::new();
        let join_v1 = tokio::spawn(
            Server::new(VersionedPlugin {
                artifact: "v1".into(),
                fail_reads: Arc::new(AtomicBool::new(true)),
                read_attempts: Arc::new(AtomicUsize::new(0)),
            })
            .unwrap()
            .serve(listener_v1, stop_v1.clone()),
        );
        h.management
            .register(
                Registration {
                    plugin_id: "trove.browser".into(),
                    artifact: "v1".into(),
                    endpoint: Endpoint::DevelopmentSocket(sock_v1.clone()),
                    startup_timeout: Duration::from_secs(5),
                    shutdown_timeout: Duration::from_secs(2),
                },
                None,
            )
            .await
            .unwrap();

        let now = unix_ms().unwrap();
        let cap = Capture {
            version: 1,
            capture_id: id(),
            provider: "browser".into(),
            captured_at_ms: now,
            expires_at_ms: now + 300_000,
            page: CapturedPage {
                url: "https://origin-a.invalid/works/p1-2".into(),
                title: "P1-2 Reopen".into(),
                source_key: None,
                headers: None,
            },
            media: vec![CapturedMedia {
                url: "https://origin-a.invalid/media/p1-2.bin".into(),
                display_name: "p1-2.bin".into(),
                source_key: None,
                headers: ScopedHeaders {
                    origin: "https://origin-a.invalid".into(),
                    values: Vec::new(),
                },
            }],
            page_metadata: None,
            selected_asset_ids: Vec::new(),
            observed_snapshot: None,
        };
        let (_, cmd_a) = submit(&h, &cap, "v1").await;
        let err_a = h
            .management
            .start(start(&cmd_a, &cap))
            .await
            .unwrap()
            .wait()
            .await
            .unwrap_err();
        assert!(h.management.job(&cmd_a).await.unwrap().can_retry);

        // Upgrade plugin to v2.
        h.management.remove_plugin("trove.browser").await.unwrap();
        stop_v1.cancel();
        join_v1.await.unwrap().unwrap();
        std::fs::remove_file(sock_v1).unwrap();

        let sock_v2 = h.root.path().join(format!("{}.sock", id()));
        let listener_v2 = UnixListener::bind(&sock_v2).unwrap();
        let stop_v2 = CancellationToken::new();
        let join_v2 = tokio::spawn(
            Server::new(VersionedPlugin {
                artifact: "v2".into(),
                fail_reads: Arc::new(AtomicBool::new(false)),
                read_attempts: attempts_v2.clone(),
            })
            .unwrap()
            .serve(listener_v2, stop_v2.clone()),
        );
        h.management
            .register(
                Registration {
                    plugin_id: "trove.browser".into(),
                    artifact: "v2".into(),
                    endpoint: Endpoint::DevelopmentSocket(sock_v2.clone()),
                    startup_timeout: Duration::from_secs(5),
                    shutdown_timeout: Duration::from_secs(2),
                },
                None,
            )
            .await
            .unwrap();

        let (cmd_b, exec_b) = h
            .management
            .retry_job(RetryJobRequest {
                command_id: cmd_a.clone(),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_ne!(cmd_b, cmd_a);
        let done_b = exec_b.wait().await.unwrap();
        assert_eq!(done_b.state, "completed");
        assert_eq!(done_b.published_files, 1);
        assert_eq!(done_b.replaces_command_id.as_deref(), Some(cmd_a.as_str()));

        let job_a = h.management.job(&cmd_a).await.unwrap();
        assert!(!job_a.can_retry);
        assert_eq!(
            job_a.replaced_by_command_id.as_deref(),
            Some(cmd_b.as_str())
        );
        let count = h
            .management
            .jobs(JobPage {
                limit: 128,
                ..Default::default()
            })
            .await
            .unwrap()
            .jobs
            .len();

        h.management.remove_plugin("trove.browser").await.unwrap();
        stop_v2.cancel();
        join_v2.await.unwrap().unwrap();
        std::fs::remove_file(sock_v2).unwrap();
        assert_eq!(h.finish().await, Some(err_a.id));
        (cmd_a, cmd_b, count)
    };

    // Reopen the SAME SQLite DB with v2 registered: A must remain superseded and reject RetryJob.
    let h2 = Harness::database(Some(db_url)).await;
    let sock_v2 = h2.root.path().join(format!("{}.sock", id()));
    let listener_v2 = UnixListener::bind(&sock_v2).unwrap();
    let stop_v2 = CancellationToken::new();
    let join_v2 = tokio::spawn(
        Server::new(VersionedPlugin {
            artifact: "v2".into(),
            fail_reads: Arc::new(AtomicBool::new(false)),
            read_attempts: attempts_v2.clone(),
        })
        .unwrap()
        .serve(listener_v2, stop_v2.clone()),
    );
    h2.management
        .register(
            Registration {
                plugin_id: "trove.browser".into(),
                artifact: "v2".into(),
                endpoint: Endpoint::DevelopmentSocket(sock_v2.clone()),
                startup_timeout: Duration::from_secs(5),
                shutdown_timeout: Duration::from_secs(2),
            },
            None,
        )
        .await
        .unwrap();

    let job_a = h2.management.job(&cmd_a).await.unwrap();
    assert_eq!(job_a.state, "failed");
    assert!(!job_a.can_retry);
    assert_eq!(
        job_a.replaced_by_command_id.as_deref(),
        Some(cmd_b.as_str())
    );
    let job_b = h2.management.job(&cmd_b).await.unwrap();
    assert_eq!(job_b.state, "completed");
    assert_eq!(job_b.published_files, 1);
    assert_eq!(job_b.replaces_command_id.as_deref(), Some(cmd_a.as_str()));

    assert!(matches!(
        h2.management
            .retry_job(RetryJobRequest {
                command_id: cmd_a.clone(),
                ..Default::default()
            })
            .await,
        Err(Error::Conflict)
    ));
    // Ordinary StartJob on superseded A must ALSO be rejected with Conflict (even if v1 returns).
    assert!(matches!(
        h2.management.start(support::start(&cmd_a)).await,
        Err(Error::Conflict)
    ));
    let jobs_after_reopen = h2
        .management
        .jobs(JobPage {
            limit: 128,
            ..Default::default()
        })
        .await
        .unwrap()
        .jobs
        .len();
    assert_eq!(jobs_after_reopen, jobs_before_reopen);
    assert_eq!(attempts_v2.load(Ordering::SeqCst), 1);

    h2.management.remove_plugin("trove.browser").await.unwrap();
    stop_v2.cancel();
    join_v2.await.unwrap().unwrap();
    std::fs::remove_file(sock_v2).unwrap();
    assert!(h2.finish().await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn p1_5_frozen_view_preserved_across_start_dispatch_and_reopen_and_legacy_fails_closed() {
    use sea_orm::{
        ConnectionTrait,
        sea_query::{Alias, Expr, ExprTrait, Query},
    };
    use std::time::Duration;
    use tokio::net::UnixListener;
    use weft_plugin_host::{Endpoint, Registration};
    use weft_plugin_sdk::{
        Call, ConnectError, DiscoverRequest, DiscoveryFrame, DiscoveryStream, Manifest,
        PROTOCOL_VERSION, Plugin, PluginStream, ReadFrame, ReadRequest, Target,
    };

    const BODY: &[u8] = b"p1-5-frozen-view-bytes";
    const PROVIDER: &str = "trove.view-contract";

    struct ViewPlugin {
        artifact: String,
        view_id: String,
        creator_role: String,
    }
    impl Plugin for ViewPlugin {
        fn manifest(&self) -> Manifest {
            let metadata = serde_json::json!({
                "view": {
                    "id": self.view_id,
                    "layout": "flat_works",
                    "creator_role": self.creator_role
                }
            });
            Manifest {
                plugin_id: PROVIDER.into(),
                artifact: self.artifact.clone(),
                protocol_version: PROTOCOL_VERSION,
                capabilities: vec!["discover".into(), "read".into()],
                metadata: serde_json::to_vec(&metadata).unwrap(),
                ..Default::default()
            }
        }
        async fn discover_stream(
            &self,
            call: Call,
            request: DiscoverRequest,
        ) -> Result<DiscoveryStream, ConnectError> {
            let public_meta = serde_json::json!({
                "author": {
                    "external_id": { "namespace": PROVIDER, "value": format!("author-{}", request.target) },
                    "title": "Creator One"
                },
                "work": {
                    "external_id": { "namespace": PROVIDER, "value": format!("work-{}", request.target) },
                    "title": format!("Work {}", request.target)
                },
                "media": {
                    "external_id": { "namespace": PROVIDER, "value": format!("media-{}", request.target) },
                    "name": "item.bin",
                    "kind": "image"
                }
            });
            Ok(Box::pin(futures::stream::iter([Ok(DiscoveryFrame {
                invocation: Some(call.invocation).into(),
                sequence: 1,
                r#final: true,
                entry: Some(Target {
                    id: request.target,
                    display_name: "item.bin".into(),
                    version: "v1".into(),
                    directory: false,
                    size: Some(BODY.len() as u64),
                    public_metadata: serde_json::to_vec(&public_meta).unwrap(),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            })])))
        }
        async fn read(
            &self,
            call: Call,
            _request: ReadRequest,
        ) -> Result<PluginStream, ConnectError> {
            Ok(Box::pin(async_stream::try_stream! {
                yield ReadFrame {
                    invocation: Some(call.invocation.clone()).into(),
                    sequence: 1,
                    offset: 0,
                    data: BODY.to_vec(),
                    ..Default::default()
                };
                yield ReadFrame {
                    invocation: Some(call.invocation).into(),
                    sequence: 2,
                    offset: BODY.len() as u64,
                    complete: true,
                    ..Default::default()
                };
            }))
        }
    }

    let db_dir = tempfile::Builder::new()
        .prefix("p1-5-db-")
        .tempdir_in("/tmp")
        .unwrap();
    let db_url = format!("sqlite:{}", db_dir.path().join("data.db").display());

    let (cmd_dispatch, cmd_explicit, cmd_legacy) = {
        let h = Harness::database(Some(db_url.clone())).await;
        let sock_v1 = h.root.path().join(format!("{}.sock", id()));
        let listener_v1 = UnixListener::bind(&sock_v1).unwrap();
        let stop_v1 = CancellationToken::new();
        let join_v1 = tokio::spawn(
            Server::new(ViewPlugin {
                artifact: "v1".into(),
                view_id: "view-contract-v1".into(),
                creator_role: "illustrator".into(),
            })
            .unwrap()
            .serve(listener_v1, stop_v1.clone()),
        );
        h.management
            .register(
                Registration {
                    plugin_id: PROVIDER.into(),
                    artifact: "v1".into(),
                    endpoint: Endpoint::DevelopmentSocket(sock_v1.clone()),
                    startup_timeout: Duration::from_secs(5),
                    shutdown_timeout: Duration::from_secs(2),
                },
                None,
            )
            .await
            .unwrap();

        let node_id = h.platform.identity().await.unwrap();
        let make_source = |remote: &str| Source {
            id: id(),
            workspace_id: "ws-view".into(),
            provider: PROVIDER.into(),
            remote_id: remote.into(),
            label: remote.into(),
            entry_name: "item.bin".into(),
            execution_node_id: node_id.clone(),
            enabled: true,
            ..Default::default()
        };

        // Path A: ordinary submit(start: true) -> dispatch path.
        let src_dispatch = make_source("dispatch-item");
        h.management
            .store
            .mutate(support::mutation(src_dispatch.clone()))
            .await
            .unwrap();
        let cmd_dispatch = id();
        h.management
            .submit(Submit {
                command_id: cmd_dispatch.clone(),
                source_id: src_dispatch.id,
                artifact: "v1".into(),
                max_file_bytes: 1024,
                start: Some(true),
                ..Default::default()
            })
            .await
            .unwrap();
        let done_dispatch = h.management.wait(&cmd_dispatch).await.unwrap();
        assert_eq!(done_dispatch.state, "completed");

        // Path B: explicit start(...) path (also strip view_frozen before start to verify remember_start freezes it!).
        let src_explicit = make_source("explicit-item");
        h.management
            .store
            .mutate(support::mutation(src_explicit.clone()))
            .await
            .unwrap();
        let cmd_explicit = id();
        h.management
            .submit(Submit {
                command_id: cmd_explicit.clone(),
                source_id: src_explicit.id,
                artifact: "v1".into(),
                max_file_bytes: 1024,
                start: Some(false),
                ..Default::default()
            })
            .await
            .unwrap();
        // Reset view_frozen before explicit start so start() itself exercises freezing too.
        let strip_view_fields = |raw: &[u8]| -> Vec<u8> {
            let text = std::str::from_utf8(raw).unwrap();
            let start = text.find(",\"view\":").expect("view field serialized");
            assert!(text.ends_with(",\"view_frozen\":true}"));
            format!("{}}}", &text[..start]).into_bytes()
        };
        {
            let row = h
                .platform
                .connection()
                .query_one(
                    Query::select()
                        .column(Alias::new("payload"))
                        .from(Alias::new("trove_management_binding"))
                        .and_where(Expr::col(Alias::new("command_id")).eq(&cmd_explicit)),
                )
                .await
                .unwrap()
                .unwrap();
            let raw: Vec<u8> = row.try_get("", "payload").unwrap();
            h.platform
                .connection()
                .execute(
                    Query::update()
                        .table(Alias::new("trove_management_binding"))
                        .value(Alias::new("payload"), strip_view_fields(&raw))
                        .and_where(Expr::col(Alias::new("command_id")).eq(&cmd_explicit)),
                )
                .await
                .unwrap();
        }
        let done_explicit = h
            .management
            .start(support::start(&cmd_explicit))
            .await
            .unwrap()
            .wait()
            .await
            .unwrap();
        assert_eq!(done_explicit.state, "completed");

        // Path C: simulated legacy row (view_frozen = false, view = None) whose v1 artifact will retire.
        let src_legacy = make_source("legacy-item");
        h.management
            .store
            .mutate(support::mutation(src_legacy.clone()))
            .await
            .unwrap();
        let cmd_legacy = id();
        h.management
            .submit(Submit {
                command_id: cmd_legacy.clone(),
                source_id: src_legacy.id,
                artifact: "v1".into(),
                max_file_bytes: 1024,
                start: Some(false),
                ..Default::default()
            })
            .await
            .unwrap();
        let done_legacy = h
            .management
            .start(support::start(&cmd_legacy))
            .await
            .unwrap()
            .wait()
            .await
            .unwrap();
        assert_eq!(done_legacy.state, "completed");

        // Verify both Path A and Path B durably froze v1's view in SQLite.
        for cmd in [&cmd_dispatch, &cmd_explicit] {
            let row = h
                .platform
                .connection()
                .query_one(
                    Query::select()
                        .column(Alias::new("payload"))
                        .from(Alias::new("trove_management_binding"))
                        .and_where(Expr::col(Alias::new("command_id")).eq(cmd)),
                )
                .await
                .unwrap()
                .unwrap();
            let raw: Vec<u8> = row.try_get("", "payload").unwrap();
            let doc: serde_json::Value = serde_json::from_slice(&raw).unwrap();
            assert_eq!(doc["view_frozen"], true);
            assert_eq!(doc["view"]["id"], "view-contract-v1");
            assert_eq!(doc["view"]["creator_role"], "illustrator");
        }

        // Convert Path C into a legacy unfrozen row.
        {
            let row = h
                .platform
                .connection()
                .query_one(
                    Query::select()
                        .column(Alias::new("payload"))
                        .from(Alias::new("trove_management_binding"))
                        .and_where(Expr::col(Alias::new("command_id")).eq(&cmd_legacy)),
                )
                .await
                .unwrap()
                .unwrap();
            let raw: Vec<u8> = row.try_get("", "payload").unwrap();
            h.platform
                .connection()
                .execute(
                    Query::update()
                        .table(Alias::new("trove_management_binding"))
                        .value(Alias::new("payload"), strip_view_fields(&raw))
                        .and_where(Expr::col(Alias::new("command_id")).eq(&cmd_legacy)),
                )
                .await
                .unwrap();
        }

        h.management.remove_plugin(PROVIDER).await.unwrap();
        stop_v1.cancel();
        join_v1.await.unwrap().unwrap();
        std::fs::remove_file(sock_v1).unwrap();
        assert!(h.finish().await.is_none());
        (cmd_dispatch, cmd_explicit, cmd_legacy)
    };

    // Reopen with v1 retired and v2 registered with a DIFFERENT view (view-contract-v2 / uploader).
    let h2 = Harness::database(Some(db_url)).await;
    let sock_v2 = h2.root.path().join(format!("{}.sock", id()));
    let listener_v2 = UnixListener::bind(&sock_v2).unwrap();
    let stop_v2 = CancellationToken::new();
    let join_v2 = tokio::spawn(
        Server::new(ViewPlugin {
            artifact: "v2".into(),
            view_id: "view-contract-v2".into(),
            creator_role: "uploader".into(),
        })
        .unwrap()
        .serve(listener_v2, stop_v2.clone()),
    );
    h2.management
        .register(
            Registration {
                plugin_id: PROVIDER.into(),
                artifact: "v2".into(),
                endpoint: Endpoint::DevelopmentSocket(sock_v2.clone()),
                startup_timeout: Duration::from_secs(5),
                shutdown_timeout: Duration::from_secs(2),
            },
            None,
        )
        .await
        .unwrap();

    // Mark all 3 targets unprojected after v2 is registered, then run repair_pending_projections.
    for cmd in [&cmd_dispatch, &cmd_explicit, &cmd_legacy] {
        assert_eq!(
            h2.platform
                .connection()
                .execute(
                    Query::update()
                        .table(Alias::new("weft_ingest_target"))
                        .value(Alias::new("projected"), false)
                        .and_where(Expr::col(Alias::new("command_id")).eq(cmd))
                        .and_where(Expr::col(Alias::new("projected")).eq(true)),
                )
                .await
                .unwrap()
                .rows_affected(),
            1
        );
    }

    let repaired = h2
        .management
        .repair_pending_projections(None)
        .await
        .unwrap();
    assert_eq!(repaired.jobs_scanned, 3);
    assert_eq!(repaired.jobs_repaired, 2);
    assert_eq!(repaired.targets_projected, 2);
    assert_eq!(repaired.targets_remaining, 1);

    // Path A & Path B MUST preserve v1's frozen view ("view-contract-v1" & "illustrator") and never adopt v2's "uploader"!
    let library = trove_core::library::Library::local(h2.route_owner.clone(), "ws-view");
    for remote in ["dispatch-item", "explicit-item"] {
        let works = library
            .catalog()
            .lookup(
                Some(trove_core::library::catalog::WORK_TYPE.into()),
                trove_core::library::catalog::ExternalId {
                    namespace: PROVIDER.into(),
                    value: format!("work-{remote}"),
                },
                String::new(),
                4,
            )
            .await
            .unwrap();
        assert_eq!(works.entries.len(), 1, "projected work {remote} must exist");
        let work_id = works.entries[0].item.id.clone();
        let work = library.get(work_id.clone()).await.unwrap();
        assert_eq!(
            work.properties[trove_core::library::catalog::facts::SOURCE_PROVIDER]
                .as_str()
                .unwrap(),
            "view-contract-v1",
            "repaired work {remote} must retain v1's frozen view id"
        );
        let authored = library
            .query(
                trove_core::library::ItemQuery {
                    scope: trove_core::library::ItemQueryScope::Parents {
                        child: work_id,
                        relation: trove_core::library::catalog::AUTHORED_RELATION.into(),
                    },
                    predicate: Default::default(),
                    order: Vec::new(),
                },
                String::new(),
                10,
            )
            .await
            .unwrap();
        assert!(
            !authored.entries.is_empty(),
            "repaired work {remote} must have authored edge"
        );
        for entry in &authored.entries {
            assert_eq!(
                entry.edge.as_ref().unwrap().properties
                    [trove_core::library::catalog::ROLE_PROPERTY]
                    .as_str()
                    .unwrap(),
                "illustrator",
                "repaired work {remote} must never pick up v2's uploader role"
            );
        }
    }

    // Path C (legacy unfrozen row with retired v1) MUST stay pending with diagnostic "projection_view_unverified"
    // under BOTH explicit repair AND terminal StartJob replay!
    assert!(matches!(
        h2.management
            .repair_pending_projections(Some(&cmd_legacy))
            .await,
        Err(Error::NotFound)
    ));
    assert!(matches!(
        h2.management.start(support::start(&cmd_legacy)).await,
        Err(Error::NotFound)
    ));
    assert_eq!(
        h2.ingest
            .jobs()
            .pending_projections(
                &weft_ingest::JobKey {
                    namespace: "trove".into(),
                    command_id: cmd_legacy.clone(),
                },
                "",
                2,
            )
            .await
            .unwrap()
            .len(),
        1,
        "terminal StartJob replay must NEVER project or acknowledge an unfrozen legacy job with retired artifact"
    );
    let diag_row = h2
        .platform
        .connection()
        .query_one(
            Query::select()
                .column(Alias::new("diagnostic_label"))
                .from(Alias::new("trove_management_binding"))
                .and_where(Expr::col(Alias::new("command_id")).eq(&cmd_legacy)),
        )
        .await
        .unwrap()
        .unwrap();
    let diag: Option<String> = diag_row.try_get("", "diagnostic_label").unwrap();
    assert_eq!(diag.as_deref(), Some("projection_view_unverified"));

    h2.management.remove_plugin(PROVIDER).await.unwrap();
    stop_v2.cancel();
    join_v2.await.unwrap().unwrap();
    std::fs::remove_file(sock_v2).unwrap();
    assert!(h2.finish().await.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn workspace_scoped_retry_and_repair_reject_cross_workspace_and_isolate_counts() {
    use sea_orm::{
        ConnectionTrait,
        sea_query::{Alias, Expr, ExprTrait, Query},
    };
    use std::{
        sync::{
            Arc,
            atomic::{AtomicBool, AtomicUsize, Ordering},
        },
        time::Duration,
    };
    use tokio::net::UnixListener;
    use trove_browser_contract::{Capture, CapturedMedia, CapturedPage, media_id, unix_ms};
    use weft_plugin_host::{Endpoint, Registration};
    use weft_plugin_sdk::{
        Call, ConnectError, DiscoverRequest, DiscoveryFrame, DiscoveryStream, Manifest,
        PROTOCOL_VERSION, Plugin, PluginStream, ReadFrame, ReadRequest, Target,
    };

    const BODY: &[u8] = b"workspace-isolation-bytes";

    struct WsPlugin {
        fail_reads: Arc<AtomicBool>,
        read_calls: Arc<AtomicUsize>,
    }
    impl Plugin for WsPlugin {
        fn manifest(&self) -> Manifest {
            Manifest {
                plugin_id: "trove.browser".into(),
                artifact: "v1".into(),
                protocol_version: PROTOCOL_VERSION,
                capabilities: vec!["discover".into(), "read".into()],
                ..Default::default()
            }
        }
        async fn discover_stream(
            &self,
            call: Call,
            request: DiscoverRequest,
        ) -> Result<DiscoveryStream, ConnectError> {
            Ok(Box::pin(futures::stream::iter([Ok(DiscoveryFrame {
                invocation: Some(call.invocation).into(),
                sequence: 1,
                r#final: true,
                entry: Some(Target {
                    id: request.target,
                    display_name: "ws.bin".into(),
                    version: "v1".into(),
                    directory: false,
                    size: Some(BODY.len() as u64),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            })])))
        }
        async fn read(
            &self,
            call: Call,
            _request: ReadRequest,
        ) -> Result<PluginStream, ConnectError> {
            self.read_calls.fetch_add(1, Ordering::SeqCst);
            if self.fail_reads.load(Ordering::SeqCst) {
                return Err(ConnectError::unavailable("transient ws error"));
            }
            Ok(Box::pin(async_stream::try_stream! {
                yield ReadFrame {
                    invocation: Some(call.invocation.clone()).into(),
                    sequence: 1,
                    offset: 0,
                    data: BODY.to_vec(),
                    ..Default::default()
                };
                yield ReadFrame {
                    invocation: Some(call.invocation).into(),
                    sequence: 2,
                    offset: BODY.len() as u64,
                    complete: true,
                    ..Default::default()
                };
            }))
        }
    }

    let h = Harness::open().await;
    let fail_reads = Arc::new(AtomicBool::new(true));
    let read_calls = Arc::new(AtomicUsize::new(0));
    let sock = h.root.path().join(format!("{}.sock", id()));
    let listener = UnixListener::bind(&sock).unwrap();
    let stop = CancellationToken::new();
    let join = tokio::spawn(
        Server::new(WsPlugin {
            fail_reads: fail_reads.clone(),
            read_calls: read_calls.clone(),
        })
        .unwrap()
        .serve(listener, stop.clone()),
    );
    h.management
        .register(
            Registration {
                plugin_id: "trove.browser".into(),
                artifact: "v1".into(),
                endpoint: Endpoint::DevelopmentSocket(sock.clone()),
                startup_timeout: Duration::from_secs(5),
                shutdown_timeout: Duration::from_secs(2),
            },
            None,
        )
        .await
        .unwrap();

    let node_id = h.platform.identity().await.unwrap();
    let submit_in_ws = |ws: &str, suffix: &str| {
        let now = unix_ms().unwrap();
        let cap = Capture {
            version: 1,
            capture_id: id(),
            provider: "browser".into(),
            captured_at_ms: now,
            expires_at_ms: now + 300_000,
            page: CapturedPage {
                url: format!("https://origin-a.invalid/ws/{suffix}"),
                title: format!("WS {suffix}"),
                source_key: None,
                headers: None,
            },
            media: vec![CapturedMedia {
                url: format!("https://origin-a.invalid/media/{suffix}.bin"),
                display_name: format!("{suffix}.bin"),
                source_key: None,
                headers: ScopedHeaders {
                    origin: "https://origin-a.invalid".into(),
                    values: Vec::new(),
                },
            }],
            page_metadata: None,
            selected_asset_ids: Vec::new(),
            observed_snapshot: None,
        };
        let src = Source {
            id: id(),
            workspace_id: ws.into(),
            provider: "trove.browser".into(),
            remote_id: media_id(&cap, &cap.media[0]).unwrap(),
            label: suffix.into(),
            entry_name: format!("{suffix}.bin"),
            execution_node_id: node_id.clone(),
            enabled: true,
            ..Default::default()
        };
        (src, cap)
    };

    // 1. Failed capture in ws-beta MUST NOT be readable, cancellable, or retryable from ws-alpha.
    let (src_beta_fail, cap_beta_fail) = submit_in_ws("ws-beta", "beta-fail");
    h.management
        .store
        .mutate(support::mutation(src_beta_fail.clone()))
        .await
        .unwrap();
    let cmd_beta_fail = id();
    h.management
        .submit(Submit {
            command_id: cmd_beta_fail.clone(),
            source_id: src_beta_fail.id,
            artifact: "v1".into(),
            max_file_bytes: 1024,
            start: Some(false),
            ..Default::default()
        })
        .await
        .unwrap();
    let fail_err = h
        .management
        .start(start(&cmd_beta_fail, &cap_beta_fail))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap_err();
    let calls_before = read_calls.load(Ordering::SeqCst);
    assert!(matches!(
        h.management
            .job_in_workspace(&cmd_beta_fail, Some("ws-alpha"))
            .await,
        Err(Error::NotFound)
    ));
    assert!(matches!(
        h.management
            .cancel_in_workspace(&cmd_beta_fail, Some("ws-alpha"))
            .await,
        Err(failure) if matches!(failure.cause, Error::NotFound)
    ));
    assert!(matches!(
        h.management
            .retry_job(RetryJobRequest {
                command_id: cmd_beta_fail.clone(),
                workspace_id: Some("ws-alpha".into()),
                ..Default::default()
            })
            .await,
        Err(Error::NotFound)
    ));
    assert_eq!(
        read_calls.load(Ordering::SeqCst),
        calls_before,
        "cross-workspace retry must reject before waking plugin"
    );

    // 2. Scoped repair_pending_projections only inspects and mutates its own workspace.
    fail_reads.store(false, Ordering::SeqCst);
    let (src_alpha, cap_alpha) = submit_in_ws("ws-alpha", "alpha-ok");
    let (src_beta, cap_beta) = submit_in_ws("ws-beta", "beta-ok");
    for src in [&src_alpha, &src_beta] {
        h.management
            .store
            .mutate(support::mutation(src.clone()))
            .await
            .unwrap();
    }
    let cmd_alpha = id();
    let cmd_beta = id();
    for (cmd, src, cap) in [
        (&cmd_alpha, &src_alpha, &cap_alpha),
        (&cmd_beta, &src_beta, &cap_beta),
    ] {
        h.management
            .submit(Submit {
                command_id: cmd.clone(),
                source_id: src.id.clone(),
                artifact: "v1".into(),
                max_file_bytes: 1024,
                start: Some(false),
                ..Default::default()
            })
            .await
            .unwrap();
        let done = h
            .management
            .start(start(cmd, cap))
            .await
            .unwrap()
            .wait()
            .await
            .unwrap();
        assert_eq!(done.state, "completed");
        assert_eq!(
            h.platform
                .connection()
                .execute(
                    Query::update()
                        .table(Alias::new("weft_ingest_target"))
                        .value(Alias::new("projected"), false)
                        .and_where(Expr::col(Alias::new("command_id")).eq(cmd))
                        .and_where(Expr::col(Alias::new("projected")).eq(true)),
                )
                .await
                .unwrap()
                .rows_affected(),
            1
        );
    }

    // Cross-workspace single-command repair rejected with NotFound.
    assert!(matches!(
        h.management
            .repair_pending_projections_in_workspace(Some(&cmd_beta), Some("ws-alpha"))
            .await,
        Err(Error::NotFound)
    ));

    // Trusted server-side RPC workspace authorization (TrashScope bound to ws-alpha):
    // omitting workspace_id OR supplying ws-beta MUST NEVER escape ws-alpha!
    Box::pin(assert_workspace_rpc_isolation(
        &h,
        &cmd_alpha,
        &cmd_beta,
        &cmd_beta_fail,
    ))
    .await;

    // ws-beta target is STILL unprojected and now repaired cleanly under ws-beta.
    let beta_repair = h
        .management
        .repair_pending_projections_in_workspace(None, Some("ws-beta"))
        .await
        .unwrap();
    assert_eq!(beta_repair.jobs_scanned, 1);
    assert_eq!(beta_repair.jobs_repaired, 1);
    assert_eq!(beta_repair.targets_projected, 1);
    assert_eq!(beta_repair.targets_remaining, 0);

    h.management.remove_plugin("trove.browser").await.unwrap();
    stop.cancel();
    join.await.unwrap().unwrap();
    std::fs::remove_file(sock).unwrap();
    assert_eq!(h.finish().await, Some(fail_err.id));
}

async fn rpc_retry_err(
    rpc: &trove_management::rpc::Rpc,
    request: RetryJobRequest,
) -> connectrpc::ErrorCode {
    use buffa::Message;
    use connectrpc::{HasMessageView, RequestContext, ServiceRequest};
    use tokio_util::bytes::Bytes;
    let bytes = Bytes::from(request.encode_to_vec());
    let view = RetryJobRequest::decode_view(&bytes).unwrap();
    rpc.retry_job(
        RequestContext::new(Default::default()),
        ServiceRequest::from_parts(&view, &bytes),
    )
    .await
    .err()
    .expect("retry_job must fail")
    .code
}

async fn rpc_repair_err(
    rpc: &trove_management::rpc::Rpc,
    request: RepairProjectionsRequest,
) -> connectrpc::ErrorCode {
    use buffa::Message;
    use connectrpc::{HasMessageView, RequestContext, ServiceRequest};
    use tokio_util::bytes::Bytes;
    let bytes = Bytes::from(request.encode_to_vec());
    let view = RepairProjectionsRequest::decode_view(&bytes).unwrap();
    rpc.repair_projections(
        RequestContext::new(Default::default()),
        ServiceRequest::from_parts(&view, &bytes),
    )
    .await
    .err()
    .expect("repair_projections must fail")
    .code
}

async fn rpc_repair_ok(
    rpc: &trove_management::rpc::Rpc,
    request: RepairProjectionsRequest,
) -> RepairProjectionsResponse {
    use buffa::Message;
    use connectrpc::{CodecFormat, Encodable, HasMessageView, RequestContext, ServiceRequest};
    use tokio_util::bytes::Bytes;
    let bytes = Bytes::from(request.encode_to_vec());
    let view = RepairProjectionsRequest::decode_view(&bytes).unwrap();
    let body = rpc
        .repair_projections(
            RequestContext::new(Default::default()),
            ServiceRequest::from_parts(&view, &bytes),
        )
        .await
        .unwrap()
        .body
        .encode(CodecFormat::Proto)
        .unwrap();
    RepairProjectionsResponse::decode_from_slice(&body).unwrap()
}

async fn rpc_list_jobs(rpc: &trove_management::rpc::Rpc, request: JobPage) -> Jobs {
    use buffa::Message;
    use connectrpc::{CodecFormat, Encodable, HasMessageView, RequestContext, ServiceRequest};
    use tokio_util::bytes::Bytes;
    let bytes = Bytes::from(request.encode_to_vec());
    let view = JobPage::decode_view(&bytes).unwrap();
    let body = rpc
        .list_jobs(
            RequestContext::new(Default::default()),
            ServiceRequest::from_parts(&view, &bytes),
        )
        .await
        .unwrap()
        .body
        .encode(CodecFormat::Proto)
        .unwrap();
    Jobs::decode_from_slice(&body).unwrap()
}

async fn assert_rpc_job_key_not_found(rpc: &trove_management::rpc::Rpc, command_id: &str) {
    use buffa::Message;
    use connectrpc::{ErrorCode, HasMessageView, RequestContext, ServiceRequest};
    use tokio_util::bytes::Bytes;
    let key = JobKey {
        command_id: command_id.to_owned(),
        ..Default::default()
    };
    let bytes = Bytes::from(key.encode_to_vec());
    let view = JobKey::decode_view(&bytes).unwrap();
    assert_eq!(
        rpc.get_job(
            RequestContext::new(Default::default()),
            ServiceRequest::from_parts(&view, &bytes),
        )
        .await
        .err()
        .unwrap()
        .code,
        ErrorCode::NotFound
    );
    assert_eq!(
        rpc.get_job_progress(
            RequestContext::new(Default::default()),
            ServiceRequest::from_parts(&view, &bytes),
        )
        .await
        .err()
        .unwrap()
        .code,
        ErrorCode::NotFound
    );
    assert_eq!(
        rpc.cancel_job(
            RequestContext::new(Default::default()),
            ServiceRequest::from_parts(&view, &bytes),
        )
        .await
        .err()
        .unwrap()
        .code,
        ErrorCode::NotFound
    );
}

async fn assert_workspace_rpc_isolation(
    h: &Harness,
    cmd_alpha: &str,
    cmd_beta: &str,
    cmd_beta_fail: &str,
) {
    use connectrpc::ErrorCode;
    use sea_orm::{
        ConnectionTrait,
        sea_query::{Alias, Expr, ExprTrait, Query},
    };
    use std::sync::Arc;
    use trove_management::{recently_deleted::TrashScope, rpc::Rpc};

    let unbound_rpc = Rpc::new(h.management.clone(), Arc::new(|_| Ok(())));
    assert_eq!(
        rpc_retry_err(
            &unbound_rpc,
            RetryJobRequest {
                command_id: cmd_beta_fail.to_owned(),
                ..Default::default()
            },
        )
        .await,
        ErrorCode::PermissionDenied
    );
    assert_eq!(
        rpc_repair_err(&unbound_rpc, RepairProjectionsRequest::default()).await,
        ErrorCode::PermissionDenied
    );

    let alpha_rpc = Rpc::new(h.management.clone(), Arc::new(|_| Ok(())))
        .with_trash_scope(TrashScope::library_owner("ws-alpha").unwrap());

    // 1. RetryJob on ws-beta with omitted workspace_id -> NotFound (server forces ws-alpha).
    assert_eq!(
        rpc_retry_err(
            &alpha_rpc,
            RetryJobRequest {
                command_id: cmd_beta_fail.to_owned(),
                ..Default::default()
            },
        )
        .await,
        ErrorCode::NotFound
    );

    // 2. RetryJob supplying ws-beta -> PermissionDenied!
    assert_eq!(
        rpc_retry_err(
            &alpha_rpc,
            RetryJobRequest {
                command_id: cmd_beta_fail.to_owned(),
                workspace_id: Some("ws-beta".into()),
                ..Default::default()
            },
        )
        .await,
        ErrorCode::PermissionDenied
    );

    // 3. RepairProjections supplying ws-beta -> PermissionDenied!
    assert_eq!(
        rpc_repair_err(
            &alpha_rpc,
            RepairProjectionsRequest {
                workspace_id: Some("ws-beta".into()),
                ..Default::default()
            },
        )
        .await,
        ErrorCode::PermissionDenied
    );

    // 4. ListJobs on ws-alpha router returns ONLY ws-alpha jobs, never ws-beta!
    let listed = rpc_list_jobs(
        &alpha_rpc,
        JobPage {
            limit: 64,
            ..Default::default()
        },
    )
    .await;
    assert!(listed.jobs.iter().all(|j| j.command_id == cmd_alpha));
    assert_eq!(listed.jobs.len(), 1);

    // 5. GetJob / GetJobProgress / CancelJob for ws-beta commands -> NotFound!
    assert_rpc_job_key_not_found(&alpha_rpc, cmd_beta_fail).await;
    assert_rpc_job_key_not_found(&alpha_rpc, cmd_beta).await;

    // 6. RepairProjections with omitted workspace_id on ws-alpha router repairs ONLY ws-alpha,
    //    and succeeds even if a ws-beta binding row is corrupted in SQLite (SQL-level filtering)!
    let orig_beta_payload: Vec<u8> = h
        .platform
        .connection()
        .query_one(
            Query::select()
                .column(Alias::new("payload"))
                .from(Alias::new("trove_management_binding"))
                .and_where(Expr::col(Alias::new("command_id")).eq(cmd_beta)),
        )
        .await
        .unwrap()
        .unwrap()
        .try_get("", "payload")
        .unwrap();
    h.platform
        .connection()
        .execute(
            Query::update()
                .table(Alias::new("trove_management_binding"))
                .value(Alias::new("payload"), b"{corrupt-ws-beta".to_vec())
                .and_where(Expr::col(Alias::new("command_id")).eq(cmd_beta)),
        )
        .await
        .unwrap();

    let alpha_repair = rpc_repair_ok(&alpha_rpc, RepairProjectionsRequest::default()).await;
    assert_eq!(alpha_repair.jobs_scanned, 1);
    assert_eq!(alpha_repair.jobs_repaired, 1);
    assert_eq!(alpha_repair.targets_projected, 1);
    assert_eq!(alpha_repair.targets_remaining, 0);

    // Restore ws-beta binding payload so ws-beta repair can complete cleanly.
    h.platform
        .connection()
        .execute(
            Query::update()
                .table(Alias::new("trove_management_binding"))
                .value(Alias::new("payload"), orig_beta_payload)
                .and_where(Expr::col(Alias::new("command_id")).eq(cmd_beta)),
        )
        .await
        .unwrap();
}
