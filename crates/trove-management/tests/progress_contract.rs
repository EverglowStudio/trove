#![cfg(unix)]
mod support;
use futures::FutureExt;
use std::time::Duration;
use support::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use trove_management::{JobProgressStream, Management, ManagementStore, api::*, rpc};
use weft_plugin_sdk::{CancellationToken, Server};

#[path = "progress_contract/operations.rs"]
mod operations;
#[path = "progress_contract/replacement.rs"]
mod replacement;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn job_progress_cli_reads_one_typed_snapshot_without_starting_job() {
    let h = Harness::open().await;
    let command = submit(&h, "file").await;
    let before = h.management.job(&command).await.unwrap();
    let client = rpc::connect(&h.socket).await.unwrap();
    let expected = client
        .get_job_progress(JobKey {
            command_id: command.clone(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(expected.state, TaskState::Unobserved);
    assert!(expected.result.is_none());
    let output = h.cli(&["job", "progress", &command], &[]).await;
    assert!(output.status.success(), "{:?}", output.stderr);
    assert!(output.stderr.is_empty());
    let snapshot: JobProgress = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(snapshot, expected);
    let mut expected_stdout = serde_json::to_vec(&expected).unwrap();
    expected_stdout.push(b'\n');
    assert_eq!(output.stdout, expected_stdout);
    assert_eq!(h.management.job(&command).await.unwrap(), before);
    route_counts(&h, 0, 0).await;
    drop(client);
    assert_eq!(h.finish().await, None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_ingest_completed_row_stays_nonterminal_until_completion_and_route_drain() {
    use std::sync::Arc;
    for fail in [false, true] {
        let reached = Arc::new(tokio::sync::Semaphore::new(0));
        let release = CancellationToken::new();
        let observer: weft_ingest::CompletionObserver = {
            let (reached, release) = (reached.clone(), release.clone());
            Arc::new(move || {
                let (reached, release) = (reached.clone(), release.clone());
                Box::pin(async move {
                    reached.add_permits(1);
                    release.cancelled().await;
                    if fail {
                        Err(weft_plugin_sdk::ConnectError::internal(
                            "completion fixture",
                        ))
                    } else {
                        Ok(())
                    }
                })
            })
        };
        let h = Harness::database_with_completion(None, Some(observer)).await;
        let command = submit(&h, "file").await;
        let execution = h.management.start(start(&command)).await.unwrap();
        let mut stream = execution.progress();
        tokio::time::timeout(Duration::from_secs(5), reached.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();
        assert_eq!(h.management.job(&command).await.unwrap().state, "completed");
        assert!(execution.wait().now_or_never().is_none());
        route_counts(&h, 1, 0).await;
        let value = stream.latest();
        assert!(matches!(
            value.state.as_known(),
            Some(TaskState::Running | TaskState::Draining)
        ));
        assert!(value.result.is_none());
        release.cancel();
        let result = execution.wait().await;
        route_counts(&h, 0, 0).await;
        let terminal = until(&mut stream, |value| {
            matches!(
                value.state.as_known(),
                Some(TaskState::Succeeded | TaskState::Failed)
            )
        })
        .await;
        assert_eq!(
            terminal.durable_state,
            Some(DurableJobState::Completed.into())
        );
        if fail {
            let failure = result.unwrap_err();
            assert_eq!(terminal.state, TaskState::Failed);
            assert_eq!(terminal.p12_state, IngestState::Failed);
            assert_eq!(terminal.error_id.as_deref(), Some(failure.id.as_str()));
            assert_eq!(
                terminal.result,
                Some(job_progress::Result::Failure(
                    (failure.connect_error().code.grpc_code() as i32).into()
                ))
            );
            assert_eq!(h.finish().await.as_deref(), Some(failure.id.as_str()));
        } else {
            let job = result.unwrap();
            assert_eq!(job.state, "completed");
            assert_eq!(terminal.result, Some(job_progress::Result::Job(job.into())));
            assert_eq!(terminal.state, TaskState::Succeeded);
            assert_eq!(terminal.p12_state, IngestState::Succeeded);
            assert_eq!(h.finish().await, None);
        }
        assert!(stream.message().await.is_none());
    }
}

#[test]
#[ignore = "only the fixture subprocess entrypoint, never a standalone acceptance case"]
fn fixture_plugin() {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let listener =
                tokio::net::UnixListener::bind(std::env::var_os("WEFT_PLUGIN_SOCKET").unwrap())
                    .unwrap();
            Server::new(Fixture)
                .unwrap()
                .serve(listener, CancellationToken::new())
                .await
                .unwrap();
        });
}

async fn submit(h: &Harness, remote: &str) -> String {
    let source = Source {
        id: id(),
        workspace_id: "progress-contract".into(),
        provider: "management-fixture".into(),
        execution_node_id: h.platform.identity().await.unwrap(),
        remote_id: remote.into(),
        label: "fixture".into(),
        entry_name: "fixture.bin".into(),
        enabled: true,
        ..Default::default()
    };
    h.management
        .store
        .mutate(mutation(source.clone()))
        .await
        .unwrap();
    let command = id();
    h.management
        .submit(Submit {
            start: Some(false),
            command_id: command.clone(),
            source_id: source.id,
            artifact: "v1".into(),
            max_file_bytes: 1024 * 1024,
            ..Default::default()
        })
        .await
        .unwrap();
    command
}

async fn gate(h: &Harness, expected: u8) -> tokio::net::UnixStream {
    tokio::time::timeout(Duration::from_secs(5), async {
        let (mut event, _) = h.events.accept().await.unwrap();
        let mut marker = [0];
        event.read_exact(&mut marker).await.unwrap();
        assert_eq!(marker[0], expected);
        event
    })
    .await
    .unwrap()
}

async fn until(
    stream: &mut JobProgressStream,
    predicate: impl Fn(&JobProgress) -> bool,
) -> JobProgress {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let value = stream
                .message()
                .await
                .expect("observation must remain open");
            if predicate(&value) {
                return value;
            }
        }
    })
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_provider_resolve_stages_writer_receipts_connect_and_observer_drop() {
    let h = Harness::open().await;
    let command = submit(&h, "progress-gated").await;
    let execution = h.management.start(start(&command)).await.unwrap();
    let mut stream = execution.progress();
    let mut slow = execution.progress();
    let client = rpc::connect(&h.socket).await.unwrap();
    let key = JobKey {
        command_id: command.clone(),
        ..Default::default()
    };
    let mut remote = client.watch_job_progress(key.clone()).await.unwrap();
    // ingest resolves the unbound root, then resolves the pinned file before Read.
    // Each real invocation resets its stages and carries its own lease.
    let mut previous_lease = None;
    for expected_target in [false, true] {
        let mut current_lease = None;
        for (index, marker) in (*b"uzdmr").into_iter().enumerate() {
            let mut event = gate(&h, marker).await;
            let value = until(&mut stream, |value| {
                value.provider.stage.stage_instance == index as u64 + 1
                    && value.target_key.is_some() == expected_target
            })
            .await;
            assert_eq!(value.namespace, "trove");
            assert_eq!(value.command_id, command);
            assert_eq!(
                value.execution_node_id,
                h.platform.identity().await.unwrap()
            );
            assert_eq!(value.attempt, Some(1));
            assert_eq!(value.provider.invocation.attempt, 1);
            assert_eq!(
                value.provider.invocation.request_id,
                weft_ingest::JobKey {
                    namespace: "trove".into(),
                    command_id: command.clone()
                }
                .request_id()
                .unwrap()
            );
            if index == 0 {
                assert_ne!(previous_lease, Some(value.provider.invocation.lease_id));
                previous_lease = Some(value.provider.invocation.lease_id);
                current_lease = previous_lease;
            }
            assert_eq!(current_lease, Some(value.provider.invocation.lease_id));
            assert_eq!(value.target_key.is_some(), expected_target);
            assert_eq!(value.received_bytes, 0);
            assert_eq!(value.state, TaskState::Running);
            assert!(execution.wait().now_or_never().is_none());
            match marker {
                b'u' => {
                    assert_eq!(value.stage.completed, 11);
                    assert_eq!(value.stage.total, None);
                    assert_eq!(value.stage.total_kind, TaskTotalKind::Unknown);
                    let observed = tokio::time::timeout(Duration::from_secs(5), async {
                        loop {
                            let message =
                                remote.message().await.unwrap().unwrap().to_owned_message();
                            if message.provider.stage.stage_instance == 1
                                && message.target_key.is_some() == expected_target
                            {
                                return message;
                            }
                        }
                    })
                    .await
                    .unwrap();
                    assert_eq!(observed.stage.completed, 11);
                    assert_eq!(observed.provider.invocation, value.provider.invocation);
                }
                b'z' => {
                    assert_eq!(value.stage.total, Some(0));
                    assert_eq!(value.stage.completed, 0);
                }
                b'd' => {
                    assert_eq!(value.stage.total, Some(22));
                    assert_eq!(value.stage.completed, 11);
                    assert_eq!(value.stage.percent, Some(50.0));
                    assert_eq!(value.source_download.completed_bytes, 11);
                    assert_eq!(value.source_download.total_bytes, Some(22));
                    let output = h.cli(&["status-digest", "--active"], &[]).await;
                    assert!(output.status.success(), "{:?}", output.stderr);
                    let json: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
                    let source = &json["running_jobs"][0]["source_download"];
                    assert_eq!(source["percent"], 50.0);
                    assert_eq!(source["completed_bytes"], 11);
                    assert_eq!(source["total_bytes"], 22);
                    assert!(source["bytes_per_second"].as_f64().is_some_and(|v| v > 0.0));
                    assert_eq!(source, &json["workload"]["source_download"]);
                    let one = h.cli(&["job", "progress", &command], &[]).await;
                    assert!(one.status.success(), "{:?}", one.stderr);
                    let snapshot: JobProgress = serde_json::from_slice(&one.stdout).unwrap();
                    assert_eq!(snapshot.stage.percent, Some(50.0));
                    assert_eq!(snapshot.source_download.completed_bytes, 11);
                    assert!(
                        snapshot
                            .source_download
                            .bytes_per_second
                            .is_some_and(|v| v > 0.0)
                    );
                    assert_eq!(json["running_jobs"][0]["published_bytes"], 0);
                }
                b'm' => {
                    assert_eq!(value.stage.phase, TaskPhase::Remux);
                    assert_eq!(value.stage.unit, TaskUnit::MediaMicroseconds);
                    assert_eq!(value.stage.total_kind, TaskTotalKind::Estimated);
                }
                b'r' => assert_eq!(value.stage.stage_state, TaskStageState::Reused),
                _ => unreachable!(),
            }
            event.write_all(&[1]).await.unwrap();
        }
    }
    drop(remote);
    drop(execution.progress());
    let mut transfer = gate(&h, b't').await;
    let value = until(&mut stream, |value| {
        value.received_bytes == (CONTENT.len() / 2) as u64
    })
    .await;
    assert!(value.target_key.is_some());
    assert_eq!(value.received_total, Some(CONTENT.len() as u64));
    assert!(execution.wait().now_or_never().is_none());
    transfer.write_all(&[1]).await.unwrap();
    let job = tokio::time::timeout(Duration::from_secs(15), execution.wait())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(job.state, "completed");
    assert_eq!(job.published_bytes, CONTENT.len() as u64);
    assert_eq!(h.routes.status().borrow().active_leases, 0);
    let terminal = until(&mut stream, |value| value.state == TaskState::Succeeded).await;
    assert_eq!(terminal.p12_state, IngestState::Succeeded);
    assert_eq!(
        terminal.result,
        Some(job_progress::Result::Job(job.clone().into()))
    );
    assert!(stream.message().await.is_none());
    assert_eq!(slow.message().await.unwrap(), terminal);
    assert!(slow.message().await.is_none());
    let queried = client.get_job_progress(key).await.unwrap().into_owned();
    assert_eq!(queried, terminal);
    let output = h.cli(&["job", "observe", &command], &[]).await;
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let from_stdout: Job = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(from_stdout, job);
    let mut expected_stdout = serde_json::to_vec(&job).unwrap();
    expected_stdout.push(b'\n');
    assert_eq!(output.stdout, expected_stdout);
    assert!(
        String::from_utf8(output.stderr)
            .unwrap()
            .contains("TASK_STATE_SUCCEEDED")
    );
    drop(client);
    assert_eq!(h.finish().await, None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancel_original_run_drains_route_and_failure_keeps_original_error_id() {
    let h = Harness::open().await;
    let command = submit(&h, "progress-gated").await;
    let execution = h.management.start(start(&command)).await.unwrap();
    let mut stream = execution.progress();
    let event = gate(&h, b'u').await;
    until(&mut stream, |value| value.stage.completed == 11).await;
    let cancelled = h.management.cancel(&command).await.unwrap();
    assert_eq!(cancelled.state, "cancelled");
    assert_eq!(cancelled, execution.wait().await.unwrap());
    assert_eq!(h.routes.status().borrow().active_leases, 0);
    until(&mut stream, |value| value.state == TaskState::Cancelled).await;
    assert!(stream.message().await.is_none());
    drop(event);
    let failed_command = submit(&h, "auth-failure").await;
    let failed = h.management.start(start(&failed_command)).await.unwrap();
    let failure = failed.wait().await.unwrap_err();
    let observed = h.management.progress(&failed_command).await.unwrap();
    assert_eq!(observed.state, TaskState::Failed);
    assert_eq!(observed.error_id.as_deref(), Some(failure.id.as_str()));
    let output = h.cli(&["job", "observe", &failed_command], &[]).await;
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(stderr.contains(&failure.id));
    assert!(!stderr.contains("fixture authentication rejected"));
    assert_eq!(h.finish().await.as_deref(), Some(failure.id.as_str()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_live_registry_never_replays_attempt_or_infers_success_and_authorization_is_required() {
    let h = Harness::open().await;
    let command = submit(&h, "file").await;
    let mut unobserved = h.management.watch_progress(&command).await.unwrap();
    let value = unobserved.message().await.unwrap();
    assert_eq!(value.state, TaskState::Unobserved);
    assert_eq!(value.p12_state, IngestState::Unobserved);
    assert!(value.result.is_none());
    assert_eq!(value.attempt, None);
    assert!(unobserved.message().await.is_none());
    let execution = h.management.start(start(&command)).await.unwrap();
    let completed = execution.wait().await.unwrap();
    assert_eq!(completed.state, "completed");
    // A fresh Management instance has no admitted execution registry. The
    // unchanged original durable Store supplies the completed job independently.
    let reopened = Management::new(
        ManagementStore::open(&h.platform).await.unwrap(),
        h.platform.clone(),
        h.ingest.clone(),
        h.host.clone(),
        Some(h.routes.clone()),
        h.logging.clone(),
    );
    let value = reopened.progress(&command).await.unwrap();
    assert_eq!(value.state, TaskState::Unobserved);
    assert_eq!(value.p12_state, IngestState::Unobserved);
    assert_eq!(value.durable_state, Some(DurableJobState::Completed.into()));
    assert_eq!(value.attempt, None);
    assert!(value.target_key.is_none());
    assert!(value.stage.is_unset());
    assert_eq!(reopened.job(&command).await.unwrap(), completed);
    // Exercise the same mandatory callback through an authenticated router.
    let client = rpc::connect(&h.socket).await.unwrap();
    let options = connectrpc::client::CallOptions::default().with_header("x-weft-pair", "remote");
    let key = JobKey {
        command_id: command,
        ..Default::default()
    };
    assert_eq!(
        client
            .get_job_progress_with_options(key.clone(), options.clone())
            .await
            .unwrap_err()
            .code,
        connectrpc::ErrorCode::PermissionDenied
    );
    match client.watch_job_progress_with_options(key, options).await {
        Err(error) => assert_eq!(error.code, connectrpc::ErrorCode::PermissionDenied),
        Ok(mut stream) => assert_eq!(
            stream.message().await.unwrap_err().code,
            connectrpc::ErrorCode::PermissionDenied
        ),
    }
    drop(client);
    reopened.close().await.unwrap();
    drop(reopened);
    assert_eq!(h.finish().await, None);
}

#[tokio::test]
async fn revoked_rpc_rejects_both_the_unread_first_frame_and_a_pending_update() {
    use buffa::{HasMessageView, Message};
    use connectrpc::{ConnectError, ErrorCode, RequestContext, ServiceRequest};
    use futures::StreamExt;
    use std::sync::Arc;

    let h = Harness::open().await;
    let command = submit(&h, "blocked").await;
    let execution = h.management.start(start(&command)).await.unwrap();
    let _read = tokio::time::timeout(Duration::from_secs(5), h.events.accept())
        .await
        .unwrap()
        .unwrap();
    let revoke = CancellationToken::new();
    let revoked = revoke.clone();
    let service = rpc::Rpc::new(
        h.management.clone(),
        Arc::new(move |_| {
            if revoked.is_cancelled() {
                Err(ConnectError::permission_denied("revoked"))
            } else {
                Ok(())
            }
        }),
    );
    let key = JobKey {
        command_id: command.clone(),
        workspace_id: Some("progress-contract".into()),
        ..Default::default()
    };
    let body = hyper::body::Bytes::from(key.encode_to_vec());
    let view = JobKey::decode_view(&body).unwrap();
    let open = || {
        service.watch_job_progress(
            RequestContext::new(Default::default()),
            ServiceRequest::from_parts(&view, &body),
        )
    };
    let unread = open().await.unwrap().body;
    let mut waiting = open().await.unwrap().body;
    assert!(matches!(waiting.next().await, Some(Ok(_))));
    assert!(waiting.next().now_or_never().is_none());
    revoke.cancel();
    assert!(execution.wait().now_or_never().is_none());
    assert_eq!(
        h.management.cancel(&command).await.unwrap().state,
        "cancelled"
    );
    for mut stream in [unread, waiting] {
        assert!(
            matches!(stream.next().await, Some(Err(error)) if error.code == ErrorCode::PermissionDenied)
        );
        assert!(stream.next().await.is_none());
    }
    drop(service);
    assert_eq!(h.finish().await, None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn closed_store_reopen_keeps_durable_job_but_no_fine_grained_progress() {
    use std::sync::Arc;
    use weft_core::{files::FileStore, managed_files::ManagedFiles};
    use weft_host_logging::Logging;
    use weft_ingest::{Config, IngestRuntime};
    use weft_plugin_host::Host;
    use weft_storage::Store;

    let h = Harness::open().await;
    let command = submit(&h, "file").await;
    let execution = h.management.start(start(&command)).await.unwrap();
    let completed = execution.wait().await.unwrap();
    h.management.close().await.unwrap();
    h.transport_stop.cancel();
    h.server.await.unwrap().unwrap();
    h.host.close().await.unwrap();
    h.routes.close().await.unwrap();
    h.route_owner.close().await.unwrap();
    h.files.close().await.unwrap();
    h.logging.close().await.unwrap();
    drop(execution);
    drop(h.management);
    drop(h.ingest);
    Arc::try_unwrap(h.platform)
        .ok()
        .unwrap()
        .close()
        .await
        .unwrap();
    drop(h.events);

    let platform = Arc::new(
        Store::open(&format!(
            "sqlite:{}",
            h.root.path().join("data.db").display()
        ))
        .await
        .unwrap(),
    );
    let store = ManagementStore::open(&platform).await.unwrap();
    let files = Arc::new(ManagedFiles::new(
        FileStore::open(h.root.path().join("cas")).unwrap(),
    ));
    let ingest = Arc::new(
        IngestRuntime::open(
            platform.clone(),
            files.clone(),
            h.root.path().join("staging"),
            Config {
                provider_capacity: Default::default(),
                lease_ms: 3000,
                call_timeout: Duration::from_secs(15),
                max_staging_bytes: 4 * 1024 * 1024,
            },
        )
        .await
        .unwrap(),
    );
    let host = Arc::new(Host::new());
    let logging = Arc::new(Logging::open(h.root.path().join("reopened-logs"), "info").unwrap());
    let management = Management::new(
        store,
        platform.clone(),
        ingest.clone(),
        host.clone(),
        None,
        logging.clone(),
    );
    let mut stream = management.watch_progress(&command).await.unwrap();
    let value = stream.message().await.unwrap();
    assert_eq!(value.state, TaskState::Unobserved);
    assert_eq!(value.p12_state, IngestState::Unobserved);
    assert_eq!(value.durable_state, Some(DurableJobState::Completed.into()));
    assert_eq!(value.attempt, None);
    assert!(value.target_key.is_none());
    assert!(value.stage.is_unset());
    assert!(value.provider.is_unset());
    assert_eq!(value.received_bytes, 0);
    assert_eq!(management.job(&command).await.unwrap(), completed);
    assert!(stream.message().await.is_none());
    management.close().await.unwrap();
    host.close().await.unwrap();
    files.close().await.unwrap();
    logging.close().await.unwrap();
    drop(management);
    drop(ingest);
    Arc::try_unwrap(platform)
        .ok()
        .unwrap()
        .close()
        .await
        .unwrap();
    // Original closed services may still own paths; drop before the directory.
    drop(h.host);
    drop(h.routes);
    drop(h.route_owner);
    drop(h.files);
    drop(h.logging);
    h.root.close().unwrap();
}

#[tokio::test]
async fn remote_watch_remains_open_after_three_idle_minutes() {
    use std::sync::Arc;
    let entered = Arc::new(tokio::sync::Notify::new());
    let finish = CancellationToken::new();
    let observer: weft_ingest::CompletionObserver = {
        let (entered, finish) = (entered.clone(), finish.clone());
        Arc::new(move || {
            let (entered, finish) = (entered.clone(), finish.clone());
            Box::pin(async move {
                entered.notify_one();
                finish.cancelled().await;
                Ok(())
            })
        })
    };
    let h = Harness::database_with_completion(None, Some(observer)).await;
    let command = submit(&h, "file").await;
    let execution = h.management.start(start(&command)).await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), entered.notified())
        .await
        .unwrap();
    let client = rpc::connect(&h.socket).await.unwrap();
    let mut remote = client
        .watch_job_progress(JobKey {
            command_id: command,
            ..Default::default()
        })
        .await
        .unwrap();
    let initial = remote.message().await.unwrap().unwrap().to_owned_message();
    assert!(matches!(
        initial.state.as_known(),
        Some(TaskState::Running | TaskState::Draining)
    ));
    // Completion is parked after all transfer I/O. Move the same Connect client,
    // server and subscription clock forward, then deliver the terminal receipt.
    tokio::time::pause();
    let elapsed = Duration::from_secs(181);
    tokio::time::advance(elapsed).await;
    tokio::time::resume();
    finish.cancel();
    let complete = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let value = remote.message().await.unwrap().unwrap().to_owned_message();
            if value.state == TaskState::Succeeded {
                return value;
            }
        }
    })
    .await
    .unwrap();
    assert!(complete.sequence > initial.sequence);
    assert!(remote.message().await.unwrap().is_none());
    assert_eq!(execution.wait().await.unwrap().state, "completed");
    println!(
        "REMOTE_WATCH idle_clock_seconds={} terminal=succeeded",
        elapsed.as_secs()
    );
    drop(remote);
    drop(client);
    assert_eq!(h.finish().await, None);
}
