use super::*;
use buffa::Message;
use connectrpc::{CodecFormat, Encodable};
use futures::StreamExt;
use std::{process::Stdio, sync::Arc};
use tokio::io::{AsyncBufReadExt, BufReader};

// Wrap the real authorized RPC stream, holding only its EOF after the original
// terminal frame. All other methods, including the old CLI's WaitJob lookup,
// still reach the actual Management registry. No result is fabricated here.
async fn serve_until_released(
    management: Arc<Management>,
    listener: tokio::net::UnixListener,
    eof: CancellationToken,
    stop: CancellationToken,
) -> Result<(), hyper::Error> {
    use connectrpc::{Response, Router, ServiceRequest, view_streaming_handler_fn};
    use hyper_util::{
        rt::{TokioExecutor, TokioIo},
        service::TowerToHyperService,
    };

    let service = Arc::new(rpc::Rpc::new(management, Arc::new(|_| Ok(()))));
    let router = service.clone().register(Router::new().allow_overrides());
    let router = router.route_view_server_stream::<_, _, JobProgress>(
        "trove.management.v1.ManagementService",
        "WatchJobProgress",
        view_streaming_handler_fn(
            move |context, request: buffa::view::OwnedView<JobKeyView<'static>>| {
                let service = service.clone();
                let eof = eof.clone();
                async move {
                    let mut original = service
                        .watch_job_progress(
                            context,
                            ServiceRequest::from_parts(request.reborrow(), request.bytes()),
                        )
                        .await?
                        .body;
                    Response::stream_ok(async_stream::try_stream! {
                        while let Some(value) = original.next().await {
                            let value = value?;
                            // Gate by the existing state so this same contract
                            // exposes the pre-fix CLI's re-lookup bug as well.
                            let terminal = JobProgress::decode_from_slice(&value.encode(CodecFormat::Proto)?)
                                .map_err(|_| connectrpc::ConnectError::data_loss("progress contract decode"))?
                                .state == TaskState::Failed;
                            yield value;
                            if terminal {
                                eof.cancelled().await;
                            }
                        }
                    })
                }
            },
        ),
    );
    let service = connectrpc::ConnectRpcService::new(router).with_limits(
        connectrpc::Limits::default()
            .with_max_request_body_size(rpc::MAX_CONTROL_BYTES)
            .with_max_message_size(rpc::MAX_CONTROL_BYTES * 2)
            .with_element_memory_limit(rpc::MAX_CONTROL_BYTES * 4),
    );
    let (stream, _) = listener.accept().await.unwrap();
    let mut builder = hyper::server::conn::http2::Builder::new(TokioExecutor::new());
    builder.max_concurrent_streams(16);
    let connection =
        builder.serve_connection(TokioIo::new(stream), TowerToHyperService::new(service));
    tokio::pin!(connection);
    tokio::select! {
        result = &mut connection => result,
        _ = stop.cancelled() => Ok(()),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn completed_e1_failure_survives_e2_success_before_old_cli_eof() {
    let reached = Arc::new(tokio::sync::Semaphore::new(0));
    let release = CancellationToken::new();
    let observer: weft_ingest::CompletionObserver = {
        let (reached, release) = (reached.clone(), release.clone());
        Arc::new(move || {
            let (reached, release) = (reached.clone(), release.clone());
            Box::pin(async move {
                reached.add_permits(1);
                release.cancelled().await;
                Err(weft_plugin_sdk::ConnectError::internal(
                    "completion fixture",
                ))
            })
        })
    };
    let h = Harness::database_with_completion(None, Some(observer)).await;
    let command = submit(&h, "file").await;
    let e1 = h.management.start(start(&command)).await.unwrap();
    let mut old = e1.progress();
    tokio::time::timeout(Duration::from_secs(5), reached.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    assert_eq!(h.management.job(&command).await.unwrap().state, "completed");
    assert!(e1.wait().now_or_never().is_none());
    assert!(old.latest().result.is_none());
    route_counts(&h, 1, 0).await;
    let client = rpc::connect(&h.socket).await.unwrap();
    let mut remote = client
        .watch_job_progress(JobKey {
            command_id: command.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    let initial = tokio::time::timeout(Duration::from_secs(5), remote.message())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
        .to_owned_message();
    assert!(initial.result.is_none());

    let socket = h.root.path().join("observation.sock");
    let listener = tokio::net::UnixListener::bind(&socket).unwrap();
    let eof = CancellationToken::new();
    let stop = CancellationToken::new();
    let server = tokio::spawn(serve_until_released(
        h.management.clone(),
        listener,
        eof.clone(),
        stop.clone(),
    ));
    let mut cli = tokio::process::Command::new(env!("CARGO_BIN_EXE_trove"))
        .arg("--socket")
        .arg(&socket)
        .args(["job", "observe", &command])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut stderr = BufReader::new(cli.stderr.take().unwrap());
    let mut text = String::new();
    // Receiving the first line proves the CLI captured E1 while its original
    // completion is still held, rather than racing StartJob or relying on sleep.
    assert!(
        tokio::time::timeout(Duration::from_secs(5), stderr.read_line(&mut text))
            .await
            .unwrap()
            .unwrap()
            > 0
    );
    assert!(
        text.contains(" TASK_STATE_RUNNING p12=") || text.contains(" TASK_STATE_DRAINING p12=")
    );
    release.cancel();
    let failure = tokio::time::timeout(Duration::from_secs(15), e1.wait())
        .await
        .unwrap()
        .unwrap_err();
    route_counts(&h, 0, 0).await;
    let terminal = until(&mut old, |value| value.state == TaskState::Failed).await;
    assert_eq!(
        terminal.durable_state,
        Some(DurableJobState::Completed.into())
    );
    assert_eq!(terminal.error_id.as_deref(), Some(failure.id.as_str()));
    assert_eq!(
        terminal.result,
        Some(job_progress::Result::Failure(
            (failure.connect_error().code.grpc_code() as i32).into()
        ))
    );
    tokio::time::timeout(Duration::from_secs(5), async {
        while !text.contains(" TASK_STATE_FAILED p12=") {
            assert!(stderr.read_line(&mut text).await.unwrap() > 0);
        }
    })
    .await
    .unwrap();
    assert!(cli.try_wait().unwrap().is_none());

    // E1's terminal frame is already in the CLI; its EOF is held. Legal E2
    // admission must succeed and replace the current command-ID map entry.
    let e2 = h.management.start(start(&command)).await.unwrap();
    let job = tokio::time::timeout(Duration::from_secs(15), e2.wait())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(job.state, "completed");
    assert_eq!(h.management.wait(&command).await.unwrap(), job);
    let mut new = e2.progress();
    let replacement = new.message().await.unwrap();
    assert_eq!(
        replacement.result,
        Some(job_progress::Result::Job(job.into()))
    );
    assert!(new.message().await.is_none());
    assert_eq!(old.latest(), terminal);
    assert!(old.message().await.is_none());
    assert_eq!(e1.wait().await.unwrap_err().id, failure.id);
    let remote_terminal = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let value = remote.message().await.unwrap().unwrap().to_owned_message();
            if value.state == TaskState::Failed {
                return value;
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(remote_terminal, terminal);
    assert!(remote.message().await.unwrap().is_none());
    route_counts(&h, 0, 0).await;

    eof.cancel();
    let (output, _) = tokio::time::timeout(Duration::from_secs(20), async {
        tokio::try_join!(cli.wait_with_output(), stderr.read_to_string(&mut text))
    })
    .await
    .unwrap()
    .unwrap();
    assert_eq!(output.status.code(), Some(1));
    assert!(output.stdout.is_empty());
    assert!(text.lines().any(|line| line
        == format!(
            "操作失败；error_id={} code={}",
            failure.id,
            failure.connect_error().code.as_str()
        )));
    assert!(!text.contains("completion fixture"));
    stop.cancel();
    if let Err(error) = server.await.unwrap() {
        // The CLI has already consumed the released EOF and exited with the
        // exact E1 failure. Darwin may return ENOTCONN or EPIPE when Hyper
        // shuts down or writes to that closed Unix peer. Other errors fail.
        let closed_peer = std::error::Error::source(&error)
            .and_then(|source| source.downcast_ref::<std::io::Error>())
            .is_some_and(|source| {
                matches!(
                    source.kind(),
                    std::io::ErrorKind::NotConnected | std::io::ErrorKind::BrokenPipe
                )
            });
        assert!(closed_peer, "unexpected fixture HTTP/2 shutdown: {error:?}");
    }
    drop(remote);
    drop(client);
    drop(new);
    drop(old);
    drop(e1);
    drop(e2);
    assert_eq!(h.finish().await.as_deref(), Some(failure.id.as_str()));
}
