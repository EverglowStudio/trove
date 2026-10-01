use super::*;

async fn rejects_frames(frames: Vec<Result<api::RemoteRemuxEvent, ConnectError>>, remux: bool) {
    let mut script = if remux {
        Script::remux_success()
    } else {
        Script::success()
    };
    script.frames = frames;
    let pair = Connected::new(script);
    let mut events = if remux {
        pair.remote.remux(request()).await.unwrap()
    } else {
        pair.remote.probe(source()).await.unwrap()
    };
    let mut failed = false;
    while let Some(event) = events.next().await {
        match event {
            Ok(RemoteRemuxEvent::Accepted(_)) => {}
            Ok(RemoteRemuxEvent::Finished(_)) => panic!("invalid stream delivered Finished"),
            Err(_) => {
                failed = true;
                break;
            }
        }
    }
    assert!(failed);
    drop(events);
    pair.close().await;
}

#[tokio::test]
async fn missing_extra_and_failed_trailer_streams_never_deliver_finished() {
    for (operation, finished, remux) in [
        (probe_operation(), probe_finished(), false),
        (remux_operation(), remux_finished(), true),
    ] {
        let accepted = event(RemoteRemuxEvent::Accepted(operation));
        let terminal = event(RemoteRemuxEvent::Finished(Box::new(finished)));
        for frames in [
            vec![],
            vec![accepted.clone()],
            vec![terminal.clone()],
            vec![accepted.clone(), accepted.clone()],
            vec![accepted.clone(), terminal.clone(), accepted.clone()],
            vec![
                accepted.clone(),
                terminal.clone(),
                Err(ConnectError::unavailable("failed trailer")),
            ],
            vec![accepted.clone(), Ok(api::RemoteRemuxEvent::default())],
        ] {
            rejects_frames(frames, remux).await;
        }
    }
}

#[tokio::test]
async fn accepted_request_and_finished_operation_must_match_every_original_field() {
    for field in 0..7 {
        let mut wrong = probe_operation();
        let RemoteRemuxRequest::Probe(request) = &mut wrong.request else {
            unreachable!()
        };
        match field {
            0 => request.workspace_id.push('x'),
            1 => request.source_item_id = ready().output_item_id,
            2 => request.expected.hash = "f".repeat(64),
            3 => request.expected.size += 1,
            4 => request.expected.media_type = "video/mp4".into(),
            5 => wrong.request = RemoteRemuxRequest::Remux(super::super::request()),
            _ => wrong.operation_id = "752d63f7-612f-4e3c-a97c-414aa7eb9d38".into(),
        }
        rejects_frames(
            vec![
                event(RemoteRemuxEvent::Accepted(wrong)),
                event(RemoteRemuxEvent::Finished(Box::new(probe_finished()))),
            ],
            false,
        )
        .await;
    }
    for field in 0..3 {
        let mut wrong = remux_finished();
        match field {
            0 => wrong.operation.producer_node_id.push('x'),
            1 => wrong.operation.operation_id = "752d63f7-612f-4e3c-a97c-414aa7eb9d38".into(),
            _ => {
                let RemoteRemuxRequest::Remux(request) = &mut wrong.operation.request else {
                    unreachable!()
                };
                request.source.expected.size += 1;
            }
        }
        rejects_frames(
            vec![
                event(RemoteRemuxEvent::Accepted(remux_operation())),
                event(RemoteRemuxEvent::Finished(Box::new(wrong))),
            ],
            true,
        )
        .await;
    }
    for field in 0..8 {
        let mut wrong = remux_operation();
        let RemoteRemuxRequest::Remux(request) = &mut wrong.request else {
            unreachable!()
        };
        if field == 7 {
            request.streams = vec![7];
        } else {
            super::super::wire_contracts::mutate_producer(&mut request.expected_producer, field);
        }
        rejects_frames(
            vec![
                event(RemoteRemuxEvent::Accepted(wrong)),
                event(RemoteRemuxEvent::Finished(Box::new(remux_finished()))),
            ],
            true,
        )
        .await;
    }
}

#[tokio::test]
async fn wire_result_kind_producer_and_tracks_cannot_be_substituted() {
    let mut wrong_probe = api::RemoteRemuxFinished::try_from(probe_finished()).unwrap();
    wrong_probe.outcome = Some(api::remote_remux_finished::Outcome::Ready(Box::new(
        ready().try_into().unwrap(),
    )));
    let mut wrong_remux = api::RemoteRemuxFinished::try_from(remux_finished()).unwrap();
    wrong_remux.outcome = Some(api::remote_remux_finished::Outcome::Probed(Box::new(
        probe_receipt().try_into().unwrap(),
    )));
    for (finished, remux) in [(wrong_probe, false), (wrong_remux, true)] {
        let operation = if remux {
            remux_operation()
        } else {
            probe_operation()
        };
        rejects_frames(
            vec![
                event(RemoteRemuxEvent::Accepted(operation)),
                Ok(api::RemoteRemuxEvent {
                    event: Some(api::remote_remux_event::Event::Finished(Box::new(finished))),
                    ..Default::default()
                }),
            ],
            remux,
        )
        .await;
    }
    for field in 0..4 {
        let mut receipt = ready();
        match field {
            0 => receipt.producer.artifact = "f".repeat(64),
            1 => receipt.streams = vec![7],
            2 => receipt.output_item_id = source().source_item_id,
            // Same hash with the unchanged 2048-byte output contradicts the 4096-byte source.
            _ => receipt.published_file.hash = source().expected.hash,
        }
        let mut terminal = api::RemoteRemuxFinished::try_from(remux_finished()).unwrap();
        terminal.outcome = Some(api::remote_remux_finished::Outcome::Ready(Box::new(
            receipt.try_into().unwrap(),
        )));
        rejects_frames(
            vec![
                event(RemoteRemuxEvent::Accepted(remux_operation())),
                Ok(api::RemoteRemuxEvent {
                    event: Some(api::remote_remux_event::Event::Finished(Box::new(terminal))),
                    ..Default::default()
                }),
            ],
            true,
        )
        .await;
    }
}

#[tokio::test]
async fn cancellation_mismatch_and_unknown_identity_are_not_cleanup_acknowledgements() {
    let mut script = Script::success();
    script.completion.operation.producer_node_id = "different-owner".into();
    let pair = Connected::new(script);
    assert_eq!(
        pair.remote
            .cancel_and_wait(probe_operation())
            .await
            .unwrap_err()
            .code,
        ErrorCode::DataLoss
    );
    let mut unknown = probe_operation();
    unknown.operation_id = "752d63f7-612f-4e3c-a97c-414aa7eb9d38".into();
    assert_eq!(
        pair.remote.cancel_and_wait(unknown).await.unwrap_err().code,
        ErrorCode::NotFound
    );
    pair.close().await;
}

#[tokio::test]
async fn real_connect_enforces_all_control_routes_and_oversized_event_frames() {
    for remux in [false, true] {
        let pair = Connected::new(Script::success());
        let (transport, config) = pair.client.connection().unwrap();
        let raw = api::RemoteRemuxClient::new(transport, config);
        let options = connectrpc::client::CallOptions::default()
            .with_timeout(std::time::Duration::from_secs(5));
        let mut oversized = api::VideoSourceRequest::try_from(source()).unwrap();
        oversized.workspace_id = "x".repeat(MAX_CONTROL_BYTES);
        let result = if remux {
            let mut request = api::RemuxRequest::try_from(request()).unwrap();
            request.source = Some(oversized).into();
            raw.remux_with_options(request, options).await
        } else {
            raw.probe_with_options(oversized, options).await
        };
        let error = match result {
            Err(error) => error,
            Ok(mut stream) => stream.message().await.unwrap_err(),
        };
        assert_eq!(error.code, ErrorCode::ResourceExhausted);
        assert_eq!(pair.script.calls.load(Ordering::SeqCst), 0);
        let mut oversized = api::RemoteRemuxOperation::try_from(probe_operation()).unwrap();
        oversized.producer_node_id = "x".repeat(MAX_CONTROL_BYTES);
        let result = raw
            .cancel_and_wait_with_options(
                oversized,
                connectrpc::client::CallOptions::default()
                    .with_timeout(std::time::Duration::from_secs(5)),
            )
            .await;
        let error = match result {
            Err(error) => error,
            Ok(_) => panic!("oversized cancellation was admitted"),
        };
        assert_eq!(error.code, ErrorCode::ResourceExhausted);
        assert_eq!(pair.script.cancels.load(Ordering::SeqCst), 0);
        pair.close().await;
    }
    let mut script = Script::success();
    let mut oversized =
        api::RemoteRemuxEvent::try_from(RemoteRemuxEvent::Accepted(probe_operation())).unwrap();
    let Some(api::remote_remux_event::Event::Accepted(value)) = &mut oversized.event else {
        unreachable!()
    };
    value.producer_node_id = "x".repeat(MAX_FRAME_BYTES);
    script.frames = vec![Ok(oversized)];
    let pair = Connected::new(script);
    let mut events = pair.remote.probe(source()).await.unwrap();
    assert_eq!(
        events.next().await.unwrap().unwrap_err().code,
        ErrorCode::ResourceExhausted
    );
    drop(events);
    pair.close().await;
}

#[tokio::test]
async fn equal_content_remux_keeps_original_finished_eof_and_control_identity() {
    let mut finished = remux_finished();
    let Ok(RemoteRemuxResult::Ready(receipt)) = &mut finished.outcome else {
        unreachable!()
    };
    let original = source();
    receipt.published_file.hash = original.expected.hash;
    receipt.published_file.size = original.expected.size;
    assert_ne!(receipt.output_item_id, original.source_item_id);
    let mut script = Script::remux_success();
    script.completion = finished.clone();
    script.frames = vec![
        event(RemoteRemuxEvent::Accepted(finished.operation.clone())),
        event(RemoteRemuxEvent::Finished(Box::new(finished.clone()))),
    ];
    let pair = Connected::new(script);
    let mut events = pair.remote.remux(request()).await.unwrap();
    assert_eq!(
        events.next().await.unwrap().unwrap(),
        RemoteRemuxEvent::Accepted(finished.operation.clone())
    );
    assert_eq!(
        events.next().await.unwrap().unwrap(),
        RemoteRemuxEvent::Finished(Box::new(finished.clone()))
    );
    assert!(events.next().await.is_none());
    assert_eq!(
        pair.remote
            .cancel_and_wait(finished.operation.clone())
            .await
            .unwrap(),
        finished
    );
    assert_eq!(
        *pair.script.requests.lock().unwrap(),
        vec![RemoteRemuxRequest::Remux(request())]
    );
    assert_eq!(pair.script.calls.load(Ordering::SeqCst), 1);
    assert_eq!(pair.script.cancels.load(Ordering::SeqCst), 1);
    drop(events);
    assert!(!pair.client.lifetime().is_cancelled());
    pair.close().await;
}
