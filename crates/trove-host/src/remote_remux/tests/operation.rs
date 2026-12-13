//! Gates exercise the real admission primitive, never fake media or Ready.
use super::*;
use trove_core::library::remux::{RemoteRemuxRequest, VideoSourceRequest};
use weft_core::items::ItemFile;

fn identity() -> RemoteRemuxOperation {
    RemoteRemuxOperation {
        producer_node_id: "remux-contract-node".into(),
        operation_id: uuid::Uuid::now_v7().to_string(),
        request: RemoteRemuxRequest::Probe(VideoSourceRequest {
            workspace_id: "remux-contract".into(),
            source_item_id: uuid::Uuid::now_v7().to_string(),
            expected: ItemFile {
                hash: "a".repeat(64),
                size: 100,
                media_type: "video/matroska".into(),
            },
        }),
    }
}

#[tokio::test]
async fn dropped_observers_keep_the_worker_and_32_queued_commands_drain_in_order() {
    let state = Arc::new(Mutex::new(State::default()));
    let id = identity();
    let (release, released) = tokio::sync::oneshot::channel();
    let work = tokio_util::task::TaskTracker::new();
    let active = admit(&state, id.clone(), Some(work.token()), |stop| async move {
        released.await.unwrap();
        assert!(!stop.is_cancelled());
        Err(failure(Code::NotReady))
    })
    .unwrap();
    drop(active);
    let order = Arc::new(Mutex::new(Vec::new()));
    let mut queued = Vec::new();
    for index in 0..QUEUE_CAPACITY {
        let order = order.clone();
        queued.push(
            admit(
                &state,
                identity(),
                Some(work.token()),
                move |_| async move {
                    order.lock().unwrap().push(index);
                    Err(failure(Code::Cancelled))
                },
            )
            .unwrap(),
        );
    }
    assert!(order.lock().unwrap().is_empty());
    assert_eq!(
        admit(&state, identity(), Some(work.token()), |_| async {
            panic!("overflow ran")
        })
        .err()
        .unwrap()
        .primary,
        Code::Busy
    );
    assert_eq!(work.len(), QUEUE_CAPACITY + 1);
    let observer = observe(&state, &id).unwrap();
    release.send(()).unwrap();
    assert_eq!(observer.wait().await.unwrap_err().primary, Code::NotReady);
    for run in queued {
        assert_eq!(run.wait().await.unwrap_err().primary, Code::Cancelled);
    }
    assert_eq!(
        *order.lock().unwrap(),
        (0..QUEUE_CAPACITY).collect::<Vec<_>>()
    );
    assert!(state.lock().unwrap().active.is_empty());
    assert!(work.is_empty());
    println!(
        "REMUX_QUEUE pending={} accepted_consecutive=5 busy_before_capacity=0",
        QUEUE_CAPACITY
    );
}

#[tokio::test]
async fn exact_cancel_and_close_wait_for_completion_and_preserve_each_cleanup_cause() {
    let state = Arc::new(Mutex::new(State::default()));
    let id = identity();
    let (signaled, signal) = tokio::sync::oneshot::channel();
    let (reap, reaped) = tokio::sync::oneshot::channel();
    let expected = PreviewFailure {
        primary: Code::Cancelled,
        cleanup: vec![Code::Io, Code::Host, Code::Host],
    };
    let error = expected.clone();
    let run = admit(&state, id.clone(), None, |stop| async move {
        stop.cancelled().await;
        signaled.send(()).unwrap();
        reaped.await.unwrap();
        Err(error)
    })
    .unwrap();
    for field in 0..7 {
        let mut altered = id.clone();
        let RemoteRemuxRequest::Probe(source) = &mut altered.request else {
            unreachable!()
        };
        match field {
            0 => altered.producer_node_id.push('x'),
            1 => altered.operation_id = uuid::Uuid::now_v7().to_string(),
            2 => source.workspace_id.push('x'),
            3 => source.source_item_id = uuid::Uuid::now_v7().to_string(),
            4 => source.expected.hash = "b".repeat(64),
            5 => source.expected.size += 1,
            _ => source.expected.media_type = "video/mp4".into(),
        }
        assert_eq!(
            observe(&state, &altered).err().unwrap().code,
            weft_core::ErrorCode::NotFound
        );
    }
    let control = observe(&state, &id).unwrap();
    control.request_cancel();
    signal.await.unwrap();
    assert!(control.cancel_and_wait().now_or_never().is_none());
    let active = {
        let mut state = state.lock().unwrap();
        state.closing = true;
        state.work_for_close()
    };
    let joined = state.clone();
    let close = tokio::spawn(async move { finish_close(&joined, active).await });
    drop(run);
    assert!(!close.is_finished());
    assert_eq!(
        state.lock().unwrap().check_available().unwrap_err().primary,
        Code::Closed
    );
    reap.send(()).unwrap();
    assert_eq!(close.await.unwrap().unwrap_err(), expected);
    assert_eq!(control.wait().await.unwrap_err(), expected);
    assert_eq!(finish_close(&state, vec![]).await.unwrap_err(), expected);
}

#[tokio::test]
async fn one_terminal_retained_without_observers_and_evicted_identity_is_not_ack() {
    let state = Arc::new(Mutex::new(State::default()));
    let first = admit(&state, identity(), None, |_| async {
        Err(failure(Code::Cancelled))
    })
    .unwrap();
    let id = first.operation().clone();
    first.wait().await.unwrap_err();
    drop(first);
    assert_eq!(
        observe(&state, &id)
            .unwrap()
            .wait()
            .await
            .unwrap_err()
            .primary,
        Code::Cancelled
    );
    let second = admit(&state, identity(), None, |_| async {
        Err(failure(Code::Cancelled))
    })
    .unwrap();
    second.wait().await.unwrap_err();
    assert_eq!(
        observe(&state, &id).err().unwrap().code,
        weft_core::ErrorCode::NotFound
    );
    let work = state.lock().unwrap().work_for_close();
    assert!(finish_close(&state, work).await.is_ok());
}

#[tokio::test]
async fn later_cleanup_keeps_first_business_error_without_double_counting_join() {
    let state = Arc::new(Mutex::new(State::default()));
    let first = admit(&state, identity(), None, |_| async {
        Err(failure(Code::VersionChanged))
    })
    .unwrap();
    first.wait().await.unwrap_err();
    let next = admit(&state, identity(), None, |_| async {
        Err(PreviewFailure {
            primary: Code::Cancelled,
            cleanup: vec![Code::Io, Code::Host],
        })
    })
    .unwrap();
    next.wait().await.unwrap_err();
    let work = state.lock().unwrap().work_for_close();
    let error = finish_close(&state, work).await.unwrap_err();
    assert_eq!(error.primary, Code::VersionChanged);
    assert_eq!(error.cleanup, vec![Code::Cancelled, Code::Io, Code::Host]);
    assert_eq!(finish_close(&state, vec![]).await.unwrap_err(), error);
}

#[tokio::test]
async fn cancel_identity_includes_expected_producer_and_explicit_map() {
    use trove_core::library::remux::{
        RemuxRequest, ToolFingerprint, VideoProducer, VideoToolIdentity,
    };
    let mut id = identity();
    let RemoteRemuxRequest::Probe(source) = id.request else {
        unreachable!()
    };
    let tool = ToolFingerprint {
        version: "identity-contract".into(),
        executable_blake3: "b".repeat(64),
        version_output_blake3: "c".repeat(64),
    };
    id.request = RemoteRemuxRequest::Remux(RemuxRequest {
        source,
        expected_producer: VideoProducer {
            artifact: "d".repeat(64),
            tools: VideoToolIdentity {
                ffmpeg: tool.clone(),
                ffprobe: tool,
            },
        },
        streams: vec![17, 42],
    });
    let state = Arc::new(Mutex::new(State::default()));
    let run = admit(&state, id.clone(), None, |stop| async move {
        stop.cancelled().await;
        Err(failure(Code::Cancelled))
    })
    .unwrap();
    for field in 0..4 {
        let mut altered = id.clone();
        let RemoteRemuxRequest::Remux(request) = &mut altered.request else {
            unreachable!()
        };
        match field {
            0 => request.expected_producer.artifact = "e".repeat(64),
            1 => request.expected_producer.tools.ffmpeg.version.push('x'),
            2 => request.expected_producer.tools.ffprobe.executable_blake3 = "f".repeat(64),
            _ => request.streams = vec![17],
        }
        assert_eq!(
            observe(&state, &altered).err().unwrap().code,
            weft_core::ErrorCode::NotFound
        );
    }
    assert!(!run.work.stop.is_cancelled());
    assert_eq!(
        run.cancel_and_wait().await.unwrap_err().primary,
        Code::Cancelled
    );
}
