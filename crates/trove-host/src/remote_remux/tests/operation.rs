//! Gates exercise the real admission primitive, never fake media or Ready.
use super::*;
use trove_core::library::remux::{RemoteRemuxRequest, VideoSourceRequest};
use weft_core::items::ItemFile;

fn identity() -> RemoteRemuxOperation {
    RemoteRemuxOperation {
        producer_node_id: "remux-contract-node".into(),
        operation_id: uuid::Uuid::new_v4().to_string(),
        request: RemoteRemuxRequest::Probe(VideoSourceRequest {
            workspace_id: "remux-contract".into(),
            source_item_id: uuid::Uuid::new_v4().to_string(),
            expected: ItemFile {
                hash: "a".repeat(64),
                size: 100,
                media_type: "video/matroska".into(),
            },
        }),
    }
}

#[tokio::test]
async fn dropped_observers_do_not_cancel_and_busy_admission_does_not_queue() {
    let state = Arc::new(Mutex::new(State::default()));
    let id = identity();
    let (release, released) = tokio::sync::oneshot::channel();
    let run = admit(&state, id.clone(), |stop| async move {
        released.await.unwrap();
        assert!(!stop.is_cancelled());
        Err(failure(Code::NotReady))
    })
    .unwrap();
    assert!(run.wait().now_or_never().is_none());
    drop(run);
    assert!(
        !state
            .lock()
            .unwrap()
            .active
            .as_ref()
            .unwrap()
            .stop
            .is_cancelled()
    );
    assert_eq!(
        admit(&state, identity(), |_| async {
            panic!("rejected work must never execute")
        })
        .err()
        .unwrap()
        .primary,
        Code::Busy
    );
    release.send(()).unwrap();
    let observer = observe(&state, &id).unwrap();
    let first = observer.wait().await.unwrap_err();
    assert_eq!(first.primary, Code::NotReady);
    assert_eq!(observer.wait().await.unwrap_err(), first);
    assert_eq!(observer.cancel_and_wait().await.unwrap_err(), first);
    assert!(state.lock().unwrap().active.is_none());
    assert!(state.lock().unwrap().check_available().is_ok());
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
    let run = admit(&state, id.clone(), |stop| async move {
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
            1 => altered.operation_id = uuid::Uuid::new_v4().to_string(),
            2 => source.workspace_id.push('x'),
            3 => source.source_item_id = uuid::Uuid::new_v4().to_string(),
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
    assert_eq!(finish_close(&state, None).await.unwrap_err(), expected);
}

#[tokio::test]
async fn one_terminal_retained_without_observers_and_evicted_identity_is_not_ack() {
    let state = Arc::new(Mutex::new(State::default()));
    let first = admit(&state, identity(), |_| async {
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
    let second = admit(&state, identity(), |_| async {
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
    let first = admit(&state, identity(), |_| async {
        Err(failure(Code::VersionChanged))
    })
    .unwrap();
    first.wait().await.unwrap_err();
    let next = admit(&state, identity(), |_| async {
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
    assert_eq!(finish_close(&state, None).await.unwrap_err(), error);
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
    let run = admit(&state, id.clone(), |stop| async move {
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
