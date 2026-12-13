use super::*;
use crate::remote_remux::operation;
use futures::StreamExt;
use std::sync::Mutex;
use trove_core::library::remux::{
    PreviewFailureCode as Code, RemoteRemuxOperation, RemoteRemuxRequest, VideoSourceRequest,
};
use weft_core::items::ItemFile;

#[tokio::test]
async fn dropped_wire_stream_signals_but_cannot_release_an_unjoined_operation() {
    let state = Arc::new(Mutex::new(operation::State::default()));
    let id = RemoteRemuxOperation {
        producer_node_id: "remux-node".into(),
        operation_id: uuid::Uuid::now_v7().to_string(),
        request: RemoteRemuxRequest::Probe(VideoSourceRequest {
            workspace_id: "remux".into(),
            source_item_id: uuid::Uuid::now_v7().to_string(),
            expected: ItemFile {
                hash: "a".repeat(64),
                size: 12,
                media_type: "video/mp4".into(),
            },
        }),
    };
    let (signal, signaled) = tokio::sync::oneshot::channel();
    let (release, released) = tokio::sync::oneshot::channel();
    let work = tokio_util::task::TaskTracker::new();
    let run = operation::admit(&state, id.clone(), Some(work.token()), |stop| async move {
        stop.cancelled().await;
        signal.send(()).unwrap();
        released.await.unwrap();
        Err(failure::failure(Code::Cancelled))
    })
    .unwrap();
    let mut stream = Box::pin(events(run));
    let accepted: RemoteRemuxEvent = stream.next().await.unwrap().unwrap().try_into().unwrap();
    assert_eq!(accepted, RemoteRemuxEvent::Accepted(id.clone()));
    drop(stream);
    signaled.await.unwrap();
    assert_eq!(work.len(), 1);
    assert!(state.lock().unwrap().check_available().is_ok());
    let observer = operation::observe(&state, &id).unwrap();
    release.send(()).unwrap();
    assert_eq!(
        observer.finished().await.outcome.unwrap_err().primary,
        Code::Cancelled
    );
    assert!(work.is_empty());
    assert!(state.lock().unwrap().check_available().is_ok());
}

#[tokio::test]
async fn too_many_causes_are_a_capacity_trailer_never_a_truncated_finished() {
    let state = Arc::new(Mutex::new(operation::State::default()));
    let id = RemoteRemuxOperation {
        producer_node_id: "remux-node".into(),
        operation_id: uuid::Uuid::now_v7().to_string(),
        request: RemoteRemuxRequest::Probe(VideoSourceRequest {
            workspace_id: "remux".into(),
            source_item_id: uuid::Uuid::now_v7().to_string(),
            expected: ItemFile {
                hash: "a".repeat(64),
                size: 12,
                media_type: "video/mp4".into(),
            },
        }),
    };
    let run = operation::admit(&state, id.clone(), None, |_| async {
        Err(trove_core::library::remux::PreviewFailure {
            primary: Code::Cancelled,
            cleanup: vec![Code::Host; 32],
        })
    })
    .unwrap();
    let observer = run.clone();
    let mut stream = Box::pin(events(run));
    assert!(stream.next().await.unwrap().is_ok());
    assert_eq!(
        stream.next().await.unwrap().unwrap_err().code,
        weft_core::ErrorCode::ResourceExhausted
    );
    assert_eq!(observer.wait().await.unwrap_err().cleanup.len(), 32);
    assert_eq!(
        operation::observe(&state, &id)
            .unwrap()
            .wait()
            .await
            .unwrap_err()
            .cleanup
            .len(),
        32
    );
}
