//! Production subscription admission, projection, cursor and Drop paths.
//! The fake transport only holds the two upstream senders.
use super::*;
use futures::FutureExt;
use trove_management::api::ProgressObservationStatus;
use weft_core::CancellationToken;

fn scope() -> Scope {
    Scope {
        namespace: "trove".into(),
        command: "job".into(),
        token: Some("test-grant".into()),
    }
}

fn open(sources: &Sources, scope: Scope, node: Option<&str>) -> (Reader, Updates) {
    let mut upstream = None;
    let reader = sources
        .join(scope, node.map(str::to_owned), |updates| {
            upstream = Some(updates);
            Ok(())
        })
        .unwrap();
    (reader, upstream.expect("expected an independent upstream"))
}

fn join(sources: &Sources, node: Option<&str>) -> Reader {
    sources
        .join(scope(), node.map(str::to_owned), |_| {
            panic!("duplicate RPC")
        })
        .unwrap()
}

fn frame(sequence: u64, completed: bool) -> JobProgress {
    JobProgress {
        namespace: "trove".into(),
        command_id: "job".into(),
        execution_node_id: "A".into(),
        sequence,
        bytes_done_total: sequence * 10,
        observation_status: if completed {
            ProgressObservationStatus::Completed
        } else {
            ProgressObservationStatus::Live
        }
        .into(),
        ..Default::default()
    }
}

#[tokio::test]
async fn one_pending_open_replays_the_latest_snapshot_and_keeps_activity_lifecycle_frames() {
    let sources = Sources::default();
    let (ffi, tx) = open(&sources, scope(), None);
    let mut progress = ffi.progress(CancellationToken::new());
    let mut slow = join(&sources, None).progress(CancellationToken::new());
    let mut activity = join(&sources, Some("A")).activity(CancellationToken::new());
    let mut hub = Hub::new(Observation::default());
    let metrics = Sink::default();
    let open =
        super::super::metrics::apply(&mut hub, Input::Send(Intent::Watch("job".into())), &metrics);
    let [Fact::Observe(sub)] = open.step.facts.as_slice() else {
        panic!("missing subscription")
    };
    let mut send = |sample| publish(&mut hub, sub, Some(Ok(Some(sample))), &metrics, &tx);
    send(frame(5, false));
    assert_eq!(progress.next().await.unwrap().unwrap().bytes_done_total, 50);
    assert_eq!(activity.next().await.unwrap().unwrap().sequence, 5);
    send(frame(6, false));
    send(frame(7, false));
    send(frame(3, false));
    assert_eq!(slow.next().await.unwrap().unwrap().sequence, 7);
    assert_eq!(progress.next().await.unwrap().unwrap().bytes_done_total, 70);
    let mut late = join(&sources, Some("A")).activity(CancellationToken::new());
    assert_eq!(late.next().await.unwrap().unwrap().bytes_done_total, 70);
    drop((progress, slow, activity));
    assert!(!tx.progress.is_closed());
    let mut library = join(&sources, None).progress(CancellationToken::new());
    assert_eq!(library.next().await.unwrap().unwrap().sequence, 7);
    send(frame(7, true));
    assert_eq!(
        late.next()
            .await
            .unwrap()
            .unwrap()
            .observation_status
            .as_known(),
        Some(ProgressObservationStatus::Completed)
    );
    assert!(library.next().now_or_never().is_none());
    drop(library);
    assert!(!tx.activity.is_closed());
    drop(late);
    assert!(tx.activity.is_closed() && tx.progress.is_closed());
}

#[tokio::test]
async fn direct_drop_reopen_and_unread_eof_keep_generations_independent() {
    let sources = Sources::default();
    let (first, first_tx) = open(&sources, scope(), Some("A"));
    let unpolled = first.activity(CancellationToken::new());
    let sibling = join(&sources, None).progress(CancellationToken::new());
    drop(unpolled);
    assert!(!first_tx.activity.is_closed());
    drop(sibling);
    assert!(first_tx.activity.is_closed());
    let (stopped, old_tx) = open(&sources, scope(), Some("A"));
    old_tx
        .activity
        .send_replace(Some(Ok(Arc::new(frame(99, false)))));
    drop(old_tx);
    let (current, current_tx) = open(&sources, scope(), Some("A"));
    drop(stopped);
    let mut stream = current.activity(CancellationToken::new());
    assert!(stream.next().now_or_never().is_none());
    current_tx
        .activity
        .send_replace(Some(Ok(Arc::new(frame(1, false)))));
    assert_eq!(stream.next().await.unwrap().unwrap().sequence, 1);
    let reader = join(&sources, Some("A"));
    drop(stream);
    assert!(!current_tx.activity.is_closed());
    drop(reader);
    assert!(current_tx.activity.is_closed());
}

#[test]
fn authority_command_node_namespace_and_owner_are_isolated_even_during_open() {
    let sources = Sources::default();
    assert!(matches!(
        sources.join(scope(), None, |_| Err(LibraryError::Busy)),
        Err(LibraryError::Busy)
    ));
    let (first, sender) = open(&sources, scope(), None);
    sender
        .activity
        .send_replace(Some(Ok(Arc::new(frame(7, false)))));
    let other_node = open(&sources, scope(), Some("B"));
    let activity = join(&sources, Some("A"));
    for key in [
        Scope {
            token: None,
            ..scope()
        },
        Scope {
            token: Some("different-grant".into()),
            ..scope()
        },
        Scope {
            namespace: "other".into(),
            ..scope()
        },
        Scope {
            command: "other".into(),
            ..scope()
        },
    ] {
        let (reader, independent) = open(&sources, key, Some("A"));
        drop(reader);
        assert!(independent.activity.is_closed());
    }
    let other_library = open(&Sources::default(), scope(), Some("A"));
    drop((other_library, other_node, first));
    assert!(!sender.activity.is_closed());
    drop(activity);
    assert!(sender.activity.is_closed());
}
