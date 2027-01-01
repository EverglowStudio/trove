use super::*;

#[tokio::test]
async fn cover_reservation_releases_once_on_either_side_of_dispatch() {
    let shared = Arc::new(Shared::new(ItemSpaceKey {
        app_id: "trove".into(),
        workspace_id: "cover-handoff".into(),
    }));
    let mut capacity = shared.lock().capacity_changed.subscribe();

    let (observer, queued) = QueuedCover::pair(shared.reserve().unwrap());
    drop(observer);
    assert_eq!(shared.lock().reserved, 0);
    assert!(queued.take().is_none());
    assert!(capacity.has_changed().unwrap());
    capacity.mark_unchanged();
    drop(queued);
    assert!(!capacity.has_changed().unwrap());

    // Shutdown must also retire a queued cover with a still-live observer.
    let (observer, queued) = QueuedCover::pair(shared.reserve().unwrap());
    drop(queued);
    assert_eq!(shared.lock().reserved, 0);
    assert!(capacity.has_changed().unwrap());
    capacity.mark_unchanged();
    drop(observer);
    assert!(!capacity.has_changed().unwrap());

    let (observer, queued) = QueuedCover::pair(shared.reserve().unwrap());
    let in_flight = queued.take().unwrap();
    drop(queued);
    drop(observer);
    assert_eq!(shared.lock().reserved, 1);
    assert!(!capacity.has_changed().unwrap());
    drop(in_flight);
    assert_eq!(shared.lock().reserved, 0);
    assert!(capacity.has_changed().unwrap());
    shared.jobs.owner.close().await.unwrap();
}
