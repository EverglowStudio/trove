#![cfg(all(unix, not(target_os = "tvos")))]

use trove_ffi::{
    LibraryError, LibraryLocation, MediaDownloadScope as Scope, TroveLibrary, TroveSubscriptions,
};
use trove_management::media_schedule::{Episode, MediaSchedule};

fn selected(season: u32, numbers: Vec<u32>) -> Scope {
    Scope::Episodes { season, numbers }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn selected_episodes_survive_reopen_and_scope_changes_require_fresh_consent() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("host").display().to_string();
    let library = TroveLibrary::initialize_local(root.clone(), "personal".into())
        .await
        .unwrap();
    let feeds = TroveSubscriptions::new(library.clone());
    let id = feeds
        .approve_rss(
            "Series".into(),
            "https://example.invalid/feed".into(),
            Scope::Paused,
        )
        .await
        .unwrap();
    assert!(matches!(
        feeds.set_automatic(id.clone(), true).await,
        Err(LibraryError::PermissionDenied)
    ));
    let picks = selected(2, vec![1, 3, 99_999]);
    feeds.set_scope(id.clone(), picks.clone()).await.unwrap();
    for invalid in [
        selected(0, vec![1]),
        selected(1000, vec![1]),
        selected(1, vec![]),
        selected(1, vec![1, 0]),
        selected(1, vec![100_000]),
        selected(1, vec![3, 3]),
        selected(1, (1..=257).collect()),
    ] {
        assert!(matches!(
            feeds.set_scope(id.clone(), invalid).await,
            Err(LibraryError::InvalidInput)
        ));
    }
    drop(feeds);
    assert!(library.close().await.first_error.is_none());
    drop(library);

    let library = TroveLibrary::open_existing(root, "personal".into(), LibraryLocation::Local)
        .await
        .unwrap();
    let feeds = TroveSubscriptions::new(library.clone());
    feeds.restore().await.unwrap();
    let row = &feeds.snapshot().subscriptions[0];
    assert_eq!(row.scope, picks);
    assert!(!row.automatic);
    let schedule = MediaSchedule::open(
        &library.native_host().unwrap().management().store,
        "personal",
        &id,
    )
    .await
    .unwrap();
    let episode = |season, number| Episode { season, number };
    let prefs = schedule.preferences().await.unwrap().unwrap();
    assert!(prefs.includes(episode(2, 1)));
    assert!(prefs.includes(episode(2, 3)));
    assert!(prefs.includes(episode(2, 99_999)));
    assert!(!prefs.includes(episode(2, 2)));
    assert!(!prefs.includes(episode(1, 1)));

    for scope in [
        selected(2, vec![2]),
        Scope::Season { number: 1 },
        selected(999, (1..=256).collect()),
        Scope::Paused,
    ] {
        feeds.set_automatic(id.clone(), true).await.unwrap();
        assert!(feeds.snapshot().subscriptions[0].automatic);
        feeds.set_scope(id.clone(), scope.clone()).await.unwrap();
        let row = &feeds.snapshot().subscriptions[0];
        assert_eq!(row.scope, scope);
        assert!(!row.automatic);
        assert_eq!(row.next_poll_ms, None);
        let prefs = schedule.preferences().await.unwrap().unwrap();
        assert!(!prefs.includes(episode(2, 1)));
        assert_eq!(
            prefs.includes(episode(2, 2)),
            matches!(scope, Scope::Episodes { season: 2, .. })
        );
        assert_eq!(
            prefs.includes(episode(1, 1)),
            matches!(scope, Scope::Season { number: 1 })
        );
        assert_eq!(
            prefs.includes(episode(999, 256)),
            matches!(scope, Scope::Episodes { season: 999, .. })
        );
    }
    drop(schedule);
    drop(feeds);
    assert!(library.close().await.first_error.is_none());
}
