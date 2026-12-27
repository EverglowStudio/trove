#![cfg(all(unix, not(target_os = "tvos")))]

use std::time::Duration;
use tokio::net::TcpListener;
use trove_ffi::MediaSeasonScope::{All, NewEpisodes, Off};
use trove_ffi::{
    LibraryError, LibraryLocation, MediaDownloadScope as Scope, MediaSeasonScope,
    MediaSubscription, TroveLibrary, TroveSubscriptions,
};
use trove_management::media_schedule::{Episode, MediaSchedule};

fn assert_selection(
    row: &MediaSubscription,
    series: MediaSeasonScope,
    rules: &[(u32, MediaSeasonScope)],
    picks: &[(u32, u32)],
    can_check: bool,
) {
    assert_eq!(row.series, series);
    assert_eq!(row.seasons.len(), rules.len());
    for (rule, (season, scope)) in row.seasons.iter().zip(rules) {
        assert_eq!(rule.season, *season);
        assert_eq!(rule.scope, *scope);
    }
    let mut selected: Vec<_> = row.selected.iter().map(|e| (e.season, e.number)).collect();
    selected.sort_unstable();
    assert_eq!(selected, picks);
    assert_eq!(row.can_check, can_check);
    assert!(!row.automatic);
    assert_eq!(row.next_poll_ms, None);
}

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
    feeds
        .set_scope(id.clone(), selected(2, vec![1, 3, 99_999]))
        .await
        .unwrap();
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
    assert_selection(row, Off, &[], &[(2, 1), (2, 3), (2, 99_999)], true);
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
        match &scope {
            Scope::Episodes { season, numbers } => {
                let picks: Vec<_> = numbers.iter().map(|n| (*season, *n)).collect();
                assert_selection(row, Off, &[], &picks, true);
            }
            Scope::Season { number } => assert_selection(row, Off, &[(*number, All)], &[], true),
            Scope::Paused => assert_selection(row, Off, &[], &[], false),
            _ => unreachable!(),
        }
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn season_overrides_persist_until_reset_without_network() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("host").display().to_string();
    let library = TroveLibrary::initialize_local(root.clone(), "personal".into())
        .await
        .unwrap();
    let feeds = TroveSubscriptions::new(library.clone());
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let id = feeds
        .approve_rss(
            "Series".into(),
            format!("http://{}/feed", server.local_addr().unwrap()),
            Scope::Paused,
        )
        .await
        .unwrap();
    feeds
        .set_season_rule(id.clone(), 999, Some(All))
        .await
        .unwrap();
    assert_selection(
        &feeds.snapshot().subscriptions[0],
        Off,
        &[(999, All)],
        &[],
        true,
    );
    feeds.add_episodes(id.clone(), 1, vec![3]).await.unwrap();
    feeds.add_episodes(id.clone(), 2, vec![5]).await.unwrap();
    feeds.set_automatic(id.clone(), true).await.unwrap();
    for season in [0, 1000] {
        for scope in [Some(All), None] {
            assert!(matches!(
                feeds.set_season_rule(id.clone(), season, scope).await,
                Err(LibraryError::InvalidInput)
            ));
        }
    }
    feeds.restore().await.unwrap();
    assert!(feeds.snapshot().subscriptions[0].automatic);
    feeds
        .set_season_rule(id.clone(), 1, Some(NewEpisodes))
        .await
        .unwrap();
    let mixed = |row: &MediaSubscription| {
        assert_selection(row, Off, &[(1, NewEpisodes), (999, All)], &[(2, 5)], true);
    };
    mixed(&feeds.snapshot().subscriptions[0]);
    drop(feeds);
    assert!(library.close().await.first_error.is_none());
    drop(library);

    let library = TroveLibrary::open_existing(root, "personal".into(), LibraryLocation::Local)
        .await
        .unwrap();
    let feeds = TroveSubscriptions::new(library.clone());
    feeds.restore().await.unwrap();
    mixed(&feeds.snapshot().subscriptions[0]);
    let schedule = MediaSchedule::open(
        &library.native_host().unwrap().management().store,
        "personal",
        &id,
    )
    .await
    .unwrap();
    let episode = |season, number| Episode { season, number };
    let prefs = schedule.preferences().await.unwrap().unwrap();
    assert!(prefs.includes(episode(999, 7)));
    assert!(prefs.includes(episode(2, 5)));
    assert!(!prefs.includes(episode(2, 6)));
    assert!(!prefs.includes(episode(3, 1)));

    feeds.set_automatic(id.clone(), true).await.unwrap();
    feeds.set_season_rule(id.clone(), 999, None).await.unwrap();
    assert_selection(
        &feeds.snapshot().subscriptions[0],
        Off,
        &[(1, NewEpisodes)],
        &[(2, 5)],
        true,
    );
    let prefs = schedule.preferences().await.unwrap().unwrap();
    assert!(!prefs.includes(episode(999, 7)));
    assert!(prefs.includes(episode(2, 5)));

    feeds.set_automatic(id.clone(), true).await.unwrap();
    feeds.set_scope(id.clone(), Scope::All).await.unwrap();
    assert_selection(&feeds.snapshot().subscriptions[0], All, &[], &[], true);
    feeds.set_automatic(id.clone(), true).await.unwrap();
    feeds
        .set_season_rule(id.clone(), 2, Some(Off))
        .await
        .unwrap();
    assert_selection(
        &feeds.snapshot().subscriptions[0],
        All,
        &[(2, Off)],
        &[],
        true,
    );
    let prefs = schedule.preferences().await.unwrap().unwrap();
    assert!(!prefs.includes(episode(2, 5)));
    assert!(prefs.includes(episode(3, 1)));
    feeds.set_season_rule(id.clone(), 2, None).await.unwrap();
    assert_selection(&feeds.snapshot().subscriptions[0], All, &[], &[], true);
    assert!(
        schedule
            .preferences()
            .await
            .unwrap()
            .unwrap()
            .includes(episode(2, 5))
    );

    for (command, series, can_check) in [
        (Scope::All, All, true),
        (Scope::NewEpisodes, NewEpisodes, true),
        (Scope::Paused, Off, false),
    ] {
        feeds
            .set_season_rule(id.clone(), 1, Some(Off))
            .await
            .unwrap();
        feeds.add_episodes(id.clone(), 1, vec![4]).await.unwrap();
        let prefs = schedule.preferences().await.unwrap().unwrap();
        assert!(prefs.includes(episode(1, 4)));
        assert!(!prefs.includes(episode(1, 5)));
        feeds.set_automatic(id.clone(), true).await.unwrap();
        feeds.set_scope(id.clone(), command).await.unwrap();
        assert_selection(
            &feeds.snapshot().subscriptions[0],
            series,
            &[],
            &[],
            can_check,
        );
    }
    assert!(matches!(
        feeds.refresh(id).await,
        Err(LibraryError::PermissionDenied | LibraryError::Unsupported)
    ));
    drop(schedule);
    drop(feeds);
    assert!(library.close().await.first_error.is_none());
    assert!(
        tokio::time::timeout(Duration::from_millis(50), server.accept())
            .await
            .is_err()
    );
}
