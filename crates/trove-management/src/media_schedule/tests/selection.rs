use super::*;

#[tokio::test]
async fn additional_picks_preserve_the_new_episode_baseline_and_prior_seasons() {
    let root = tempfile::tempdir().unwrap();
    let f = Fixture::open(&format!(
        "sqlite:{}",
        root.path().join("picks.db").display()
    ))
    .await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let key = LocalRss::approve(
        &f.store,
        "media",
        "Series".into(),
        format!("http://{}/feed", listener.local_addr().unwrap()),
        RssScope::NewSeason(1),
    )
    .await
    .unwrap();
    let schedule = MediaSchedule::open(&f.store, "media", &key).await.unwrap();
    schedule.add_rss_episodes(2, vec![3]).await.unwrap();
    let p = schedule.preferences().await.unwrap().unwrap();
    assert!(p.includes(episode(2, 3)));
    assert!(
        p.includes(episode(1, 3)),
        "selecting older episodes replaced the first season's new-only rule"
    );
    schedule.set_rss_imports(true).await.unwrap();
    super::editions::refresh(&schedule, &listener, &[("", "first")]).await;
    let p = schedule.preferences().await.unwrap().unwrap();
    assert!(!p.includes(episode(1, 2)));
    assert!(p.includes(episode(1, 3)));
    assert!(p.includes(episode(2, 3)));
    assert!(!p.includes(episode(2, 4)));
    assert!(schedule.pending().await.unwrap().is_empty());
    assert!(
        MediaSchedule::import_candidates(&f.store, "media")
            .await
            .unwrap()
            .is_empty()
    );
    schedule.add_rss_episodes(1, vec![2]).await.unwrap();
    assert!(
        MediaSchedule::import_candidates(&f.store, "media")
            .await
            .unwrap()
            .is_empty()
    );
    let prefs = schedule.preferences().await.unwrap().unwrap();
    assert!(prefs.includes(episode(1, 2)) && prefs.includes(episode(2, 3)));
    assert!(!prefs.includes(episode(1, 1)));
    schedule.set_rss_automatic(true).await.unwrap();
    assert!(schedule.add_rss_episodes(3, vec![1, 1]).await.is_err());
    assert!(
        schedule
            .add_rss_episodes(3, (1..=255).collect())
            .await
            .is_err()
    );
    assert!(
        LocalRss::list(&f.store, "media").await.unwrap()[0]
            .next_poll_ms
            .is_some()
    );
    schedule.add_rss_episodes(3, vec![1]).await.unwrap();
    let rows = LocalRss::list(&f.store, "media").await.unwrap();
    assert_eq!(
        rows[0].selected,
        vec![episode(1, 2), episode(2, 3), episode(3, 1)]
    );
    assert_eq!(rows[0].next_poll_ms, None);
    schedule
        .set_rss_scope(RssScope::NewSeason(1))
        .await
        .unwrap();
    let p = schedule.preferences().await.unwrap().unwrap();
    assert!(!p.includes(episode(1, 2)) && p.includes(episode(1, 3)));
    assert!(!p.includes(episode(2, 3)) && !p.includes(episode(3, 1)));
    assert!(
        LocalRss::list(&f.store, "media").await.unwrap()[0]
            .selected
            .is_empty()
    );
    drop(schedule);
    f.close().await;
}

#[tokio::test]
async fn changing_one_season_preserves_new_watermarks_and_other_explicit_picks() {
    let temp = tempfile::tempdir().unwrap();
    let f = Fixture::open(&format!(
        "sqlite:{}",
        temp.path().join("seasons.db").display()
    ))
    .await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let key = LocalRss::approve(
        &f.store,
        "media",
        "Series".into(),
        format!("http://{}/feed", listener.local_addr().unwrap()),
        RssScope::NewEpisodes,
    )
    .await
    .unwrap();
    let s = MediaSchedule::open(&f.store, "media", &key).await.unwrap();
    s.add_rss_episodes(1, vec![1]).await.unwrap();
    s.add_rss_episodes(2, vec![4]).await.unwrap();
    s.set_rss_automatic(true).await.unwrap();
    s.set_rss_season(2, Some(Scope::All)).await.unwrap();
    let p = s.preferences().await.unwrap().unwrap();
    assert!(p.includes(episode(1, 1)) && p.includes(episode(1, 3)));
    assert!(p.includes(episode(2, 5)));
    let row = LocalRss::list(&f.store, "media")
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(row.next_poll_ms, None);
    assert_eq!(row.selected, vec![episode(1, 1)]);
    s.set_rss_imports(true).await.unwrap();
    super::editions::refresh(&s, &listener, &[("", "origin")]).await;
    let p = s.preferences().await.unwrap().unwrap();
    assert!(p.includes(episode(1, 1)));
    assert!(!p.includes(episode(1, 2)));
    assert!(p.includes(episode(1, 3)) && p.includes(episode(2, 5)));
    assert!(s.pending().await.unwrap().is_empty());
    drop(s);
    f.close().await;
}
