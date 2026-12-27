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
        LocalRss::import_candidates(&f.store, "media")
            .await
            .unwrap()
            .is_empty()
    );
    schedule.add_rss_episodes(1, vec![2]).await.unwrap();
    assert!(
        LocalRss::import_candidates(&f.store, "media")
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
