#![cfg(all(unix, not(target_os = "tvos")))]
#[path = "media_subscriptions/reservation.rs"]
mod reservation;
#[path = "media_subscriptions/source_priority.rs"]
mod source_priority;
use futures::StreamExt;
use std::{
    process::Command,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};
use trove_ffi::MediaSeasonScope::{All, NewEpisodes, Off};
use trove_ffi::*;

fn assert_policy(
    row: &MediaSubscription,
    series: MediaSeasonScope,
    seasons: &[(u32, MediaSeasonScope)],
    can_check: bool,
) {
    assert_eq!(row.series, series);
    assert_eq!(row.seasons.len(), seasons.len());
    for (rule, (season, scope)) in row.seasons.iter().zip(seasons) {
        assert_eq!(rule.season, *season);
        assert_eq!(rule.scope, *scope);
    }
    assert_eq!(row.can_check, can_check);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn foreground_catalog_work_stays_off_the_swift_polling_stack() {
    let dir = tempfile::tempdir().unwrap();
    let library = TroveLibrary::initialize_local(
        dir.path().join("host").display().to_string(),
        "default".into(),
    )
    .await
    .unwrap();
    let browser = TroveMediaBrowser::new(library.clone());
    let app = TroveUiApp::from_library(library.clone(), "phone".into(), None).unwrap();
    let sidebar = app.clone();
    let runtime = tokio::runtime::Handle::current();
    let ui = browser.clone();
    // Poll from a foreign executor with the same stack budget as the iOS
    // cooperative worker that crashed while opening an empty library.
    std::thread::Builder::new()
        .stack_size(512 * 1024)
        .spawn(move || {
            runtime.block_on(async move {
                let feeds = ui.subscriptions();
                feeds.start_scheduler().await.unwrap();
                assert!(feeds.snapshot().scheduler_running);
                assert!(feeds.snapshot().subscriptions.is_empty());
                let views = sidebar.list_views_json().await.unwrap();
                let lists: serde_json::Value = serde_json::from_str(&views).unwrap();
                assert!(!lists["builtin"].as_array().unwrap().is_empty());
                let coordinator = sidebar.open_coordinator(None, None).await.unwrap();
                let panes = coordinator.reconcile_panes_json().await.unwrap();
                let panes: serde_json::Value = serde_json::from_str(&panes).unwrap();
                assert!(!panes["spawned_view_panes"].as_array().unwrap().is_empty());
                let _ = coordinator
                    .dispatch_workspace_json(
                        serde_json::to_string(&trove_ui::WorkspaceIntent::AddViewTab {
                            tab_id: "native-check".into(),
                            view_id: "native".into(),
                            title: "Native".into(),
                            layout: None,
                            select: true,
                        })
                        .unwrap(),
                    )
                    .await
                    .unwrap();
                let _ = coordinator.reconcile_panes_json().await.unwrap();
                assert!(coordinator.close().await.clean);
                ui.downloads().await.unwrap();
                ui.metadata_priority().await.unwrap();
                feeds.stop_scheduler().await.unwrap();
                assert!(!feeds.snapshot().scheduler_running);
            });
        })
        .unwrap()
        .join()
        .unwrap();
    browser.close().await;
    assert!(app.close().await.clean);
    assert!(library.close().await.media_drained);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pending_batch_allows_pane_retirement_before_binding_its_works() {
    let dir = tempfile::tempdir().unwrap();
    let library = TroveLibrary::initialize_local(
        dir.path().join("host").display().to_string(),
        "default".into(),
    )
    .await
    .unwrap();
    let app = TroveUiApp::from_library(library.clone(), "phone".into(), None).unwrap();
    let coordinator = app.open_coordinator(None, None).await.unwrap();
    let reconcile = || async {
        let summary = coordinator.reconcile_panes_json().await.unwrap();
        serde_json::from_str::<serde_json::Value>(&summary).unwrap()
    };
    let add_tab = |tab: &'static str, view: &'static str| {
        coordinator.dispatch_workspace_json(
            serde_json::json!({
                "kind": "add_view_tab", "tab_id": tab, "view_id": view,
                "title": view, "layout": "list", "select": true
            })
            .to_string(),
        )
    };
    reconcile().await;
    add_tab("outgoing", "native").await.unwrap();
    let previous = reconcile().await["spawned_view_panes"][0].clone();
    assert!(previous.is_string());
    add_tab("batch:run-1", "batch:run-1").await.unwrap();
    coordinator
        .dispatch_workspace_json(r#"{"kind":"close_tab","tab_id":"outgoing"}"#.into())
        .await
        .unwrap();
    let summary = reconcile().await;
    assert_eq!(summary["retired_view_panes"], serde_json::json!([previous]));
    let pane = summary["spawned_view_panes"][0]
        .as_str()
        .unwrap()
        .to_owned();
    let snapshot = |value: &str| serde_json::from_str::<serde_json::Value>(value).unwrap();
    let initial = snapshot(&coordinator.view_snapshot_json(pane.clone()).unwrap());
    assert_eq!(initial["view_id"], "batch:run-1");
    assert!(initial["batch_context"].is_null());
    assert_eq!(initial["rows"], serde_json::json!([]));
    let _ = coordinator
        .dispatch_view_json(
            pane.clone(),
            r#"{"kind":"request_page","direction":{"direction":"initial"}}"#.into(),
        )
        .await
        .unwrap();
    let after_page = snapshot(&coordinator.view_snapshot_json(pane.clone()).unwrap());
    assert_eq!(after_page["generation"], initial["generation"]);
    let work = "00000000-0000-4000-8000-000000000001";
    for run in ["other", "run-1"] {
        let _ = coordinator
            .dispatch_view_json(
                pane.clone(),
                serde_json::json!({
                    "kind": "set_batch_context",
                    "context": {"run_command_id": run, "work_ids": [work, work], "has_pending_sync": false}
                })
                .to_string(),
            )
            .await
            .unwrap();
        let bound = snapshot(&coordinator.view_snapshot_json(pane.clone()).unwrap());
        if run == "other" {
            assert!(bound["batch_context"].is_null());
            assert_eq!(bound["generation"], initial["generation"]);
        } else {
            assert_eq!(
                bound["batch_context"]["work_ids"],
                serde_json::json!([work])
            );
            assert_ne!(bound["generation"], initial["generation"]);
        }
    }
    assert!(coordinator.close().await.clean);
    assert!(app.close().await.clean);
    assert!(library.close().await.media_drained);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn local_grant_survives_reopen_without_network() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("host").display().to_string();
    let library = TroveLibrary::initialize_local(root.clone(), "personal".into())
        .await
        .unwrap();
    let ui = TroveSubscriptions::new(library.clone());
    let mut states = ui.states();
    assert!(
        states
            .next()
            .await
            .unwrap()
            .unwrap()
            .subscriptions
            .is_empty()
    );
    ui.restore().await.unwrap();
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/feed", server.local_addr().unwrap());
    for invalid in [
        format!("{url}?secret=x"),
        "http://example.invalid/feed".into(),
        "https://user:@example.invalid/".into(),
    ] {
        assert!(matches!(
            ui.approve_rss("Series".into(), invalid, MediaDownloadScope::All)
                .await,
            Err(LibraryError::InvalidInput)
        ));
    }
    let id = ui
        .approve_rss("Series".into(), url.clone(), MediaDownloadScope::All)
        .await
        .unwrap();
    let state = states.next().await.unwrap().unwrap();
    assert_eq!(state.subscriptions.len(), 1);
    assert_eq!(state.subscriptions[0].id, id);
    assert_policy(&state.subscriptions[0], All, &[], true);
    ui.set_scope(id.clone(), MediaDownloadScope::Paused)
        .await
        .unwrap();
    assert_eq!(
        ui.approve_rss("Series".into(), url, MediaDownloadScope::All)
            .await
            .unwrap(),
        id
    );
    let row = &ui.snapshot().subscriptions[0];
    assert_policy(row, Off, &[], false);
    assert!(row.selected.is_empty());
    drop(ui);
    assert!(library.close().await.first_error.is_none());
    drop(library);
    let library = TroveLibrary::open_existing(root, "personal".into(), LibraryLocation::Local)
        .await
        .unwrap();
    let ui = TroveSubscriptions::new(library.clone());
    ui.restore().await.unwrap();
    let row = &ui.snapshot().subscriptions[0];
    assert_policy(row, Off, &[], false);
    assert!(row.selected.is_empty());
    assert!(matches!(
        ui.refresh(id.clone()).await,
        Err(LibraryError::PermissionDenied | LibraryError::Unsupported)
    ));
    assert!(
        tokio::time::timeout(Duration::from_millis(50), server.accept())
            .await
            .is_err()
    );
    ui.set_scope(id, MediaDownloadScope::Season { number: 2 })
        .await
        .unwrap();
    let row = &ui.snapshot().subscriptions[0];
    assert_policy(row, Off, &[(2, All)], true);
    assert!(row.selected.is_empty());
    assert!(library.close().await.first_error.is_none());
    assert!(matches!(ui.restore().await, Err(LibraryError::Closed)));
    assert!(
        tokio::time::timeout(Duration::from_millis(50), server.accept())
            .await
            .is_err()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn episode_additions_survive_reopen_and_replacement_without_network() {
    fn selected(row: &MediaSubscription) -> Vec<(u32, u32)> {
        let mut episodes: Vec<_> = row.selected.iter().map(|e| (e.season, e.number)).collect();
        episodes.sort_unstable();
        episodes
    }

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("host").display().to_string();
    let library = TroveLibrary::initialize_local(root.clone(), "personal".into())
        .await
        .unwrap();
    let ui = TroveSubscriptions::new(library.clone());
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let id = ui
        .approve_rss(
            "Series".into(),
            format!("http://{}/feed", server.local_addr().unwrap()),
            MediaDownloadScope::Paused,
        )
        .await
        .unwrap();
    let first = MediaDownloadScope::Episodes {
        season: 1,
        numbers: vec![3, 5],
    };
    ui.add_episodes(id.clone(), 1, vec![3, 5]).await.unwrap();
    let row = &ui.snapshot().subscriptions[0];
    assert_policy(row, Off, &[], true);
    assert_eq!(selected(row), [(1, 3), (1, 5)]);
    assert!(!row.automatic);

    // Enable consent without starting the scheduler. An edit must revoke it.
    ui.set_automatic(id.clone(), true).await.unwrap();
    let mut states = ui.states();
    assert!(states.next().await.unwrap().unwrap().subscriptions[0].automatic);
    ui.add_episodes(id.clone(), 2, vec![3]).await.unwrap();
    let state = tokio::time::timeout(Duration::from_secs(5), states.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let row = &state.subscriptions[0];
    assert_policy(row, Off, &[], true);
    assert_eq!(selected(row), [(1, 3), (1, 5), (2, 3)]);
    assert!(!row.automatic);
    assert_eq!(row.next_poll_ms, None);
    drop(states);

    for (season, numbers) in [
        (0, vec![1]),
        (1000, vec![1]),
        (1, vec![]),
        (1, vec![0]),
        (1, vec![100_000]),
        (3, (1..=254).collect()),
    ] {
        assert!(matches!(
            ui.add_episodes(id.clone(), season, numbers).await,
            Err(LibraryError::InvalidInput)
        ));
    }
    drop(ui);
    assert!(library.close().await.first_error.is_none());
    drop(library);
    let library = TroveLibrary::open_existing(root, "personal".into(), LibraryLocation::Local)
        .await
        .unwrap();
    let ui = TroveSubscriptions::new(library.clone());
    ui.restore().await.unwrap();
    let row = &ui.snapshot().subscriptions[0];
    assert_eq!(row.id, id);
    assert_policy(row, Off, &[], true);
    assert_eq!(selected(row), [(1, 3), (1, 5), (2, 3)]);
    assert!(!row.automatic);

    // Replacing with the original scope must still clear later additions.
    ui.set_automatic(id.clone(), true).await.unwrap();
    ui.set_scope(id.clone(), first).await.unwrap();
    let row = &ui.snapshot().subscriptions[0];
    assert_policy(row, Off, &[], true);
    assert_eq!(selected(row), [(1, 3), (1, 5)]);
    assert!(!row.automatic);
    assert_eq!(row.next_poll_ms, None);

    let new_only = MediaDownloadScope::NewSeason { number: 1 };
    ui.set_scope(id.clone(), new_only).await.unwrap();
    assert!(ui.snapshot().subscriptions[0].selected.is_empty());
    ui.add_episodes(id, 2, (1..=256).collect()).await.unwrap();
    let row = &ui.snapshot().subscriptions[0];
    assert_policy(row, Off, &[(1, NewEpisodes)], true);
    assert_eq!(selected(row), (1..=256).map(|n| (2, n)).collect::<Vec<_>>());
    drop(ui);
    assert!(library.close().await.first_error.is_none());
    assert!(
        tokio::time::timeout(Duration::from_millis(50), server.accept())
            .await
            .is_err()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires local ffmpeg, ffprobe and 40 GiB free"]
async fn approved_loopback_feed_publishes_once() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("fixture.mp4");
    assert!(
        Command::new("ffmpeg")
            .args([
                "-loglevel",
                "error",
                "-f",
                "lavfi",
                "-i",
                "color=size=160x120:rate=10",
                "-t",
                "1",
                "-threads",
                "1",
                "-c:v",
                "mpeg4"
            ])
            .arg(&path)
            .status()
            .unwrap()
            .success()
    );
    let data = std::fs::read(path).unwrap();
    let expected = data.clone();
    let library = TroveLibrary::initialize_local(
        dir.path().join("host").display().to_string(),
        "personal".into(),
    )
    .await
    .unwrap();
    let ui = TroveSubscriptions::new(library.clone());
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let foreign = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let other = foreign.local_addr().unwrap();
    let origin = format!("http://{}", server.local_addr().unwrap());
    let id = ui
        .approve_rss(
            "Series".into(),
            format!("{origin}/feed"),
            MediaDownloadScope::Season { number: 2 },
        )
        .await
        .unwrap();
    let requests = Arc::new(AtomicUsize::new(0));
    let count = requests.clone();
    let ready = Arc::new(tokio::sync::Notify::new());
    let started = ready.clone();
    let mut serve = tokio::spawn(async move {
        let mut polls = 0;
        loop {
            let (mut stream, _) = server.accept().await.unwrap();
            let mut input = vec![];
            while !input.ends_with(b"\r\n\r\n") {
                input.push(stream.read_u8().await.unwrap());
                assert!(input.len() < 16384);
            }
            let request = String::from_utf8(input).unwrap().to_lowercase();
            let len = data.len();
            if request.starts_with("get /feed ") {
                polls += 1;
                if polls == 1 || polls == 6 {
                    started.notify_one();
                    assert!(stream.read_u8().await.is_err());
                    continue;
                }
                let base = if polls == 2 {
                    format!("http://{other}")
                } else {
                    origin.clone()
                };
                let mut rss = String::from("<rss><channel>");
                let mut entry = |guid: &str, title: &str| {
                    rss.push_str(&format!(r#"<item><title>{title}</title><guid>{guid}</guid><enclosure url="{base}/file" length="{len}" type="video/mp4"/></item>"#));
                };
                entry("a", "Series S01E01 [1080p]");
                if polls >= 7 {
                    entry("b", "[Group] Series S01E02 [1080p] [CHS]");
                    entry("c", "[Group] Series S01E03 [720p] [CHS]");
                    entry("d", "[Other] Series S01E04 [1080p] [CHS]");
                    entry("e", "[Group] Series S01E05 [1080p] [CHT]");
                    entry("f", "[Group] Series S02E01 [1080p] [CHS]");
                }
                rss.push_str("</channel></rss>");
                stream.write_all(format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{rss}",rss.len()).as_bytes()).await.unwrap();
                if polls == 8 {
                    break;
                }
            } else {
                assert!(request.starts_with("get /file "));
                count.fetch_add(1, Ordering::SeqCst);
                let range = request
                    .lines()
                    .find_map(|s| s.strip_prefix("range: bytes="))
                    .unwrap();
                let (a, b) = range.split_once('-').unwrap();
                let (a, b) = (a.parse::<usize>().unwrap(), b.parse::<usize>().unwrap());
                stream.write_all(format!("HTTP/1.1 206 Partial Content\r\nContent-Length: {}\r\nContent-Range: bytes {a}-{b}/{len}\r\nETag: \"stable\"\r\nConnection: close\r\n\r\n",b-a+1).as_bytes()).await.unwrap();
                stream.write_all(&data[a..=b]).await.unwrap();
            }
        }
    });
    let handle = ui.clone();
    let key = id.clone();
    let refresh = tokio::spawn(async move { handle.refresh(key).await });
    tokio::time::timeout(Duration::from_secs(10), ready.notified())
        .await
        .unwrap();
    assert_eq!(ui.snapshot().refreshing.as_ref(), Some(&id));
    assert!(matches!(
        ui.refresh(id.clone()).await,
        Err(LibraryError::Busy)
    ));
    ui.set_scope(id.clone(), MediaDownloadScope::Paused)
        .await
        .unwrap();
    assert!(matches!(
        refresh.await.unwrap(),
        Err(LibraryError::Cancelled)
    ));
    ui.set_scope(id.clone(), MediaDownloadScope::Season { number: 2 })
        .await
        .unwrap();
    assert!(matches!(
        ui.refresh(id.clone()).await,
        Err(LibraryError::PermissionDenied)
    ));
    assert!(
        tokio::time::timeout(Duration::from_millis(50), foreign.accept())
            .await
            .is_err()
    );
    assert_eq!(ui.refresh(id.clone()).await.unwrap().skipped, 1);
    assert_eq!(requests.load(Ordering::SeqCst), 0);
    ui.set_scope(id.clone(), MediaDownloadScope::All)
        .await
        .unwrap();
    let result = ui.refresh(id.clone()).await.unwrap();
    assert_eq!(result.failed, 0);
    assert_eq!(result.clip_ids.len(), 1);
    assert_eq!(ui.snapshot().last.unwrap().clip_ids, result.clip_ids);
    drop(ui);
    assert!(library.close().await.first_error.is_none());
    drop(library);
    let library = TroveLibrary::open_existing(
        dir.path().join("host").display().to_string(),
        "personal".into(),
        LibraryLocation::Local,
    )
    .await
    .unwrap();
    let ui = TroveSubscriptions::new(library.clone());
    ui.restore().await.unwrap();
    let row = &ui.snapshot().subscriptions[0];
    assert_policy(row, All, &[], true);
    assert!(row.selected.is_empty());
    assert_eq!(ui.refresh(id.clone()).await.unwrap().skipped, 1);
    assert_eq!(requests.load(Ordering::SeqCst), 2);
    assert!(!ui.snapshot().subscriptions[0].automatic);
    ui.start_scheduler().await.unwrap();
    ui.start_scheduler().await.unwrap();
    assert!(ui.snapshot().scheduler_running);
    assert!(
        tokio::time::timeout(Duration::from_millis(100), ready.notified())
            .await
            .is_err()
    );
    ui.set_automatic(id.clone(), true).await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), ready.notified())
        .await
        .unwrap();
    ui.set_scope(id.clone(), MediaDownloadScope::Paused)
        .await
        .unwrap();
    ui.stop_scheduler().await.unwrap();
    assert!(!ui.snapshot().scheduler_running);
    assert!(ui.snapshot().refreshing.is_none());
    ui.set_automatic(id.clone(), false).await.unwrap();
    ui.set_filters(id.clone(), Some(1080), Some("Group".into()), true)
        .await
        .unwrap();
    ui.set_scope(id.clone(), MediaDownloadScope::NewSeason { number: 1 })
        .await
        .unwrap();
    ui.set_automatic(id.clone(), true).await.unwrap();
    let mut events = ui.states();
    ui.start_scheduler().await.unwrap();
    let state = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let state = events.next().await.unwrap().unwrap();
            if state.refreshing.is_none() && state.last.as_ref().is_some_and(|r| r.discovered == 6)
            {
                break state;
            }
        }
    })
    .await
    .unwrap();
    let row = &state.subscriptions[0];
    assert!(row.automatic);
    assert_eq!(row.calendar.len(), 6);
    assert_eq!(row.calendar.iter().filter(|e| e.published).count(), 2);
    assert!(
        row.calendar
            .iter()
            .any(|e| e.season == 1 && e.number == 2 && e.published)
    );
    let due = row.next_poll_ms.unwrap();
    let result = state.last.unwrap();
    assert_eq!(result.clip_ids.len(), 1);
    assert_eq!(result.skipped, 5);
    ui.stop_scheduler().await.unwrap();
    drop(ui);
    assert!(library.close().await.first_error.is_none());
    drop(library);
    let library = TroveLibrary::open_existing(
        dir.path().join("host").display().to_string(),
        "personal".into(),
        LibraryLocation::Local,
    )
    .await
    .unwrap();
    let ui = TroveSubscriptions::new(library.clone());
    ui.start_scheduler().await.unwrap();
    let row = &ui.snapshot().subscriptions[0];
    assert_policy(row, Off, &[(1, NewEpisodes)], true);
    assert!(row.selected.is_empty());
    assert_eq!(row.next_poll_ms, Some(due));
    assert_eq!(row.height, Some(1080));
    assert_eq!(row.subtitle_group.as_deref(), Some("Group"));
    assert!(row.simplified_chinese);
    assert!(
        tokio::time::timeout(Duration::from_millis(100), &mut serve)
            .await
            .is_err()
    );
    ui.stop_scheduler().await.unwrap();
    assert_eq!(ui.refresh(id).await.unwrap().skipped, 6);
    assert_eq!(requests.load(Ordering::SeqCst), 4);
    serve.await.unwrap();

    // With the feed gone, open the newly scheduled episode through Downloads.
    let browser = TroveMediaBrowser::new(library.clone());
    browser.downloads().await.unwrap();
    assert_eq!(browser.snapshot().entries.len(), 2);
    let mut found = false;
    for index in 0..2 {
        let saved = browser
            .play(browser.snapshot().revision, index, "tablet".into())
            .await
            .unwrap();
        if saved.clip_id() == result.clip_ids[0] {
            assert!(saved.is_local());
            assert!(!found);
            found = true;
            let session = saved.media();
            let generation = session.snapshot().generation;
            let mut actual = vec![0; expected.len()];
            for (i, chunk) in actual.chunks_mut(256 << 10).enumerate() {
                session
                    .read_at(
                        generation,
                        (i * (256 << 10)) as u64,
                        chunk.len() as u32,
                        WorkPriority::Visible,
                    )
                    .unwrap()
                    .wait()
                    .await
                    .unwrap()
                    .copy_into(chunk)
                    .unwrap();
            }
            assert_eq!(actual, expected);
        }
        assert!(saved.media().close().await.unwrap().first_error.is_none());
    }
    assert!(found);
    browser.close().await;
    assert!(library.close().await.first_error.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn due_claim_uses_local_clock_freezes_baseline_and_survives_reopen() {
    use std::sync::atomic::AtomicI64;
    use trove_management::media_schedule::{
        Episode, LocalRss, MediaSchedule, RSS_INTERVAL_MS, RssScope,
    };
    use weft_core::CancellationToken;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("host").display().to_string();
    let library = TroveLibrary::initialize_local(root, "personal".into())
        .await
        .unwrap();
    let clock = Arc::new(AtomicI64::new(1000));
    let now = clock.clone();
    let store = library
        .native_host()
        .unwrap()
        .management()
        .store
        .clone()
        .with_clock(Arc::new(move || now.load(Ordering::SeqCst)));
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", server.local_addr().unwrap());
    let key = LocalRss::approve(
        &store,
        "personal",
        "Series".into(),
        format!("{base}/feed"),
        RssScope::NewEpisodes,
    )
    .await
    .unwrap();
    let s = MediaSchedule::open(&store, "personal", &key).await.unwrap();
    let stop = CancellationToken::new();
    let check = || s.refresh_due_rss(dir.path().to_owned(), dir.path().join("unused"), &stop);
    assert!(matches!(
        check().await,
        Err(trove_management::Error::Disabled)
    ));
    assert_eq!(RSS_INTERVAL_MS, 840_000);
    let responder = tokio::spawn(async move {
        for number in [7, 8] {
            let (mut stream, _) = server.accept().await.unwrap();
            let mut request = vec![];
            while !request.ends_with(b"\r\n\r\n") {
                request.push(stream.read_u8().await.unwrap());
                assert!(request.len() < 16384);
            }
            assert!(request.starts_with(b"GET /feed "));
            let date = if number == 7 {
                "invalid"
            } else {
                "Thu, 01 Jan 1970 00:01:00 +0000"
            };
            let body = format!(
                r#"<rss><channel><item><pubDate>{date}</pubDate><guid>{number}</guid><title>Series S01E0{number} [1080p]</title><enclosure type="video/mp4" length="512" url="{base}/episode"/></item></channel></rss>"#
            );
            stream
                .write_all(
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
        }
    });
    s.set_rss_automatic(true).await.unwrap();
    let (a, b) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(check(), check())
    })
    .await
    .unwrap();
    let (ok, rejected) = if a.is_ok() { (a, b) } else { (b, a) };
    assert_eq!(ok.unwrap().skipped, 1);
    assert!(matches!(rejected, Err(trove_management::Error::Disabled)));
    let prefs = s.preferences().await.unwrap().unwrap();
    assert!(!prefs.includes(Episode {
        season: 1,
        number: 7
    }));
    assert!(prefs.includes(Episode {
        season: 1,
        number: 8
    }));
    let due = LocalRss::list(&store, "personal").await.unwrap()[0].next_poll_ms;
    let deadline = 1_000 + RSS_INTERVAL_MS;
    assert_eq!(due, Some(deadline));
    clock.store(deadline - 1, Ordering::SeqCst);
    s.set_rss_automatic(true).await.unwrap();
    assert!(matches!(
        check().await,
        Err(trove_management::Error::Disabled)
    ));
    s.set_rss_filters(Some(720), None, false).await.unwrap();
    let reopened = MediaSchedule::open(&store, "personal", &key).await.unwrap();
    clock.store(deadline, Ordering::SeqCst);
    let wake = tokio::sync::Notify::new();
    let run = LocalRss::run(&store, "personal", &stop, &wake, |id| {
        assert_eq!(id, key);
        async {
            let report = reopened
                .refresh_due_rss(dir.path().into(), dir.path().join("unused"), &stop)
                .await
                .unwrap();
            assert_eq!(report.skipped, 1);
            stop.cancel();
        }
    });
    tokio::time::timeout(Duration::from_secs(10), run)
        .await
        .unwrap()
        .unwrap();
    responder.await.unwrap();
    let rows = LocalRss::list(&store, "personal").await.unwrap();
    assert_eq!(rows[0].next_poll_ms, Some(deadline + RSS_INTERVAL_MS));
    assert_eq!(rows[0].calendar.len(), 2);
    assert_eq!(rows[0].calendar[0].first_seen_ms, deadline);
    assert_eq!(rows[0].calendar[0].published_at_ms, Some(60_000));
    assert_eq!(rows[0].calendar[1].published_at_ms, None);
    assert_eq!(rows[0].calendar[0].episode.number, 8);
    drop((s, reopened, store));
    assert!(library.close().await.first_error.is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the native verifier to admit the HTTP request"]
async fn shutdown_drains_only_its_owner_and_rejects_new_work() {
    let dir = tempfile::tempdir().unwrap();
    let library = TroveLibrary::initialize_local(
        dir.path().join("host").display().to_string(),
        "personal".into(),
    )
    .await
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/feed", listener.local_addr().unwrap());
    for automatic in [false, true] {
        let ui = TroveSubscriptions::new(library.clone());
        let id = ui
            .approve_rss("Series".into(), url.clone(), MediaDownloadScope::All)
            .await
            .unwrap();
        let mut stream = ui.states();
        ui.set_automatic(id.clone(), automatic).await.unwrap();
        ui.start_scheduler().await.unwrap();
        let manual = if automatic {
            None
        } else {
            let handle = ui.clone();
            let key = id.clone();
            Some(tokio::spawn(async move { handle.refresh(key).await }))
        };
        let (mut stream_socket, _) =
            tokio::time::timeout(Duration::from_secs(10), listener.accept())
                .await
                .unwrap()
                .unwrap();
        let mut req = vec![];
        while !req.ends_with(b"\r\n\r\n") {
            req.push(stream_socket.read_u8().await.unwrap());
            assert!(req.len() < 16384);
        }
        let other = TroveSubscriptions::new(library.clone());
        other.shutdown().await.unwrap();
        if !automatic {
            ui.stop_scheduler().await.unwrap();
        }
        assert_eq!(ui.snapshot().refreshing, Some(id.clone()));
        tokio::time::timeout(Duration::from_secs(10), ui.shutdown())
            .await
            .unwrap()
            .unwrap();
        ui.shutdown().await.unwrap();
        if let Some(handle) = manual {
            assert!(matches!(
                handle.await.unwrap(),
                Err(LibraryError::Cancelled)
            ));
        }
        assert!(
            tokio::time::timeout(Duration::from_secs(3), stream_socket.read_u8())
                .await
                .unwrap()
                .is_err()
        );
        assert!(stream.next().await.is_none());
        assert!(ui.states().next().await.is_none());
        assert!(ui.snapshot().subscriptions.is_empty());
        assert!(matches!(ui.restore().await, Err(LibraryError::Closed)));
        assert!(matches!(
            ui.start_scheduler().await,
            Err(LibraryError::Closed)
        ));
        assert!(matches!(
            ui.set_automatic(id.clone(), true).await,
            Err(LibraryError::Closed)
        ));
        assert!(matches!(
            ui.set_season_rule(id.clone(), 1, Some(All)).await,
            Err(LibraryError::Closed)
        ));
        assert!(matches!(ui.refresh(id).await, Err(LibraryError::Closed)));
    }
    assert!(library.close().await.first_error.is_none());
}
