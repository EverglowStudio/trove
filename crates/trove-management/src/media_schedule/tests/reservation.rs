use super::*;
use std::{path::Path, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};
use weft_core::CancellationToken;

async fn row(f: &Fixture) -> LocalRss {
    let mut rows = LocalRss::list(&f.store, "media").await.unwrap();
    assert_eq!(rows.len(), 1);
    rows.pop().unwrap()
}

async fn discover(f: &Fixture, listener: &TcpListener) -> MediaSchedule {
    let key = LocalRss::approve(
        &f.store,
        "media",
        "Series".into(),
        format!("http://{}/feed", listener.local_addr().unwrap()),
        RssScope::Season(1),
    )
    .await
    .unwrap();
    let s = MediaSchedule::open(&f.store, "media", &key).await.unwrap();
    assert!(s.reserve_rss_season(Some(2)).await.is_err());
    s.set_rss_imports(true).await.unwrap();
    super::editions::refresh(&s, listener, &[("", "previous")]).await;
    let rss = row(f).await;
    assert_eq!(rss.calendar.len(), 1);
    assert_eq!(rss.calendar[0].episode, episode(1, 2));
    s
}

#[tokio::test]
async fn reservation_requires_a_previous_season_and_fresh_consent() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let f = Fixture::open(&format!("sqlite:{}", root.join("media.db").display())).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let s = discover(&f, &listener).await;
    for invalid in [0, 1, 3, 1000] {
        assert!(s.reserve_rss_season(Some(invalid)).await.is_err());
    }
    let before = row(&f).await;
    assert!(before.manual_imports);
    assert_eq!(before.next_season, None);
    let ticket = MediaSchedule::import_candidates(&f.store, "media")
        .await
        .unwrap()
        .pop()
        .unwrap()
        .ticket;
    s.reserve_rss_season(Some(2)).await.unwrap();
    let reserved = row(&f).await;
    assert_eq!(reserved.next_season, Some(2));
    assert!(!reserved.manual_imports);
    assert_eq!(reserved.next_poll_ms, None);
    let stop = CancellationToken::new();
    assert!(matches!(
        s.refresh_rss_calendar(&stop).await,
        Err(Error::Disabled)
    ));
    s.set_rss_imports(true).await.unwrap();
    assert!(matches!(
        s.request_episode(&ticket).await,
        Err(Error::Disabled)
    ));
    s.reserve_rss_season(None).await.unwrap();
    let cancelled = row(&f).await;
    assert_eq!(cancelled.next_season, None);
    assert!(!cancelled.manual_imports);
    assert_eq!(cancelled.seasons, before.seasons);

    s.set_rss_automatic(true).await.unwrap();
    assert!(row(&f).await.next_poll_ms.is_some());
    s.reserve_rss_season(Some(2)).await.unwrap();
    assert_eq!(row(&f).await.next_poll_ms, None);
    assert!(matches!(
        Box::pin(s.refresh_due_rss(root.into(), VideoProbe::Portable, &stop)).await,
        Err(Error::Disabled)
    ));
    s.set_rss_season(2, Some(Scope::New)).await.unwrap();
    assert_eq!(row(&f).await.next_season, None);
    s.set_rss_season(2, None).await.unwrap();
    s.reserve_rss_season(Some(2)).await.unwrap();
    s.set_rss_scope(RssScope::Paused).await.unwrap();
    assert_eq!(row(&f).await.next_season, None);
    assert!(!row(&f).await.can_check);
    s.reserve_rss_season(Some(2)).await.unwrap();
    assert!(row(&f).await.can_check);
    s.set_rss_automatic(true).await.unwrap();
    s.reserve_rss_season(None).await.unwrap();
    let cancelled = row(&f).await;
    assert_eq!(cancelled.next_season, None);
    assert_eq!(cancelled.next_poll_ms, None);
    assert!(!cancelled.can_check);
    assert!(matches!(
        s.set_rss_automatic(true).await,
        Err(Error::Disabled)
    ));
    drop(s);
    f.close().await;
}

fn item(listener: &TcpListener, name: &str, title: &str, date: &str, length: usize) -> String {
    let addr = listener.local_addr().unwrap();
    format!(
        r#"<item><guid>{name}</guid><title>{title}</title><pubDate>{date}</pubDate><enclosure type="video/mp4" length="{length}" url="http://{addr}/{name}.mp4"/></item>"#
    )
}

async fn poll(
    f: &Fixture,
    s: &MediaSchedule,
    root: &Path,
    listener: &TcpListener,
    items: &str,
    video: Option<&[u8]>,
) -> RefreshReport {
    let due = row(f).await.next_poll_ms.unwrap();
    f.now.store(due, Ordering::SeqCst);
    let mut feeds = 0;
    let mut ranges = 0;
    let serve = async {
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                assert!(request.len() < 16384);
                request.push(socket.read_u8().await.unwrap());
            }
            let request = String::from_utf8(request).unwrap().to_ascii_lowercase();
            if request.starts_with("get /feed ") {
                feeds += 1;
                let body = format!("<rss><channel>{items}</channel></rss>");
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                socket.write_all(response.as_bytes()).await.unwrap();
                continue;
            }
            assert!(request.starts_with("get /premiere.mp4 "), "{request}");
            let bytes = video.expect("unexpected enclosure request");
            let (start, end) = request
                .lines()
                .find_map(|l| l.strip_prefix("range: bytes="))
                .unwrap()
                .split_once('-')
                .unwrap();
            let chunk = &bytes[start.parse::<usize>().unwrap()..=end.parse::<usize>().unwrap()];
            let header = format!(
                "HTTP/1.1 206 Partial Content\r\nContent-Length: {}\r\nContent-Range: bytes {start}-{end}/{}\r\nETag: \"premiere\"\r\nConnection: close\r\n\r\n",
                chunk.len(),
                bytes.len()
            );
            ranges += 1;
            socket.write_all(header.as_bytes()).await.unwrap();
            socket.write_all(chunk).await.unwrap();
        }
    };
    let stop = CancellationToken::new();
    let report = tokio::select! {
        result = Box::pin(s.refresh_due_rss(root.into(), VideoProbe::Portable, &stop)) => result.unwrap(),
        () = serve => unreachable!(),
        () = tokio::time::sleep(Duration::from_secs(30)) => panic!("RSS poll timed out"),
    };
    assert_eq!(feeds, 1);
    assert_eq!(ranges > 0, video.is_some());
    assert_eq!(report.discovered, items.matches("<item>").count());
    assert!(s.pending().await.unwrap().is_empty());
    assert!(row(f).await.next_poll_ms.unwrap() > due);
    report
}

const RELEASED: &str = "Thu, 01 Jan 1970 00:00:00 +0000";

#[tokio::test]
async fn off_series_polls_without_consuming_ineligible_or_ambiguous_releases() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let f = Fixture::open(&format!("sqlite:{}", root.join("media.db").display())).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let s = discover(&f, &listener).await;
    s.set_rss_scope(RssScope::Paused).await.unwrap();
    s.set_rss_filters(Some(1080), None, false).await.unwrap();
    s.reserve_rss_season(Some(2)).await.unwrap();
    s.set_rss_automatic(true).await.unwrap();
    let entry = |name, title| item(&listener, name, title, RELEASED, 8192);
    let title = "Series S02E01 [1080p]";
    for items in [
        entry("later", "Series S03E01 [1080p]"),
        entry("remake", "Series 2026 S02E01 [1080p]"),
        entry("special", "Series Special S02E01 [1080p]"),
        entry("low", "Series S02E01 [720p]"),
        item(
            &listener,
            "future",
            title,
            "Tue, 01 Jan 2030 00:00:00 +0000",
            8192,
        ),
        format!("{}{}", entry("first", title), entry("second", title)),
    ] {
        let report = Box::pin(poll(&f, &s, root, &listener, &items, None)).await;
        assert!(report.published.is_empty(), "{items}");
        let rss = row(&f).await;
        assert_eq!(rss.next_season, Some(2), "{items}");
        assert_eq!(rss.series, Scope::Off);
        assert!(rss.seasons.is_empty() && rss.selected.is_empty() && rss.can_check);
    }
    drop(s);
    f.close().await;
}

#[tokio::test]
#[ignore = "requires ffmpeg and ffprobe on PATH and 40 GiB of free space"]
async fn reopened_reservation_publishes_on_first_eligible_poll_once() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let (_, bytes, _) = synthetic_mp4(root);
    let db = format!("sqlite:{}", root.join("media.db").display());
    let f = Fixture::open(&db).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let s = discover(&f, &listener).await;
    s.set_rss_scope(RssScope::Episodes {
        season: 1,
        numbers: vec![2],
    })
    .await
    .unwrap();
    s.set_rss_season(4, Some(Scope::New)).await.unwrap();
    s.set_rss_filters(Some(1080), None, false).await.unwrap();
    s.reserve_rss_season(Some(2)).await.unwrap();
    let key = row(&f).await.id;
    drop(s);
    f.close().await;

    let mut f = Fixture::open(&db).await;
    let cas = root.join("cas");
    f.owner
        .attach_files(weft_core::files::FileStore::open(&cas).unwrap())
        .unwrap();
    f.store.attach_host_operations(root.join("logs"), cas);
    let s = MediaSchedule::open(&f.store, "media", &key).await.unwrap();
    let rss = row(&f).await;
    assert_eq!(rss.next_season, Some(2));
    assert_eq!(rss.next_poll_ms, None);
    assert!(!rss.manual_imports);
    assert_eq!(rss.selected, [episode(1, 2)]);
    assert_eq!(rss.seasons, [(4, Scope::New)]);
    s.set_rss_automatic(true).await.unwrap();
    let items = item(
        &listener,
        "premiere",
        "Series S02E01 [1080p]",
        RELEASED,
        bytes.len(),
    );
    let first = Box::pin(poll(&f, &s, root, &listener, &items, Some(&bytes))).await;
    assert!(first.failed.is_empty(), "{first:?}");
    let [Download::Published { file_id, clip_id }] = first.published.as_slice() else {
        panic!("expected a single publication: {first:?}")
    };
    let active = row(&f).await;
    assert_eq!(active.next_season, None);
    assert_eq!(active.series, Scope::Off);
    assert_eq!(active.selected, rss.selected);
    assert_eq!(active.seasons, [(2, Scope::All), (4, Scope::New)]);
    assert!(
        active
            .calendar
            .iter()
            .any(|r| r.episode == episode(2, 1) && r.published)
    );
    let replay = Box::pin(poll(&f, &s, root, &listener, &items, None)).await;
    assert!(
        replay.failed.is_empty() && replay.published.is_empty(),
        "{replay:?}"
    );
    let files = f
        .store
        .library("media")
        .unwrap()
        .media()
        .clip_files(clip_id)
        .await
        .unwrap();
    assert_eq!(files.len(), 1);
    assert_eq!(&files[0].item_id, file_id);
    assert!(files[0].local_ready);
    drop(s);
    f.close().await;
}

#[tokio::test]
async fn reserving_after_an_override_replaces_the_same_season_rule() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let f = Fixture::open(&format!("sqlite:{}", root.join("media.db").display())).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let s = discover(&f, &listener).await;
    s.set_rss_season(2, Some(Scope::Off)).await.unwrap();
    s.reserve_rss_season(Some(2)).await.unwrap();
    drop(s);
    f.close().await;
    let f = Fixture::open(&format!("sqlite:{}", root.join("media.db").display())).await;
    let rss = row(&f).await;
    assert_eq!(rss.next_season, Some(2));
    assert!(
        !rss.seasons.iter().any(|&(n, _)| n == 2),
        "conflicting season override survived reservation"
    );
    f.close().await;
}
