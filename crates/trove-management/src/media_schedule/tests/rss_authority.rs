use super::*;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::{Duration, timeout},
};
use weft_core::CancellationToken;

async fn open(f: &Fixture) -> (MediaSchedule, TcpListener) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let key = LocalRss::approve(
        &f.store,
        "media",
        "Series".into(),
        format!("http://{}/feed", listener.local_addr().unwrap()),
        RssScope::Season(1),
    )
    .await
    .unwrap();
    (
        MediaSchedule::open(&f.store, "media", &key).await.unwrap(),
        listener,
    )
}

async fn read_request(l: &TcpListener) -> TcpStream {
    let mut socket = l.accept().await.unwrap().0;
    let mut head = Vec::new();
    while !head.ends_with(b"\r\n\r\n") {
        assert!(head.len() < 16384);
        head.push(socket.read_u8().await.unwrap());
    }
    assert!(head.starts_with(b"GET /feed "));
    socket
}

fn response(l: &TcpListener, season: u32, date: &str) -> String {
    let origin = l.local_addr().unwrap();
    let body = format!(
        r#"<rss><channel><item><guid>show</guid><title>Series S{season:02}E01 [1080p]</title>{date}<enclosure type="video/mp4" length="5000" url="http://{origin}/release.mp4"/></item></channel></rss>"#
    );
    format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
}

#[tokio::test]
async fn stale_scheduled_check_cannot_claim_new_picks_even_after_reapproval() {
    for reapprove in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let f = Fixture::open(&format!(
            "sqlite:{}",
            root.path().join("grant.db").display()
        ))
        .await;
        let (schedule, listener) = open(&f).await;
        let editing = MediaSchedule::open(
            &f.store,
            "media",
            &LocalRss::list(&f.store, "media").await.unwrap()[0].id,
        )
        .await
        .unwrap();
        schedule.set_rss_automatic(true).await.unwrap();
        let stop = CancellationToken::new();
        let poll = schedule.refresh_due_rss(root.path().into(), VideoProbe::Portable, &stop);
        let upstream = async {
            let mut socket = read_request(&listener).await;
            editing.add_rss_episodes(2, vec![1]).await.unwrap();
            if reapprove {
                editing.set_rss_automatic(true).await.unwrap();
            }
            let _ = socket
                .write_all(response(&listener, 2, "").as_bytes())
                .await;
            if let Ok(Ok((mut extra, _))) =
                timeout(Duration::from_millis(500), listener.accept()).await
            {
                let _ = extra
                    .write_all(
                        b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    )
                    .await;
                return true;
            }
            false
        };
        let (outcome, requested) = timeout(Duration::from_secs(7), async {
            tokio::join!(poll, upstream)
        })
        .await
        .unwrap();
        assert!(
            !requested,
            "a revoked poll probed the newly selected enclosure"
        );
        assert!(matches!(outcome, Err(Error::Disabled)));
        let rows = LocalRss::list(&f.store, "media").await.unwrap();
        assert_eq!(rows[0].next_poll_ms.is_some(), reapprove);
        assert_eq!(rows[0].selected, [episode(2, 1)]);
        assert!(rows[0].calendar.is_empty());
        assert!(schedule.pending().await.unwrap().is_empty());
        drop((editing, schedule));
        f.close().await;
    }
}

#[tokio::test]
async fn completed_empty_baseline_survives_editing_another_season() {
    let root = tempfile::tempdir().unwrap();
    let f = Fixture::open(&format!(
        "sqlite:{}",
        root.path().join("baseline.db").display()
    ))
    .await;
    let (s, l) = open(&f).await;
    s.set_rss_scope(RssScope::NewSeason(1)).await.unwrap();
    let stop = CancellationToken::new();
    for published in [false, true] {
        if published {
            s.add_rss_episodes(2, vec![3]).await.unwrap();
            f.tick(1_000);
        }
        s.set_rss_imports(true).await.unwrap();
        let response = response(&l, 1, "<pubDate>Thu, 01 Jan 1970 00:00:01 +0000</pubDate>");
        let reply = async {
            read_request(&l)
                .await
                .write_all(response.as_bytes())
                .await
                .unwrap();
        };
        let (result, ()) = timeout(Duration::from_secs(5), async {
            tokio::join!(s.refresh_rss_calendar(&stop), reply)
        })
        .await
        .unwrap();
        result.unwrap();
        let rows = LocalRss::list(&f.store, "media").await.unwrap();
        assert_eq!(rows[0].calendar[0].published_at_ms, Some(1000));
        let choices = MediaSchedule::import_candidates(&f.store, "media")
            .await
            .unwrap();
        assert_eq!(
            choices.len(),
            usize::from(published),
            "an observed empty baseline is final"
        );
    }
    assert!(
        s.preferences()
            .await
            .unwrap()
            .unwrap()
            .includes(episode(1, 1))
    );
    drop(s);
    f.close().await;
}

#[tokio::test]
async fn disabling_a_check_releases_its_enclosure_probe_before_the_http_timeout() {
    let root = tempfile::tempdir().unwrap();
    let f = Fixture::open(&format!(
        "sqlite:{}",
        root.path().join("probe.db").display()
    ))
    .await;
    let (s, l) = open(&f).await;
    s.set_rss_automatic(true).await.unwrap();
    let stop = CancellationToken::new();
    let poll = s.refresh_due_rss(root.path().into(), VideoProbe::Portable, &stop);
    let origin = async {
        read_request(&l)
            .await
            .write_all(response(&l, 1, "").as_bytes())
            .await
            .unwrap();
        let mut socket = l.accept().await.unwrap().0;
        let mut head = Vec::new();
        while !head.ends_with(b"\r\n\r\n") {
            assert!(head.len() < 16384);
            head.push(socket.read_u8().await.unwrap());
        }
        assert!(head.starts_with(b"GET /release.mp4 "));
        s.set_rss_automatic(false).await.unwrap();
        s.set_rss_automatic(true).await.unwrap();
        let mut byte = [0u8; 1];
        match socket.read(&mut byte).await {
            Ok(0) => (),
            Err(error) if error.kind() == std::io::ErrorKind::ConnectionReset => (),
            other => panic!("enclosure probe did not stop: {other:?}"),
        }
    };
    let (result, ()) = timeout(Duration::from_secs(5), async { tokio::join!(poll, origin) })
        .await
        .unwrap();
    assert!(matches!(result, Err(Error::Disabled)));
    assert!(s.pending().await.unwrap().is_empty());
    assert!(
        LocalRss::list(&f.store, "media").await.unwrap()[0]
            .next_poll_ms
            .is_some()
    );
    assert!(
        timeout(Duration::from_millis(100), l.accept())
            .await
            .is_err()
    );
    drop(s);
    f.close().await;
}
