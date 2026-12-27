use super::*;
use std::time::Duration;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};
use weft_core::CancellationToken;

struct Feeds {
    listener: TcpListener,
    origin: String,
    length: usize,
}

impl Feeds {
    async fn open(f: &Fixture, length: usize) -> (Self, MediaSchedule, String, String) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let id =
            LocalRss::approve_imports(&f.store, "media", "Series".into(), format!("{origin}/a"))
                .await
                .unwrap();
        let s = MediaSchedule::open(&f.store, "media", &id).await.unwrap();
        let initial = s.rss_sources().await.unwrap();
        assert_eq!(initial.len(), 1);
        let a = initial[0].key.clone();
        s.edit_rss_source(
            vec![a.clone()],
            RssSourceEdit::Add {
                url: format!("{origin}/b"),
            },
        )
        .await
        .unwrap();
        let sources = s.rss_sources().await.unwrap();
        assert_eq!(sources.len(), 2);
        assert_eq!(sources[0].key, a);
        let b = sources[1].key.clone();
        assert_ne!(a, b);
        assert!(sources.iter().all(|source| source.origin == origin));
        assert!(matches!(
            s.refresh_rss_calendar(&CancellationToken::new()).await,
            Err(Error::Disabled)
        ));
        (
            Self {
                listener,
                origin,
                length,
            },
            s,
            a,
            b,
        )
    }

    fn item(&self, guid: &str, file: &str, height: u16) -> String {
        format!(
            r#"<item><guid>{guid}</guid><title>Series S01E01 [{height}p]</title><enclosure type="video/mp4" length="{}" url="{}/{file}.mp4"/></item>"#,
            self.length, self.origin
        )
    }

    async fn serve(&self, a: &str, b: &str, video: Option<&[u8]>, paths: &mut Vec<String>) {
        loop {
            self.serve_one(a, b, video, paths).await;
        }
    }
    async fn serve_one(&self, a: &str, b: &str, video: Option<&[u8]>, paths: &mut Vec<String>) {
        let (mut socket, _) = self.listener.accept().await.unwrap();
        let mut request = Vec::new();
        while !request.ends_with(b"\r\n\r\n") {
            assert!(request.len() < 16384);
            request.push(socket.read_u8().await.unwrap());
        }
        let request = String::from_utf8(request).unwrap();
        let mut words = request.split_whitespace();
        assert_eq!(words.next(), Some("GET"));
        let path = words.next().unwrap();
        paths.push(path.to_owned());
        if matches!(path, "/a.mp4" | "/b.mp4") {
            let bytes = video.expect("discovery must not probe media");
            let headers = request.to_ascii_lowercase();
            let (start, end) = headers
                .lines()
                .find_map(|l| l.strip_prefix("range: bytes="))
                .unwrap()
                .split_once('-')
                .unwrap();
            let (start, end) = (
                start.parse::<usize>().unwrap(),
                end.parse::<usize>().unwrap(),
            );
            let chunk = &bytes[start..=end];
            let header = format!(
                "HTTP/1.1 206 Partial Content\r\nContent-Length: {}\r\nContent-Range: bytes {start}-{end}/{}\r\nETag: \"b1\"\r\nConnection: close\r\n\r\n",
                chunk.len(),
                bytes.len()
            );
            socket.write_all(header.as_bytes()).await.unwrap();
            socket.write_all(chunk).await.unwrap();
        } else {
            let items = match path {
                "/a" if !a.is_empty() => a,
                "/b" => b,
                _ => panic!("unexpected request {path}"),
            };
            let body = format!("<rss><channel>{items}</channel></rss>");
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            socket.write_all(response.as_bytes()).await.unwrap();
        }
    }

    async fn discover(
        &self,
        f: &Fixture,
        s: &MediaSchedule,
        a: &str,
        b: &str,
    ) -> Vec<ImportCandidate> {
        let stop = CancellationToken::new();
        let mut paths = Vec::new();
        tokio::select! {
            result = s.refresh_rss_calendar(&stop) => result.unwrap(),
            () = self.serve(a, b, None, &mut paths) => unreachable!(),
            () = tokio::time::sleep(Duration::from_secs(10)) => panic!("calendar timeout"),
        }
        paths.sort();
        if a.is_empty() {
            assert_eq!(paths, ["/b"]);
        } else {
            assert_eq!(paths, ["/a", "/b"]);
        }
        assert!(s.pending().await.unwrap().is_empty());
        MediaSchedule::import_candidates(&f.store, "media")
            .await
            .unwrap()
    }
}

fn only_ticket(rows: Vec<ImportCandidate>) -> String {
    assert_eq!(rows.len(), 1, "{rows:?}");
    let row = rows.into_iter().next().unwrap();
    assert_eq!((row.season, row.number), (1, 1));
    assert_eq!(row.edition, "original");
    assert_eq!(row.state, ImportState::Available);
    row.ticket
}

#[tokio::test]
async fn manual_priority_applies_after_quality_and_rejects_ambiguous_enclosures() {
    let root = tempfile::tempdir().unwrap();
    let f = Fixture::open(&format!(
        "sqlite:{}",
        root.path().join("media.db").display()
    ))
    .await;
    let (feeds, s, a, b) = Feeds::open(&f, 8192).await;
    s.set_rss_filters(Some(1080), None, false).await.unwrap();
    s.set_rss_imports(true).await.unwrap();
    let first = feeds.item("shared", "a", 1080);
    let second = feeds.item("shared", "b", 1080);
    let changed = feeds.item("shared", "replacement", 1080);
    let ticket = only_ticket(feeds.discover(&f, &s, &first, &second).await);
    // Replacing only the losing enclosure must leave the selected ticket intact.
    assert_eq!(
        only_ticket(feeds.discover(&f, &s, &first, &changed).await),
        ticket
    );
    let low = feeds.item("shared", "a", 720);
    let selected = only_ticket(feeds.discover(&f, &s, &low, &second).await);
    assert_ne!(ticket, selected);
    assert!(matches!(
        s.request_episode(&ticket).await,
        Err(Error::Disabled)
    ));
    assert_ne!(
        only_ticket(feeds.discover(&f, &s, &low, &changed).await),
        selected
    );
    s.edit_rss_source(vec![a.clone(), b.clone()], RssSourceEdit::Remove { key: a })
        .await
        .unwrap();
    let sources = s.rss_sources().await.unwrap();
    assert_eq!(sources.len(), 1);
    assert_eq!(sources[0].key, b);
    s.set_rss_imports(true).await.unwrap();
    let valid = only_ticket(feeds.discover(&f, &s, "", &second).await);
    assert_eq!(
        s.request_episode(&valid).await.unwrap().state,
        ImportState::Pending
    );
    let conflict = format!("{second}{}", feeds.item("other", "other", 1080));
    assert!(feeds.discover(&f, &s, "", &conflict).await.is_empty());
    assert!(matches!(
        s.request_episode(&valid).await,
        Err(Error::Disabled)
    ));
    assert_eq!(MediaSchedule::queued_imports(&f.store).await.unwrap(), 0);
    drop(s);
    f.close().await;
}

#[tokio::test]
#[ignore = "requires ffmpeg and ffprobe on PATH and 40 GiB of free space"]
async fn preferring_another_feed_revokes_pending_ticket_and_publishes_only_its_enclosure() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let (_, bytes, _) = synthetic_mp4(root);
    let mut f = Fixture::open(&format!("sqlite:{}", root.join("media.db").display())).await;
    let cas = root.join("cas");
    f.owner
        .attach_files(weft_core::files::FileStore::open(&cas).unwrap())
        .unwrap();
    f.store.attach_host_operations(root.join("logs"), cas);
    let (feeds, s, a, b) = Feeds::open(&f, bytes.len()).await;
    let first = feeds.item("shared", "a", 1080);
    let second = feeds.item("shared", "b", 1080);
    s.set_rss_imports(true).await.unwrap();
    let old = only_ticket(feeds.discover(&f, &s, &first, &second).await);
    assert_eq!(
        s.request_episode(&old).await.unwrap().state,
        ImportState::Pending
    );
    assert_eq!(MediaSchedule::queued_imports(&f.store).await.unwrap(), 1);
    s.edit_rss_source(
        vec![a.clone(), b.clone()],
        RssSourceEdit::Prefer { key: b.clone() },
    )
    .await
    .unwrap();
    let order = s
        .rss_sources()
        .await
        .unwrap()
        .into_iter()
        .map(|source| source.key)
        .collect::<Vec<_>>();
    assert_eq!(order, [b, a]);
    assert_eq!(MediaSchedule::queued_imports(&f.store).await.unwrap(), 0);
    assert!(
        MediaSchedule::import_candidates(&f.store, "media")
            .await
            .unwrap()
            .is_empty()
    );
    let stop = CancellationToken::new();
    assert!(matches!(
        s.refresh_rss_calendar(&stop).await,
        Err(Error::Disabled)
    ));
    s.set_rss_imports(true).await.unwrap();
    let ticket = only_ticket(feeds.discover(&f, &s, &first, &second).await);
    assert_ne!(ticket, old);
    assert!(matches!(
        s.request_episode(&old).await,
        Err(Error::Disabled)
    ));
    let pending = s.request_episode(&ticket).await.unwrap();
    assert_eq!(pending.state, ImportState::Pending);
    let driver = MediaSchedule::open(&f.store, "media", &pending.subscription)
        .await
        .unwrap();
    let mut paths = Vec::new();
    let report = tokio::select! {
        result = Box::pin(driver.refresh_requested_rss(ticket.clone(), root.into(), VideoProbe::Portable, &stop)) => result.unwrap(),
        () = feeds.serve("", &second, Some(&bytes), &mut paths) => unreachable!(),
        () = tokio::time::sleep(Duration::from_secs(30)) => panic!("manual import timeout"),
    };
    assert_eq!(paths[0], "/b");
    assert!(
        paths.len() > 1 && paths[1..].iter().all(|path| path == "/b.mp4"),
        "{paths:?}"
    );
    let [Download::Published { file_id, clip_id }] = report.published.as_slice() else {
        panic!("expected exactly one publication")
    };
    assert_eq!(
        s.request_episode(&ticket).await.unwrap().state,
        ImportState::Published
    );
    assert_eq!(MediaSchedule::queued_imports(&f.store).await.unwrap(), 0);
    assert!(s.pending().await.unwrap().is_empty());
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
async fn removing_a_source_cancels_the_entire_prior_observation_even_after_reapproval() {
    let dir = tempfile::tempdir().unwrap();
    let f = Fixture::open(&format!(
        "sqlite:{}",
        dir.path().join("cancel.db").display()
    ))
    .await;
    let (feeds, s, a, b) = Feeds::open(&f, 8192).await;
    s.set_rss_imports(true).await.unwrap();
    let stop = CancellationToken::new();
    let work = async {
        let mut pending = Vec::new();
        for _ in 0..2 {
            let (mut socket, _) = feeds.listener.accept().await.unwrap();
            let mut req = Vec::new();
            while !req.ends_with(b"\r\n\r\n") {
                req.push(socket.read_u8().await.unwrap());
                assert!(req.len() < 16384);
            }
            assert!(req.starts_with(b"GET /a ") || req.starts_with(b"GET /b "));
            pending.push(socket);
        }
        s.edit_rss_source(vec![a.clone(), b], RssSourceEdit::Remove { key: a })
            .await
            .unwrap();
        s.set_rss_imports(true).await.unwrap();
        for mut socket in pending {
            assert!(socket.read_u8().await.is_err());
        }
    };
    let (result, ()) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(s.refresh_rss_calendar(&stop), work)
    })
    .await
    .unwrap();
    assert!(matches!(result, Err(Error::Disabled)));
    assert!(
        MediaSchedule::import_candidates(&f.store, "media")
            .await
            .unwrap()
            .is_empty()
    );
    assert!(s.pending().await.unwrap().is_empty());
    drop(s);
    f.close().await;
}

#[tokio::test]
#[ignore = "requires ffmpeg and ffprobe on PATH and 40 GiB of free space"]
async fn automatic_checks_use_the_same_priority_and_publish_each_edition_once() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let (_, bytes, _) = synthetic_mp4(root);
    let f = super::rss_receipt::open(root).await;
    let (feeds, s, a, b) = Feeds::open(&f, bytes.len()).await;
    s.edit_rss_source(
        vec![a.clone(), b.clone()],
        RssSourceEdit::Prefer { key: b.clone() },
    )
    .await
    .unwrap();
    s.set_rss_automatic(true).await.unwrap();
    let first = feeds.item("shared", "a", 1080);
    let second = feeds.item("shared", "b", 1080);
    for initial in [true, false] {
        if !initial {
            s.edit_rss_source(
                vec![b.clone(), a.clone()],
                RssSourceEdit::Prefer { key: a.clone() },
            )
            .await
            .unwrap();
            assert!(matches!(
                s.refresh_due_rss(root.into(), VideoProbe::Portable, &CancellationToken::new())
                    .await,
                Err(Error::Disabled)
            ));
            s.set_rss_automatic(true).await.unwrap();
        }
        let mut paths = Vec::new();
        let stop = CancellationToken::new();
        let report = tokio::select! {
            result=Box::pin(s.refresh_due_rss(root.into(),VideoProbe::Portable,&stop))=>result.unwrap(),
            ()=feeds.serve(&first,&second,Some(&bytes),&mut paths)=>unreachable!(),
            ()=tokio::time::sleep(Duration::from_secs(30))=>panic!("automatic import timeout"),
        };
        assert!(report.failed.is_empty(), "{report:?}");
        assert_eq!(report.discovered, 2);
        assert_eq!(report.published.len(), usize::from(initial));
        paths[..2].sort();
        assert_eq!(paths[..2], ["/a", "/b"]);
        if initial {
            assert!(
                paths.len() > 2 && paths[2..].iter().all(|path| path == "/b.mp4"),
                "{paths:?}"
            );
        } else {
            assert_eq!(paths.len(), 2);
        }
        assert!(s.pending().await.unwrap().is_empty());
    }
    drop(s);
    f.close().await;
}

#[tokio::test]
#[ignore = "requires ffmpeg and ffprobe on PATH and 40 GiB of free space"]
async fn each_feed_keeps_its_own_origin_even_when_both_are_approved() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let (_, bytes, _) = synthetic_mp4(root);
    let f = super::rss_receipt::open(root).await;
    let (left, s, a, b) = Feeds::open(&f, bytes.len()).await;
    s.edit_rss_source(vec![a.clone(), b.clone()], RssSourceEdit::Remove { key: b })
        .await
        .unwrap();
    let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let right = Feeds {
        origin: format!("http://{}", socket.local_addr().unwrap()),
        listener: socket,
        length: bytes.len(),
    };
    s.edit_rss_source(
        vec![a],
        RssSourceEdit::Add {
            url: format!("{}/b", right.origin),
        },
    )
    .await
    .unwrap();
    s.set_rss_filters(Some(1080), None, false).await.unwrap();
    let first = left.item("same", "a", 720);
    let second = right.item("same", "b", 1080);
    // Sharing the other grant's origin must not authorize a cross-feed link.
    s.set_rss_imports(true).await.unwrap();
    let stop = CancellationToken::new();
    let (mut from_left, mut from_right) = (vec![], vec![]);
    tokio::select! {
        result=s.refresh_rss_calendar(&stop)=>assert!(matches!(result, Err(Error::Disabled))),
        ()=async {
            right.serve_one("",&second,None,&mut from_right).await;
            left.serve(&second,"",None,&mut from_left).await;
        }=>unreachable!(),
        ()=tokio::time::sleep(Duration::from_secs(10))=>panic!("missing calendar result"),
    }
    assert_eq!(from_left, ["/a"]);
    assert_eq!(from_right, ["/b"]);
    assert!(
        MediaSchedule::import_candidates(&f.store, "media")
            .await
            .unwrap()
            .is_empty()
    );
    assert!(s.pending().await.unwrap().is_empty());
    // Let the lower-priority feed win after the quality filter. Its
    // enclosure may be read only from its own origin.
    s.set_rss_automatic(true).await.unwrap();
    let (mut from_left, mut from_right) = (vec![], vec![]);
    let report = tokio::select! {
        result=Box::pin(s.refresh_due_rss(root.into(),VideoProbe::Portable,&stop))=>result.unwrap(),
        ()=left.serve(&first,"",None,&mut from_left)=>unreachable!(),
        ()=right.serve("",&second,Some(&bytes),&mut from_right)=>unreachable!(),
        ()=tokio::time::sleep(Duration::from_secs(30))=>panic!("missing automatic publication"),
    };
    assert!(report.failed.is_empty(), "{report:?}");
    assert_eq!(report.discovered, 2);
    assert_eq!(report.published.len(), 1);
    assert_eq!(from_left, ["/a"]);
    assert_eq!(from_right[0], "/b");
    assert!(from_right.len() > 1 && from_right[1..].iter().all(|p| p == "/b.mp4"));
    assert!(s.pending().await.unwrap().is_empty());
    drop(s);
    f.close().await;
}

#[tokio::test]
async fn eighth_grant_is_retained_and_ninth_cannot_clear_a_manual_approval() {
    let root = tempfile::tempdir().unwrap();
    let f = Fixture::open(&format!(
        "sqlite:{}",
        root.path().join("media.db").display()
    ))
    .await;
    let (feeds, s, _, _) = Feeds::open(&f, 8192).await;
    for i in 2..8 {
        let keys = s
            .rss_sources()
            .await
            .unwrap()
            .into_iter()
            .map(|v| v.key)
            .collect::<Vec<_>>();
        assert_eq!(keys.len(), i);
        s.edit_rss_source(
            keys,
            RssSourceEdit::Add {
                url: format!("{}/feed-{i}", feeds.origin),
            },
        )
        .await
        .unwrap();
    }
    s.set_rss_imports(true).await.unwrap();
    let before = s.rss_sources().await.unwrap();
    assert_eq!(before.len(), 8);
    let keys = before.iter().map(|v| v.key.clone()).collect();
    assert!(matches!(
        s.edit_rss_source(
            keys,
            RssSourceEdit::Add {
                url: format!("{}/ninth", feeds.origin)
            }
        )
        .await,
        Err(Error::Capacity)
    ));
    let after = LocalRss::list(&f.store, "media").await.unwrap();
    assert_eq!(after.len(), 1);
    assert!(after[0].manual_imports);
    assert_eq!(after[0].feeds, before);
    assert!(
        tokio::time::timeout(Duration::from_millis(50), feeds.listener.accept())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn filter_relaxation_needs_a_fresh_priority_decision_before_manual_import() {
    let root = tempfile::tempdir().unwrap();
    let f = Fixture::open(&format!(
        "sqlite:{}",
        root.path().join("media.db").display()
    ))
    .await;
    let (feeds, s, _, _) = Feeds::open(&f, 8192).await;
    s.set_rss_filters(Some(1080), None, false).await.unwrap();
    s.set_rss_imports(true).await.unwrap();
    let low = feeds.item("one", "a", 720);
    let high = feeds.item("one", "b", 1080);
    let old = only_ticket(feeds.discover(&f, &s, &low, &high).await);
    s.set_rss_filters(None, None, false).await.unwrap();
    s.set_rss_imports(true).await.unwrap();
    assert!(s.request_episode(&old).await.is_err());
    let cached = MediaSchedule::import_candidates(&f.store, "media")
        .await
        .unwrap();
    assert!(
        cached.is_empty(),
        "filter changed but a lower-ranked cached candidate remained"
    );
    let fresh = only_ticket(feeds.discover(&f, &s, &low, &high).await);
    assert_ne!(fresh, old);
    assert_eq!(
        only_ticket(
            feeds
                .discover(&f, &s, &low, &feeds.item("two", "replacement", 1080))
                .await
        ),
        fresh
    );
    drop(s);
    f.close().await;
}

#[tokio::test]
#[ignore = "requires ffmpeg and 40 GiB free"]
async fn higher_priority_release_after_interruption_never_uses_the_losing_partial() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let (_, bytes, _) = synthetic_mp4(root);
    let f = super::rss_receipt::open(root).await;
    let (feeds, s, _, _) = Feeds::open(&f, bytes.len()).await;
    s.set_rss_filters(Some(1080), None, false).await.unwrap();
    s.set_rss_automatic(true).await.unwrap();
    let low = feeds.item("one", "a", 720);
    let high = feeds.item("one", "b", 1080);
    let stop = CancellationToken::new();
    let interrupted = async {
        let mut paths = Vec::new();
        for _ in 0..4 {
            feeds.serve_one(&low, &high, Some(&bytes), &mut paths).await;
        }
        assert_eq!(paths[2..], ["/b.mp4", "/b.mp4"]);
        let (mut socket, _) = feeds.listener.accept().await.unwrap();
        let mut request = vec![];
        while !request.ends_with(b"\r\n\r\n") {
            request.push(socket.read_u8().await.unwrap());
            assert!(request.len() < 16384)
        }
        let head = std::str::from_utf8(&request).unwrap().to_lowercase();
        assert!(head.contains("range: bytes=4194304-"));
        // The second range overlaps the first write. Wait on the same
        // admission gate as the writer before interrupting the request.
        let pending = s.pending().await.unwrap();
        let journal = root.join(format!("{}.chunks", pending[0].command));
        assert_eq!(
            journal.metadata().unwrap().len(),
            4 * 1024 * 1024 / weft_core::files::CHUNK_SIZE as u64 * 32
        );
        stop.cancel();
    };
    let _ = tokio::time::timeout(Duration::from_secs(25), async {
        tokio::join!(
            interrupted,
            Box::pin(s.refresh_due_rss(root.into(), VideoProbe::Portable, &stop))
        )
    })
    .await
    .unwrap();
    let pending = s.pending().await.unwrap();
    assert_eq!(pending.len(), 1);
    let path = root.join(format!("{}.part", pending[0].command));
    assert_eq!(path.metadata().unwrap().len(), 4 * 1024 * 1024);
    let id = LocalRss::list(&f.store, "media")
        .await
        .unwrap()
        .remove(0)
        .id;
    drop(s);
    f.close().await;
    let f = super::rss_receipt::open(root).await;
    let s = MediaSchedule::open(&f.store, "media", &id).await.unwrap();
    f.tick(2 * RSS_INTERVAL_MS);
    let best = feeds.item("one", "a", 1080);
    let mut paths = vec![];
    let stop = CancellationToken::new();
    let report = tokio::select! {
        result=Box::pin(s.refresh_due_rss(root.into(),VideoProbe::Portable,&stop))=>result.unwrap(),
        ()=feeds.serve(&best,&high,Some(&bytes),&mut paths)=>unreachable!(),
        ()=tokio::time::sleep(Duration::from_secs(25))=>panic!("replacement timed out")
    };
    assert!(report.failed.is_empty(), "{:?}", report.failed);
    assert_eq!(report.published.len(), 1);
    // The new origin starts at byte zero even if both servers return the same ETag.
    assert_eq!(paths[2..], ["/a.mp4", "/a.mp4", "/a.mp4"]);
    assert!(!path.exists() && !path.with_extension("chunks").exists());
    assert!(s.pending().await.unwrap().is_empty());
    drop(s);
    f.close().await;
}
