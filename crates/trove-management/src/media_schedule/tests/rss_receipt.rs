use super::*;
use std::path::Path;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use weft_core::CancellationToken;

pub(super) async fn open(root: &Path) -> Fixture {
    let mut f = Fixture::open(&format!("sqlite:{}", root.join("media.db").display())).await;
    let cas = root.join("cas");
    f.owner
        .attach_files(weft_core::files::FileStore::open(&cas).unwrap())
        .unwrap();
    f.store.attach_host_operations(root.join("logs"), cas);
    f
}

#[tokio::test]
#[ignore = "requires ffmpeg and ffprobe on PATH and 40 GiB of free space"]
async fn rss_manual_receipt_survives_calendar_and_restart() {
    Box::pin(manual_submission(false, false)).await;
}

#[tokio::test]
#[ignore = "requires ffmpeg and ffprobe on PATH and 40 GiB of free space"]
async fn rss_manual_interrupted_marker_leaves_drain_after_restart() {
    Box::pin(manual_submission(true, false)).await;
}

#[tokio::test]
#[ignore = "requires ffmpeg and 40 GiB free"]
async fn disabling_manual_consent_keeps_the_interrupted_command_until_reconciliation() {
    Box::pin(manual_submission(true, true)).await;
}

async fn manual_submission(interrupted: bool, revoke: bool) {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let (_, bytes, _) = synthetic_mp4(root);
    let length = bytes.len();
    let hash = blake3::hash(&bytes).to_hex().to_string();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let entry = format!(
        r#"<item><guid>a</guid><title>Series S01E01 [1080p]</title><enclosure type="video/mp4" length="{length}" url="{origin}/a.mp4"/></item>"#
    );
    let alternate = entry.replace(">a<", ">b<").replace("/a.mp4", "/b.mp4");
    let server = tokio::spawn(async move {
        let newer = (2..=257)
            .map(|n| {
                entry
                    .replace("E01", &format!("E{n:02}"))
                    .replace(">a<", &format!(">{n}<"))
            })
            .collect::<String>();
        let mut feeds = [
            entry.clone(),
            entry.clone(),
            format!("{entry}{alternate}"),
            alternate,
            newer,
        ]
        .into_iter();
        let mut ranges = 0;
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = vec![];
            while !request.ends_with(b"\r\n\r\n") {
                request.push(socket.read_u8().await.unwrap());
            }
            let request = String::from_utf8(request).unwrap().to_ascii_lowercase();
            if request.starts_with("get /feed ") {
                let items = feeds.next().unwrap();
                let body = format!("<rss><channel>{items}</channel></rss>");
                socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).as_bytes()).await.unwrap();
                if feeds.len() == 0 {
                    assert_eq!(ranges, 3);
                    return;
                }
            } else {
                assert!(request.starts_with("get /a.mp4 "));
                ranges += 1;
                let (start, end) = request
                    .lines()
                    .find_map(|l| l.strip_prefix("range: bytes="))
                    .unwrap()
                    .split_once('-')
                    .unwrap();
                let (start, end) = (
                    start.parse::<usize>().unwrap(),
                    end.parse::<usize>().unwrap(),
                );
                socket.write_all(format!("HTTP/1.1 206 Partial Content\r\nContent-Length: {}\r\nContent-Range: bytes {start}-{end}/{length}\r\nETag: \"r1\"\r\nConnection: close\r\n\r\n",end-start+1).as_bytes()).await.unwrap();
                socket.write_all(&bytes[start..=end]).await.unwrap();
                if interrupted && ranges == 3 {
                    return;
                }
            }
        }
    });
    let f = open(root).await;
    let key =
        LocalRss::approve_imports(&f.store, "media", "Series".into(), format!("{origin}/feed"))
            .await
            .unwrap();
    let schedule = MediaSchedule::open(&f.store, "media", &key).await.unwrap();
    let stop = CancellationToken::new();
    schedule.refresh_rss_calendar(&stop).await.unwrap();
    let ticket = MediaSchedule::import_candidates(&f.store, "media")
        .await
        .unwrap()
        .pop()
        .unwrap()
        .ticket;
    schedule.request_episode(&ticket).await.unwrap();
    let mut driver = MediaSchedule::open(&f.store, "media", &key).await.unwrap();
    let held = Arc::new(std::sync::OnceLock::new());
    // Cancellation becomes visible as the marker transaction returns. A
    // process interruption instead leaves only that transaction on disk.
    driver.after_import_marker = if interrupted {
        Some(|_| Err(Error::Closed))
    } else {
        Some(|stop| {
            stop.cancel();
            Ok(())
        })
    };
    driver.hold_blob_after_commit = Some(held.clone());
    assert!(
        Box::pin(driver.refresh_requested_rss(
            ticket.clone(),
            root.into(),
            VideoProbe::Portable,
            &stop
        ))
        .await
        .is_err()
    );
    let claim = schedule.pending().await.unwrap().pop().unwrap();
    let part = root.join(format!("{}.part", claim.command));
    let journal = part.with_extension("chunks");
    assert!(journal.exists());
    assert!(part.metadata().unwrap().permissions().readonly());
    // Recovery must not reopen a sealed CAS alias for append.
    let sealed = held
        .get()
        .map(|p| p.with_extension("held"))
        .unwrap_or_else(|| f.owner.files().unwrap().store().ready_path(&hash).unwrap());
    #[cfg(not(any(target_os = "android", target_env = "ohos")))]
    {
        use std::os::unix::fs::MetadataExt;
        assert_eq!(
            part.metadata().unwrap().ino(),
            sealed.metadata().unwrap().ino()
        );
    }
    assert_eq!(std::fs::read(&sealed).unwrap().len(), length);
    assert_eq!(
        schedule.request_episode(&ticket).await.unwrap().state,
        ImportState::Pending
    );
    assert!(matches!(
        schedule.set_rss_scope(RssScope::Paused).await,
        Err(Error::Conflict)
    ));
    assert_eq!(MediaSchedule::queued_imports(&f.store).await.unwrap(), 1);
    if revoke {
        schedule.set_rss_imports(false).await.unwrap();
        assert!(schedule.request_episode(&ticket).await.is_err());
        assert!(
            matches!(schedule.set_rss_automatic(true).await, Err(Error::Conflict)),
            "automatic checks admitted before marker settlement"
        );
        assert_eq!(MediaSchedule::queued_imports(&f.store).await.unwrap(), 1);
    }
    if interrupted {
        server.await.unwrap();
        drop(schedule);
        f.close().await;
        let f = open(root).await;
        let schedule = MediaSchedule::open(&f.store, "media", &key).await.unwrap();
        let driver = MediaSchedule::open(&f.store, "media", &key).await.unwrap();
        assert!(matches!(
            Box::pin(driver.refresh_requested_rss(
                ticket.clone(),
                root.into(),
                VideoProbe::Portable,
                &stop
            ))
            .await,
            Err(Error::Conflict)
        ));
        if revoke {
            assert!(schedule.request_episode(&ticket).await.is_err());
            schedule.set_rss_automatic(true).await.unwrap();
        } else {
            assert_eq!(
                schedule.request_episode(&ticket).await.unwrap().state,
                ImportState::Failed
            );
        }
        assert_eq!(MediaSchedule::queued_imports(&f.store).await.unwrap(), 0);
        assert!(schedule.pending().await.unwrap().is_empty());
        assert!(!part.exists());
        assert!(!journal.exists());
        drop(schedule);
        f.close().await;
        return;
    }
    assert!(
        held.get().is_some(),
        "cancellation stranded the marker before apply_intent"
    );
    for _ in 0..3 {
        schedule.refresh_rss_calendar(&stop).await.unwrap();
        assert_eq!(
            schedule.request_episode(&ticket).await.unwrap().state,
            ImportState::Pending
        );
    }
    server.await.unwrap();
    let rows = MediaSchedule::import_candidates(&f.store, "media")
        .await
        .unwrap();
    assert_eq!(rows.len(), 256);
    assert!(
        rows.iter()
            .all(|row| row.number != 1 && row.state == ImportState::Available)
    );
    drop(schedule);
    f.close().await;

    let f = open(root).await;
    let store = &f.store;
    let schedule = MediaSchedule::open(store, "media", &key).await.unwrap();
    let driver = MediaSchedule::open(store, "media", &key).await.unwrap();
    assert!(
        Box::pin(driver.refresh_requested_rss(
            ticket.clone(),
            root.into(),
            VideoProbe::Portable,
            &stop
        ))
        .await
        .is_err()
    );
    assert_eq!(
        schedule.pending().await.unwrap(),
        std::slice::from_ref(&claim)
    );
    assert!(part.exists());
    // A different command for the same episode cannot use this ticket.
    schedule
        .change(|state, _, _| {
            let slot = state.slots.get_mut(&claim.target.key()?).unwrap();
            slot.pending.as_mut().unwrap().command = id();
            Ok(())
        })
        .await
        .unwrap();
    assert!(matches!(
        schedule.request_episode(&ticket).await,
        Err(Error::Disabled)
    ));
    schedule
        .change(|state, _, _| {
            let slot = state.slots.get_mut(&claim.target.key()?).unwrap();
            slot.pending = Some(claim.clone());
            Ok(())
        })
        .await
        .unwrap();
    let path = held.get().unwrap();
    std::fs::rename(path.with_extension("held"), path).unwrap();
    let expected = &ticket;
    let cancel = &stop;
    let run = MediaSchedule::run_nas(store, "media", cancel, |subscription, request| async move {
        let NasRefresh::Import(request) = request else {
            panic!("expected a manual import")
        };
        assert_eq!(&request, expected);
        let driver = MediaSchedule::open(store, "media", &subscription)
            .await
            .unwrap();
        let report = Box::pin(driver.refresh_requested_rss(
            request,
            root.into(),
            VideoProbe::Portable,
            cancel,
        ))
        .await
        .unwrap();
        let [Download::Published { file_id, clip_id }] = report.published.as_slice() else {
            panic!()
        };
        let rows = store
            .library("media")
            .unwrap()
            .media()
            .clip_files(clip_id)
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert!(rows[0].local_ready);
        assert_eq!(&rows[0].item_id, file_id);
        cancel.cancel();
    });
    tokio::time::timeout(std::time::Duration::from_secs(15), Box::pin(run))
        .await
        .unwrap()
        .unwrap();
    assert!(!part.exists());
    assert!(!journal.exists());
    schedule
        .change(|state, _, _| {
            let slot = &state.slots[&claim.target.key()?];
            assert!(slot.pending.is_none());
            assert_eq!(slot.published.as_ref(), Some(&claim.command));
            Ok(())
        })
        .await
        .unwrap();
    drop(schedule);
    f.close().await;
}

#[tokio::test]
async fn rss_ambiguous_probe_cannot_create_a_download_claim() {
    let dir = tempfile::tempdir().unwrap();
    let fixture = open(dir.path()).await;
    let (schedule, _) = fixture.subscribe().await;
    let stop = CancellationToken::new();
    for headers in [
        "ETag: \"a\"\r\nETag: \"b\"",
        "ETag: \"not a tag\"",
        "ETag: \"a\"\r\nContent-Range: bytes 1-4096/8192",
    ] {
        let server = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}", server.local_addr().unwrap());
        let feed = HttpFeed::new(
            &schedule,
            "fixture",
            format!("{origin}/feed").parse().unwrap(),
            dir.path().to_owned(),
            VideoProbe::Portable,
        )
        .unwrap();
        let serve = async {
            let rss = format!(
                r#"<rss><channel><item><guid>r1</guid><title>Series S01E04 [1080p][CHS]</title><enclosure type="video/mp4" length="8192" url="{origin}/file.mp4"/></item></channel></rss>"#
            );
            for path in ["/feed", "/file.mp4"] {
                let (mut socket, _) = server.accept().await.unwrap();
                let mut request = Vec::new();
                while !request.ends_with(b"\r\n\r\n") {
                    request.push(socket.read_u8().await.unwrap());
                    assert!(request.len() < 16384);
                }
                assert!(request.starts_with(format!("GET {path} ").as_bytes()));
                if path == "/feed" {
                    socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{rss}",rss.len()).as_bytes()).await.unwrap();
                } else {
                    let mut response=format!("HTTP/1.1 206 Partial Content\r\nContent-Length: 4096\r\nContent-Range: bytes 0-4095/8192\r\n{headers}\r\nConnection: close\r\n\r\n").into_bytes();
                    response.extend_from_slice(b"\0\0\0\x18ftyp");
                    response.resize(response.len() + 4088, 0);
                    socket.write_all(&response).await.unwrap();
                }
            }
            // Close the listener so an unexpected second range fails immediately.
            drop(server);
        };
        let run = async {
            let entries = feed.poll(&schedule, &stop).await.unwrap();
            let release =
                EpisodeMatch::from_release_name("Series", None, &entries[0].title).unwrap();
            Box::pin(feed.download(&schedule, &entries[0], &release, &stop)).await
        };
        let (result, ()) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            tokio::join!(run, serve)
        })
        .await
        .unwrap();
        assert!(
            schedule.pending().await.unwrap().is_empty(),
            "ambiguous probe created a claim"
        );
        assert!(matches!(result, Err(Error::Evidence(_))), "{result:?}");
    }
    drop(schedule);
    fixture.close().await;
}
