use super::*;
use trove_ffi::NasImportPage;

async fn serve_editions(listener: TcpListener, original_len: u64, v2: Vec<u8>) {
    let addr = listener.local_addr().unwrap();
    let len = v2.len();
    let feed = format!(
        r#"<rss><channel>
        <item><guid>original</guid><title>Series S01E01 [1080p]</title>
        <enclosure type="video/mp4" length="{original_len}" url="http://{addr}/original"/></item>
        <item><guid>v2</guid><title>Series S01E01v2 [1080p]</title>
        <enclosure type="video/mp4" length="{len}" url="http://{addr}/v2"/></item>
        </channel></rss>"#
    );
    // Both discovery and ticket revalidation see both cuts. Only V2 may be probed or fetched.
    for size in [0, 0, 4096, len] {
        let (mut connection, _) = listener.accept().await.unwrap();
        let mut request = Vec::new();
        while !request.ends_with(b"\r\n\r\n") {
            request.push(connection.read_u8().await.unwrap());
            assert!(request.len() < 16_384);
        }
        let request = String::from_utf8(request).unwrap().to_ascii_lowercase();
        if size == 0 {
            assert!(request.starts_with("get /feed "));
            let header = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                feed.len()
            );
            connection.write_all(header.as_bytes()).await.unwrap();
            connection.write_all(feed.as_bytes()).await.unwrap();
        } else {
            assert!(request.starts_with("get /v2 "), "{request}");
            let end = size - 1;
            assert!(request.contains(&format!("range: bytes=0-{end}\r\n")));
            let header = format!(
                "HTTP/1.1 206 Partial Content\r\nContent-Length: {size}\r\nContent-Range: bytes 0-{end}/{len}\r\nETag: \"v2\"\r\nConnection: close\r\n\r\n"
            );
            connection.write_all(header.as_bytes()).await.unwrap();
            connection.write_all(&v2[..size]).await.unwrap();
        }
    }
}

fn v2_index(page: &NasImportPage, phase: NasImportPhase) -> u32 {
    assert_eq!(page.episodes.len(), 2);
    assert!(
        page.episodes
            .iter()
            .all(|row| (row.season, row.number) == (1, 1))
    );
    let original = page
        .episodes
        .iter()
        .find(|row| row.edition == "original")
        .unwrap();
    assert_eq!(original.phase, NasImportPhase::Available);
    let index = page
        .episodes
        .iter()
        .position(|row| row.edition == "v2")
        .unwrap();
    assert_eq!(page.episodes[index].phase, phase);
    index as u32
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the generated episodes, ffprobe and 40 GiB free"]
async fn paired_manual_import_selects_only_v2_of_the_same_episode() {
    let files = support::env_path("TROVE_MEDIA_FIXTURES");
    let original_len = std::fs::metadata(files.join("e1.mp4")).unwrap().len();
    let v2 = std::fs::read(files.join("e2.mp4")).unwrap();
    let probe = std::env::split_paths(&std::env::var_os("PATH").unwrap())
        .map(|dir| dir.join("ffprobe"))
        .find(|path| path.is_file())
        .unwrap();
    let h = support::Harness::open().await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/feed", listener.local_addr().unwrap());
    let server = tokio::spawn(timeout(
        Duration::from_secs(55),
        serve_editions(listener, original_len, v2),
    ));
    let store = &h.host.management().store;
    let sub = LocalRss::approve(store, WORKSPACE, "Series".into(), url, RssScope::All)
        .await
        .unwrap();
    let feed = MediaSchedule::open(store, WORKSPACE, &sub).await.unwrap();
    let stop = CancellationToken::new();
    feed.set_rss_imports(true).await.unwrap();
    feed.refresh_rss_calendar(&stop).await.unwrap();

    let pair = pair_with_consumer(&h.host, h.temporary.path(), true).await;
    let local = TroveLibrary::from_host(pair.mac.clone(), WORKSPACE.into(), LibraryLocation::Local)
        .await
        .unwrap();
    let app = TroveUiApp::from_library(local.clone(), "local".into(), None).unwrap();
    app.set_management_authorization(true, true, None)
        .await
        .unwrap();
    let browser = app.online_media().await.unwrap().unwrap();
    assert!(matches!(
        browser
            .paired_imports(
                "authority".into(),
                "invalid-proof-0123456789abcdef012345".into()
            )
            .await,
        Err(LibraryError::PermissionDenied)
    ));
    let service = browser
        .paired_imports("authority".into(), MANAGEMENT.into())
        .await
        .unwrap();
    let mut stream = service.states();
    let page = stream.next().await.unwrap().unwrap();
    let index = v2_index(&page, NasImportPhase::Available);
    service.clone().request(page.revision, index).await.unwrap();
    assert_eq!(
        service.clone().request(page.revision, index).await,
        Err(LibraryError::VersionChanged)
    );
    let pending = stream.next().await.unwrap().unwrap();
    let index = v2_index(&pending, NasImportPhase::Pending);
    assert_eq!(
        service.clone().request(pending.revision, index).await,
        Err(LibraryError::NotReady)
    );

    let queued = MediaSchedule::import_candidates(store, WORKSPACE)
        .await
        .unwrap();
    assert_eq!(queued.len(), 2);
    assert!(queued.iter().all(|row| row.subscription == sub));
    let original = queued
        .iter()
        .find(|row| row.state == ImportState::Available)
        .unwrap();
    let selected = queued
        .iter()
        .find(|row| row.state == ImportState::Pending)
        .unwrap();
    assert_ne!(original.ticket, selected.ticket);
    let stage = tempfile::tempdir_in(h.temporary.path()).unwrap();
    let report = feed
        .refresh_requested_rss(selected.ticket.clone(), stage.path().into(), probe, &stop)
        .await
        .unwrap();
    assert_eq!(report.published.len(), 1);
    server.await.unwrap().unwrap();
    service.clone().reload().await.unwrap();
    let published = stream.next().await.unwrap().unwrap();
    let index = v2_index(&published, NasImportPhase::Published);
    assert_eq!(
        service.clone().request(published.revision, index).await,
        Err(LibraryError::NotReady)
    );
    let after = MediaSchedule::import_candidates(store, WORKSPACE)
        .await
        .unwrap();
    assert_eq!(after.len(), 2);
    assert!(after.contains(original));
    assert!(
        after
            .iter()
            .any(|row| row.ticket == selected.ticket && row.state == ImportState::Published)
    );

    service.close().await;
    browser.close().await;
    assert!(app.close().await.clean);
    drop((stream, service, browser, app));
    support::drained(&local.close().await, false);
    drop(local);
    stop.cancel();
    pair.close().await;
    h.close().await;
}
