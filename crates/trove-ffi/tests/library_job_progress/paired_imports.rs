use super::{MANAGEMENT, WORKSPACE, pair_with_consumer};
use futures::StreamExt;
use std::{path::PathBuf, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    time::timeout,
};
use trove_ffi::{
    LibraryError, LibraryLocation, NasImportPhase, TroveLibrary, TroveMediaBrowser, WorkPriority,
};
use trove_management::media_schedule::{ImportState, LocalRss, MediaSchedule, RssScope};
use weft_core::CancellationToken;

#[allow(dead_code)]
#[path = "../library_media_support/mod.rs"]
mod support;

async fn serve(listener: TcpListener, data: Vec<u8>) {
    let addr = listener.local_addr().unwrap();
    let len = data.len();
    let mut body = "<rss><channel>".to_string();
    for number in [1, 2] {
        body.push_str(&format!(r#"<item><guid>e{number}</guid><title>Series S01E0{number} [1080p]</title><enclosure type="video/mp4" length="{len}" url="http://{addr}/e{number}"/></item>"#));
    }
    body.push_str("</channel></rss>");
    // Calendar discovery, revalidation, a bounded probe and one transfer.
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
            connection
                .write_all(
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
        } else {
            assert!(request.starts_with("get /e2 "));
            let end = size - 1;
            assert!(request.contains(&format!("range: bytes=0-{end}\r\n")));
            connection.write_all(format!("HTTP/1.1 206 Partial Content\r\nContent-Length: {size}\r\nContent-Range: bytes 0-{end}/{len}\r\nETag: \"fixed\"\r\nConnection: close\r\n\r\n").as_bytes()).await.unwrap();
            connection.write_all(&data[..size]).await.unwrap();
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the generated episodes, ffprobe and 40 GiB free"]
async fn nas_download_is_scoped_and_reopens_from_the_authority() {
    let files = support::env_path("TROVE_MEDIA_FIXTURES");
    let bytes = std::fs::read(files.join("e2.mp4")).unwrap();
    let probe = std::env::split_paths(&std::env::var_os("PATH").unwrap())
        .map(|d| d.join("ffprobe"))
        .find(|p| p.is_file())
        .unwrap();
    let h = support::Harness::open().await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/feed", listener.local_addr().unwrap());
    let data = bytes.clone();
    let server = tokio::spawn(timeout(Duration::from_secs(55), serve(listener, data)));
    let store = &h.host.management().store;
    let sub = LocalRss::approve(store, WORKSPACE, "Series".into(), url, RssScope::All)
        .await
        .unwrap();
    let feed = MediaSchedule::open(store, WORKSPACE, &sub).await.unwrap();
    let stop = CancellationToken::new();
    feed.set_rss_imports(true).await.unwrap();
    feed.refresh_rss_calendar(&stop).await.unwrap();

    let pair = pair_with_consumer(&h.host, h.temporary.path(), Some(stop.clone())).await;
    let local = TroveLibrary::from_host(pair.mac.clone(), WORKSPACE.into(), LibraryLocation::Local)
        .await
        .unwrap();
    let browser = TroveMediaBrowser::new(local.clone());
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
    assert_eq!(page.episodes.len(), 2);
    let index = page.episodes.iter().position(|v| v.number == 2).unwrap();
    assert!(
        page.episodes
            .iter()
            .all(|v| v.season == 1 && v.phase == NasImportPhase::Available)
    );
    service
        .clone()
        .request(page.revision, index as u32)
        .await
        .unwrap();
    assert!(matches!(
        service.clone().request(page.revision, index as u32).await,
        Err(LibraryError::VersionChanged)
    ));
    let submitted = stream.next().await.unwrap().unwrap();
    assert_eq!(submitted.episodes[index].phase, NasImportPhase::Pending);

    let queued = LocalRss::import_candidates(store, WORKSPACE).await.unwrap();
    let row = queued
        .iter()
        .find(|r| r.state == ImportState::Pending)
        .unwrap();
    assert_eq!(row.number, 2);
    let stage: PathBuf = h.temporary.path().join("incoming");
    std::fs::create_dir(&stage).unwrap();
    let report = feed
        .refresh_requested_rss(row.ticket.clone(), stage, probe, &stop)
        .await
        .unwrap();
    assert_eq!(report.published.len(), 1);
    server.await.unwrap().unwrap();
    service.clone().reload().await.unwrap();
    let page = stream.next().await.unwrap().unwrap();
    assert_eq!(
        page.episodes.iter().find(|x| x.number == 2).unwrap().phase,
        NasImportPhase::Published
    );
    assert_eq!(
        page.episodes.iter().find(|x| x.number == 1).unwrap().phase,
        NasImportPhase::Available
    );

    browser
        .paired_files("authority".into(), true)
        .await
        .unwrap();
    let episodes = browser.snapshot();
    assert_eq!(episodes.entries.len(), 1);
    let play = browser
        .play(episodes.revision, 0, "tv".into())
        .await
        .unwrap();
    let media = play.media();
    let generation = media.snapshot().generation;
    let mut read = [0; 4096];
    media
        .read_at(generation, 65536, 4096, WorkPriority::Visible)
        .unwrap()
        .wait()
        .await
        .unwrap()
        .copy_into(&mut read)
        .unwrap();
    assert_eq!(read.as_slice(), &bytes[65536..65536 + read.len()]);
    media.close().await.unwrap();

    pair.revoke.cancel();
    assert_eq!(
        service.clone().reload().await,
        Err(LibraryError::PermissionDenied)
    );
    assert!(stream.next().await.is_none());
    service.close().await;
    browser.close().await;
    drop((stream, service, play, media, browser));
    support::drained(&local.close().await, false);
    drop(local);
    stop.cancel();
    pair.close().await;
    h.close().await;
}
