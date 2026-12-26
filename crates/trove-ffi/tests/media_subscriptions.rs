#![cfg(all(unix, not(target_os = "tvos")))]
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
use trove_ffi::*;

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
    ui.set_scope(id.clone(), MediaDownloadScope::Paused)
        .await
        .unwrap();
    assert_eq!(
        ui.approve_rss("Series".into(), url, MediaDownloadScope::All)
            .await
            .unwrap(),
        id
    );
    assert_eq!(
        ui.snapshot().subscriptions[0].scope,
        MediaDownloadScope::Paused
    );
    drop(ui);
    assert!(library.close().await.first_error.is_none());
    drop(library);
    let library = TroveLibrary::open_existing(root, "personal".into(), LibraryLocation::Local)
        .await
        .unwrap();
    let ui = TroveSubscriptions::new(library.clone());
    ui.restore().await.unwrap();
    assert_eq!(
        ui.snapshot().subscriptions[0].scope,
        MediaDownloadScope::Paused
    );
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
    assert_eq!(
        ui.snapshot().subscriptions[0].scope,
        MediaDownloadScope::Season { number: 2 }
    );
    assert!(library.close().await.first_error.is_none());
    assert!(matches!(ui.restore().await, Err(LibraryError::Closed)));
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
    let serve = tokio::spawn(async move {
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
                if polls == 1 {
                    started.notify_one();
                    assert!(stream.read_u8().await.is_err());
                    continue;
                }
                let base = if polls == 2 {
                    format!("http://{other}")
                } else {
                    origin.clone()
                };
                let rss = format!(
                    r#"<rss><channel><item><title>Series S01E01 [1080p]</title><guid>a</guid><enclosure url="{base}/file" length="{len}" type="video/mp4"/></item></channel></rss>"#
                );
                stream.write_all(format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{rss}",rss.len()).as_bytes()).await.unwrap();
                if polls == 5 {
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
    assert_eq!(
        ui.snapshot().subscriptions[0].scope,
        MediaDownloadScope::All
    );
    assert_eq!(ui.refresh(id).await.unwrap().skipped, 1);
    assert_eq!(requests.load(Ordering::SeqCst), 2);
    serve.await.unwrap();
    assert!(library.close().await.first_error.is_none());
}
