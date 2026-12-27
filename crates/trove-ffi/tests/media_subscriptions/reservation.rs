use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn next_season_survives_reopen_without_enabling_the_previous_season() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("host").display().to_string();
    let library = TroveLibrary::initialize_local(root.clone(), "personal".into())
        .await
        .unwrap();
    let service = TroveSubscriptions::new(library.clone());
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", server.local_addr().unwrap());
    let id = service
        .approve_rss(
            "Series".into(),
            format!("{origin}/feed"),
            MediaDownloadScope::NewSeason { number: 1 },
        )
        .await
        .unwrap();
    assert!(
        service
            .reserve_next_season(id.clone(), Some(2))
            .await
            .is_err()
    );
    let poll = async {
        let (mut stream, _) = server.accept().await.unwrap();
        let mut header = Vec::new();
        while !header.ends_with(b"\r\n\r\n") {
            header.push(stream.read_u8().await.unwrap());
            assert!(header.len() < 16384);
        }
        assert!(header.starts_with(b"GET /feed "));
        let body = format!(
            r#"<rss><channel><item><title>Series S01E02 [1080p] [CHS]</title><guid>second</guid><enclosure url="{origin}/episode" length="65536" type="video/mp4"/></item></channel></rss>"#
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
    };
    let result = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(poll, service.refresh(id.clone())).1
    })
    .await
    .unwrap()
    .unwrap();
    assert_eq!(result.discovered, 1);
    assert!(result.clip_ids.is_empty());
    service
        .set_scope(id.clone(), MediaDownloadScope::Paused)
        .await
        .unwrap();
    service
        .reserve_next_season(id.clone(), Some(2))
        .await
        .unwrap();
    let row = &service.snapshot().subscriptions[0];
    assert_policy(row, Off, &[], true);
    assert_eq!(row.next_season, Some(2));
    assert!(!row.automatic);
    drop(service);
    assert!(library.close().await.first_error.is_none());
    drop(library);

    let library = TroveLibrary::open_existing(root, "personal".into(), LibraryLocation::Local)
        .await
        .unwrap();
    let service = TroveSubscriptions::new(library.clone());
    service.restore().await.unwrap();
    let row = &service.snapshot().subscriptions[0];
    assert_eq!(row.next_season, Some(2));
    assert_policy(row, Off, &[], true);
    service.set_automatic(id.clone(), true).await.unwrap();
    service.reserve_next_season(id, None).await.unwrap();
    let row = &service.snapshot().subscriptions[0];
    assert_policy(row, Off, &[], false);
    assert_eq!(row.next_season, None);
    assert!(!row.automatic);
    assert!(row.next_poll_ms.is_none());
    drop(service);
    assert!(library.close().await.first_error.is_none());
    assert!(
        tokio::time::timeout(Duration::from_millis(50), server.accept())
            .await
            .is_err()
    );
}
