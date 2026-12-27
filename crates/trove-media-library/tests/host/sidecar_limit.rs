use super::*;

#[tokio::test]
async fn xml_retry_after_is_scoped_to_sidecar_and_instance() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    let source = |instance: &str| {
        let package = Package::parse(&template(&base, false), None).unwrap();
        let digest = package.preview().digest.clone();
        package
            .approve(Approval {
                digest,
                instance: instance.into(),
                base: base.clone(),
                allow_local: true,
                allow_post: false,
                scraper_id: None,
            })
            .unwrap()
    };
    let hits = std::cell::Cell::new(0);
    let serve = async {
        loop {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                request.push(socket.read_u8().await.unwrap());
            }
            let request = std::str::from_utf8(&request).unwrap();
            let (status, body) = match request.split_ascii_whitespace().nth(1).unwrap() {
                "/catalog" => (
                    "200 OK",
                    r#"{"items":[{"id":"e1","name":"First","work":"show","file":"e1.mp4","comments":"e1.xml","subs":"e1.srt"}]}"#,
                ),
                "/e1.xml" => {
                    hits.set(hits.get() + 1);
                    if hits.get() == 1 {
                        ("429 Too Many Requests\r\nRetry-After: 1", "")
                    } else {
                        ("200 OK", "<i><d p='1,1,25,0'>hello</d></i>")
                    }
                }
                "/e1.srt" => ("200 OK", "subtitle"),
                "/e1.mp4" => (
                    "206 Partial Content\r\nETag: \"one\"\r\nContent-Range: bytes 0-0/1",
                    "v",
                ),
                path => panic!("unexpected request to {path}"),
            };
            let response = format!(
                "HTTP/1.1 {status}\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            );
            socket.write_all(response.as_bytes()).await.unwrap();
        }
    };
    let check = async {
        let home = source("home");
        let item = home.catalog("", None).await.unwrap().items.remove(0);
        assert!(matches!(item.sidecar("clip").await, Err(Error::Limited)));
        let retry = tokio::time::Instant::now() + Duration::from_secs(1);
        assert!(matches!(item.sidecar("clip").await, Err(Error::Limited)));
        let fresh = home.catalog("", None).await.unwrap().items.remove(0);
        assert!(matches!(fresh.sidecar("clip").await, Err(Error::Limited)));
        assert_eq!(hits.get(), 1);
        assert_eq!(fresh.subtitle().await.unwrap().as_deref(), Some("subtitle"));
        let opened = fresh.open().await.unwrap();
        assert_eq!(content(&opened).await.unwrap(), b"v");
        opened.session.close().await.unwrap();
        let other = source("other")
            .catalog("", None)
            .await
            .unwrap()
            .items
            .remove(0);
        assert!(other.sidecar("clip").await.unwrap().is_some());
        assert_eq!(hits.get(), 2);
        tokio::time::sleep_until(retry).await;
        assert!(item.sidecar("clip").await.unwrap().is_some());
        assert_eq!(hits.get(), 3);
    };
    tokio::select! {
        _ = serve => unreachable!(),
        _ = check => (),
    }
}
