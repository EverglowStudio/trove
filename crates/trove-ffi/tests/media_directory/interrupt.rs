use super::*;
use tokio::io::AsyncReadExt;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn revoke_or_drop_while_listing_has_no_response() {
    for direct in [false, true] {
        for mode in [Stop::Background, Stop::Revoke, Stop::Drop] {
            println!("interrupt direct={direct} mode={mode:?}");
            timeout(Duration::from_secs(20), interrupt(direct, mode))
                .await
                .unwrap();
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Stop {
    Background,
    Revoke,
    Drop,
}

async fn interrupt(direct: bool, mode: Stop) {
    let root = tempfile::tempdir().unwrap();
    let app = TroveLibrary::initialize_local(
        root.path().join("host").display().to_string(),
        "personal".into(),
    )
    .await
    .unwrap();
    let browser = TroveMediaBrowser::new(app.clone());
    let socket = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = Origin {
        direct,
        base: format!("http://{}/", socket.local_addr().unwrap()),
        data: [Bytes::from_static(b"first"), Bytes::from_static(b"second")],
        issued: Default::default(),
        visible: AtomicUsize::new(1),
        listed: Default::default(),
    };
    let stop = CancellationToken::new();
    let approve = async {
        let package = origin.package();
        let grant = MediaPluginGrant {
            digest: package.info().digest,
            instance: "private".into(),
            base: origin.base.clone(),
            allow_local: true,
            allow_post: direct,
            scraper_id: None,
            access: Some(MediaPluginAccess::Bearer {
                token: "fixture".into(),
            }),
        };
        let key = browser
            .install(
                package.clone(),
                grant,
                if package.info().capabilities.iter().any(|c| c == "webdav") {
                    trove_ffi::MediaTrial::WebDav
                } else {
                    trove_ffi::MediaTrial::Catalog {
                        title: String::new(),
                    }
                },
            )
            .await
            .unwrap();
        browser.browse(key.clone(), String::new()).await.unwrap();
        stop.cancel();
        key
    };
    let (key, ()) = tokio::join!(approve, origin.serve(&socket, stop.clone()));
    let initial = browser.snapshot();
    assert_eq!(initial.entries.len(), 1);
    let mut watch = browser.directory_updates(initial.revision);
    let mut update = Box::pin(async move { watch.next().await });
    let mut link = tokio::select! {
        result=&mut update=>panic!("unserved listing returned {result:?}"),
        call=async{
            let (mut conn,_)=socket.accept().await.unwrap();
            let mut byte=[0];
            conn.read_exact(&mut byte).await.unwrap();
            assert_eq!(byte,[b'P']);
            conn
        }=>call,
    };
    let cancel = async {
        if mode == Stop::Background {
            let mut late = browser.directory_updates(initial.revision);
            browser.stop_directory_updates().await;
            browser.subscriptions().stop_scheduler().await.unwrap();
            assert_eq!(update.await, None);
            assert_eq!(late.next().await, None);
        } else if mode == Stop::Revoke {
            let (response, result) = tokio::join!(update, browser.disable(key.clone()));
            result.unwrap();
            assert_eq!(response, None);
            assert!(browser.snapshot().entries.is_empty());
        } else {
            drop(update);
        }
        let mut remaining = Vec::new();
        // The blocked client must release the actual transport without the
        // origin producing headers, or waiting out the request timeout.
        let done = (&mut link).take(16384).read_to_end(&mut remaining).await;
        assert!(done.is_ok() || done.unwrap_err().kind() == std::io::ErrorKind::ConnectionReset);
        assert!(remaining.len() < 16384);
    };
    timeout(Duration::from_secs(3), cancel).await.unwrap();
    if mode != Stop::Revoke {
        assert_eq!(browser.snapshot().revision, initial.revision);
        assert_eq!(browser.snapshot().entries.len(), 1);
        assert!(browser.snapshot().can_watch_directory);
        browser.disable(key).await.unwrap();
    }
    browser.close().await;
    drop(browser);
    assert!(app.close().await.first_error.is_none());
}
