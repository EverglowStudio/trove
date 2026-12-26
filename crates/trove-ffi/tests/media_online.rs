#![cfg(all(unix, not(target_os = "tvos")))]
use futures::StreamExt;
use std::{
    io::{Read, Write},
    net::TcpListener,
};
use trove_ffi::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the two generated media fixtures"]
async fn online_listing_selection_and_checkpoint() {
    let root = std::path::PathBuf::from(std::env::var_os("TROVE_MEDIA_FIXTURES").unwrap());
    let original = std::fs::read(root.join("e1.mp4")).unwrap();
    let bytes = original.clone();
    let dir = tempfile::tempdir().unwrap();
    let library = TroveLibrary::initialize_local(
        dir.path().join("host").display().to_string(),
        "personal".into(),
    )
    .await
    .unwrap();
    let browser = TroveMediaBrowser::new(library.clone());
    let mut events = browser.states();
    assert!(events.next().await.unwrap().unwrap().plugins.is_empty());
    let server = TcpListener::bind("127.0.0.1:0").unwrap();
    let base = format!("http://{}", server.local_addr().unwrap());
    let thread = std::thread::spawn(move || {
        let mut probes = 0;
        while probes < 2 {
            let (mut s, _) = server.accept().unwrap();
            let mut input = vec![];
            while !input.ends_with(b"\r\n\r\n") {
                let mut ch = [0];
                s.read_exact(&mut ch).unwrap();
                input.push(ch[0]);
                assert!(input.len() < 16384);
            }
            let head = String::from_utf8(input).unwrap().to_lowercase();
            let range = head
                .lines()
                .find_map(|line| line.strip_prefix("range: bytes="))
                .unwrap();
            let (first, last) = range.split_once('-').unwrap();
            let first = first.parse::<usize>().unwrap();
            let last = last.parse::<usize>().unwrap();
            if last == 0 {
                probes += 1
            } else {
                assert!(head.contains("if-match: \"stable\""))
            }
            let headers = format!(
                "HTTP/1.1 206 Partial Content\r\nContent-Length: {}\r\nContent-Range: bytes {first}-{last}/{}\r\nETag: \"stable\"\r\nConnection: close\r\n\r\n",
                last - first + 1,
                bytes.len()
            );
            s.write_all(headers.as_bytes()).unwrap();
            s.write_all(&bytes[first..=last]).unwrap();
        }
    });
    let preview=TroveMediaPreview::local(
        r#"{"id":"local","apiVersion":1,"version":"1","entry":"main.js","permissions":{"network":[]},"capabilities":["catalog"]}"#.into(),
        Some(r#"export function catalog(q,c){return {items:[{key:"e1",title:"Episode",stream:"/episode"}]}}"#.into())
    ).unwrap();
    let grant = MediaPluginGrant {
        digest: preview.info().digest,
        instance: "personal".into(),
        base,
        allow_local: true,
        allow_post: false,
        scraper_id: None,
        access: None,
    };
    let key = browser
        .install(preview, grant, String::new())
        .await
        .unwrap();
    assert_eq!(events.next().await.unwrap().unwrap().plugins.len(), 1);
    browser.close().await;
    drop((browser, events));
    let browser = TroveMediaBrowser::new(library.clone());
    browser.restore().await.unwrap();
    assert_eq!(browser.snapshot().plugins[0].key, key);
    let mut events = browser.states();
    browser.browse(key.clone(), String::new()).await.unwrap();
    let listing = events.next().await.unwrap().unwrap();
    assert_eq!(listing.entries[0].title, "Episode");
    let first = browser
        .play(listing.revision, 0, "phone".into())
        .await
        .unwrap();
    assert!(first.save(2, 4200, false).await.unwrap());
    assert!(!first.save(1, 900, false).await.unwrap());
    let downloaded = first
        .download_offline("Episode.mp4".into(), "video/mp4".into())
        .unwrap();
    let offline = downloaded.wait().await.unwrap();
    assert_eq!(offline.expected_size, original.len() as u64);
    drop(downloaded);
    assert!(first.media().close().await.unwrap().first_error.is_none());
    let second = browser
        .play(listing.revision, 0, "tv".into())
        .await
        .unwrap();
    assert_eq!(second.clip_id(), first.clip_id());
    assert_eq!(second.position_ms(), 4200);
    browser.disable(key).await.unwrap();
    assert!(browser.snapshot().entries.is_empty());
    assert!(matches!(
        browser.play(listing.revision, 0, "tv".into()).await,
        Err(LibraryError::Cancelled)
    ));
    assert!(second.media().close().await.unwrap().first_error.is_none());
    thread.join().unwrap();
    let local = library.open_media_target(offline).await.unwrap();
    let session = local.media();
    let snapshot = session.snapshot();
    let mut data = vec![0; original.len()];
    for (i, chunk) in data.chunks_mut(256 << 10).enumerate() {
        let buffer = session
            .read_at(
                snapshot.generation,
                (i * (256 << 10)) as u64,
                chunk.len() as u32,
                WorkPriority::Visible,
            )
            .unwrap()
            .wait()
            .await
            .unwrap();
        buffer.copy_into(chunk).unwrap();
    }
    assert!(data == original);
    local.close().await.unwrap();
    drop((session, local));
    browser.close().await;
    drop((second, first, browser, events));
    let restored = TroveMediaBrowser::new(library.clone());
    restored.restore().await.unwrap();
    assert!(restored.snapshot().plugins.is_empty() && restored.snapshot().inactive.is_empty());
    restored.close().await;
    drop(restored);
    let report = library.close().await;
    assert!(report.media_drained && report.first_error.is_none());
}
