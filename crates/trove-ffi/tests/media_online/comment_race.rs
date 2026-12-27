//! An upgrade that owns the installation lane cannot block an offline snapshot.
use std::time::Duration;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    time::timeout,
};
use trove_ffi::{MediaPluginGrant, MediaTrial, TroveLibrary, TroveMediaBrowser, TroveMediaPreview};

async fn install(browser: &TroveMediaBrowser, base: &str, version: &str) -> String {
    let spec = serde_json::json!({"id":"combined","version":version,"apiVersion":1,"entry":"main.js",
        "capabilities":["catalog","lookupDanmaku"],"permissions":{"network":[]}});
    let code = r#"
export async function catalog(q,ctx) {
    if (q.title === "upgrade") await ctx.http.getJson("/upgrade");
    return {items:[{key:"one",title:"Episode",stream:"/episode"}]};
}
export async function lookupDanmaku({key},ctx) {
    await ctx.http.getJson("/cue");
    return {id:key.key,xml:'<i><d p="1,1,25,16777215">selected</d></i>'};
}"#;
    let preview = TroveMediaPreview::local(spec.to_string(), Some(code.into())).unwrap();
    let grant = MediaPluginGrant {
        digest: preview.info().digest,
        instance: "one".into(),
        base: base.into(),
        allow_local: true,
        allow_post: false,
        scraper_id: None,
        access: None,
    };
    let title = if version == "2" { "upgrade" } else { "" };
    browser
        .install(
            preview,
            grant,
            MediaTrial::Catalog {
                title: title.into(),
            },
        )
        .await
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires TROVE_MEDIA_FIXTURES and 40 GiB free"]
async fn upgrade_waiting_for_selection_allows_offline_snapshot() {
    use tokio::sync::oneshot;
    let root = tempfile::tempdir().unwrap();
    let library = TroveLibrary::initialize_local(
        root.path().join("host").display().to_string(),
        "default".into(),
    )
    .await
    .unwrap();
    let browser = TroveMediaBrowser::new(library.clone());
    let video = std::fs::read(
        std::path::PathBuf::from(std::env::var_os("TROVE_MEDIA_FIXTURES").unwrap()).join("e1.mp4"),
    )
    .unwrap();
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", server.local_addr().unwrap());
    let (version_tx, mut version_rx) = oneshot::channel();
    let (cue_tx, mut cue_rx) = oneshot::channel();
    let stop = weft_core::CancellationToken::new();
    let closing = stop.clone();
    let origin = tokio::spawn(async move {
        let mut version = Some(version_tx);
        let mut cue = Some(cue_tx);
        loop {
            let mut socket = tokio::select! {
                _=closing.cancelled()=>return,
                accepted=server.accept()=>accepted.unwrap().0
            };
            let mut head = vec![];
            while !head.ends_with(b"\r\n\r\n") {
                assert!(head.len() < 16384);
                head.push(socket.read_u8().await.unwrap());
            }
            let head = String::from_utf8(head).unwrap().to_ascii_lowercase();
            if head.starts_with("get /upgrade ") {
                version.take().unwrap().send(socket).unwrap();
            } else if head.starts_with("get /cue ") {
                ok_json(&mut socket).await;
                cue.take().unwrap().send(()).unwrap();
            } else {
                assert!(head.starts_with("get /episode "));
                let range = head
                    .lines()
                    .find_map(|l| l.strip_prefix("range: bytes="))
                    .unwrap();
                let (first, last) = range.split_once('-').unwrap();
                let (first, last) = (
                    first.parse::<usize>().unwrap(),
                    last.parse::<usize>().unwrap(),
                );
                let header = format!(
                    "HTTP/1.1 206 Partial Content\r\nContent-Length: {}\r\nContent-Range: bytes {first}-{last}/{}\r\nETag: \"stable\"\r\nConnection: close\r\n\r\n",
                    last - first + 1,
                    video.len()
                );
                socket.write_all(header.as_bytes()).await.unwrap();
                socket.write_all(&video[first..=last]).await.unwrap();
            }
        }
    });
    let id = install(&browser, &base, "1").await;
    browser.browse(id.clone(), String::new()).await.unwrap();
    let play = browser
        .play(browser.snapshot().revision, 0, "phone".into())
        .await
        .unwrap();
    let page = browser
        .comment_matches(id.clone(), "Episode".into(), play.clone())
        .await
        .unwrap();
    let latest = install(&browser, &base, "2");
    let deadline = Duration::from_secs(6);
    let exercise = async {
        let mut pending = timeout(deadline, &mut version_rx).await.unwrap().unwrap();
        let choice = page.items()[0].clone();
        let (merged, downloaded) = tokio::join!(play.merge_comments(choice, 0), async {
            timeout(deadline, &mut cue_rx).await.unwrap().unwrap();
            // The successful lookup is now waiting for the installation
            // lane. A transfer may still finish with its original snapshot.
            let task = play.download_offline("Episode.mp4".into()).unwrap();
            // Release the trial before its five-second interpreter deadline.
            let result = timeout(Duration::from_secs(3), task.wait()).await;
            ok_json(&mut pending).await;
            result
        });
        assert!(merged.is_err());
        downloaded
            .expect("offline snapshot was blocked by a pending selection")
            .unwrap();
    };
    let (next, ()) = timeout(Duration::from_secs(20), async {
        tokio::join!(latest, exercise)
    })
    .await
    .expect("upgrade did not drain its old source");
    assert_eq!(next, id);
    assert!(play.media().close().await.unwrap().first_error.is_none());
    browser.close().await;
    let report = library.close().await;
    assert!(report.media_drained && report.first_error.is_none());
    stop.cancel();
    origin.await.unwrap();
}

async fn ok_json(stream: &mut tokio::net::TcpStream) {
    stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}").await.unwrap();
}
