#![cfg(not(target_os = "tvos"))]

use super::{WORKSPACE, support};
use std::collections::{BTreeMap, HashSet};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};
use trove_core::library::{
    ItemFilter, ItemQuery, ItemQueryScope, Library,
    catalog::{ARTIFACT_TYPE, WORK_TYPE},
    media::{MediaBinding, MediaFile, MediaFileRole, MediaSource},
};
use trove_ffi::{
    LibraryLocation, LibraryMediaOpenTarget, MediaPluginGrant, TroveLibrary, TroveMediaBrowser,
    TroveMediaPreview, TroveOnlinePlayback, WorkPriority,
};

// Match the synthetic per-series lengths in library_distribution_replay.
// Repeat titles and bytes so neither titles nor CAS hashes identify a cut.
const CATALOG: &str = r#"
export function catalog(q) {
    const items = [];
    for (let w = 1; w <= 6; w++) {
        for (let n = 1; n <= (w <= 4 ? 16 : 14); n++) {
            const work = "w" + w, episode = "e" + n, key = work + "-" + episode;
            const item = {key, work, season:"s1", episode, title:episode,
                          stream:"/" + key + "/" + (n % 2 ? "e1" : "e2")};
            if (n !== 9 && n !== 15 && n !== 16) item.danmaku = "/" + key + "/comments";
            if (q.title === "retry" && key === "w1-e1") item.danmaku = "/bad";
            items.push(item);
        }
    }
    return {items};
}
"#;

async fn serve(listener: TcpListener, videos: [Vec<u8>; 2], xml: String) {
    loop {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut request = Vec::new();
        while !request.ends_with(b"\r\n\r\n") {
            assert!(request.len() < 16384);
            request.push(socket.read_u8().await.unwrap());
        }
        let head = String::from_utf8(request).unwrap().to_ascii_lowercase();
        let path = head.split_ascii_whitespace().nth(1).unwrap();
        if path == "/bad" || path.ends_with("/comments") {
            let body = if path == "/bad" {
                "<i><d>".to_owned()
            } else {
                // Give each real four-cue fixture a distinct filterable marker.
                xml.replace("第1集", &format!("[{}]", path.split('/').nth(1).unwrap()))
            };
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            socket.write_all(response.as_bytes()).await.unwrap();
            continue;
        }
        let bytes = &videos[usize::from(path.ends_with("/e2"))];
        let range = head
            .lines()
            .find_map(|s| s.strip_prefix("range: bytes="))
            .unwrap();
        let (start, end) = range.split_once('-').unwrap();
        let (start, end) = (
            start.parse::<usize>().unwrap(),
            end.parse::<usize>().unwrap(),
        );
        let header = format!(
            "HTTP/1.1 206 Partial Content\r\nContent-Length: {}\r\nContent-Range: bytes {start}-{end}/{}\r\nETag: \"stable\"\r\nConnection: close\r\n\r\n",
            end - start + 1,
            bytes.len()
        );
        socket.write_all(header.as_bytes()).await.unwrap();
        socket.write_all(&bytes[start..=end]).await.unwrap();
    }
}

#[derive(Debug, PartialEq, Eq)]
struct Episode {
    binding: MediaBinding,
    source: MediaSource,
    files: Vec<MediaFile>,
}

struct Expected {
    index: u32,
    clip: String,
    position: u64,
    target: Option<LibraryMediaOpenTarget>,
    video: usize,
    comments: bool,
}

async fn snapshot(library: &TroveLibrary) -> BTreeMap<String, Episode> {
    let core = Library::local(library.native_host().unwrap().files().owner(), WORKSPACE);
    let media = core.media();
    let mut catalog = BTreeMap::new();
    let mut clips = HashSet::new();
    let mut works = HashSet::new();
    for (kind, count) in [(WORK_TYPE, 6), (ARTIFACT_TYPE, 92)] {
        let page = core
            .query(
                ItemQuery {
                    scope: ItemQueryScope::All,
                    predicate: ItemFilter {
                        types: vec![kind.into()],
                        properties: vec![],
                    }
                    .into(),
                    order: vec![],
                },
                String::new(),
                128,
            )
            .await
            .unwrap();
        assert!(!page.has_more);
        assert_eq!(page.entries.len(), count);
        if kind != WORK_TYPE {
            continue;
        }
        for work in page.entries {
            let id = work.item.id;
            let sources = media.sources(&id).await.unwrap();
            let work_key = sources.first().unwrap().1.work.clone();
            assert!(works.insert(work_key.clone()));
            let season = media.season(&id, "s1").await.unwrap();
            assert_eq!(season.len(), sources.len());
            for (binding, source) in sources {
                assert_eq!(source.work, work_key);
                assert!(clips.insert(binding.clip_id.clone()));
                assert!(season.iter().any(|c| c.clip_id == binding.clip_id
                    && c.work == source.work
                    && c.episode == source.episode
                    && c.cut == source.cut));
                let key = format!("{}-{}", source.work, source.episode);
                assert_eq!(source.source, key);
                let files = media.clip_files(&binding.clip_id).await.unwrap();
                let episode = Episode {
                    binding,
                    source,
                    files,
                };
                assert!(catalog.insert(key, episode).is_none());
            }
        }
    }
    assert_eq!(catalog.len(), 92);
    catalog
}

async fn check_playback(play: &TroveOnlinePlayback, key: &str, video: &[u8]) -> bool {
    let session = play.media();
    let generation = session.snapshot().generation;
    const BLOCK: usize = 256 << 10;
    for (n, expected) in video.chunks(BLOCK).enumerate() {
        let mut actual = vec![0; expected.len()];
        session
            .read_at(
                generation,
                (n * BLOCK) as u64,
                expected.len() as u32,
                WorkPriority::Visible,
            )
            .unwrap()
            .wait()
            .await
            .unwrap()
            .copy_into(&mut actual)
            .unwrap();
        assert!(actual == expected, "{key} block {n}");
    }
    let count = play.comment_count().await.unwrap();
    if count > 0 {
        assert_eq!(count, 4, "{key}");
        play.filter_comments(vec![format!("[{key}]")], false)
            .await
            .unwrap();
        assert_eq!(
            play.comment_count().await.unwrap(),
            0,
            "wrong track for {key}"
        );
        play.filter_comments(vec![], false).await.unwrap();
    }
    count > 0
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires TROVE_MEDIA_FIXTURES and local offline download capacity"]
async fn cold_reopen_preserves_six_works_and_ninety_two_episodes() {
    let fixtures = support::env_path("TROVE_MEDIA_FIXTURES");
    let videos = ["e1.mp4", "e2.mp4"].map(|p| std::fs::read(fixtures.join(p)).unwrap());
    let xml = std::fs::read_to_string(fixtures.join("e1.xml")).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    tokio::select! {
        () = serve(listener, videos.clone(), xml) => panic!("origin exited"),
        () = reopen(base, &videos) => {}
    }
}

async fn reopen(base: String, videos: &[Vec<u8>; 2]) {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("host").display().to_string();
    let library = TroveLibrary::initialize_local(root.clone(), WORKSPACE.into())
        .await
        .unwrap();
    let browser = TroveMediaBrowser::new(library.clone());
    let preview = TroveMediaPreview::local(
        r#"{"id":"snapshot","apiVersion":1,"version":"1","entry":"main.js","permissions":{"network":[]},"capabilities":["catalog"]}"#.into(),
        Some(CATALOG.into()),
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
    let plugin = browser
        .install(
            preview,
            grant,
            trove_ffi::MediaTrial::Catalog {
                title: String::new(),
            },
        )
        .await
        .unwrap();
    browser.browse(plugin.clone(), String::new()).await.unwrap();
    let page = browser.snapshot();
    assert_eq!(page.entries.len(), 92);
    let mut expected = BTreeMap::new();
    let mut index = 0;
    for (work, length) in [16usize, 16, 16, 16, 14, 14].into_iter().enumerate() {
        for number in 1..=length {
            let key = format!("w{}-e{number}", work + 1);
            let play = browser
                .play(page.revision, index, "phone".into())
                .await
                .unwrap();
            assert!(!play.is_filed());
            let position = 1000 + u64::from(index) * 100;
            assert!(play.save(2, position, false).await.unwrap());
            assert!(!play.save(1, 1, false).await.unwrap());
            let target = if number <= 9 {
                Some(
                    play.download_offline(format!("{key}.mp4"))
                        .unwrap()
                        .wait()
                        .await
                        .unwrap(),
                )
            } else {
                None
            };
            let video = (number - 1) % 2;
            let comments = check_playback(&play, &key, &videos[video]).await;
            assert_eq!(comments, number != 9 && number < 15, "{key}");
            assert!(play.media().close().await.unwrap().first_error.is_none());
            expected.insert(
                key,
                Expected {
                    index,
                    clip: play.clip_id(),
                    position,
                    target,
                    video,
                    comments,
                },
            );
            index += 1;
        }
    }
    let before = snapshot(&library).await;
    // A repeat download with a malformed replacement must keep the valid selection.
    browser
        .browse(plugin.clone(), "retry".into())
        .await
        .unwrap();
    let retry = browser
        .play(browser.snapshot().revision, 0, "phone".into())
        .await
        .unwrap();
    assert_eq!(retry.clip_id(), before["w1-e1"].binding.clip_id);
    assert_eq!(retry.comment_count().await.unwrap(), 0);
    retry
        .download_offline("w1-e1.mp4".into())
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert!(retry.media().close().await.unwrap().first_error.is_none());
    drop(retry);
    browser.close().await;
    drop(browser);
    support::drained(&library.close().await, true);
    drop(library);

    let library = TroveLibrary::open_existing(root, WORKSPACE.into(), LibraryLocation::Local)
        .await
        .unwrap();
    // Check persisted identities before a fresh online play can register anything.
    let after = snapshot(&library).await;
    assert_eq!(after, before);
    let browser = TroveMediaBrowser::new(library.clone());
    browser.downloads().await.unwrap();
    let mut remaining = expected;
    let mut local = 0;
    let mut with_xml = 0;
    loop {
        let page = browser.snapshot();
        for (i, entry) in page.entries.iter().enumerate() {
            let key = entry.title.strip_suffix(".mp4").unwrap();
            let Expected {
                clip,
                position,
                target,
                video,
                comments,
                ..
            } = remaining.remove(key).unwrap();
            let target = target.unwrap();
            let row = &after[key];
            assert_eq!(row.binding.clip_id, clip);
            assert_eq!(row.files.len(), 1 + usize::from(comments));
            assert!(row.files.iter().all(|f| f.local_ready));
            assert_eq!(
                row.files
                    .iter()
                    .filter(|f| f.role == MediaFileRole::Timeline)
                    .count(),
                usize::from(comments)
            );
            let primary = row
                .files
                .iter()
                .find(|f| f.role == MediaFileRole::Primary)
                .unwrap();
            assert_eq!(primary.item_id, target.item_id);
            assert_eq!(primary.file.hash, target.expected_hash);
            let play = browser
                .play(page.revision, i as u32, "tablet".into())
                .await
                .unwrap();
            assert!(play.is_local());
            assert_eq!(play.clip_id(), clip);
            assert_eq!(play.position_ms(), position);
            let found = check_playback(&play, key, &videos[video]).await;
            assert_eq!(found, comments);
            with_xml += usize::from(found);
            local += 1;
            assert!(play.media().close().await.unwrap().first_error.is_none());
        }
        if !page.has_next {
            break;
        }
        browser.next_page(page.revision).await.unwrap();
    }
    assert_eq!((local, remaining.len()), (54, 38));
    browser.restore().await.unwrap();
    browser.browse(plugin, String::new()).await.unwrap();
    let page = browser.snapshot();
    for (
        key,
        Expected {
            index,
            clip,
            position,
            target,
            video,
            comments,
        },
    ) in remaining
    {
        assert!(target.is_none() && after[&key].files.is_empty());
        assert_eq!(after[&key].binding.clip_id, clip);
        let play = browser
            .play(page.revision, index, "tv".into())
            .await
            .unwrap();
        assert!(!play.is_filed());
        assert_eq!(play.clip_id(), clip);
        assert_eq!(play.position_ms(), position);
        let found = check_playback(&play, &key, &videos[video]).await;
        assert_eq!(found, comments);
        with_xml += usize::from(found);
        assert!(play.media().close().await.unwrap().first_error.is_none());
    }
    assert_eq!((with_xml, after.len() - with_xml), (78, 14));
    assert_eq!(snapshot(&library).await, after);
    browser.close().await;
    drop(browser);
    support::drained(&library.close().await, true);
}
