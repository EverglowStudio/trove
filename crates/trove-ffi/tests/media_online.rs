#![cfg(all(unix, not(target_os = "tvos")))]
#[path = "media_online/comment_retry.rs"]
mod comment_retry;

use futures::StreamExt;
use std::{
    io::{Read, Write},
    net::TcpListener,
};
use trove_core::library::{Library, media::MediaFileRole};
use trove_ffi::*;
use trove_media_library::timeline::Timeline;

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
        let mut companions = 0;
        while probes < 2 || companions < 4 {
            let (mut s, _) = server.accept().unwrap();
            let mut input = vec![];
            while !input.ends_with(b"\r\n\r\n") {
                let mut ch = [0];
                s.read_exact(&mut ch).unwrap();
                input.push(ch[0]);
                assert!(input.len() < 16384);
            }
            let head = String::from_utf8(input).unwrap().to_lowercase();
            let path = head.split_ascii_whitespace().nth(1).unwrap();
            if matches!(path, "/e1.xml" | "/e1.srt") {
                let body = std::fs::read(root.join(&path[1..])).unwrap();
                write!(
                    s,
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                )
                .unwrap();
                s.write_all(&body).unwrap();
                companions += 1;
                continue;
            }
            assert_eq!(path, "/episode");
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
        Some(r#"export function catalog(q,c){return {items:[{key:"e1",title:"Episode",timelineKey:"series:1:cut1",stream:"/episode",subtitle:"e1.srt",danmaku:"e1.xml"}]}}"#.into())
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
        .install(
            preview,
            grant,
            trove_ffi::MediaTrial::Catalog {
                title: String::new(),
            },
        )
        .await
        .unwrap();
    assert_eq!(events.next().await.unwrap().unwrap().plugins.len(), 1);
    browser.close().await;
    drop((browser, events));
    let browser = TroveMediaBrowser::new(library.clone());
    browser.restore().await.unwrap();
    assert_eq!(browser.snapshot().plugins[0].key, key);
    let comments = TroveMediaPreview::local(
        r#"{"id":"cue","apiVersion":1,"version":"1","entry":"main.js","permissions":{"network":[]},"capabilities":["catalog","lookupDanmaku"]}"#.into(),
        Some(r#"export function catalog(q){
                const entry={key:"one",title:q.title,timelineKey:q.title==="Other"?"series:1:cut2":"series:1:cut1"};
                return {items:q.title==="Both"?[entry,{...entry,key:"two"}]:[entry]}
            }
            export function lookupDanmaku({key}) {
              return { id:key.key, xml:'<i><d p="1,1,25,16777215">second source</d></i>' };
            }"#.into())
    ).unwrap();
    let grant = MediaPluginGrant {
        digest: comments.info().digest,
        instance: "home".into(),
        base: "https://example.invalid/".into(),
        allow_local: false,
        allow_post: false,
        scraper_id: None,
        access: None,
    };
    let comment_key = browser
        .install(
            comments,
            grant,
            trove_ffi::MediaTrial::Catalog {
                title: "Episode".into(),
            },
        )
        .await
        .unwrap();
    let mut events = browser.states();
    browser.browse(key.clone(), String::new()).await.unwrap();
    let listing = events.next().await.unwrap().unwrap();
    assert_eq!(listing.entries[0].title, "Episode");
    let first = browser
        .play(listing.revision, 0, "phone".into())
        .await
        .unwrap();
    assert!(first.save(2, 4200, false).await.unwrap());
    verify_scrapers(&browser, &first).await;
    assert!(first.has_subtitle());
    assert_eq!(first.comment_count().await.unwrap(), 4);
    for (query, count) in [("Other", 0), ("Both", 0), ("Episode", 1), ("Episode", 0)] {
        let added = browser
            .match_comments(vec![comment_key.clone()], query.into(), first.clone())
            .await
            .unwrap();
        assert_eq!(added, count);
    }
    let matches = browser
        .comment_matches(comment_key.clone(), "Episode".into(), first.clone())
        .await
        .unwrap();
    first
        .merge_comments(matches.items()[0].clone(), -20)
        .await
        .unwrap();
    assert_eq!(first.comment_count().await.unwrap(), 5);
    first.offset_sidecar(125).await.unwrap();
    first
        .filter_comments(vec!["第1集".into()], false)
        .await
        .unwrap();
    assert_eq!(first.comment_count().await.unwrap(), 1);
    assert!(!first.save(1, 900, false).await.unwrap());
    let downloaded = first.download_offline("Episode.mp4".into()).unwrap();
    let offline = downloaded.wait().await.unwrap();
    assert_eq!(offline.expected_size, original.len() as u64);
    assert_eq!(offline.media_type, "video/mp4");
    drop(downloaded);
    let clip = first.clip_id();
    let previous = {
        let core = Library::local(library.native_host().unwrap().files().owner(), "personal");
        core.media()
            .clip_files(&clip)
            .await
            .unwrap()
            .into_iter()
            .find(|f| f.role == MediaFileRole::Timeline)
            .unwrap()
    };
    // Move the first one-second cue before zero. The old revision has four
    // sidecar cues, the new one has three, and both retain the merged source.
    first.offset_sidecar(-1001).await.unwrap();
    let updated = first.download_offline("Episode.mp4".into()).unwrap();
    assert_eq!(updated.wait().await.unwrap().item_id, offline.item_id);
    drop(updated);
    assert!(first.media().close().await.unwrap().first_error.is_none());
    let second = browser
        .play(browser.snapshot().revision, 0, "tv".into())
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
    browser.continue_offline().await.unwrap();
    let page = browser.snapshot();
    assert_eq!(page.entries.len(), 1);
    let saved = browser
        .play(page.revision, 0, "tablet".into())
        .await
        .unwrap();
    assert!(saved.is_local() && saved.has_subtitle());
    assert_eq!(saved.position_ms(), 4200);
    assert_eq!(saved.comment_count().await.unwrap(), 1);
    saved.filter_comments(vec![], false).await.unwrap();
    assert_eq!(saved.comment_count().await.unwrap(), 4);
    let changed = browser
        .comment_matches(comment_key.clone(), "Both".into(), saved.clone())
        .await
        .unwrap();
    saved
        .merge_comments(changed.items()[1].clone(), -1200)
        .await
        .unwrap();
    assert_eq!(saved.comment_count().await.unwrap(), 3);
    assert!(saved.save(8, 11_990, true).await.unwrap());
    assert!(saved.media().close().await.unwrap().first_error.is_none());
    drop(saved);
    browser.continue_offline().await.unwrap();
    assert!(browser.snapshot().entries.is_empty());
    browser.downloads().await.unwrap();
    assert_eq!(browser.snapshot().entries.len(), 1);
    let again = browser
        .play(browser.snapshot().revision, 0, "tablet".into())
        .await
        .unwrap();
    assert_eq!(browser.restore_comments(again.clone()).await.unwrap(), 1);
    again.filter_comments(vec![], false).await.unwrap();
    assert_eq!(again.comment_count().await.unwrap(), 3);
    assert_eq!(browser.restore_comments(again.clone()).await.unwrap(), 0);
    assert!(again.media().close().await.unwrap().first_error.is_none());
    browser.disable(comment_key).await.unwrap();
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
    assert!(matches!(
        first.save(100, 7000, false).await,
        Err(LibraryError::Closed)
    ));
    drop((second, first, browser, events));
    let restored = TroveMediaBrowser::new(library.clone());
    restored.restore().await.unwrap();
    assert!(restored.snapshot().plugins.is_empty() && restored.snapshot().inactive.is_empty());
    restored.close().await;
    drop(restored);
    let report = library.close().await;
    assert!(report.media_drained && report.first_error.is_none());
    drop(library);

    let reopened = TroveLibrary::open_existing(
        dir.path().join("host").display().to_string(),
        "personal".into(),
        LibraryLocation::Local,
    )
    .await
    .unwrap();
    {
        let files = reopened.native_host().unwrap().files();
        let core = Library::local(files.owner(), "personal");
        let media = core.media();
        let revisions = media.clip_files(&clip).await.unwrap();
        let mut timelines = revisions
            .iter()
            .filter(|f| f.role == MediaFileRole::Timeline);
        let current = timelines.next().unwrap();
        assert!(timelines.next().is_none());
        assert_eq!(current.title, previous.title);
        assert_ne!(current.file.hash, previous.file.hash);
        let mut reader = files.files().open_reader(&current.file.hash).await.unwrap();
        let bytes = reader.read_at(0, current.file.size).unwrap();
        let timeline = Timeline::from_json(&clip, &bytes).unwrap();
        let cues = timeline.range(&clip, 0, u64::MAX).unwrap();
        assert_eq!(
            cues.iter().map(|c| c.time_us).collect::<Vec<_>>(),
            [980_000, 2_999_000, 6_999_000, 9_999_000]
        );
        let old = core.get(previous.item_id.clone()).await.unwrap();
        assert!(old.summary.alive);
        assert_eq!(old.summary.file.unwrap(), previous.file);
        // A separate, ordinary attachment must not override the download.
        media
            .bind_clip_file(&clip, &previous.item_id, MediaFileRole::Timeline)
            .await
            .unwrap();
    }
    let browser = TroveMediaBrowser::new(reopened.clone());
    browser.downloads().await.unwrap();
    let playback = browser
        .play(browser.snapshot().revision, 0, "tablet".into())
        .await
        .unwrap();
    assert!(playback.is_local() && playback.has_subtitle());
    assert_eq!(playback.comment_count().await.unwrap(), 1);
    playback.filter_comments(vec![], false).await.unwrap();
    assert_eq!(playback.comment_count().await.unwrap(), 4);
    assert!(
        playback
            .media()
            .close()
            .await
            .unwrap()
            .first_error
            .is_none()
    );
    drop(playback);
    browser.close().await;
    drop(browser);
    let report = reopened.close().await;
    assert!(report.media_drained && report.first_error.is_none());
}

async fn verify_scrapers(browser: &TroveMediaBrowser, playback: &TroveOnlinePlayback) {
    let mut ids = Vec::new();
    for name in ["alpha", "beta"] {
        let preview = TroveMediaPreview::local(
            r#"{"id":"NAME","apiVersion":1,"version":"1","entry":"main.js",
                "permissions":{"network":[]},"capabilities":["lookupMetadata"],
                "lookupKeys":["title_hints","url","canonical_external_id","release_code","content_hash"]}"#.replace("NAME", name),
            Some(r#"export function lookupMetadata({key}) {
                const row = {id:key.kind,title:"NAME",summary:"Notes NAME",year:2026};
                if (key.hints?.title === "ambiguous") return [row,{id:"other",title:"Same"}];
                return [row];
            }"#.replace("NAME", name)),
        ).unwrap();
        let grant = MediaPluginGrant {
            digest: preview.info().digest,
            instance: "desk".into(),
            base: "https://example.invalid/".into(),
            allow_local: false,
            allow_post: false,
            scraper_id: None,
            access: None,
        };
        ids.push(
            browser
                .install(
                    preview,
                    grant,
                    trove_ffi::MediaTrial::Metadata {
                        query: "Episode".into(),
                    },
                )
                .await
                .unwrap(),
        );
    }
    use MediaMetadataQuery::*;
    for (query, kind) in [
        (
            External {
                provider: "catalog".into(),
                key: "12".into(),
            },
            "canonical_external_id",
        ),
        (
            Release {
                code: "AB-12".into(),
            },
            "release_code",
        ),
        (
            PublicPage {
                address: "https://example.invalid/12".into(),
            },
            "url",
        ),
        (
            Fingerprint {
                algorithm: "example".into(),
                digest: "0123456789abcdef".into(),
            },
            "content_hash",
        ),
    ] {
        let rows = browser.lookup(ids[0].clone(), query).await.unwrap();
        assert_eq!(rows[0].external_id(), kind);
    }
    assert!(
        browser
            .lookup(
                ids[0].clone(),
                PublicPage {
                    address: "https://example.invalid/item?token=private".into()
                }
            )
            .await
            .is_err()
    );
    assert!(
        browser
            .lookup_group(ids.clone(), "ambiguous".into())
            .await
            .is_err()
    );
    assert!(
        browser
            .lookup_group(vec![ids[0].clone(), ids[0].clone()], "Episode".into())
            .await
            .is_err()
    );
    let rows = browser
        .lookup_group(ids.clone(), "Episode".into())
        .await
        .unwrap();
    assert!(!playback.accept(rows.clone()).await.unwrap());
    browser
        .set_metadata_priority(MediaMetadataPriority {
            title: vec!["beta".into(), "alpha".into()],
            summary: vec!["alpha".into()],
        })
        .await
        .unwrap();
    assert!(playback.accept(rows.clone()).await.unwrap());
    let fields = playback.metadata_state().await.unwrap();
    assert_eq!(fields.title.value.as_deref(), Some("beta"));
    assert_eq!(fields.summary.value.as_deref(), Some("Notes alpha"));
    assert_eq!(fields.title.command_id, fields.summary.command_id);
    for key in ids {
        browser.disable(key).await.unwrap();
    }
    assert!(matches!(
        playback.accept(rows).await,
        Err(LibraryError::Cancelled)
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn app_revocation_drains_subscriptions_and_seals_old_browser() {
    let dir = tempfile::tempdir().unwrap();
    let library = TroveLibrary::initialize_local(
        dir.path().join("host").display().to_string(),
        "personal".into(),
    )
    .await
    .unwrap();
    let app = TroveUiApp::from_library(library.clone(), "phone".into(), None).unwrap();
    let first = app.online_media().await.unwrap().unwrap();
    assert!(std::sync::Arc::ptr_eq(
        &first,
        &app.online_media().await.unwrap().unwrap()
    ));
    let feeds = first.subscriptions();
    feeds.start_scheduler().await.unwrap();
    assert!(feeds.snapshot().scheduler_running);
    app.set_read_only_ceiling(true).await.unwrap();
    assert!(first.snapshot().closed && !feeds.snapshot().scheduler_running);
    assert!(matches!(first.restore().await, Err(LibraryError::Closed)));
    assert!(matches!(
        first.metadata_priority().await,
        Err(LibraryError::Closed)
    ));
    assert!(app.online_media().await.unwrap().is_none());
    app.set_read_only_ceiling(false).await.unwrap();
    let second = app.online_media().await.unwrap().unwrap();
    app.set_management_authorization(false, false, None)
        .await
        .unwrap();
    assert!(second.snapshot().closed && app.online_media().await.unwrap().is_none());
    app.set_management_authorization(true, false, None)
        .await
        .unwrap();
    let third = app.online_media().await.unwrap().unwrap();
    assert!(!third.snapshot().closed);
    assert!(app.close().await.clean);
    assert!(third.snapshot().closed);
    assert!(library.close().await.media_drained);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn open_chapters_without_leaking_previous_selection() {
    let dir = tempfile::tempdir().unwrap();
    let library = TroveLibrary::initialize_local(
        dir.path().join("library").display().to_string(),
        "local".into(),
    )
    .await
    .unwrap();
    let browser = TroveMediaBrowser::new(library.clone());
    let preview=TroveMediaPreview::local(
        r#"{"id":"pages","apiVersion":1,"version":"1","entry":"main.js","permissions":{"network":[]},"capabilities":["catalog","detail","resolveStream"]}"#.into(),
        Some(r#"export function catalog({title}) {
            if (title !== "pages") throw Error("missing trial query");
            return {items:[{key:"series",title:"Album"}]};
        }
        export function detail({key,cursor}) {
            if (key !== "series") throw Error("wrong parent")
            if (cursor === "third") return {key,items:[{key:"c",title:"Page C"}]}
            return {key,cursor:"third",items:[{key:"a",title:"Page A"},{key:"b",title:"Page B"}]}
        }
        export function resolveStream(){throw Error("navigation must not open a stream");}"#.into())
    ).unwrap();
    let grant = MediaPluginGrant {
        digest: preview.info().digest,
        instance: "reader".into(),
        base: "https://example.invalid/".into(),
        allow_local: false,
        allow_post: false,
        scraper_id: None,
        access: None,
    };
    let id = browser
        .install(
            preview,
            grant,
            trove_ffi::MediaTrial::Catalog {
                title: "pages".into(),
            },
        )
        .await
        .unwrap();
    browser.browse(id, "pages".into()).await.unwrap();
    let listing = browser.snapshot();
    assert!(listing.entries[0].folder);
    browser.folder(listing.revision, 0).await.unwrap();
    let pages = browser.snapshot();
    assert!(pages.has_parent);
    assert_eq!(pages.entries.len(), 2);
    assert_eq!(pages.entries[1].title, "Page B");
    assert!(!pages.entries[0].folder);
    assert!(pages.has_next);
    browser.next_page(pages.revision).await.unwrap();
    let final_page = browser.snapshot();
    assert!(final_page.has_parent && !final_page.has_next);
    assert_eq!(final_page.entries[0].title, "Page C");
    assert!(matches!(
        browser.parent(pages.revision),
        Err(LibraryError::Cancelled)
    ));
    browser.parent(final_page.revision).unwrap();
    assert_eq!(browser.snapshot().entries[0].title, "Album");
    assert!(matches!(
        browser.play(pages.revision, 0, "reader".into()).await,
        Err(LibraryError::Cancelled)
    ));
    browser.close().await;
    assert!(library.close().await.media_drained);
}

#[path = "media_online/trials.rs"]
mod trials;

#[path = "media_online/comment_race.rs"]
mod comment_race;
