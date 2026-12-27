#![cfg(all(unix, not(target_os = "tvos")))]

use std::sync::Arc;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};
use trove_ffi::{
    LibraryError,
    MediaMetadataField::{Summary, Title},
    MediaMetadataPriority, MediaPluginGrant, TroveLibrary, TroveMediaBrowser, TroveMediaPreview,
    TroveOnlinePlayback,
};

const NFO: &[u8] = include_bytes!("../../trove-core/tests/media/harbor.nfo");

// The online opener requires one versioned range probe. Close the fixture before
// parsing any NFO to exercise the metadata path without a running upstream.
async fn play(browser: &TroveMediaBrowser) -> Arc<TroveOnlinePlayback> {
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", server.local_addr().unwrap());
    let probe = tokio::spawn(async move {
        let (mut stream, _) = server.accept().await.unwrap();
        let mut head = vec![];
        while !head.ends_with(b"\r\n\r\n") {
            assert!(head.len() < 16384);
            head.push(stream.read_u8().await.unwrap());
        }
        let request = String::from_utf8(head).unwrap().to_ascii_lowercase();
        assert!(request.starts_with("get /episode "));
        assert!(request.contains("range: bytes=0-0"));
        stream.write_all(b"HTTP/1.1 206 Partial Content\r\nContent-Length: 1\r\nContent-Range: bytes 0-0/128\r\nETag: \"episode-v1\"\r\nConnection: close\r\n\r\nY").await.unwrap();
    });
    let preview = TroveMediaPreview::local(
        r#"{"id":"shelf","apiVersion":1,"version":"1","entry":"main.js","permissions":{"network":[]},"capabilities":["catalog"]}"#.into(),
        Some(r#"export function catalog(){return {items:[{key:"e1",title:"Original",stream:"/episode"}]}}"#.into())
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
    browser.browse(key, String::new()).await.unwrap();
    let playback = browser
        .play(browser.snapshot().revision, 0, "phone".into())
        .await
        .unwrap();
    probe.await.unwrap();
    playback
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn selected_nfo_and_field_undo_on_native_playback() {
    let dir = tempfile::tempdir().unwrap();
    let library = TroveLibrary::initialize_local(
        dir.path().join("host").display().to_string(),
        "personal".into(),
    )
    .await
    .unwrap();
    let browser = TroveMediaBrowser::new(library.clone());
    let playback = Box::pin(play(&browser)).await;
    let initial = playback.metadata_state().await.unwrap();
    assert_eq!(initial.title.value.as_deref(), Some("Original"));
    assert!(initial.title.provider.is_none() && !initial.title.locked);
    let invalid =
        br#"<!DOCTYPE movie SYSTEM "file:///unselected"><movie><title>bad</title></movie>"#;
    assert!(matches!(
        playback.preview_nfo(invalid.to_vec()),
        Err(LibraryError::InvalidInput)
    ));
    assert!(matches!(
        playback.apply_nfo(invalid.to_vec()).await,
        Err(LibraryError::InvalidInput)
    ));
    let candidate = playback.preview_nfo(NFO.to_vec()).unwrap();
    assert_eq!(candidate.title.as_deref(), Some("海港 & 灯塔"));
    assert_eq!(
        candidate.summary.as_deref(),
        Some("雨夜，守塔人看见一艘小船。")
    );
    assert_eq!(
        playback.metadata_state().await.unwrap().title.value,
        initial.title.value
    );
    assert_eq!(
        browser.metadata_priority().await.unwrap(),
        MediaMetadataPriority::default()
    );
    assert!(!playback.apply_nfo(NFO.to_vec()).await.unwrap());
    let priority = MediaMetadataPriority {
        title: vec!["local.nfo".into()],
        summary: vec!["other".into(), "local.nfo".into()],
    };
    browser
        .set_metadata_priority(priority.clone())
        .await
        .unwrap();
    assert_eq!(browser.metadata_priority().await.unwrap(), priority);
    assert!(playback.apply_nfo(NFO.to_vec()).await.unwrap());
    assert!(!playback.apply_nfo(NFO.to_vec()).await.unwrap());
    let current = playback.metadata_state().await.unwrap();
    assert_eq!(current.title.value, candidate.title);
    assert_eq!(current.summary.value, candidate.summary);
    assert_eq!(current.title.provider.as_deref(), Some("local.nfo"));
    assert_eq!(current.title.revision, Some(candidate.revision));
    let command = current.title.command_id.unwrap();
    assert_eq!(current.summary.command_id.as_ref(), Some(&command));

    playback.edit_metadata(Title, None, true).await.unwrap();
    assert!(playback.metadata_state().await.unwrap().title.locked);
    assert!(
        !playback
            .undo_metadata(Title, command.clone())
            .await
            .unwrap()
    );
    playback.edit_metadata(Title, None, false).await.unwrap();
    assert!(
        playback
            .undo_metadata(Title, command.clone())
            .await
            .unwrap()
    );
    let partial = playback.metadata_state().await.unwrap();
    assert_eq!(partial.title.value, initial.title.value);
    assert_eq!(partial.summary.value, candidate.summary);
    playback
        .edit_metadata(Summary, Some("My notes".into()), true)
        .await
        .unwrap();
    assert!(playback.apply_nfo(NFO.to_vec()).await.unwrap());
    assert!(!playback.undo_metadata(Summary, command).await.unwrap());
    let edited = playback.metadata_state().await.unwrap();
    assert_eq!(edited.title.value, candidate.title);
    assert_eq!(edited.summary.value.as_deref(), Some("My notes"));
    assert!(edited.summary.locked && edited.summary.command_id.is_none());
    assert!(edited.summary.provider.is_none() && edited.summary.revision.is_none());
    let preview = TroveMediaPreview::local(
        r#"{"id":"cast","apiVersion":1,"version":"1","entry":"main.js","permissions":{"network":[]},"capabilities":["lookupMetadata"],"lookupKeys":["title_hints"]}"#.into(),
        Some(r#"export function lookupMetadata(){return [{id:"cast",title:"Original",authors:[{external_id:"lee",display_name:"Lee",role:"actor"},{external_id:"lee",display_name:"Lee",role:"director"}]}]}"#.into())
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
    let key = browser
        .install(
            preview,
            grant,
            trove_ffi::MediaTrial::Metadata {
                query: "Original".into(),
            },
        )
        .await
        .unwrap();
    let row = browser
        .lookup(key, "Original".into())
        .await
        .unwrap()
        .remove(0);
    let batch = playback.accept_authors(row.clone()).await.unwrap().unwrap();
    assert!(
        playback
            .accept_authors(row.clone())
            .await
            .unwrap()
            .is_none()
    );
    let batches = playback.author_commands().await.unwrap();
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].command_id, batch);
    assert_eq!(
        batches[0]
            .authors
            .iter()
            .map(|a| (a.name.as_str(), a.role.as_str()))
            .collect::<Vec<_>>(),
        [("Lee", "actor"), ("Lee", "director")]
    );
    assert!(playback.undo_authors(batch.clone()).await.unwrap());
    assert!(playback.author_commands().await.unwrap().is_empty());
    assert!(!playback.undo_authors(batch.clone()).await.unwrap());
    assert!(playback.accept_authors(row).await.unwrap().is_some());
    assert!(!playback.undo_authors(batch.clone()).await.unwrap());
    assert!(
        playback
            .media()
            .close()
            .await
            .unwrap()
            .first_error
            .is_none()
    );
    browser.close().await;
    assert!(matches!(
        playback.undo_authors(batch).await,
        Err(LibraryError::Closed)
    ));
    // Closing the browser revokes both the browser and existing playback handles.
    assert!(matches!(
        browser.metadata_priority().await,
        Err(LibraryError::Closed)
    ));
    assert!(matches!(
        browser.set_metadata_priority(priority).await,
        Err(LibraryError::Closed)
    ));
    assert!(matches!(
        playback.metadata_state().await,
        Err(LibraryError::Closed)
    ));
    assert!(matches!(
        playback
            .edit_metadata(Title, Some("late".into()), false)
            .await,
        Err(LibraryError::Closed)
    ));
    assert!(matches!(
        playback.apply_nfo(NFO.to_vec()).await,
        Err(LibraryError::Closed)
    ));
    assert!(matches!(
        playback
            .undo_metadata(Title, edited.title.command_id.unwrap())
            .await,
        Err(LibraryError::Closed)
    ));
    assert_eq!(
        playback.preview_nfo(NFO.to_vec()).unwrap().title,
        candidate.title
    );
    drop(playback);
    drop(browser);
    assert!(library.close().await.media_drained);
}
