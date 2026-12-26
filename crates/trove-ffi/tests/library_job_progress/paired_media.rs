use super::{WORKSPACE, open_pair};
use trove_core::library::{
    ItemContentKind, ItemMutation, Library,
    catalog::FILE_TYPE,
    media::{MediaFileRole, MediaSource},
};
use trove_ffi::{
    LibraryError, LibraryLocation, MediaError, TroveLibrary, TroveMediaBrowser, WorkPriority,
};
use weft_core::proto::weft::items::v1::{ItemSpaceKey, PairRequest};

#[allow(dead_code)]
#[path = "../library_media_support/mod.rs"]
mod support;

async fn seed_clip(h: &support::Harness, library: &Library, fixtures: &std::path::Path) -> String {
    let media = library.media();
    media.initialize().await.unwrap();
    let source = MediaSource {
        instance: "paired.library".into(),
        work: "work".into(),
        season: "s1".into(),
        episode: "e1".into(),
        cut: "full".into(),
        source: "main".into(),
        revision: "v1".into(),
    };
    let clip = media.register(&source, "Episode").await.unwrap().clip_id;
    for (name, mime, role) in [
        ("e1.mp4", "video/mp4", MediaFileRole::Primary),
        ("e1.srt", "application/x-subrip", MediaFileRole::Subtitle),
    ] {
        let file = h.import_path(&fixtures.join(name), mime).await;
        let created = library
            .apply(
                h.command(),
                None,
                vec![ItemMutation::Create {
                    temp_id: "file".into(),
                    kind: ItemContentKind::File,
                    types: vec![FILE_TYPE.into()],
                    title: name.into(),
                    properties: Default::default(),
                    file: Some(file),
                }],
            )
            .await
            .unwrap();
        let id = &created.created_items["file"];
        h.host
            .files()
            .owner()
            .item_mark_local_ready(library.space(), id.clone())
            .await
            .unwrap();
        media.bind_clip_file(&clip, id, role).await.unwrap();
    }
    clip
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the generated media fixtures"]
async fn paired_clip_resume_and_revocation() {
    let fixtures = support::env_path("TROVE_MEDIA_FIXTURES");
    let original = std::fs::read(fixtures.join("e1.mp4")).unwrap();
    let h = support::Harness::open().await;
    let authority = Library::local(h.host.files().owner(), WORKSPACE);
    let clip = seed_clip(&h, &authority, &fixtures).await;
    let pair = open_pair(&h.host, h.temporary.path()).await;
    let local = TroveLibrary::from_host(pair.mac.clone(), WORKSPACE.into(), LibraryLocation::Local)
        .await
        .unwrap();
    let browser = TroveMediaBrowser::new(local.clone());
    browser
        .paired_files("authority".into(), true)
        .await
        .unwrap();
    let page = browser.snapshot();
    assert_eq!(page.entries.len(), 1);
    assert_eq!(page.entries[0].title, "e1.mp4");
    assert!(!page.entries[0].folder);
    let first = browser
        .play(page.revision, 0, "phone".into())
        .await
        .unwrap();
    assert_eq!(first.clip_id(), clip);
    assert!(first.is_filed() && !first.is_local());
    assert!(first.has_subtitle());
    assert!(first.save(1, 4200, false).await.unwrap());
    let heads = authority.media().resume(&clip).await.unwrap();
    assert_eq!(heads.len(), 1);
    assert_eq!(heads[0].device, "phone");
    assert_eq!(heads[0].position_ms, 4200);
    assert!(first.media().close().await.unwrap().first_error.is_none());
    browser.close().await;
    drop((first, browser));

    let browser = TroveMediaBrowser::new(local.clone());
    browser
        .paired_files("authority".into(), false)
        .await
        .unwrap();
    let page = browser.snapshot();
    assert_eq!(page.entries.len(), 1);
    let resumed = browser.play(page.revision, 0, "tv".into()).await.unwrap();
    assert_eq!(resumed.clip_id(), clip);
    assert_eq!(resumed.position_ms(), 4200);
    let session = resumed.media();
    let generation = session.snapshot().generation;
    let read = || {
        session
            .read_at(generation, 65536, 4096, WorkPriority::Visible)
            .unwrap()
    };
    let mut actual = [0; 4096];
    read().wait().await.unwrap().copy_into(&mut actual).unwrap();
    assert_eq!(actual.as_slice(), &original[65536..65536 + actual.len()]);

    // Disable the Library pairing while both the session and its cached bytes are live.
    let owner = pair.mac.files().owner();
    let record = owner
        .paired_record("trove", WORKSPACE, "authority")
        .await
        .unwrap();
    owner
        .item_pair(PairRequest {
            pairing_id: record.id,
            scope: Some(ItemSpaceKey {
                app_id: record.app_id,
                workspace_id: record.workspace_id,
                ..Default::default()
            })
            .into(),
            base_url: record.base_url,
            trusted_cert_pem: record.trusted_cert_pem,
            bearer_token: record.bearer_token,
            enabled: false,
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(matches!(read().wait().await, Err(MediaError::Io)));
    assert!(matches!(
        resumed.save(1, 8000, false).await,
        Err(LibraryError::PermissionDenied)
    ));
    assert!(matches!(
        browser.play(page.revision, 0, "tv".into()).await,
        Err(LibraryError::PermissionDenied)
    ));
    assert!(matches!(
        browser.paired_files("authority".into(), true).await,
        Err(LibraryError::PermissionDenied)
    ));
    assert_eq!(
        authority.media().resume(&clip).await.unwrap()[0].position_ms,
        4200
    );

    session.close().await.unwrap();
    browser.close().await;
    drop((resumed, session, browser));
    support::drained(&local.close().await, false);
    drop((local, owner, authority));
    pair.close().await;
    h.close().await;
}
