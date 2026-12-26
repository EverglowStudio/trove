use super::{converge, scenario, serve, source};
use std::{path::Path, sync::Arc};
use trove_core::library::{
    ItemContentKind, ItemFile, ItemMutation, Library,
    catalog::FILE_TYPE,
    media::{
        MediaFile, MediaFileRole, MediaMetadata, MediaSource, MetadataPriority, PlaybackStart,
    },
};
use weft_core::{client::Client, files::FileStore, items::LocalFileStatus, service::Owner};

const HEADER: &[u8] = b"YUV4MPEG2 W2 H2 F1:1 Ip A1:1 C420jpeg\n";
const FRAME_BYTES: u64 = 12;

// Eight one-second 2x2 YUV frames with a distinct luminance per second.
fn movie() -> Vec<u8> {
    let mut data = HEADER.to_vec();
    for frame in 0..8u8 {
        data.extend_from_slice(b"FRAME\n");
        data.extend_from_slice(&[16 + frame; 4]);
        data.extend_from_slice(&[128, 128]);
    }
    data
}

async fn device(root: &Path) -> (Arc<Owner>, Library) {
    let owner = Owner::open(&format!("sqlite:{}", root.join("db.sqlite").display()))
        .await
        .unwrap();
    let path = root.join("cas");
    let store = tokio::task::spawn_blocking(move || FileStore::open(path))
        .await
        .unwrap()
        .unwrap();
    owner.attach_files(store).unwrap();
    let library = Library::local(owner.clone(), "media-handoff");
    (owner, library)
}

async fn import(
    owner: &Owner,
    lib: &Library,
    root: &Path,
    name: &str,
    mime: &str,
    bytes: &[u8],
) -> String {
    let path = root.join(name);
    std::fs::write(&path, bytes).unwrap();
    let manifest = owner.files().unwrap().import_file(path).await.unwrap();
    let created = lib
        .apply(
            format!("import-{name}"),
            None,
            vec![ItemMutation::Create {
                temp_id: "file".into(),
                kind: ItemContentKind::File,
                types: vec![FILE_TYPE.into()],
                title: name.into(),
                properties: Default::default(),
                file: Some(ItemFile {
                    hash: manifest.hash,
                    size: manifest.size,
                    media_type: mime.into(),
                }),
            }],
        )
        .await
        .unwrap();
    let id = created.created_items["file"].clone();
    let ready = owner
        .item_mark_local_ready(lib.space(), id.clone())
        .await
        .unwrap();
    assert_eq!(ready.status, LocalFileStatus::Ready);
    id
}

async fn read(owner: &Owner, file: &MediaFile, start: u64, end: u64) -> Vec<u8> {
    let mut reader = owner
        .files()
        .unwrap()
        .open_reader(&file.file.hash)
        .await
        .unwrap();
    tokio::task::spawn_blocking(move || reader.read_at(start, end).unwrap().to_vec())
        .await
        .unwrap()
}

#[tokio::test]
async fn clip_files_and_paused_frame_survive_reopen_and_one_sync() {
    scenario(handoff).await;
}

async fn handoff() {
    use MediaFileRole::*;
    let phone = tempfile::tempdir().unwrap();
    let tv = tempfile::tempdir().unwrap();
    let (owner, lib) = device(phone.path()).await;
    let media = lib.media();
    media.initialize().await.unwrap();
    let binding = media.register(&source(), "Episode").await.unwrap();
    let clip = &binding.clip_id;
    let other = media
        .register(
            &MediaSource {
                episode: "e2".into(),
                ..source()
            },
            "Episode",
        )
        .await
        .unwrap();
    let video = movie();
    let fixtures = [
        (Primary, "episode.y4m", "video/x-yuv4mpeg", video.as_slice()),
        (
            Subtitle,
            "episode.srt",
            "application/x-subrip",
            b"1\n00:00:03,000 --> 00:00:04,000\nFrame three\n".as_slice(),
        ),
        (
            Timeline,
            "episode.xml",
            "application/xml",
            br#"<i><d p="3,1,25,16777215">Frame three</d></i>"#.as_slice(),
        ),
    ];
    for (role, name, mime, bytes) in fixtures {
        let id = import(&owner, &lib, phone.path(), name, mime, bytes).await;
        if role == Primary {
            media.bind_file(clip, &id).await.unwrap();
        }
        media.bind_clip_file(clip, &id, role).await.unwrap();
        media.bind_clip_file(clip, &id, role).await.unwrap();
    }
    assert!(media.clip_files(&other.clip_id).await.unwrap().is_empty());
    assert!(
        media
            .bind_clip_file(clip, &binding.source_id, Subtitle)
            .await
            .is_err()
    );
    let session = media
        .start(clip, "phone", PlaybackStart::Resume)
        .await
        .unwrap();
    assert!(media.save(&session, 1, 3000, false).await.unwrap());
    drop(lib);
    owner.close().await.unwrap();
    drop(owner);

    let (a, la) = device(phone.path()).await;
    la.media().initialize().await.unwrap();
    let local = la.media().clip_files(clip).await.unwrap();
    assert_eq!(local.len(), 3);
    for (item, (role, name, _, bytes)) in local.iter().zip(fixtures) {
        assert!(item.local_ready);
        assert_eq!(item.role, role);
        assert_eq!(item.title, name);
        assert_eq!(read(&a, item, 0, item.file.size).await, bytes);
        let reverse = la.media().clips_for_file(&item.item_id).await.unwrap();
        if role == Primary {
            assert_eq!(reverse, std::slice::from_ref(clip));
        } else {
            assert!(reverse.is_empty());
        }
    }
    assert_eq!(
        la.catalog()
            .files_for_work(&binding.work_id)
            .await
            .unwrap()
            .len(),
        1
    );
    let (b, lb) = device(tv.path()).await;
    // Join the existing space before installing any schema on the new device.
    let (mut pair, stop, server) = serve(&a, &la).await;
    b.item_pair(pair.clone()).await.unwrap();
    converge(&la, &lb).await;
    pair.enabled = false;
    b.item_pair(pair).await.unwrap();
    stop.cancel();
    server.await.unwrap().unwrap();
    drop(la);
    a.close().await.unwrap();

    let remote = lb.media().clip_files(clip).await.unwrap();
    assert_eq!(remote.len(), 3);
    for (missing, ready) in remote.iter().zip(&local) {
        assert!(!missing.local_ready);
        assert_eq!(missing.item_id, ready.item_id);
        assert_eq!(missing.file, ready.file);
        assert_eq!(missing.role, ready.role);
        assert!(
            b.files()
                .unwrap()
                .open_reader(&missing.file.hash)
                .await
                .is_err()
        );
    }

    // Independently acquire only the movie on TV. Item sync never fetches bytes.
    let path = tv.path().join("video.y4m");
    std::fs::write(&path, video).unwrap();
    let movie = b.files().unwrap().import_file(path).await.unwrap();
    assert_eq!(movie.hash, remote[0].file.hash);
    assert!(!lb.media().clip_files(clip).await.unwrap()[0].local_ready);
    b.item_mark_local_ready(lb.space(), remote[0].item_id.clone())
        .await
        .unwrap();
    let available = lb.media().clip_files(clip).await.unwrap();
    assert!(available[0].local_ready);
    assert!(available[1..].iter().all(|f| !f.local_ready));
    let ids = lb
        .media()
        .clips_for_file(&available[0].item_id)
        .await
        .unwrap();
    assert_eq!(ids, std::slice::from_ref(clip));
    let resumed = lb
        .media()
        .start(&ids[0], "tv", PlaybackStart::Resume)
        .await
        .unwrap();
    assert_eq!(resumed.round_id, session.round_id);
    assert_eq!(resumed.position_ms, 3000);
    let offset = HEADER.len() as u64 + FRAME_BYTES * (resumed.position_ms / 1000);
    assert_eq!(
        read(&b, &available[0], offset, offset + FRAME_BYTES).await,
        b"FRAME\n\x13\x13\x13\x13\x80\x80"
    );

    for provider in ["one", "two"] {
        let candidate = MediaMetadata {
            provider: provider.into(),
            revision: "1".into(),
            title: Some(format!("Title {provider}")),
            summary: None,
        };
        let priority = MetadataPriority {
            title: vec![provider.into()],
            summary: vec![],
        };
        lb.media()
            .apply_metadata(&binding.work_id, &[candidate], &priority)
            .await
            .unwrap();
        assert_eq!(
            lb.media().resume(clip).await.unwrap(),
            std::slice::from_ref(&resumed)
        );
    }
    assert_eq!(
        lb.get(binding.work_id.clone()).await.unwrap().summary.title,
        "Title two"
    );
    drop(lb);
    b.close().await.unwrap();
    drop(b);
    let (b, lb) = device(tv.path()).await;
    lb.media().initialize().await.unwrap();
    assert_eq!(lb.media().clip_files(clip).await.unwrap(), available);
    assert_eq!(lb.media().resume(clip).await.unwrap(), [resumed]);
    let metadata_only = Library::new(Client::direct(b.clone()), lb.space().workspace_id);
    assert!(
        metadata_only
            .media()
            .clip_files(clip)
            .await
            .unwrap()
            .iter()
            .all(|f| !f.local_ready)
    );
    drop(metadata_only);

    let main = &available[0];
    lb.media()
        .bind_file(&other.clip_id, &main.item_id)
        .await
        .unwrap();
    let mut clips = [clip.clone(), other.clip_id.clone()];
    clips.sort();
    assert_eq!(
        lb.media().clips_for_file(&main.item_id).await.unwrap(),
        clips
    );
    assert_eq!(
        lb.media().clip_files(&other.clip_id).await.unwrap(),
        std::slice::from_ref(main)
    );
    drop(lb);
    b.close().await.unwrap();
}
