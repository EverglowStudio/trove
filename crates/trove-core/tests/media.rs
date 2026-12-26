#![cfg(not(target_arch = "wasm32"))]

use trove_core::library::{
    Library,
    media::{MediaSource, PlaybackStart::*},
};
use weft_core::service::Owner;

fn source() -> MediaSource {
    MediaSource {
        instance: "demo.library".into(),
        work: "w1".into(),
        season: "s1".into(),
        episode: "e1".into(),
        cut: "full".into(),
        source: "main".into(),
        revision: "v1".into(),
    }
}

#[tokio::test]
async fn media_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("media.db").display());
    let owner = Owner::open(&url).await.unwrap();
    let library = Library::local(owner.clone(), "personal");
    let media = library.media();
    media.initialize().await.unwrap();
    let binding = media.register(&source(), "Same title").await.unwrap();
    assert_eq!(
        binding,
        media.register(&source(), "New scraper").await.unwrap()
    );
    assert_eq!(
        library
            .get(binding.work_id.clone())
            .await
            .unwrap()
            .summary
            .title,
        "Same title"
    );
    for other in [
        MediaSource {
            instance: "other".into(),
            ..source()
        },
        MediaSource {
            work: "w2".into(),
            ..source()
        },
    ] {
        let unrelated = media.register(&other, "Same title").await.unwrap();
        assert_ne!(binding.work_id, unrelated.work_id);
        assert_ne!(binding.clip_id, unrelated.clip_id);
    }
    for other in [
        MediaSource {
            season: "s2".into(),
            ..source()
        },
        MediaSource {
            episode: "e2".into(),
            ..source()
        },
        MediaSource {
            cut: "short".into(),
            ..source()
        },
    ] {
        let different = media.register(&other, "Same title").await.unwrap();
        assert_eq!(binding.work_id, different.work_id);
        assert_ne!(binding.clip_id, different.clip_id);
    }
    let revision = media
        .register(
            &MediaSource {
                revision: "v2".into(),
                ..source()
            },
            "Same title",
        )
        .await
        .unwrap();
    assert_eq!(binding.clip_id, revision.clip_id);
    assert_ne!(binding.source_id, revision.source_id);
    assert!(
        media
            .register(
                &MediaSource {
                    source: "https://media.example/path".into(),
                    ..source()
                },
                "title"
            )
            .await
            .is_err()
    );
    media.set_favorite(&binding.work_id, true).await.unwrap();
    media.set_favorite(&binding.work_id, true).await.unwrap();

    use trove_core::library::{ItemContentKind, ItemFile, ItemMutation, catalog::FILE_TYPE};
    let created = library
        .apply(
            "file-import".into(),
            None,
            vec![ItemMutation::Create {
                temp_id: "file".into(),
                kind: ItemContentKind::File,
                types: vec![FILE_TYPE.into()],
                title: "movie.mp4".into(),
                properties: Default::default(),
                file: Some(ItemFile {
                    hash: "a".repeat(64),
                    size: 40,
                    media_type: "video/mp4".into(),
                }),
            }],
        )
        .await
        .unwrap();
    let file = &created.created_items["file"];
    media.bind_file(&binding.clip_id, file).await.unwrap();
    media.bind_file(&binding.clip_id, file).await.unwrap();
    assert!(
        media
            .bind_file(&binding.clip_id, &binding.work_id)
            .await
            .is_err()
    );
    assert_eq!(
        library
            .catalog()
            .files_for_work(&binding.work_id)
            .await
            .unwrap()[0]
            .summary
            .id,
        *file
    );
    let phone = media
        .start(&binding.clip_id, "phone", Resume)
        .await
        .unwrap();
    assert!(media.save(&phone, 2, 78000, false).await.unwrap());
    assert!(!media.save(&phone, 1, 96000, false).await.unwrap());
    assert!(!media.save(&phone, 2, 1000, true).await.unwrap());
    drop(library);
    owner.close().await.unwrap();

    let owner = Owner::open(&url).await.unwrap();
    let library = Library::local(owner.clone(), "personal");
    let media = library.media();
    media.initialize().await.unwrap();
    assert!(media.is_favorite(&binding.work_id).await.unwrap());
    media.set_favorite(&binding.work_id, false).await.unwrap();
    assert!(!media.is_favorite(&binding.work_id).await.unwrap());
    let sources = media.sources(&binding.work_id).await.unwrap();
    assert_eq!(sources.len(), 5);
    assert!(sources.contains(&(binding.clone(), source())));
    let handoff = media.start(&binding.clip_id, "tv", Resume).await.unwrap();
    assert_eq!(handoff.position_ms, 78000);
    assert_eq!(handoff.round_id, phone.round_id);
    assert!(media.save(&handoff, 1, 50000, false).await.unwrap());
    assert_eq!(
        media.continue_watching().await.unwrap()[0].position_ms,
        50000
    );
    assert!(media.save(&handoff, 2, 100000, true).await.unwrap());
    assert!(media.continue_watching().await.unwrap().is_empty());
    assert!(
        media
            .continue_page(String::new())
            .await
            .unwrap()
            .rows
            .is_empty()
    );
    let fresh = media.start(&binding.clip_id, "mac", Rewatch).await.unwrap();
    assert_eq!(fresh.position_ms, 0);
    assert_ne!(fresh.round_id, phone.round_id);
    assert!(!media.save(&handoff, 3, 90000, false).await.unwrap());
    assert_eq!(media.resume(&binding.clip_id).await.unwrap(), [fresh]);
    drop(library);
    owner.close().await.unwrap();
}

async fn converge(lib_a: &Library, lib_b: &Library) {
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        let mut tick = tokio::time::interval(std::time::Duration::from_millis(20));
        loop {
            tick.tick().await;
            let sa = lib_a.state().await.unwrap();
            let sb = lib_b.state().await.unwrap();
            if sa.pending == 0 && sb.pending == 0 && sa.applied_version == sb.applied_version {
                break;
            }
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn disconnected_playback() {
    let dir = tempfile::tempdir().unwrap();
    let owner = Owner::open(&format!("sqlite:{}", dir.path().join("node.db").display()))
        .await
        .unwrap();
    scenario(|| sync_playback(owner)).await;
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an empty isolated PostgreSQL test database"]
async fn disconnected_postgres_playback() {
    let url = std::env::var("TROVE_MEDIA_TEST_DATABASE_URL").unwrap();
    Owner::migrate(&url).await.unwrap();
    let owner = Owner::open_existing(&url).await.unwrap();
    scenario(|| sync_playback(owner)).await;
}

// Construct large test futures outside the poll frame on the default test stack.
#[inline(never)]
fn scenario<F: std::future::Future>(make: impl FnOnce() -> F) -> std::pin::Pin<Box<F>> {
    Box::pin(make())
}

async fn serve(
    owner_a: &std::sync::Arc<Owner>,
    lib_a: &Library,
) -> (
    weft_core::proto::weft::items::v1::PairRequest,
    weft_core::CancellationToken,
    tokio::task::JoinHandle<std::io::Result<()>>,
) {
    use weft_core::{
        CancellationToken, lan,
        proto::weft::items::v1::{ItemSpaceKey, PairRequest},
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let token = uuid::Uuid::now_v7().to_string();
    let stop = CancellationToken::new();
    let expected_space = lib_a.space();
    let authorize: weft_core::rpc::ItemSpaceAuthorizer = std::sync::Arc::new(move |_ctx, space| {
        if *space == expected_space {
            Ok(())
        } else {
            Err(weft_core::ConnectError::permission_denied(
                "unauthorized media sync space",
            ))
        }
    });
    let server = tokio::spawn(lan::serve_ssh_loopback(
        listener,
        owner_a.clone(),
        authorize,
        stop.clone(),
        lan::AccessConfig::new(&token).unwrap(),
    ));
    let pair = PairRequest {
        pairing_id: "media-merge".into(),
        scope: Some(ItemSpaceKey {
            app_id: lib_a.space().app_id,
            workspace_id: lib_a.space().workspace_id,
            ..Default::default()
        })
        .into(),
        base_url: endpoint,
        bearer_token: token,
        ssh_loopback: true,
        enabled: true,
        ..Default::default()
    };

    (pair, stop, server)
}

async fn sync_playback(owner_a: std::sync::Arc<Owner>) {
    let dir = tempfile::tempdir().unwrap();
    let owner_b = Owner::open(&format!(
        "sqlite:{}",
        dir.path().join("mobile.db").display()
    ))
    .await
    .unwrap();
    let lib_a = Library::local(owner_a.clone(), "medias");
    let lib_b = Library::local(owner_b.clone(), "medias");
    // Poll the two independent phases as siblings so the debug build does
    // not retain the entire checkpoint poll frame during Catalog transactions.
    let (pair, stop, server) = serve(&owner_a, &lib_a).await;
    let binding = scenario(|| sync_checkpoints(&lib_a, &lib_b, &owner_b, pair)).await;
    scenario(|| sync_catalog(&lib_a, &lib_b, binding)).await;
    stop.cancel();
    server.await.unwrap().unwrap();
    drop((lib_a, lib_b));
    owner_b.close().await.unwrap();
    owner_a.close().await.unwrap();
}

async fn sync_checkpoints(
    lib_a: &Library,
    lib_b: &Library,
    owner_b: &std::sync::Arc<Owner>,
    mut pair: weft_core::proto::weft::items::v1::PairRequest,
) -> trove_core::library::media::MediaBinding {
    let a = lib_a.media();
    let b = lib_b.media();
    a.initialize().await.unwrap();
    let binding = a.register(&source(), "Episode").await.unwrap();
    let clip = &binding.clip_id;
    let phone = a.start(clip, "phone", Resume).await.unwrap();
    a.save(&phone, 1, 60000, false).await.unwrap();
    owner_b.item_pair(pair.clone()).await.unwrap();

    converge(lib_a, lib_b).await;
    pair.enabled = false;
    owner_b.item_pair(pair.clone()).await.unwrap();
    a.set_favorite(&binding.work_id, true).await.unwrap();
    b.set_favorite(&binding.work_id, true).await.unwrap();
    let tablet = b.start(clip, "tablet", Resume).await.unwrap();
    assert_eq!(tablet.position_ms, 60000);
    b.save(&tablet, 1, 90000, false).await.unwrap();
    let mac = a.start(clip, "mac", Rewatch).await.unwrap();
    a.save(&mac, 1, 15000, false).await.unwrap();
    assert_eq!(a.resume(clip).await.unwrap().len(), 1);
    assert_eq!(b.resume(clip).await.unwrap().len(), 1);
    pair.enabled = true;
    owner_b.item_pair(pair.clone()).await.unwrap();
    converge(lib_a, lib_b).await;
    let heads = a.resume(clip).await.unwrap();
    assert_eq!(heads, b.resume(clip).await.unwrap());
    assert_eq!(heads.len(), 2);
    assert!(
        heads
            .iter()
            .any(|h| h.position_ms == 90000 && h.round_id == phone.round_id)
    );
    assert!(
        heads
            .iter()
            .any(|h| h.position_ms == 15000 && h.round_id == mac.round_id)
    );
    assert!(b.start(clip, "tv", Resume).await.is_err());
    assert!(b.save(&mac, 2, 50000, false).await.is_err());
    pair.enabled = false;
    owner_b.item_pair(pair.clone()).await.unwrap();
    let conflict = b.continue_page(String::new()).await.unwrap();
    assert_eq!(conflict.rows.len(), 1);
    assert_eq!(conflict.rows[0].sessions, heads);
    let selected = b
        .start(clip, "tv", Choose(mac.session_id.clone()))
        .await
        .unwrap();
    assert_eq!(selected.position_ms, 15000);
    assert_eq!(selected.predecessors.len(), 2);
    // The original player can still commit while disconnected. Its late
    // checkpoint must not change either the selected position or the heads.
    assert!(a.save(&mac, 2, 84000, false).await.unwrap());
    pair.enabled = true;
    owner_b.item_pair(pair.clone()).await.unwrap();
    converge(lib_a, lib_b).await;
    assert_eq!(a.resume(clip).await.unwrap(), [selected]);
    assert!(!a.save(&mac, 3, 99000, false).await.unwrap());
    assert!(!b.save(&tablet, 5, 100000, true).await.unwrap());
    assert!(b.is_favorite(&binding.work_id).await.unwrap());
    b.set_favorite(&binding.work_id, false).await.unwrap();
    converge(lib_a, lib_b).await;
    assert!(!a.is_favorite(&binding.work_id).await.unwrap());
    a.set_favorite(&binding.work_id, true).await.unwrap();
    converge(lib_a, lib_b).await;
    assert!(b.is_favorite(&binding.work_id).await.unwrap());
    binding
}

async fn sync_catalog(
    lib_a: &Library,
    lib_b: &Library,
    binding: trove_core::library::media::MediaBinding,
) {
    let clip = &binding.clip_id;
    let a = lib_a.media();
    let b = lib_b.media();
    use trove_core::library::{
        catalog::{facts::SUMMARY_PROPERTY, projection::WorkMetadataPatch},
        media::{MediaMetadata, MetadataPriority},
    };
    let work = &binding.work_id;
    let priority = MetadataPriority {
        title: vec!["first".into(), "second".into()],
        summary: vec!["second".into(), "first".into()],
    };
    let first = MediaMetadata {
        provider: "first".into(),
        revision: "v1".into(),
        title: Some("Original".into()),
        summary: Some("First summary".into()),
    };
    let second = MediaMetadata {
        provider: "second".into(),
        revision: "v1".into(),
        title: Some("Alternate".into()),
        summary: Some("Second summary".into()),
    };
    use trove_core::library::media::PluginReference;
    let reference = PluginReference {
        id: "demo.meta".into(),
        version: "1.2.0".into(),
        digest: "a".repeat(64),
        repository: "https://media.example/index.json".into(),
    };
    for invalid in [
        "https://media.example/index.json?token=bad",
        "https://account:@media.example/index.json",
        "https://localhost/index.json",
        "http://media.example/index.json",
        "https://media.example/%61pi",
        "https://media.example/index.json#key",
    ] {
        assert!(
            a.put_plugin(&PluginReference {
                repository: invalid.into(),
                ..reference.clone()
            })
            .await
            .is_err()
        );
    }
    assert!(a.plugins().await.unwrap().is_empty());
    assert!(
        a.put_plugin(&PluginReference {
            digest: "bad".into(),
            ..reference.clone()
        })
        .await
        .is_err()
    );
    a.put_plugin(&reference).await.unwrap();
    a.set_metadata_priority(&priority).await.unwrap();
    let person = a
        .bind_person(work, "credits", "id1", "Name", "director")
        .await
        .unwrap();
    assert_eq!(
        a.bind_person(work, "credits", "id1", "Name", "director")
            .await
            .unwrap(),
        person
    );
    a.bind_person(work, "credits", "id1", "Name", "actor")
        .await
        .unwrap();
    let before = a.resume(clip).await.unwrap();
    let other = a
        .register(
            &MediaSource {
                cut: "short".into(),
                ..source()
            },
            "Episode",
        )
        .await
        .unwrap();
    assert_eq!(other.work_id, *work);
    assert_ne!(other.clip_id, *clip);
    a.apply_metadata(work, &[second.clone(), first.clone()], &priority)
        .await
        .unwrap();
    converge(lib_a, lib_b).await;
    let actual = lib_b.get(work.clone()).await.unwrap();
    assert_eq!(actual.summary.title, "Original");
    assert_eq!(actual.properties[SUMMARY_PROPERTY], "Second summary");
    assert_eq!(b.plugins().await.unwrap(), std::slice::from_ref(&reference));
    assert_eq!(b.metadata_priority().await.unwrap(), priority);
    assert_eq!(b.season(work, "s1").await.unwrap().len(), 2);
    assert!(b.season(work, "s2").await.unwrap().is_empty());
    let people = b.people(work).await.unwrap();
    assert_eq!(people.len(), 2);
    assert!(people.iter().all(|p| p.person_id == person));
    assert_eq!(
        lib_b
            .catalog()
            .works_by_author(person, Some("actor".into()), String::new(), 10)
            .await
            .unwrap()
            .entries
            .len(),
        1
    );
    let updated = PluginReference {
        version: "2".into(),
        digest: "b".repeat(64),
        ..reference
    };
    b.put_plugin(&updated).await.unwrap();
    converge(lib_a, lib_b).await;
    assert_eq!(a.plugins().await.unwrap(), std::slice::from_ref(&updated));
    a.remove_plugin(&updated.id).await.unwrap();
    converge(lib_a, lib_b).await;
    assert!(b.plugins().await.unwrap().is_empty());
    let credits = b.metadata_credits(work).await.unwrap();
    assert_eq!(credits.title.unwrap().provider, "first");
    assert_eq!(credits.summary.unwrap().provider, "second");
    lib_b
        .catalog()
        .patch_work_metadata(
            work,
            &WorkMetadataPatch {
                title: Some("Manual".into()),
                lock_fields: vec!["title".into()],
                ..Default::default()
            },
            None,
            None,
        )
        .await
        .unwrap();
    converge(lib_a, lib_b).await;
    let report = a.apply_metadata(work, &[first], &priority).await.unwrap();
    assert!(report.skipped_locked_fields.contains(&"title".to_owned()));
    converge(lib_a, lib_b).await;
    let actual = lib_b.get(work.clone()).await.unwrap();
    assert_eq!(actual.summary.title, "Manual");
    assert_eq!(actual.properties[SUMMARY_PROPERTY], "First summary");
    let credits = b.metadata_credits(work).await.unwrap();
    assert!(credits.title.is_none());
    assert_eq!(credits.summary.unwrap().provider, "first");
    // Undo on the other device using only the synchronized revision. The
    // original provider must reappear without changing the manual title.
    let undo = b.undo_metadata(work, &report.command_id).await.unwrap();
    assert_eq!(undo.restored, ["summary"]);
    converge(lib_a, lib_b).await;
    for library in [lib_a, lib_b] {
        let restored = library.get(work.clone()).await.unwrap();
        assert_eq!(restored.summary.title, "Manual");
        assert_eq!(restored.properties[SUMMARY_PROPERTY], "Second summary");
        let credits = library.media().metadata_credits(work).await.unwrap();
        assert!(credits.title.is_none());
        assert_eq!(credits.summary.unwrap().provider, "second");
    }
    assert_eq!(b.register(&source(), "Re-scraped").await.unwrap(), binding);
    assert_eq!(b.sources(work).await.unwrap().len(), 2);
    assert!(b.resume(&other.clip_id).await.unwrap().is_empty());
    assert_eq!(b.resume(clip).await.unwrap(), before);
    assert_eq!(a.resume(clip).await.unwrap(), before);
}

#[path = "media/files.rs"]
mod files;

#[path = "media/identity.rs"]
mod identity;

#[path = "media/nfo.rs"]
mod nfo;
