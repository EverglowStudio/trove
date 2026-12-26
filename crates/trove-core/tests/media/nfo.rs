use super::{scenario, source};
use trove_core::library::media::MetadataField;
use trove_core::library::{
    Library,
    catalog::{facts::SUMMARY_PROPERTY, projection::WorkMetadataPatch, sidecar::MAX_NFO_BYTES},
    media::{MediaMetadata, MetadataPriority, NFO_PROVIDER, PlaybackStart},
};
use weft_core::service::Owner;

const SAMPLE: &[u8] = include_bytes!("harbor.nfo");

#[test]
fn restricted_candidate() {
    let candidate = MediaMetadata::from_nfo(SAMPLE).unwrap();
    assert_eq!(candidate.provider, NFO_PROVIDER);
    assert_eq!(candidate.title.as_deref(), Some("海港 & 灯塔"));
    assert_eq!(
        candidate.summary.as_deref(),
        Some("雨夜，守塔人看见一艘小船。")
    );
    assert_eq!(
        candidate.revision,
        blake3::hash(SAMPLE).to_hex().to_string()
    );
    let external = r#"<!DOCTYPE movie [<!ENTITY remote SYSTEM "https://example.invalid/document">]><movie><title>&remote;</title></movie>"#;
    let mut utf16 = vec![0xff, 0xfe];
    utf16.extend(external.encode_utf16().flat_map(u16::to_le_bytes));
    for invalid in [
        external.as_bytes(),
        &utf16,
        br#"<!DOCTYPE movie SYSTEM "file:///not-selected"><movie><title>X</title></movie>"#,
        b"<movie><title>&other;</title></movie>",
        b"<movie><title>x</movie>",
        b"<document><title>x</title></document>",
        b"<movie><thumb>poster.jpg</thumb></movie>",
        b"<movie><title>x</title><thumb>../poster.jpg</thumb></movie>",
        &vec![b'x'; MAX_NFO_BYTES + 1],
    ] {
        assert!(MediaMetadata::from_nfo(invalid).is_err());
    }
}

#[tokio::test]
async fn selected_nfo_reopens_and_undo_preserves_later_edits() {
    scenario(reopen).await;
}

async fn reopen() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("harbor.nfo");
    std::fs::write(&file, SAMPLE).unwrap();
    let nfo = MediaMetadata::from_nfo(&std::fs::read(file).unwrap()).unwrap();
    let plugin = MediaMetadata {
        provider: "demo.meta".into(),
        revision: "1".into(),
        title: Some("Online".into()),
        summary: Some("Online summary".into()),
    };
    let candidates = [plugin.clone(), nfo.clone()];
    let url = format!("sqlite:{}", dir.path().join("catalog.db").display());
    let owner = Owner::open(&url).await.unwrap();
    let lib = Library::local(owner.clone(), "movies");
    let media = lib.media();
    media.initialize().await.unwrap();
    let binding = media.register(&source(), "Imported").await.unwrap();
    let work = &binding.work_id;
    let session = media
        .start(&binding.clip_id, "phone", PlaybackStart::Resume)
        .await
        .unwrap();
    assert!(media.save(&session, 1, 18300, false).await.unwrap());
    let checkpoint = media.resume(&binding.clip_id).await.unwrap();
    assert!(
        !media
            .apply_library_metadata(work, &candidates)
            .await
            .unwrap()
            .changed
    );
    let priority = MetadataPriority {
        title: vec![NFO_PROVIDER.into(), plugin.provider.clone()],
        summary: vec![plugin.provider.clone(), NFO_PROVIDER.into()],
    };
    media.set_metadata_priority(&priority).await.unwrap();
    let other = Library::local(owner.clone(), "other");
    other.media().initialize().await.unwrap();
    assert_eq!(
        other.media().metadata_priority().await.unwrap(),
        MetadataPriority::default()
    );
    drop(other);
    let accepted = media
        .apply_library_metadata(work, &candidates)
        .await
        .unwrap();
    assert!(accepted.changed);
    assert!(
        !media
            .apply_library_metadata(work, &candidates)
            .await
            .unwrap()
            .changed
    );
    drop(lib);
    owner.close().await.unwrap();
    drop(owner);

    let owner = Owner::open(&url).await.unwrap();
    let lib = Library::local(owner.clone(), "movies");
    let media = lib.media();
    media.initialize().await.unwrap();
    assert_eq!(media.metadata_priority().await.unwrap(), priority);
    let item = lib.get(work.clone()).await.unwrap();
    assert_eq!(item.summary.title, "海港 & 灯塔");
    assert_eq!(item.properties[SUMMARY_PROPERTY], "Online summary");
    let credits = media.metadata_credits(work).await.unwrap();
    assert_eq!(credits.title.unwrap().command_id, accepted.command_id);
    assert_eq!(credits.summary.unwrap().provider, plugin.provider);
    // Same visible text, different revision: the older batch no longer owns either field.
    let mut revised = candidates.clone();
    for candidate in &mut revised {
        candidate.revision = "2".into();
    }
    let newer = media.apply_library_metadata(work, &revised).await.unwrap();
    assert!(newer.changed);
    let stale = media
        .undo_metadata(work, &accepted.command_id)
        .await
        .unwrap();
    assert_eq!(stale.skipped, ["title", "summary"]);
    assert_eq!(
        media
            .undo_metadata(work, &newer.command_id)
            .await
            .unwrap()
            .restored,
        ["title", "summary"]
    );
    let second = media
        .apply_library_metadata(work, std::slice::from_ref(&nfo))
        .await
        .unwrap();
    assert_eq!(
        lib.get(work.clone()).await.unwrap().properties[SUMMARY_PROPERTY],
        nfo.summary.unwrap()
    );
    let undo = media.undo_metadata(work, &second.command_id).await.unwrap();
    assert_eq!(undo.restored, ["summary"]);
    assert_eq!(
        media
            .metadata_credits(work)
            .await
            .unwrap()
            .summary
            .unwrap()
            .command_id,
        accepted.command_id
    );
    lib.catalog()
        .patch_work_metadata(
            work,
            &WorkMetadataPatch {
                title: Some("Hand edit".into()),
                lock_fields: vec!["title".into()],
                ..Default::default()
            },
            None,
            None,
        )
        .await
        .unwrap();
    let report = media
        .apply_library_metadata(work, &candidates)
        .await
        .unwrap();
    assert_eq!(report.skipped_locked_fields, ["title"]);
    let undo = media
        .undo_metadata(work, &accepted.command_id)
        .await
        .unwrap();
    assert_eq!(undo.restored, ["summary"]);
    assert_eq!(undo.skipped, ["title"]);
    let item = lib.get(work.clone()).await.unwrap();
    assert_eq!(item.summary.title, "Hand edit");
    assert!(!item.properties.contains_key(SUMMARY_PROPERTY));
    assert!(media.metadata_credits(work).await.unwrap().title.is_none());
    assert!(
        media
            .undo_metadata(work, &accepted.command_id)
            .await
            .unwrap()
            .restored
            .is_empty()
    );

    let later = media
        .apply_library_metadata(work, &candidates)
        .await
        .unwrap();
    lib.catalog()
        .patch_work_metadata(
            work,
            &WorkMetadataPatch {
                summary: Some("Later manual".into()),
                ..Default::default()
            },
            None,
            None,
        )
        .await
        .unwrap();
    assert_eq!(
        media
            .undo_metadata(work, &later.command_id)
            .await
            .unwrap()
            .skipped,
        ["summary"]
    );
    assert_eq!(
        lib.get(work.clone()).await.unwrap().properties[SUMMARY_PROPERTY],
        "Later manual"
    );
    media
        .edit_metadata_field(work, MetadataField::Title, None, false)
        .await
        .unwrap();
    let pair = media
        .apply_library_metadata(work, &candidates)
        .await
        .unwrap();
    media
        .edit_metadata_field(work, MetadataField::Title, None, true)
        .await
        .unwrap();
    assert!(
        !media
            .undo_metadata_field(work, &pair.command_id, MetadataField::Title)
            .await
            .unwrap()
    );
    media
        .edit_metadata_field(work, MetadataField::Title, None, false)
        .await
        .unwrap();
    assert!(
        media
            .undo_metadata_field(work, &pair.command_id, MetadataField::Title)
            .await
            .unwrap()
    );
    let partial = lib.get(work.clone()).await.unwrap();
    assert_eq!(partial.summary.title, "Hand edit");
    assert_eq!(partial.properties[SUMMARY_PROPERTY], "Online summary");
    media
        .edit_metadata_field(
            work,
            MetadataField::Summary,
            Some("Online summary".into()),
            false,
        )
        .await
        .unwrap();
    assert!(
        !media
            .undo_metadata_field(work, &pair.command_id, MetadataField::Summary)
            .await
            .unwrap()
    );
    assert!(
        media
            .metadata_credits(work)
            .await
            .unwrap()
            .summary
            .is_none()
    );
    assert_eq!(media.resume(&binding.clip_id).await.unwrap(), checkpoint);
    drop(lib);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn undo_synced_nfo_field_without_access_to_original_file() {
    scenario(remote_undo).await;
}

async fn remote_undo() {
    let dir = tempfile::tempdir().unwrap();
    let a = Owner::open(&format!("sqlite:{}", dir.path().join("a.db").display()))
        .await
        .unwrap();
    let b = Owner::open(&format!("sqlite:{}", dir.path().join("b.db").display()))
        .await
        .unwrap();
    let left = Library::local(a.clone(), "movies");
    let right = Library::local(b.clone(), "movies");
    let media = left.media();
    media.initialize().await.unwrap();
    let work = media.register(&source(), "Initial").await.unwrap().work_id;
    let selection = vec![NFO_PROVIDER.into()];
    media
        .set_metadata_priority(&MetadataPriority {
            title: selection.clone(),
            summary: selection,
        })
        .await
        .unwrap();
    let batch = media
        .apply_library_metadata(&work, &[MediaMetadata::from_nfo(SAMPLE).unwrap()])
        .await
        .unwrap();
    let (pair, stop, server) = super::serve(&a, &left).await;
    b.item_pair(pair).await.unwrap();
    super::converge(&left, &right).await;
    let credit = right
        .media()
        .metadata_credits(&work)
        .await
        .unwrap()
        .title
        .unwrap();
    assert_eq!(credit.command_id, batch.command_id);
    assert!(
        right
            .media()
            .undo_metadata_field(&work, &credit.command_id, MetadataField::Title)
            .await
            .unwrap()
    );
    super::converge(&left, &right).await;
    let restored = left.get(work.clone()).await.unwrap();
    assert_eq!(restored.summary.title, "Initial");
    assert_eq!(
        restored.properties[SUMMARY_PROPERTY],
        "雨夜，守塔人看见一艘小船。"
    );
    assert_eq!(
        media
            .metadata_credits(&work)
            .await
            .unwrap()
            .summary
            .unwrap()
            .command_id,
        batch.command_id
    );
    stop.cancel();
    server.await.unwrap().unwrap();
    drop((left, right));
    b.close().await.unwrap();
    a.close().await.unwrap();
}

#[tokio::test]
async fn approved_nfo_authors_respect_locks_roles_and_repeated_imports() {
    scenario(import_people).await;
}

async fn import_people() {
    use trove_core::library::{
        ItemQuery, ItemQueryScope,
        catalog::{AUTHORED_RELATION, sidecar::parse_nfo},
        media::metadata::EnrichmentCandidatePatch,
    };
    let dir = tempfile::tempdir().unwrap();
    let owner = Owner::open(&format!(
        "sqlite:{}",
        dir.path().join("credits.db").display()
    ))
    .await
    .unwrap();
    let library = Library::local(owner.clone(), "movies");
    let media = library.media();
    media.initialize().await.unwrap();
    let work = media.register(&source(), "Imported").await.unwrap().work_id;
    let parsed=parse_nfo(b"<movie><title>Harbor</title><director>Lee</director><actor><name>Lee</name></actor></movie>").unwrap();
    let patch = EnrichmentCandidatePatch::from(&parsed);
    assert_eq!(patch.authors.len(), 2);
    library
        .catalog()
        .patch_work_metadata(
            &work,
            &WorkMetadataPatch {
                lock_fields: vec!["authors".into()],
                ..Default::default()
            },
            None,
            None,
        )
        .await
        .unwrap();
    assert!(
        media
            .apply_metadata_authors(&work, NFO_PROVIDER, &patch.authors)
            .await
            .unwrap()
            .is_none()
    );
    library
        .catalog()
        .patch_work_metadata(
            &work,
            &WorkMetadataPatch {
                unlock_fields: vec!["authors".into()],
                ..Default::default()
            },
            None,
            None,
        )
        .await
        .unwrap();
    let command = media
        .apply_metadata_authors(&work, NFO_PROVIDER, &patch.authors)
        .await
        .unwrap()
        .unwrap();
    let batches = media.author_commands(&work).await.unwrap();
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].command_id, command);
    assert_eq!(batches[0].authors.len(), 2);
    assert!(
        media
            .apply_metadata_authors(&work, NFO_PROVIDER, &patch.authors)
            .await
            .unwrap()
            .is_none()
    );
    let credits = library
        .query(
            ItemQuery {
                scope: ItemQueryScope::Parents {
                    child: work.clone(),
                    relation: AUTHORED_RELATION.into(),
                },
                predicate: Default::default(),
                order: vec![],
            },
            String::new(),
            8,
        )
        .await
        .unwrap();
    let roles = media.people(&work).await.unwrap();
    assert_eq!(
        roles.iter().map(|a| a.role.as_str()).collect::<Vec<_>>(),
        ["actor", "director"]
    );
    assert_eq!(credits.entries.len(), 2);
    assert_eq!(credits.entries[0].item.id, credits.entries[1].item.id);
    library
        .catalog()
        .patch_work_metadata(
            &work,
            &WorkMetadataPatch {
                lock_fields: vec!["authors".into()],
                ..Default::default()
            },
            None,
            None,
        )
        .await
        .unwrap();
    assert_eq!(
        media.undo_metadata(&work, &command).await.unwrap().skipped,
        ["authors"]
    );
    assert_eq!(media.people(&work).await.unwrap(), roles);
    library
        .catalog()
        .patch_work_metadata(
            &work,
            &WorkMetadataPatch {
                unlock_fields: vec!["authors".into()],
                ..Default::default()
            },
            None,
            None,
        )
        .await
        .unwrap();
    // Editing one assertion must not protect unrelated roles or erase the edit.
    let edge = credits.entries[0].edge.as_ref().unwrap();
    library
        .apply(
            uuid::Uuid::now_v7().to_string(),
            None,
            vec![trove_core::library::ItemMutation::SetEdgeName {
                edge_id: edge.id.clone(),
                name: "User edit".into(),
            }],
        )
        .await
        .unwrap();
    let batches = media.author_commands(&work).await.unwrap();
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].authors.len(), 1);
    let undo = media.undo_metadata(&work, &command).await.unwrap();
    assert_eq!(undo.restored, ["authors"]);
    assert_eq!(undo.skipped, ["authors"]);
    let remaining = media.people(&work).await.unwrap();
    assert_eq!(remaining.len(), 1);
    assert_eq!(
        remaining[0].role,
        edge.properties[trove_core::library::catalog::ROLE_PROPERTY]
            .as_str()
            .unwrap()
    );
    let later = media
        .apply_metadata_authors(&work, NFO_PROVIDER, &patch.authors)
        .await
        .unwrap()
        .unwrap();
    assert_ne!(command, later);
    assert!(
        media
            .undo_metadata(&work, &command)
            .await
            .unwrap()
            .restored
            .is_empty()
    );
    assert_eq!(media.people(&work).await.unwrap(), roles);
    assert!(media.undo_metadata_authors(&work, &later).await.unwrap());
    assert_eq!(media.people(&work).await.unwrap(), remaining);
    assert!(
        library
            .get(remaining[0].person_id.clone())
            .await
            .unwrap()
            .summary
            .alive
    );
    // A genuinely ambiguous external identity must never be auto-merged.
    use trove_core::library::catalog::{
        EXTERNAL_ID_PROPERTY, ExternalId, PUBLIC_IDENTITY_TYPE, Record,
    };
    let person = library.get(remaining[0].person_id.clone()).await.unwrap();
    let external =
        ExternalId::from_key(person.properties[EXTERNAL_ID_PROPERTY].as_str().unwrap()).unwrap();
    library
        .catalog()
        .create(
            uuid::Uuid::now_v7().to_string(),
            Record {
                type_id: PUBLIC_IDENTITY_TYPE.into(),
                title: "Another Lee".into(),
                external_id: Some(external),
                properties: Default::default(),
            },
        )
        .await
        .unwrap();
    let error = media
        .apply_metadata_authors(&work, NFO_PROVIDER, &patch.authors)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("ambiguous author identity"));
    assert_eq!(media.people(&work).await.unwrap(), remaining);
    assert_eq!(library.get(work).await.unwrap().summary.title, "Imported");
    drop(library);
    owner.close().await.unwrap();
}
