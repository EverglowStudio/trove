use super::*;
use catalog::projection::{PublicationMetadata, PublishedFile};
use serde_json::json;
use weft_core::files::FileStore;

const PROVIDER: &str = "fixture.stream";
const COLLIDING_MEMBER: &str = "late";

#[tokio::test]
async fn dated_names_keep_member_allocation_across_late_sorting_and_reopen() {
    boxed_fixture(persistent_date_names).await;
}

async fn persistent_date_names() {
    let temp = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", temp.path().join("date-names.sqlite").display());
    let owner = Owner::open(&url).await.unwrap();
    let cas = temp.path().join("cas");
    owner.attach_files(FileStore::open(&cas).unwrap()).unwrap();
    let library = Library::local(owner.clone(), "date-name-allocation");
    library.catalog().initialize().await.unwrap();
    let spec = test_providers()
        .into_iter()
        .find(|spec| spec.id == "stream")
        .unwrap();
    let saved = library.saved_views();
    saved.initialize().await.unwrap();
    let definition = presets::date_type_with_providers(std::slice::from_ref(&spec));
    let matching = presets::registry()
        .unwrap()
        .compile(&definition.query)
        .unwrap();
    let view = saved
        .create("date-type".into(), None, definition, matching, true)
        .await
        .unwrap()
        .created_items[saved::CREATED_VIEW]
        .clone();
    let input = temp.path().join("input");
    let bytes = b"one body, distinct members";
    std::fs::write(&input, bytes).unwrap();
    let manifest = owner.files().unwrap().import_file(input).await.unwrap();
    let file = ItemFile {
        hash: manifest.hash,
        size: manifest.size,
        media_type: "video/mp4".into(),
    };
    let initial = publish(&library, &spec, &file, "first", "clip.mp4", 9).await;
    let before = listing(&library, &view).await;
    assert_eq!(before.len(), 1);
    assert_eq!(before[0].name, "st.channel clip.mp4");
    assert_eq!(initial, member_file(&before[0]));

    // Reserve the first suffixed candidate through a literal source name. A
    // later import with the same content and raw name sorts ahead of both.
    let external = |value: &str| ExternalId {
        namespace: PROVIDER.into(),
        value: value.into(),
    };
    let member_key = blake3::hash(
        &serde_json::to_vec(&(PROVIDER, external("work"), external(COLLIDING_MEMBER))).unwrap(),
    )
    .to_hex();
    let suffix = blake3::hash(member_key.as_bytes()).to_hex();
    let literal = format!("clip__{}.mp4", &suffix[..8]);
    let _ = publish(&library, &spec, &file, "literal", &literal, 4).await;
    let late = publish(&library, &spec, &file, COLLIDING_MEMBER, "clip.mp4", 1).await;
    let after = listing(&library, &view).await;
    assert_eq!(after.len(), 3);
    assert_eq!(late, member_file(&after[0]));
    let suffixed = format!("st.channel clip__{}-1.mp4", &suffix[..8]);
    assert_eq!(after[0].name, suffixed);
    let first = after
        .iter()
        .find(|entry| member_file(entry) == initial)
        .unwrap();
    assert_eq!(first, &before[0]);

    let long = format!("{}.mp4", "Cafe\u{301}(100%) 繁體".repeat(25));
    let _ = publish(&library, &spec, &file, "long-one", &long, 3).await;
    let last = publish(&library, &spec, &file, "long-two", &long, 2).await;
    let after = listing(&library, &view).await;
    let long_collision = after
        .iter()
        .find(|entry| member_file(entry) == last)
        .unwrap();
    assert!(long_collision.name.contains("__"));
    assert!(long_collision.name.ends_with(".mp4"));
    assert!(long_collision.name.len() <= 255);
    drop(library);
    owner.close().await.unwrap();

    let reopened = Owner::open_existing(&url).await.unwrap();
    reopened
        .attach_files(FileStore::open(&cas).unwrap())
        .unwrap();
    let library = Library::local(reopened.clone(), "date-name-allocation");
    assert_eq!(listing(&library, &view).await, after);
    let mut reader = reopened
        .files()
        .unwrap()
        .open_reader(&file.hash)
        .await
        .unwrap();
    assert_eq!(reader.read_at(0, file.size).unwrap().as_ref(), bytes);
    let EntryIdentity::Representation { artifact, .. } = &before[0].identity else {
        panic!()
    };
    library
        .apply(
            "remove-first".into(),
            None,
            vec![ItemMutation::Delete {
                item: ItemRef::Id(artifact.clone()),
            }],
        )
        .await
        .unwrap();
    let left = listing(&library, &view).await;
    assert_eq!(left.len(), 4);
    assert_eq!(left[0].name, suffixed);
    reopened.close().await.unwrap();
}

async fn publish(
    library: &Library,
    view: &ProviderViewSpec,
    file: &ItemFile,
    id: &str,
    name: &str,
    ordinal: i64,
) -> String {
    let receipt = library
        .apply(
            format!("publish-{id}"),
            None,
            vec![ItemMutation::Create {
                temp_id: "file".into(),
                kind: ItemContentKind::File,
                types: Vec::new(),
                title: name.into(),
                properties: ItemProperties::new(),
                file: Some(file.clone()),
            }],
        )
        .await
        .unwrap();
    let file_id = receipt.created_items["file"].clone();
    let external = |value: &str| json!({"namespace": PROVIDER, "value": value});
    let payload = json!({
        "author": {"external_id": external("channel"), "title": "Channel"},
        "work": {"external_id": external("work"), "title": "Work"},
        "media": {"external_id": external(id), "name": name, "kind": "video",
                  "page_ordinal": ordinal, "collection": "channel"}
    });
    let public = PublicationMetadata::parse(&serde_json::to_vec(&payload).unwrap()).unwrap();
    let receipt = PublishedFile {
        item_id: &file_id,
        file: Some(file),
        first_published_at_ms: Some(1_796_227_260_000),
        view: Some(view),
        ..PublishedFile::default()
    };
    let catalog = library.catalog();
    catalog
        .project_metadata(PROVIDER, receipt, &public)
        .await
        .unwrap();
    let version = library.state().await.unwrap().applied_version;
    catalog
        .project_metadata(PROVIDER, receipt, &public)
        .await
        .unwrap();
    assert_eq!(library.state().await.unwrap().applied_version, version);
    file_id
}

fn member_file(entry: &ViewEntry) -> &str {
    let EntryIdentity::Representation { file, .. } = &entry.identity else {
        panic!()
    };
    file
}

async fn listing(library: &Library, id: &str) -> Vec<ViewEntry> {
    let saved = library.saved_views();
    let plan = saved.open(id.into()).await.unwrap();
    let lookup = |directory, name: String| {
        saved.lookup(
            id.into(),
            ViewLookupRequest {
                view: plan.definition.identity.clone(),
                directory,
                generation: plan.generation.clone(),
                name,
            },
        )
    };
    let day = lookup(plan.root.clone(), "2026-12-03".into())
        .await
        .unwrap()
        .entry
        .unwrap();
    let kind = lookup(directory(&day), "video".into())
        .await
        .unwrap()
        .entry
        .unwrap();
    let parent = directory(&kind);
    let mut entries = Vec::new();
    let mut after = String::new();
    loop {
        let page = saved
            .page(
                id.into(),
                ViewPageRequest {
                    view: plan.definition.identity.clone(),
                    directory: parent.clone(),
                    generation: Some(plan.generation.clone()),
                    after,
                    limit: 1,
                },
            )
            .await
            .unwrap();
        for entry in page.entries {
            assert_eq!(
                lookup(parent.clone(), entry.name.clone())
                    .await
                    .unwrap()
                    .entry,
                Some(entry.clone())
            );
            entries.push(entry);
        }
        if !page.has_more {
            break;
        }
        after = page.through;
    }
    entries
}
