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
    let initial = publish(
        &library,
        &spec,
        &file,
        "first",
        "clip (2) 100% Cafe\u{301}~.mp4",
        9,
    )
    .await;
    let before = listing(&library, &view, &owner).await;
    assert_eq!(before.len(), 1);
    assert_eq!(before[0].name, "st.channel clip (2) 100% Café~.mp4");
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
    let literal = format!("clip (2) 100% Café~__{}.mp4", &suffix[..8]);
    let _ = publish(&library, &spec, &file, "literal", &literal, 4).await;
    let late = publish(
        &library,
        &spec,
        &file,
        COLLIDING_MEMBER,
        "clip (2) 100% Café~.mp4",
        1,
    )
    .await;
    let after = listing(&library, &view, &owner).await;
    assert_eq!(after.len(), 3);
    assert_eq!(late, member_file(&after[0]));
    let suffixed = format!("st.channel clip (2) 100% Café~__{}-1.mp4", &suffix[..8]);
    assert_eq!(after[0].name, suffixed);
    let first = after
        .iter()
        .find(|entry| member_file(entry) == initial)
        .unwrap();
    assert_eq!(first, &before[0]);

    let long = format!("{}{}.mp4", "Café(100%) 繁體".repeat(13), "x".repeat(6));
    let expected_long = format!("st.channel {long}");
    assert_eq!(expected_long.len(), 255);
    let first_long = publish(&library, &spec, &file, "long-one", &long, 3).await;
    let last = publish(&library, &spec, &file, "long-two", &long, 2).await;
    let after = listing(&library, &view, &owner).await;
    assert!(
        after
            .iter()
            .any(|entry| member_file(entry) == first_long && entry.name == expected_long)
    );
    let long_collision = after
        .iter()
        .find(|entry| member_file(entry) == last)
        .unwrap();
    assert!(long_collision.name.contains("__"));
    assert!(long_collision.name.ends_with(".mp4"));
    assert!(long_collision.name.len() <= 255);
    assert!(long_collision.name.contains("Café(100%)"));
    drop(library);
    owner.close().await.unwrap();

    let reopened = Owner::open_existing(&url).await.unwrap();
    reopened
        .attach_files(FileStore::open(&cas).unwrap())
        .unwrap();
    let library = Library::local(reopened.clone(), "date-name-allocation");
    assert_eq!(listing(&library, &view, &reopened).await, after);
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
    let left = listing(&library, &view, &reopened).await;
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
    let public = publication_metadata(id, name, ordinal);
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

fn publication_metadata(id: &str, name: &str, ordinal: i64) -> PublicationMetadata {
    let external = |value: &str| json!({"namespace": PROVIDER, "value": value});
    let payload = json!({
        "author": {"external_id": external("channel"), "title": "Channel"},
        "work": {"external_id": external("work"), "title": "Work"},
        "media": {"external_id": external(id), "name": name, "kind": "video",
                  "page_ordinal": ordinal, "collection": "channel"}
    });
    PublicationMetadata::parse(&serde_json::to_vec(&payload).unwrap()).unwrap()
}

fn member_file(entry: &ViewEntry) -> &str {
    let EntryIdentity::Representation { file, .. } = &entry.identity else {
        panic!()
    };
    file
}

async fn listing(library: &Library, id: &str, owner: &std::sync::Arc<Owner>) -> Vec<ViewEntry> {
    listing_on_day(library, id, owner, "2026-12-03").await
}

async fn listing_on_day(
    library: &Library,
    id: &str,
    owner: &std::sync::Arc<Owner>,
    date: &str,
) -> Vec<ViewEntry> {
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
    let day = lookup(plan.root.clone(), date.into())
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
    let state = library.state().await.unwrap();
    let compiler = ViewCompiler::new(owner.clone(), state.key.clone(), (&state).into());
    let materialized = compiler
        .views(&plan)
        .unwrap()
        .materialize_directory(&plan.definition.identity, &parent, &plan.generation, 32)
        .await
        .unwrap();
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
    assert_eq!(entries, materialized);
    entries
}

#[tokio::test]
async fn historical_directory_day_survives_replay_and_yields_to_explicit_reimport() {
    boxed_fixture(historical_reimport).await;
}

async fn historical_reimport() {
    use trove_core::library::views::date_layout::{
        HISTORICAL_IMPORT_DAY, HISTORICAL_IMPORT_ORIGIN, historical_import_properties,
    };

    let temp = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite:{}",
        temp.path().join("historical-reimport.sqlite").display()
    );
    let owner = Owner::open(&url).await.unwrap();
    let library = Library::local(owner.clone(), "historical-reimport");
    library.catalog().initialize().await.unwrap();
    let spec = test_providers()
        .into_iter()
        .find(|spec| spec.id == "stream")
        .unwrap();
    let file = ItemFile {
        hash: "a0".repeat(32),
        size: 1,
        media_type: "video/mp4".into(),
    };
    let file_id = publish(&library, &spec, &file, "media", "clip.mp4", 1).await;
    let saved = library.saved_views();
    saved.initialize().await.unwrap();
    let definition = presets::date_type_with_providers(std::slice::from_ref(&spec));
    let matching = presets::registry()
        .unwrap()
        .compile(&definition.query)
        .unwrap();
    let view = saved
        .create("date".into(), None, definition, matching, true)
        .await
        .unwrap()
        .created_items[saved::CREATED_VIEW]
        .clone();
    let original = listing(&library, &view, &owner).await;
    let EntryIdentity::Representation { artifact, .. } = &original[0].identity else {
        panic!()
    };
    let actual = library.get(artifact.clone()).await.unwrap();
    let import = actual.properties[TimeField::LatestImport.property()]
        .as_i64()
        .unwrap();
    let override_properties = historical_import_properties(
        "2026-09-23",
        FactOrigin {
            source_key: "view_edges/8".into(),
            field: "metadata_json#/date".into(),
        },
        &TimeValue::Instant { utc_ms: import },
    )
    .unwrap();
    library
        .apply(
            "historical-directory-day".into(),
            None,
            override_properties
                .into_iter()
                .map(|(key, value)| ItemMutation::SetProperty {
                    item: ItemRef::Id(artifact.clone()),
                    key,
                    value: Some(value),
                })
                .collect(),
        )
        .await
        .unwrap();

    assert_eq!(only_date(&library, &view).await, "2026-09-23");
    let metadata = publication_metadata("media", "renamed.mp4", 1);
    let received = PublishedFile {
        item_id: &file_id,
        file: Some(&file),
        first_published_at_ms: Some(import),
        view: Some(&spec),
        ..Default::default()
    };
    let catalog = library.catalog();
    for reimported_at_ms in [None, Some(import - 1_000)] {
        catalog
            .project_metadata(
                PROVIDER,
                PublishedFile {
                    reimported_at_ms,
                    ..received
                },
                &metadata,
            )
            .await
            .unwrap();
        assert_eq!(only_date(&library, &view).await, "2026-09-23");
        assert_eq!(
            listing_on_day(&library, &view, &owner, "2026-09-23").await[0].name,
            original[0].name
        );
        let member = library.get(artifact.clone()).await.unwrap();
        assert_eq!(
            member.properties[TimeField::LatestImport.property()],
            import
        );
        assert!(member.properties.contains_key(HISTORICAL_IMPORT_DAY));
    }
    let replacement = import + 86_400_000;
    catalog
        .project_metadata(
            PROVIDER,
            PublishedFile {
                reimported_at_ms: Some(replacement),
                ..received
            },
            &metadata,
        )
        .await
        .unwrap();
    let member = library.get(artifact.clone()).await.unwrap();
    assert!(!member.properties.contains_key(HISTORICAL_IMPORT_DAY));
    assert_eq!(
        member.properties[HISTORICAL_IMPORT_ORIGIN]["source_key"],
        "view_edges/8"
    );
    assert_eq!(
        member.properties[TimeField::LatestImport.property()],
        replacement
    );
    assert_eq!(only_date(&library, &view).await, "2026-12-04");
    assert_eq!(
        listing_on_day(&library, &view, &owner, "2026-12-04").await[0].name,
        "st.channel renamed.mp4"
    );
    owner.close().await.unwrap();
}

async fn only_date(library: &Library, id: &str) -> String {
    let saved = library.saved_views();
    let plan = saved.open(id.into()).await.unwrap();
    let read = saved
        .page(
            id.into(),
            ViewPageRequest {
                view: plan.definition.identity,
                generation: Some(plan.generation),
                directory: plan.root,
                after: String::new(),
                limit: 5,
            },
        )
        .await
        .unwrap();
    assert!(!read.has_more && read.entries.len() == 1);
    read.entries[0].name.clone()
}

#[tokio::test]
async fn grouped_date_names_preserve_same_work_and_distinguish_attachments() {
    boxed_fixture(grouped_date_names).await;
}

async fn grouped_date_names() {
    let temp = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", temp.path().join("work-names.sqlite").display());
    let cas = temp.path().join("cas");
    let owner = Owner::open(&url).await.unwrap();
    owner.attach_files(FileStore::open(&cas).unwrap()).unwrap();
    let library = Library::local(owner.clone(), "date-work-names");
    library.catalog().initialize().await.unwrap();
    let spec = test_providers()
        .into_iter()
        .find(|spec| spec.id == "gallery")
        .unwrap();
    let saved = library.saved_views();
    saved.initialize().await.unwrap();
    let definition = presets::date_type_with_providers(std::slice::from_ref(&spec));
    let matching = presets::registry()
        .unwrap()
        .compile(&definition.query)
        .unwrap();
    let saved_id = saved
        .create("date-type".into(), None, definition, matching, true)
        .await
        .unwrap()
        .created_items[saved::CREATED_VIEW]
        .clone();
    let input = temp.path().join("input");
    let bytes = b"{\"page\":1}";
    std::fs::write(&input, bytes).unwrap();
    let manifest = owner.files().unwrap().import_file(input).await.unwrap();
    let version = ItemFile {
        hash: manifest.hash,
        size: manifest.size,
        media_type: "application/json".into(),
    };
    let shared = library
        .apply(
            "shared-file".into(),
            None,
            vec![ItemMutation::Create {
                temp_id: "file".into(),
                kind: ItemContentKind::File,
                types: Vec::new(),
                title: "note.json".into(),
                properties: ItemProperties::new(),
                file: Some(version.clone()),
            }],
        )
        .await
        .unwrap();
    let shared = &shared.created_items["file"];
    for (work, media) in [
        ("work:1", "asset:a"),
        ("work:2", "asset:b"),
        ("work:1", "asset:c"),
    ] {
        let external = |value: &str| json!({"namespace": PROVIDER, "value": value});
        let public = PublicationMetadata::parse(&serde_json::to_vec(&json!({
            "author": {"external_id":external("author"),"title":"Creator"},
            "work": {"external_id":external(work),"title":"Shared (2) 100% title","published_at":"2020-01-02T00:04:00+09:00"},
            "media": {"external_id":external(media),"name":"note.json","kind":"file","role":"attachment"}
        })).unwrap()).unwrap();
        library
            .catalog()
            .project_metadata(
                PROVIDER,
                PublishedFile {
                    item_id: shared,
                    file: Some(&version),
                    first_published_at_ms: Some(1_796_227_260_000),
                    view: Some(&spec),
                    ..PublishedFile::default()
                },
                &public,
            )
            .await
            .unwrap();
    }
    add_registered_flat_names(&library, &spec, shared).await;
    let before = grouped_and_flat_entries(&library, &saved_id, shared).await;
    owner.close().await.unwrap();

    let reopened = Owner::open_existing(&url).await.unwrap();
    reopened
        .attach_files(FileStore::open(&cas).unwrap())
        .unwrap();
    let library = Library::local(reopened.clone(), "date-work-names");
    let after = grouped_and_flat_entries(&library, &saved_id, shared).await;
    assert_eq!(after, before);
    for entry in after {
        let ViewTarget::File { item } = entry.target else {
            panic!("expected a readable leaf");
        };
        let selected = item.file.unwrap();
        assert_eq!(selected, version);
        let files = reopened.files().unwrap();
        let mut reader = files.open_reader(&selected.hash).await.unwrap();
        assert_eq!(reader.read_at(0, selected.size).unwrap().as_ref(), bytes);
    }
    reopened.close().await.unwrap();
}

async fn add_registered_flat_names(library: &Library, spec: &ProviderViewSpec, file: &str) {
    use trove_core::library::views::date_layout::{historical_flat_alias, historical_flat_name};

    let work = library
        .apply(
            "historical-work".into(),
            None,
            vec![item(
                "Historical work",
                ItemProperties::new(),
                vec![WORK_TYPE.into()],
                "work",
            )],
        )
        .await
        .unwrap()
        .created_items["work"]
        .clone();
    let day = "2026-12-03";
    for (id, kind, (coordinates, names)) in [
        (
            "old-document",
            MediaKind::File,
            historical_flat_alias(day, "other", "document (2).json", "document %282%29.json")
                .unwrap(),
        ),
        (
            "old-video",
            MediaKind::Video,
            historical_flat_name(day, "video", "clip-old.mp4").unwrap(),
        ),
    ] {
        let media = MediaFacts {
            kind,
            role: MediaRole::Primary,
            mime: None,
            display_unit_ref: None,
            page_ordinal: None,
        };
        let mut properties = fact_properties(&Facts {
            source: Some(SourceFacts {
                provider: Some(spec.id.clone()),
                key: id.into(),
            }),
            times: vec![normalize_time(
                TimeField::LatestImport,
                Some(TimeInput::Text("2026-12-03T01:30:00+08:00".into())),
                FactOrigin {
                    source_key: id.into(),
                    field: "imported_at".into(),
                },
                None,
            )],
            media: Some(media.clone()),
            ..Default::default()
        })
        .unwrap();
        properties.extend(coordinates);
        let artifact = library
            .apply(
                id.into(),
                None,
                vec![item(id, properties, vec![ARTIFACT_TYPE.into()], "member")],
            )
            .await
            .unwrap()
            .created_items["member"]
            .clone();
        let mut binding = fact_properties(&Facts {
            media: Some(media),
            ..Default::default()
        })
        .unwrap();
        binding.extend(names);
        library
            .apply(
                format!("bind-{id}"),
                None,
                vec![
                    link(
                        "work",
                        &work,
                        &artifact,
                        presets::ARTIFACT_RELATION,
                        ItemProperties::new(),
                    ),
                    link("file", &artifact, file, presets::FILE_RELATION, binding),
                ],
            )
            .await
            .unwrap();
    }
}

async fn grouped_and_flat_entries(
    library: &Library,
    saved_id: &str,
    shared: &str,
) -> Vec<ViewEntry> {
    let saved = library.saved_views();
    let plan = saved.open(saved_id.into()).await.unwrap();
    let look = |directory, name: &str| {
        saved.lookup(
            saved_id.into(),
            ViewLookupRequest {
                view: plan.definition.identity.clone(),
                directory,
                generation: plan.generation.clone(),
                name: name.into(),
            },
        )
    };
    let dated = look(plan.root.clone(), "2026-12-03")
        .await
        .unwrap()
        .entry
        .unwrap();
    let other = look(directory(&dated), "other")
        .await
        .unwrap()
        .entry
        .unwrap();
    let video = look(directory(&dated), "video")
        .await
        .unwrap()
        .entry
        .unwrap();
    let other = directory(&other);
    let video = directory(&video);
    let mut selected = Vec::new();
    for (parent, names, total) in [
        (
            other.clone(),
            &["document (2).json", "document %282%29.json"][..],
            4,
        ),
        (video, &["clip-old.mp4"][..], 1),
    ] {
        let page = saved
            .page(
                saved_id.into(),
                ViewPageRequest {
                    view: plan.definition.identity.clone(),
                    generation: Some(plan.generation.clone()),
                    directory: parent.clone(),
                    after: String::new(),
                    limit: 16,
                },
            )
            .await
            .unwrap();
        assert_eq!(page.entries.len(), total);
        assert!(!page.has_more);
        for name in names {
            let entry = look(parent.clone(), name).await.unwrap().entry.unwrap();
            assert!(page.entries.contains(&entry));
            assert_eq!(member_file(&entry), shared);
            selected.push(entry);
        }
    }
    let binding = |entry: &ViewEntry| match &entry.identity {
        EntryIdentity::Representation {
            artifact, binding, ..
        } => (artifact.clone(), binding.clone()),
        _ => panic!("expected the original content binding"),
    };
    assert_eq!(binding(&selected[0]), binding(&selected[1]));
    assert_ne!(selected[0].identity, selected[1].identity);
    assert_ne!(binding(&selected[0]), binding(&selected[2]));
    let mut members = BTreeSet::new();
    for (folder, expected_names) in [
        (
            "gl 20-01-02 00:04 Creator Shared (2) 100% title",
            &["note.json", "note__c.json"][..],
        ),
        (
            "gl 20-01-02 00:04 Creator Shared (2) 100% title [2]",
            &["note.json"][..],
        ),
    ] {
        let folder = look(other.clone(), folder).await.unwrap().entry.unwrap();
        for &name in expected_names {
            let entry = look(directory(&folder), name).await.unwrap().entry.unwrap();
            assert_eq!(member_file(&entry), shared);
            assert!(members.insert(serde_json::to_string(&entry.identity).unwrap()));
            selected.push(entry);
        }
    }
    assert_eq!(members.len(), 3);
    selected
}
