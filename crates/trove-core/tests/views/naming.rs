use super::*;
use std::collections::BTreeMap;

async fn save_date_view(library: &Library) -> String {
    let store = library.view_store();
    store.initialize().await.unwrap();
    let definition = presets::date_type_with_providers(&test_providers());
    let query = presets::registry()
        .unwrap()
        .compile(&definition.query)
        .unwrap();
    store
        .create(
            "date-type".into(),
            None,
            ViewSpec::for_mount("date-type", definition, query, Vec::new(), true),
            true,
        )
        .await
        .unwrap()
        .created_items[CREATED_VIEW]
        .clone()
}

#[tokio::test]
async fn saved_date_type_exposes_each_binding_on_its_own_shanghai_import_day() {
    boxed_fixture(saved_members_fixture).await;
}

async fn saved_members_fixture() {
    let temp = tempfile::tempdir().unwrap();
    let db = format!("sqlite:{}", temp.path().join("saved-members.db").display());
    let owner = Owner::open(&db).await.unwrap();
    let library = Library::new(Client::direct(owner.clone()), "saved-members");
    initialize(&library).await;
    let view = save_date_view(&library).await;
    let store = library.view_store();

    let initial = library
        .apply(
            "work-and-file".into(),
            None,
            vec![
                item(
                    "Old source message",
                    fact_properties(&Facts {
                        source: Some(source("fixture-work")),
                        times: vec![publication("2020-02-01")],
                        ..Default::default()
                    })
                    .unwrap(),
                    vec![WORK_TYPE.into()],
                    "work",
                ),
                composite::file(),
            ],
        )
        .await
        .unwrap()
        .created_items;

    for (id, time, file, kind) in [
        (
            "early",
            "2026-05-31T15:59:59Z",
            "early.mp4",
            MediaKind::Video,
        ),
        (
            "video",
            "2026-06-01T15:59:59Z",
            "clip.mp4",
            MediaKind::Video,
        ),
        (
            "document",
            "2026-06-01T16:00:01Z",
            "note.pdf",
            MediaKind::Document,
        ),
    ] {
        let source = SourceFacts {
            provider: Some("stream".into()),
            key: id.into(),
        };
        let media = MediaFacts {
            kind,
            mime: None,
            role: MediaRole::Primary,
            display_unit_ref: None,
            page_ordinal: None,
        };
        let properties = fact_properties(&Facts {
            source: Some(source.clone()),
            times: vec![normalize_time(
                TimeField::LatestImport,
                Some(TimeInput::Text(time.into())),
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
        let artifact = library
            .apply(
                format!("member-{id}"),
                None,
                vec![item(file, properties, vec![ARTIFACT_TYPE.into()], "media")],
            )
            .await
            .unwrap()
            .created_items["media"]
            .clone();
        library
            .apply(
                format!("binding-{id}"),
                None,
                vec![
                    link(
                        "work",
                        &initial["work"],
                        &artifact,
                        presets::ARTIFACT_RELATION,
                        ItemProperties::new(),
                    ),
                    link(
                        "file",
                        &artifact,
                        &initial["file"],
                        presets::FILE_RELATION,
                        fact_properties(&Facts {
                            source: Some(source),
                            media: Some(media),
                            presentation: Some(PresentationFacts {
                                original_name: Some(file.into()),
                                collection: Some("素材组".into()),
                                ..Default::default()
                            }),
                            ..Default::default()
                        })
                        .unwrap(),
                    ),
                ],
            )
            .await
            .unwrap();
    }

    let plan = store.open_mount(view.clone()).await.unwrap();
    let list = |directory| ViewPageRequest {
        view: plan.definition.identity.clone(),
        directory,
        generation: Some(plan.generation.clone()),
        after: String::new(),
        limit: 8,
    };
    let mut day_entries = Vec::new();
    let mut after = String::new();
    loop {
        let mut req = list(plan.root.clone());
        req.after = after;
        let page = store.page_mount(view.clone(), req).await.unwrap();
        day_entries.extend(page.entries);
        if !page.has_more {
            break;
        }
        after = page.through;
    }
    assert_eq!(
        day_entries
            .iter()
            .map(|entry| entry.name.as_str())
            .collect::<Vec<_>>(),
        ["2026-06-02", "2026-06-01", "2026-05-31"],
    );
    // Semantic UTC+8 end-of-day mtime_ns is strictly descending across days.
    assert!(day_entries[0].mtime_ns > day_entries[1].mtime_ns);
    assert!(day_entries[1].mtime_ns > day_entries[2].mtime_ns);
    let mut members = BTreeSet::new();
    for (day, name) in [
        (
            &day_entries[0],
            "st.素材组 [20-02-01] Old source message.pdf",
        ),
        (
            &day_entries[1],
            "st.素材组 [20-02-01] Old source message.mp4",
        ),
        (
            &day_entries[2],
            "st.素材组 [20-02-01] Old source message.mp4",
        ),
    ] {
        let entries = store
            .page_mount(view.clone(), list(directory(day)))
            .await
            .unwrap()
            .entries;
        assert_eq!(entries[0].name, "other");
        let other = directory(&entries[0]);
        let non_videos = store
            .page_mount(view.clone(), list(other.clone()))
            .await
            .unwrap()
            .entries;
        let (folder, listed) = if name.ends_with(".pdf") {
            assert_eq!(entries.len(), 1);
            (other, non_videos)
        } else {
            assert!(non_videos.is_empty());
            (directory(day), entries.into_iter().skip(1).collect())
        };
        let found = store
            .lookup_mount(
                view.clone(),
                ViewLookupRequest {
                    view: plan.definition.identity.clone(),
                    directory: folder,
                    generation: plan.generation.clone(),
                    name: name.into(),
                },
            )
            .await
            .unwrap()
            .entry
            .unwrap();
        assert_eq!(listed, vec![found.clone()]);
        let EntryIdentity::Representation {
            work,
            artifact,
            file,
            ..
        } = found.identity
        else {
            panic!("date type must use the selected media binding");
        };
        assert_eq!(work, initial["work"]);
        assert_eq!(file, initial["file"]);
        assert!(members.insert(artifact));
        assert!(matches!(found.target, ViewTarget::File { item } if item.file.is_some()));
    }
    owner.close().await.unwrap();
}

#[tokio::test]
async fn saved_date_type_reads_published_media_from_the_selected_file_version() {
    boxed_fixture(published_members_fixture).await;
}

async fn published_members_fixture() {
    use catalog::projection::{PublicationMetadata, PublishedFile};
    use serde_json::json;
    use weft_core::files::FileStore;

    let temp = tempfile::tempdir().unwrap();
    let db = format!(
        "sqlite:{}",
        temp.path().join("published-members.db").display()
    );
    let owner = Owner::open(&db).await.unwrap();
    owner
        .attach_files(FileStore::open(temp.path().join("cas")).unwrap())
        .unwrap();
    let files = owner.files().unwrap();
    let library = Library::local(owner.clone(), "published-members");
    let catalog = library.catalog();
    catalog.initialize().await.unwrap();
    let view = save_date_view(&library).await;
    let store = library.view_store();

    let bytes = b"shared source bytes";
    let input = temp.path().join("source");
    std::fs::write(&input, bytes).unwrap();
    let manifest = files.import_file(input).await.unwrap();
    let provider = "fixture.stream";
    let spec = test_providers()
        .into_iter()
        .find(|spec| spec.id == "stream")
        .unwrap();
    let external = |value: &str| json!({"namespace":provider,"value":value});
    let mut artifacts = BTreeSet::new();
    for (day, time, name, media_kind) in [
        (
            "2026-06-01",
            "2026-06-01T15:59:59Z",
            "clip.mp4",
            MediaKind::Video,
        ),
        (
            "2026-06-02",
            "2026-06-01T16:00:01Z",
            "note.pdf",
            MediaKind::Document,
        ),
    ] {
        let file_version = ItemFile {
            hash: manifest.hash.clone(),
            size: manifest.size,
            media_type: "application/octet-stream".into(),
        };
        let receipt = library
            .apply(
                format!("publish:{name}"),
                None,
                vec![ItemMutation::Create {
                    temp_id: "file".into(),
                    kind: ItemContentKind::File,
                    types: Vec::new(),
                    title: name.into(),
                    properties: ItemProperties::new(),
                    file: Some(file_version.clone()),
                }],
            )
            .await
            .unwrap();
        let file_id = &receipt.created_items["file"];
        let payload = json!({
            "author": {"external_id": external("source-author")},
            "work": {
                "external_id": external("source-work"),
                "title": "Source work",
                "published_at_ms": 1_580_515_200_000_i64,
            },
            "media": {
                "external_id": external(name),
                "name": name,
                "kind": media_kind,
                "collection": "素材组",
            }
        });
        let metadata = PublicationMetadata::parse(&serde_json::to_vec(&payload).unwrap()).unwrap();
        catalog
            .project_metadata(
                provider,
                PublishedFile {
                    item_id: file_id,
                    file: Some(&file_version),
                    first_published_at_ms: Some(
                        chrono::DateTime::parse_from_rfc3339(time)
                            .unwrap()
                            .timestamp_millis(),
                    ),
                    view: Some(&spec),
                    ..PublishedFile::default()
                },
                &metadata,
            )
            .await
            .unwrap();

        let plan = store.open_mount(view.clone()).await.unwrap();
        let lookup = |directory, name: &str| {
            store.lookup_mount(
                view.clone(),
                ViewLookupRequest {
                    view: plan.definition.identity.clone(),
                    directory,
                    generation: plan.generation.clone(),
                    name: name.into(),
                },
            )
        };
        let date = lookup(plan.root.clone(), day).await.unwrap().entry.unwrap();
        let (parent, expected_leaf) = if media_kind == MediaKind::Video {
            (
                directory(&date),
                "st.素材组 [20-02-01 08.00] Source work.mp4",
            )
        } else {
            let other = lookup(directory(&date), "other")
                .await
                .unwrap()
                .entry
                .unwrap();
            (
                directory(&other),
                "st.素材组 [20-02-01 08.00] Source work.pdf",
            )
        };
        let entry = lookup(parent, expected_leaf).await.unwrap().entry.unwrap();
        let EntryIdentity::Representation { artifact, file, .. } = entry.identity else {
            panic!("expected representation");
        };
        assert!(artifacts.insert(artifact));
        assert_eq!(&file, file_id);
        let ViewTarget::File { item } = entry.target else {
            panic!("expected File target");
        };
        let file = item.file.unwrap();
        assert_eq!(file, file_version);
        let mut reader = files.open_reader(&file.hash).await.unwrap();
        assert_eq!(reader.read_at(0, file.size).unwrap().as_ref(), bytes);
    }
    owner.close().await.unwrap();
}

#[tokio::test]
async fn date_type_video_uses_binding_filename_and_identity_without_neighbor_source_labels() {
    boxed_fixture(date_type_video_names_fixture).await;
}

async fn date_type_video_names_fixture() {
    let temp = tempfile::tempdir().unwrap();
    let owner = Owner::open(&format!(
        "sqlite:{}",
        temp.path().join("video-name.db").display()
    ))
    .await
    .unwrap();
    let library = Library::new(Client::direct(owner.clone()), "video-name");
    initialize(&library).await;
    composite::relations(&library, &["fixture:source_artifact"]).await;
    let provider = |key: &str| SourceFacts {
        provider: Some("stream".into()),
        key: key.into(),
    };
    let ids = library
        .apply(
            "records".into(),
            None,
            vec![
                item(
                    "",
                    fact_properties(&Facts {
                        source: Some(provider("work")),
                        media: Some(MediaFacts {
                            kind: MediaKind::Video,
                            mime: Some("video/mp4".into()),
                            role: MediaRole::Primary,
                            display_unit_ref: None,
                            page_ordinal: None,
                        }),
                        ..Default::default()
                    })
                    .unwrap(),
                    vec![WORK_TYPE.into()],
                    "work",
                ),
                item(
                    "Artifact title does not name this binding",
                    fact_properties(&Facts {
                        source: Some(provider("artifact")),
                        times: vec![normalize_time(
                            TimeField::LatestImport,
                            Some(TimeInput::Text("2026-06-01".into())),
                            FactOrigin {
                                source_key: "artifact".into(),
                                field: "imported_at".into(),
                            },
                            None,
                        )],
                        media: Some(MediaFacts {
                            kind: MediaKind::Video,
                            mime: None,
                            role: MediaRole::Primary,
                            display_unit_ref: None,
                            page_ordinal: None,
                        }),
                        ..Default::default()
                    })
                    .unwrap(),
                    vec![ARTIFACT_TYPE.into()],
                    "artifact",
                ),
                item("neighbor A", ItemProperties::new(), Vec::new(), "s1"),
                item("neighbor B", ItemProperties::new(), Vec::new(), "s2"),
                composite::file(),
            ],
        )
        .await
        .unwrap()
        .created_items;
    let mut links = vec![link(
        "artifact",
        &ids["work"],
        &ids["artifact"],
        presets::ARTIFACT_RELATION,
        ItemProperties::new(),
    )];
    for source in ["s1", "s2"] {
        links.push(link(
            source,
            &ids[source],
            &ids["artifact"],
            "fixture:source_artifact",
            ItemProperties::new(),
        ));
    }
    for (key, role, original) in [
        ("first", MediaRole::Primary, Some("clip.mp4")),
        ("second", MediaRole::Primary, Some("clip.mp4")),
        ("third", MediaRole::Primary, Some("clip.mp4")),
        ("unknown", MediaRole::Attachment, None),
        ("cover", MediaRole::Cover, Some("cover.jpg")),
    ] {
        links.push(link(
            key,
            &ids["artifact"],
            &ids["file"],
            presets::FILE_RELATION,
            fact_properties(&Facts {
                source: Some(provider(key)),
                media: Some(MediaFacts {
                    kind: MediaKind::Video,
                    mime: Some("video/mp4".into()),
                    role,
                    display_unit_ref: Some(ids["work"].clone()),
                    page_ordinal: None,
                }),
                presentation: Some(PresentationFacts {
                    original_name: original.map(str::to_owned),
                    artifact_ref: Some(ids["artifact"].clone()),
                    ..Default::default()
                }),
                ..Default::default()
            })
            .unwrap(),
        ));
    }
    let edges = library
        .apply("links".into(), None, links)
        .await
        .unwrap()
        .created_edges;
    let views = library.views_with_providers(&test_providers()).unwrap();
    let plan = views.open(&presets::date_type().identity).await.unwrap();
    let days = page(&views, &plan, plan.root.clone(), String::new(), 128).await;
    assert_eq!(days.entries.len(), 1);
    assert_eq!(days.entries[0].name, "2026-06-01");
    let day = directory(&days.entries[0]);
    let mut duplicate_bindings = ["first", "second", "third"].map(|key| edges[key].clone());
    duplicate_bindings.sort();
    let mut expected = ["st. clip.mp4", "st. clip (2).mp4", "st. clip (3).mp4"]
        .into_iter()
        .zip(duplicate_bindings)
        .collect::<BTreeMap<_, _>>();
    expected.insert("st. untitled.mp4", edges["unknown"].clone());
    // Resolve every filename before the day has been listed.
    let mut cold = BTreeMap::new();
    for (name, binding) in expected {
        let entry = readable::lookup(&views, &plan, day.clone(), name).await;
        assert_eq!(entry.name, name);
        assert_eq!(
            entry.identity,
            EntryIdentity::Representation {
                work: ids["work"].clone(),
                artifact: ids["artifact"].clone(),
                binding,
                file: ids["file"].clone(),
                alias: None,
            }
        );
        assert!(matches!(entry.target, ViewTarget::File { .. }));
        cold.insert(name.to_owned(), entry);
    }
    let other = readable::lookup(&views, &plan, day.clone(), "other").await;
    assert!(matches!(other.target, ViewTarget::Directory { .. }));
    cold.insert("other".to_owned(), other);
    for limit in [1, 2] {
        let first = page(&views, &plan, day.clone(), String::new(), limit).await;
        assert_eq!(first.entries.len(), limit as usize);
        assert_eq!(first.entries[0].name, "other");
        assert!(first.has_more);
        assert_eq!(
            readable::entries(&views, &plan, day.clone(), limit).await,
            cold
        );
    }
    assert!(
        boxed_fixture(|| views.lookup(ViewLookupRequest {
            view: plan.definition.identity.clone(),
            directory: day,
            generation: plan.generation.clone(),
            name: "clip.mp4 (2)".into(),
        }))
        .await
        .unwrap()
        .entry
        .is_none()
    );
    drop(views);
    drop(library);
    owner.close().await.unwrap();
}
