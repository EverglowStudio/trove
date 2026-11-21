use super::*;
use std::collections::BTreeMap;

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
    composite::relations(&library, &["file-store:source_artifact"]).await;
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
                    "Work title does not name this binding",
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
                            TimeField::FirstImport,
                            Some(TimeInput::Text("2026-06-01".into())),
                            FactOrigin {
                                source_key: "artifact".into(),
                                field: "first_imported_at".into(),
                            },
                            None,
                        )],
                        ..Default::default()
                    })
                    .unwrap(),
                    vec!["fixture:artifact".into()],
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
            "file-store:source_artifact",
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
    let types = page(
        &views,
        &plan,
        directory(&days.entries[0]),
        String::new(),
        128,
    )
    .await;
    let video = directory(
        types
            .entries
            .iter()
            .find(|entry| entry.name == "video")
            .unwrap(),
    );
    let mut duplicate_bindings = ["first", "second", "third"].map(|key| edges[key].clone());
    duplicate_bindings.sort();
    let mut expected = ["clip.mp4", "clip (2).mp4", "clip (3).mp4"]
        .into_iter()
        .zip(duplicate_bindings)
        .collect::<BTreeMap<_, _>>();
    expected.insert("unknown-file", edges["unknown"].clone());
    // Resolve every filename before the video directory has been listed.
    let mut cold = BTreeMap::new();
    for (name, binding) in expected {
        let entry = readable::lookup(&views, &plan, video.clone(), name).await;
        assert_eq!(entry.name, name);
        assert_eq!(
            entry.identity,
            EntryIdentity::Representation {
                work: ids["work"].clone(),
                artifact: ids["artifact"].clone(),
                binding,
                file: ids["file"].clone(),
            }
        );
        assert!(matches!(entry.target, ViewTarget::File { .. }));
        cold.insert(name.to_owned(), entry);
    }
    for limit in [1, 2] {
        let first = page(&views, &plan, video.clone(), String::new(), limit).await;
        assert_eq!(first.entries.len(), limit as usize);
        assert!(first.has_more);
        assert_eq!(
            readable::entries(&views, &plan, video.clone(), limit).await,
            cold
        );
    }
    assert!(
        boxed_fixture(|| views.lookup(ViewLookupRequest {
            view: plan.definition.identity.clone(),
            directory: video,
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
