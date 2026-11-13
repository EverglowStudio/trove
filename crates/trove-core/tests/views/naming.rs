use super::*;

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
        provider: Some("channel".into()),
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
    library.apply("links".into(), None, links).await.unwrap();
    let views = library.views().unwrap();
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
    let mut after = String::new();
    let mut names = BTreeSet::new();
    let mut originals = Vec::new();
    loop {
        let next = page(&views, &plan, video.clone(), after.clone(), 1).await;
        for entry in &next.entries {
            let EntryIdentity::Representation {
                work,
                artifact,
                binding,
                file,
            } = &entry.identity
            else {
                panic!("expected binding, not a synthetic Source");
            };
            assert_eq!(work, &ids["work"]);
            assert_eq!(artifact, &ids["artifact"]);
            assert_eq!(file, &ids["file"]);
            let original = if entry.name.starts_with("clip.mp4~") {
                "clip.mp4"
            } else {
                "unknown-file"
            };
            assert_eq!(
                entry.name,
                stable_pair_name(original, work, binding).unwrap()
            );
            originals.push(original);
            assert!(names.insert(entry.name.clone()));
            assert_eq!(
                boxed_fixture(|| views.lookup(ViewLookupRequest {
                    view: plan.definition.identity.clone(),
                    directory: video.clone(),
                    generation: plan.generation.clone(),
                    name: entry.name.clone(),
                }))
                .await
                .unwrap()
                .entry
                .as_ref(),
                Some(entry)
            );
        }
        if !next.has_more {
            break;
        }
        assert_ne!(next.through, after);
        after = next.through;
    }
    originals.sort();
    assert_eq!(originals, vec!["clip.mp4", "clip.mp4", "unknown-file"]);
    drop(views);
    drop(library);
    owner.close().await.unwrap();
}
