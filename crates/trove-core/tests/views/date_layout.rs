use super::*;
use std::collections::BTreeMap;
use trove_core::library::views::date_layout;

const CREATOR_FOLDER: &str = "alCreator (2) 100%";

#[tokio::test]
async fn saved_date_creator_layout_moves_pages_across_the_500_boundary() {
    boxed_fixture(creator_boundary).await;
}

async fn creator_boundary() {
    let temp = tempfile::tempdir().unwrap();
    let db = format!("sqlite:{}", temp.path().join("creator-layout.db").display());
    let owner = Owner::open(&db).await.unwrap();
    let library = Library::local(owner.clone(), "creator-layout");
    initialize(&library).await;
    let saved = library.saved_views();
    saved.initialize().await.unwrap();
    let mut spec = test_providers().remove(0);
    spec.date_creator_split_at = Some(500);
    let definition = presets::date_type_with_providers(&[spec]);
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

    let ids = library
        .apply(
            "source".into(),
            None,
            vec![
                item(
                    "Loose media",
                    ItemProperties::new(),
                    vec![WORK_TYPE.into()],
                    "work",
                ),
                composite::file(),
            ],
        )
        .await
        .unwrap()
        .created_items;
    for start in (0..499).step_by(50) {
        create_pages(&library, &ids, start..(start + 50).min(499)).await;
    }
    let before = read_creator_page(&owner, &library, &view, false, 499).await;

    create_pages(&library, &ids, 499..500).await;
    assert_eq!(
        read_creator_page(&owner, &library, &view, false, 500).await,
        before
    );

    let overflow = create_pages(&library, &ids, 500..501).await;
    assert_eq!(
        read_creator_page(&owner, &library, &view, true, 501).await,
        before
    );

    library
        .apply(
            "delete-overflow".into(),
            None,
            vec![ItemMutation::Delete {
                item: ItemRef::Id(overflow["page-500"].clone()),
            }],
        )
        .await
        .unwrap();
    assert_eq!(
        read_creator_page(&owner, &library, &view, false, 500).await,
        before
    );
    owner.close().await.unwrap();
}

async fn create_pages(
    library: &Library,
    ids: &BTreeMap<String, String>,
    range: std::ops::Range<usize>,
) -> BTreeMap<String, String> {
    let command = format!("pages-{}", range.start);
    let mut mutations = Vec::new();
    for page in range {
        let id = format!("page-{page}");
        let slug = format!("work-{page:04}");
        let (placement, names) =
            date_layout::creator_placement(CREATOR_FOLDER, &slug, 1, "jpg").unwrap();
        let media = MediaFacts {
            kind: MediaKind::Image,
            mime: Some("image/jpeg".into()),
            role: MediaRole::Primary,
            display_unit_ref: None,
            page_ordinal: Some(1),
        };
        let mut properties = fact_properties(&Facts {
            source: Some(source(&id)),
            times: vec![normalize_time(
                TimeField::LatestImport,
                Some(TimeInput::Text("2026-06-02T04:00:00Z".into())),
                FactOrigin {
                    source_key: id.clone(),
                    field: "imported_at".into(),
                },
                None,
            )],
            media: Some(media.clone()),
            ..Default::default()
        })
        .unwrap();
        properties.extend(placement);
        mutations.push(item(&id, properties, vec!["fixture:artifact".into()], &id));
        let mut binding = fact_properties(&Facts {
            media: Some(media),
            ..Default::default()
        })
        .unwrap();
        binding.extend(names);
        for (slot, parent, child, relation, properties) in [
            (
                "work",
                ItemRef::Id(ids["work"].clone()),
                ItemRef::Temp(id.clone()),
                presets::ARTIFACT_RELATION,
                ItemProperties::new(),
            ),
            (
                "file",
                ItemRef::Temp(id.clone()),
                ItemRef::Id(ids["file"].clone()),
                presets::FILE_RELATION,
                binding,
            ),
        ] {
            mutations.push(ItemMutation::Link {
                temp_id: format!("{id}:{slot}"),
                parent,
                child,
                relation: relation.into(),
                name: String::new(),
                types: Vec::new(),
                properties,
                order: weft_core::items::ItemOrderTarget::End,
            });
        }
    }
    library
        .apply(command, None, mutations)
        .await
        .unwrap()
        .created_items
}

async fn read_creator_page(
    owner: &std::sync::Arc<Owner>,
    library: &Library,
    view: &str,
    split: bool,
    count: usize,
) -> EntryIdentity {
    let saved = library.saved_views();
    let plan = saved.open(view.into()).await.unwrap();
    let compiler = ViewCompiler::new(
        owner.clone(),
        library.space(),
        weft_core::items::ItemReadVersion {
            epoch: plan.generation.epoch.clone(),
            change_head: plan.generation.change_head,
        },
    );
    let views = compiler.views(&plan).unwrap();
    let lookup = |directory, name: &str| {
        saved.lookup(
            view.into(),
            ViewLookupRequest {
                view: plan.definition.identity.clone(),
                directory,
                generation: plan.generation.clone(),
                name: name.into(),
            },
        )
    };
    let mut parent = plan.root.clone();
    for name in ["2026-06-02", "other", CREATOR_FOLDER] {
        let found = lookup(parent, name)
            .await
            .unwrap_or_else(|error| panic!("look up {name} at {count} pages: {error}"));
        parent = directory(&found.entry.unwrap());
    }
    let mut entries = views
        .materialize_directory(&plan.definition.identity, &parent, &plan.generation, 512)
        .await
        .unwrap();
    assert_eq!(entries.len(), count);
    let name = if split {
        let first = lookup(parent, "work-0000").await.unwrap().entry.unwrap();
        parent = directory(&first);
        entries = views
            .materialize_directory(&plan.definition.identity, &parent, &plan.generation, 5)
            .await
            .unwrap();
        assert_eq!(entries.len(), 1);
        "p0001.jpg"
    } else {
        "work-0000p0001.jpg"
    };
    let file = lookup(parent, name).await.unwrap().entry.unwrap();
    assert!(entries.contains(&file));
    file.identity
}

#[tokio::test]
async fn saved_date_view_uses_the_exact_historical_video_destination() {
    boxed_fixture(historical_video_paths).await;
}

async fn historical_video_paths() {
    let temp = tempfile::tempdir().unwrap();
    let db = format!(
        "sqlite:{}",
        temp.path().join("historical-video.db").display()
    );
    let owner = Owner::open(&db).await.unwrap();
    let library = Library::local(owner.clone(), "historical-video");
    initialize(&library).await;
    let saved = library.saved_views();
    saved.initialize().await.unwrap();
    let mut provider = test_providers()
        .into_iter()
        .find(|spec| spec.id == "stream")
        .unwrap();
    provider.date_fold_historical_video = true;
    let definition = presets::date_type_with_providers(&[provider.clone()]);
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
    let ids = library
        .apply(
            "source".into(),
            None,
            vec![
                item(
                    "Imported post",
                    ItemProperties::new(),
                    vec![WORK_TYPE.into()],
                    "work",
                ),
                composite::file(),
            ],
        )
        .await
        .unwrap()
        .created_items;

    let mut members = BTreeMap::new();
    for (id, logical, managed) in [
        (
            "first",
            "2026-06-02/video/stream/Recordings/Title/clip.mp4",
            "date-type/2026-06-02/video/stream/Recordings/clip.mp4",
        ),
        (
            "collision",
            "2026-06-02/video/stream/Recordings/Album/clip.mp4",
            "date-type/2026-06-02/video/stream/Recordings/clip__12345678.mp4",
        ),
        (
            "flat",
            "2026-06-02/video/st.素材组 original.mp4",
            "date-type/2026-06-02/video/st.素材组 original.mp4",
        ),
    ] {
        let proof = date_layout::HistoricalVideoPath {
            view: "date-type",
            rule: "date_type",
            day: "2026-06-02",
            type_group: "video",
            source: "stream",
            logical,
            registered: Some(managed),
        };
        let (placement, names) = date_layout::historical_video_placement(proof, &provider)
            .unwrap()
            .unwrap();
        let media = MediaFacts {
            kind: MediaKind::Video,
            mime: Some("video/mp4".into()),
            role: MediaRole::Primary,
            display_unit_ref: None,
            page_ordinal: None,
        };
        let mut properties = fact_properties(&Facts {
            source: Some(SourceFacts {
                provider: Some("stream".into()),
                key: id.into(),
            }),
            times: vec![normalize_time(
                TimeField::LatestImport,
                Some(TimeInput::Text("2026-06-02T04:00:00Z".into())),
                FactOrigin {
                    field: "imported_at".into(),
                    source_key: id.into(),
                },
                None,
            )],
            media: Some(media.clone()),
            ..Default::default()
        })
        .unwrap();
        properties.extend(placement);
        let artifact = library
            .apply(
                format!("create-{id}"),
                None,
                vec![item(
                    id,
                    properties,
                    vec!["fixture:artifact".into()],
                    "member",
                )],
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
                format!("link-{id}"),
                None,
                vec![
                    link(
                        "work",
                        &ids["work"],
                        &artifact,
                        presets::ARTIFACT_RELATION,
                        ItemProperties::new(),
                    ),
                    link(
                        "file",
                        &artifact,
                        &ids["file"],
                        presets::FILE_RELATION,
                        binding,
                    ),
                ],
            )
            .await
            .unwrap();
        members.insert(id, artifact);
    }

    let plan = saved.open(view.clone()).await.unwrap();
    let lookup = |directory, name: &str| {
        saved.lookup(
            view.clone(),
            ViewLookupRequest {
                view: plan.definition.identity.clone(),
                generation: plan.generation.clone(),
                directory,
                name: name.into(),
            },
        )
    };
    let day = lookup(plan.root.clone(), "2026-06-02")
        .await
        .unwrap()
        .entry
        .unwrap();
    let video = lookup(directory(&day), "video")
        .await
        .unwrap()
        .entry
        .unwrap();
    let source = lookup(directory(&video), "stream")
        .await
        .unwrap()
        .entry
        .unwrap();
    let channel = lookup(directory(&source), "Recordings")
        .await
        .unwrap()
        .entry
        .unwrap();
    for (id, parent, leaf) in [
        ("first", directory(&channel), "clip.mp4"),
        ("collision", directory(&channel), "clip__12345678.mp4"),
        ("flat", directory(&video), "st.素材组 original.mp4"),
    ] {
        let file = lookup(parent.clone(), leaf).await.unwrap().entry.unwrap();
        assert!(
            matches!(&file.identity, EntryIdentity::Representation { artifact, file, .. }
                if artifact == &members[id] && file == &ids["file"])
        );
        let page = saved
            .page(
                view.clone(),
                ViewPageRequest {
                    view: plan.definition.identity.clone(),
                    generation: Some(plan.generation.clone()),
                    directory: parent,
                    after: String::new(),
                    limit: 8,
                },
            )
            .await
            .unwrap();
        assert!(page.entries.contains(&file));
        assert_eq!(page.entries.len(), 2);
    }
    assert!(
        lookup(directory(&channel), "Album")
            .await
            .unwrap()
            .entry
            .is_none()
    );
    owner.close().await.unwrap();
}
