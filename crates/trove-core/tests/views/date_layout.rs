use super::*;
use std::collections::BTreeMap;
use trove_core::library::views::date_layout;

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
            date_layout::creator_placement("alCreator", &slug, 1, "jpg").unwrap();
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
    for name in ["2026-06-02", "other", "alCreator"] {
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
