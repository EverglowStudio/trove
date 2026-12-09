use super::*;
use std::collections::BTreeMap;

const CREATOR_NAME: &str = "alCreator (2) 100%";

#[tokio::test]
async fn saved_date_creator_layout_moves_pages_across_the_threshold_dynamically() {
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
    // Exercise dynamic threshold splitting with a crisp small threshold (no materialized properties).
    spec.date_creator_split_at = Some(10);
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
                    CREATOR_NAME,
                    ItemProperties::new(),
                    vec![AUTHOR_TYPE.into()],
                    "creator",
                ),
                composite::file(),
            ],
        )
        .await
        .unwrap()
        .created_items;

    create_works(&library, &ids, 0..9).await;
    let before = read_creator_page(&owner, &library, &view, false, 9).await;

    // Exactly at threshold (10): remains flat under creator folder.
    create_works(&library, &ids, 9..10).await;
    assert_eq!(
        read_creator_page(&owner, &library, &view, false, 10).await,
        before
    );

    // Above threshold (11): automatically splits into work folders with WorkLeaf inside.
    let overflow = create_works(&library, &ids, 10..11).await;
    assert_eq!(
        read_creator_page(&owner, &library, &view, true, 11).await,
        before
    );

    // Deleting back down to 10 returns cleanly to flat without any CRDT migration.
    library
        .apply(
            "delete-overflow".into(),
            None,
            vec![ItemMutation::Delete {
                item: ItemRef::Id(overflow["art-10"].clone()),
            }],
        )
        .await
        .unwrap();
    assert_eq!(
        read_creator_page(&owner, &library, &view, false, 10).await,
        before
    );
    owner.close().await.unwrap();
}

async fn create_works(
    library: &Library,
    ids: &BTreeMap<String, String>,
    range: std::ops::Range<usize>,
) -> BTreeMap<String, String> {
    let command = format!("pages-{}", range.start);
    let mut mutations = Vec::new();
    for page in range {
        let work_temp = format!("work-{page}");
        let art_temp = format!("art-{page}");
        let title = format!("work-{page:04}");
        let media = MediaFacts {
            kind: MediaKind::Image,
            mime: Some("image/jpeg".into()),
            role: MediaRole::Primary,
            display_unit_ref: None,
            page_ordinal: Some(1),
        };
        let work_props = fact_properties(&Facts {
            source: Some(source(&work_temp)),
            ..Default::default()
        })
        .unwrap();
        let art_props = fact_properties(&Facts {
            source: Some(source(&art_temp)),
            times: vec![normalize_time(
                TimeField::LatestImport,
                Some(TimeInput::Text("2026-06-02T04:00:00Z".into())),
                FactOrigin {
                    source_key: art_temp.clone(),
                    field: "imported_at".into(),
                },
                None,
            )],
            media: Some(media.clone()),
            ..Default::default()
        })
        .unwrap();
        let binding = fact_properties(&Facts {
            media: Some(media),
            presentation: Some(PresentationFacts {
                original_name: Some("page.jpg".into()),
                ..Default::default()
            }),
            ..Default::default()
        })
        .unwrap();
        mutations.push(item(&title, work_props, vec![WORK_TYPE.into()], &work_temp));
        mutations.push(item(
            &art_temp,
            art_props,
            vec![ARTIFACT_TYPE.into()],
            &art_temp,
        ));
        mutations.push(ItemMutation::Link {
            temp_id: format!("{work_temp}:creator"),
            parent: ItemRef::Id(ids["creator"].clone()),
            child: ItemRef::Temp(work_temp.clone()),
            relation: AUTHORED_RELATION.into(),
            name: String::new(),
            types: Vec::new(),
            properties: [(ROLE_PROPERTY.into(), serde_json::json!("creator"))].into(),
            order: weft_core::items::ItemOrderTarget::End,
        });
        mutations.push(ItemMutation::Link {
            temp_id: format!("{art_temp}:work"),
            parent: ItemRef::Temp(work_temp),
            child: ItemRef::Temp(art_temp.clone()),
            relation: presets::ARTIFACT_RELATION.into(),
            name: String::new(),
            types: Vec::new(),
            properties: ItemProperties::new(),
            order: weft_core::items::ItemOrderTarget::End,
        });
        mutations.push(ItemMutation::Link {
            temp_id: format!("{art_temp}:file"),
            parent: ItemRef::Temp(art_temp),
            child: ItemRef::Id(ids["file"].clone()),
            relation: presets::FILE_RELATION.into(),
            name: String::new(),
            types: Vec::new(),
            properties: binding,
            order: weft_core::items::ItemOrderTarget::End,
        });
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
    let day = lookup(plan.root.clone(), "2026-06-02")
        .await
        .unwrap()
        .entry
        .unwrap();
    let other = lookup(directory(&day), "other")
        .await
        .unwrap()
        .entry
        .unwrap();
    let other_entries = views
        .materialize_directory(
            &plan.definition.identity,
            &directory(&other),
            &plan.generation,
            16,
        )
        .await
        .unwrap();
    assert_eq!(other_entries.len(), 1);
    let mut parent = directory(&other_entries[0]);
    let mut entries = views
        .materialize_directory(&plan.definition.identity, &parent, &plan.generation, 64)
        .await
        .unwrap();
    assert_eq!(entries.len(), count);
    let file = if split {
        let work_dir = entries
            .iter()
            .find(|entry| entry.name.ends_with("work-0000"))
            .unwrap()
            .clone();
        assert!(matches!(work_dir.target, ViewTarget::Directory { .. }));
        parent = directory(&work_dir);
        entries = views
            .materialize_directory(&plan.definition.identity, &parent, &plan.generation, 5)
            .await
            .unwrap();
        assert_eq!(entries.len(), 1);
        let found = lookup(parent, "0001.jpg").await.unwrap().entry.unwrap();
        assert!(entries.contains(&found));
        found
    } else {
        let flat_entry = entries
            .iter()
            .find(|entry| entry.name.ends_with("work-0000.jpg"))
            .unwrap()
            .clone();
        assert!(matches!(flat_entry.target, ViewTarget::File { .. }));
        let found = lookup(parent, &flat_entry.name)
            .await
            .unwrap()
            .entry
            .unwrap();
        assert_eq!(found, flat_entry);
        found
    };
    file.identity
}

#[test]
fn compiled_plan_digest_includes_renderer_version_and_is_invariant_to_provider_order() {
    let mut providers = test_providers();
    let def_a = presets::date_type_with_providers(&providers);
    providers.reverse();
    let mut def_b = def_a.clone();
    def_b.providers = providers;

    let matching = presets::registry().unwrap().compile(&def_a.query).unwrap();
    let state = trove_core::library::views::read::ViewReadState {
        space: ItemSpaceKey {
            app_id: "trove".into(),
            workspace_id: "digest".into(),
        },
        version: weft_core::items::ItemReadVersion {
            epoch: "00000000-0000-0000-0000-000000000001".into(),
            change_head: 1,
        },
    };
    let plan_a = ViewPlan::from_compiled(def_a, matching.clone(), &state).unwrap();
    let plan_b = ViewPlan::from_compiled(def_b, matching, &state).unwrap();
    assert_eq!(plan_a.generation.plan, plan_b.generation.plan);
    assert_eq!(RENDERER_VERSION, 3);
}
