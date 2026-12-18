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
    let store = library.view_store();
    store.initialize().await.unwrap();
    let mut spec = test_providers().remove(0);
    // Exercise dynamic threshold splitting with a crisp small threshold (no materialized properties).
    spec.date_creator_split_at = Some(10);
    let definition = presets::date_type_with_providers(&[spec]);
    let matching = presets::registry()
        .unwrap()
        .compile(&definition.query)
        .unwrap();
    let view = store
        .create(
            "date-type".into(),
            None,
            ViewSpec::for_mount("date-type", definition, matching, Vec::new(), true),
            true,
        )
        .await
        .unwrap()
        .created_items[CREATED_VIEW]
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
    let store = library.view_store();
    let plan = store.open_mount(view.into()).await.unwrap();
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
        store.lookup_mount(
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
    assert_eq!(RENDERER_VERSION, 4);

    // Changing just the layout must invalidate a mounted generation without
    // changing the saved preset or the root selected by the mount.
    let mut nested = plan_a.definition.clone();
    let Operation::Group { next, .. } = &mut nested.tree.operation else {
        panic!()
    };
    let Operation::Branch { directories, .. } = &mut next.operation else {
        panic!()
    };
    *directories = true;
    let nested = ViewPlan::from_compiled(nested, plan_a.matching.clone(), &state).unwrap();
    assert_eq!(nested.root, plan_a.root);
    assert_eq!(nested.definition.identity, plan_a.definition.identity);
    assert_ne!(nested.generation.plan, plan_a.generation.plan);
    assert_ne!(
        nested.derived_plan_digest(1, &nested.root).unwrap(),
        plan_a.derived_plan_digest(1, &plan_a.root).unwrap()
    );
}

#[tokio::test]
async fn placeholder_bin_video_renders_mp4_across_views_without_mutating_original_name() {
    boxed_fixture(placeholder_bin_views_fixture).await;
}

async fn placeholder_bin_views_fixture() {
    let temp = tempfile::tempdir().unwrap();
    let db = format!(
        "sqlite:{}",
        temp.path().join("placeholder-bin.db").display()
    );
    let owner = Owner::open(&db).await.unwrap();
    let library = Library::local(owner.clone(), "placeholder-bin");
    initialize(&library).await;
    let store = library.view_store();
    store.initialize().await.unwrap();

    let channel_spec = ProviderViewSpec {
        id: "chan".into(),
        label: "Channel".into(),
        short_code: Some("ch".into()),
        layout: presets::NativeViewLayout::ChannelDateFlat,
        creator_role: None,
        group_as_work_in_date_type: false,
        date_keep_videos_flat: false,
        date_source_label: None,
        date_creator_split_at: None,
    };

    let registry = presets::registry().unwrap();
    let date_def = presets::date_type_with_providers(std::slice::from_ref(&channel_spec));
    let date_match = registry.compile(&date_def.query).unwrap();
    let date_view = store
        .create(
            "date-type".into(),
            None,
            ViewSpec::for_mount("date-type", date_def, date_match, Vec::new(), true),
            true,
        )
        .await
        .unwrap()
        .created_items[CREATED_VIEW]
        .clone();

    let native_def = presets::native_with_providers(std::slice::from_ref(&channel_spec));
    let native_match = registry.compile(&native_def.query).unwrap();
    let native_view = store
        .create(
            "native".into(),
            None,
            ViewSpec::for_mount("native", native_def, native_match, Vec::new(), true),
            true,
        )
        .await
        .unwrap()
        .created_items[CREATED_VIEW]
        .clone();

    let (rated_def, rated_match) = presets::rated_program().unwrap();
    let rated_view = store
        .create(
            "rated".into(),
            None,
            ViewSpec::for_mount("rated", rated_def, rated_match, Vec::new(), true),
            true,
        )
        .await
        .unwrap()
        .created_items[CREATED_VIEW]
        .clone();

    let mut mutations = vec![
        item(
            "Feed Alpha",
            ItemProperties::new(),
            vec![COLLECTION_TYPE.into()],
            "collection",
        ),
        ItemMutation::Create {
            temp_id: "video-file".into(),
            kind: ItemContentKind::File,
            types: vec![FILE_TYPE.into()],
            title: "3761.bin".into(),
            properties: ItemProperties::new(),
            file: Some(ItemFile {
                hash: "a1".repeat(32),
                size: 1024,
                media_type: "video/mp4".into(),
            }),
        },
        ItemMutation::Create {
            temp_id: "bin-file".into(),
            kind: ItemContentKind::File,
            types: vec![FILE_TYPE.into()],
            title: "9001.bin".into(),
            properties: ItemProperties::new(),
            file: Some(ItemFile {
                hash: "b2".repeat(32),
                size: 512,
                media_type: "application/octet-stream".into(),
            }),
        },
    ];

    let import_ms = 1_780_387_200_000_i64; // 2026-06-02T08:00:00Z (2026-06-02 16:00+08:00)

    let chan_source = |key: &str| SourceFacts {
        provider: Some("chan".into()),
        key: key.into(),
    };

    // 1. Primary video with placeholder `.bin` original_name and matching `.bin` title.
    let mut video_work_props = fact_properties(&Facts {
        source: Some(chan_source("video-work")),
        times: vec![TimeFact {
            field: TimeField::Published,
            raw: None,
            source_record: FactOrigin {
                source_key: "video-work".into(),
                field: "published".into(),
            },
            import_event_id: None,
            value: TimeValue::Instant { utc_ms: import_ms },
            precision: TimePrecision::Minute,
            zone_origin: ZoneOrigin::Epoch,
        }],
        ..Default::default()
    })
    .unwrap();
    video_work_props.insert(RATING100.into(), 80.into());
    mutations.push(item(
        "3761.bin",
        video_work_props,
        vec![WORK_TYPE.into()],
        "video-work",
    ));
    let video_media = MediaFacts {
        kind: MediaKind::Video,
        mime: Some("video/mp4".into()),
        role: MediaRole::Primary,
        display_unit_ref: None,
        page_ordinal: Some(1),
    };
    let video_pres = PresentationFacts {
        original_name: Some("3761.bin".into()),
        collection: Some("Feed Alpha".into()),
        ..Default::default()
    };
    mutations.push(item(
        "3761.bin",
        fact_properties(&Facts {
            source: Some(chan_source("video-art")),
            times: vec![TimeFact {
                field: TimeField::FirstImport,
                raw: None,
                source_record: FactOrigin {
                    source_key: "video-art".into(),
                    field: "import".into(),
                },
                import_event_id: None,
                value: TimeValue::Instant { utc_ms: import_ms },
                precision: TimePrecision::Second,
                zone_origin: ZoneOrigin::Epoch,
            }],
            media: Some(video_media.clone()),
            presentation: Some(video_pres.clone()),
            ..Default::default()
        })
        .unwrap(),
        vec![ARTIFACT_TYPE.into()],
        "video-art",
    ));

    // 2. Real binary document with `application/octet-stream` stays `.bin`.
    mutations.push(item(
        "9001.bin",
        fact_properties(&Facts {
            source: Some(chan_source("bin-work")),
            times: vec![TimeFact {
                field: TimeField::Published,
                raw: None,
                source_record: FactOrigin {
                    source_key: "bin-work".into(),
                    field: "published".into(),
                },
                import_event_id: None,
                value: TimeValue::Instant { utc_ms: import_ms },
                precision: TimePrecision::Minute,
                zone_origin: ZoneOrigin::Epoch,
            }],
            ..Default::default()
        })
        .unwrap(),
        vec![WORK_TYPE.into()],
        "bin-work",
    ));
    let bin_media = MediaFacts {
        kind: MediaKind::Document,
        mime: Some("application/octet-stream".into()),
        role: MediaRole::Primary,
        display_unit_ref: None,
        page_ordinal: Some(1),
    };
    let bin_pres = PresentationFacts {
        original_name: Some("9001.bin".into()),
        collection: Some("Feed Alpha".into()),
        ..Default::default()
    };
    mutations.push(item(
        "9001.bin",
        fact_properties(&Facts {
            source: Some(chan_source("bin-art")),
            times: vec![TimeFact {
                field: TimeField::FirstImport,
                raw: None,
                source_record: FactOrigin {
                    source_key: "bin-art".into(),
                    field: "import".into(),
                },
                import_event_id: None,
                value: TimeValue::Instant { utc_ms: import_ms },
                precision: TimePrecision::Second,
                zone_origin: ZoneOrigin::Epoch,
            }],
            media: Some(bin_media.clone()),
            presentation: Some(bin_pres.clone()),
            ..Default::default()
        })
        .unwrap(),
        vec![ARTIFACT_TYPE.into()],
        "bin-art",
    ));

    let created = library
        .apply("seed-bin-items".into(), None, mutations)
        .await
        .unwrap()
        .created_items;

    let mut links = Vec::new();
    for (prefix, work_key, art_key, file_key, media, pres) in [
        (
            "v",
            "video-work",
            "video-art",
            "video-file",
            video_media,
            video_pres,
        ),
        ("b", "bin-work", "bin-art", "bin-file", bin_media, bin_pres),
    ] {
        links.push(link(
            &format!("{prefix}-col"),
            &created["collection"],
            &created[work_key],
            IN_COLLECTION_RELATION,
            ItemProperties::new(),
        ));
        links.push(link(
            &format!("{prefix}-wa"),
            &created[work_key],
            &created[art_key],
            presets::ARTIFACT_RELATION,
            ItemProperties::new(),
        ));
        links.push(link(
            &format!("{prefix}-af"),
            &created[art_key],
            &created[file_key],
            presets::FILE_RELATION,
            fact_properties(&Facts {
                media: Some(media),
                presentation: Some(pres),
                ..Default::default()
            })
            .unwrap(),
        ));
    }
    library
        .apply("seed-bin-links".into(), None, links)
        .await
        .unwrap();

    // 1. Verify `date-type`: video renders `.mp4`, binary document remains `.bin`, cold lookup matches.
    let date_plan = store.open_mount(date_view.clone()).await.unwrap();
    let date_compiler = ViewCompiler::new(
        owner.clone(),
        library.space(),
        weft_core::items::ItemReadVersion {
            epoch: date_plan.generation.epoch.clone(),
            change_head: date_plan.generation.change_head,
        },
    );
    let date_views = date_compiler.views(&date_plan).unwrap();
    let day = store
        .lookup_mount(
            date_view.clone(),
            ViewLookupRequest {
                view: date_plan.definition.identity.clone(),
                directory: date_plan.root.clone(),
                generation: date_plan.generation.clone(),
                name: "2026-06-02".into(),
            },
        )
        .await
        .unwrap()
        .entry
        .unwrap();
    let obsolete = store
        .lookup_mount(
            date_view.clone(),
            ViewLookupRequest {
                view: date_plan.definition.identity.clone(),
                directory: directory(&day),
                generation: date_plan.generation.clone(),
                name: "video".into(),
            },
        )
        .await
        .unwrap()
        .entry;
    assert!(obsolete.is_none());
    let day_entries = date_views
        .materialize_directory(
            &date_plan.definition.identity,
            &directory(&day),
            &date_plan.generation,
            16,
        )
        .await
        .unwrap();
    assert_eq!(day_entries.len(), 2);
    assert_eq!(day_entries[0].name, "other");
    assert_eq!(
        day_entries[1].name,
        "ch.Feed Alpha [26-06-02 16.00] 3761.mp4"
    );
    assert_eq!(
        store
            .lookup_mount(
                date_view.clone(),
                ViewLookupRequest {
                    view: date_plan.definition.identity.clone(),
                    directory: directory(&day),
                    generation: date_plan.generation.clone(),
                    name: "ch.Feed Alpha [26-06-02 16.00] 3761.mp4".into(),
                },
            )
            .await
            .unwrap()
            .entry
            .as_ref()
            .map(|e| e.name.as_str()),
        Some("ch.Feed Alpha [26-06-02 16.00] 3761.mp4")
    );

    let other_dir = store
        .lookup_mount(
            date_view.clone(),
            ViewLookupRequest {
                view: date_plan.definition.identity.clone(),
                directory: directory(&day),
                generation: date_plan.generation.clone(),
                name: "other".into(),
            },
        )
        .await
        .unwrap()
        .entry
        .unwrap();
    assert_eq!(day_entries[0], other_dir);
    let other_entries = date_views
        .materialize_directory(
            &date_plan.definition.identity,
            &directory(&other_dir),
            &date_plan.generation,
            16,
        )
        .await
        .unwrap();
    assert_eq!(other_entries.len(), 1);
    assert_eq!(
        other_entries[0].name,
        "ch.Feed Alpha [26-06-02 16.00] 9001.bin"
    );

    // 2. Verify `native` (`ChannelDateFlat`): video renders `3761.mp4` and supports cold lookup.
    let native_plan = store.open_mount(native_view.clone()).await.unwrap();
    let native_compiler = ViewCompiler::new(
        owner.clone(),
        library.space(),
        weft_core::items::ItemReadVersion {
            epoch: native_plan.generation.epoch.clone(),
            change_head: native_plan.generation.change_head,
        },
    );
    let native_views = native_compiler.views(&native_plan).unwrap();
    let chan_dir = store
        .lookup_mount(
            native_view.clone(),
            ViewLookupRequest {
                view: native_plan.definition.identity.clone(),
                directory: native_plan.root.clone(),
                generation: native_plan.generation.clone(),
                name: "Channel".into(),
            },
        )
        .await
        .unwrap()
        .entry
        .unwrap();
    let feed_dir = store
        .lookup_mount(
            native_view.clone(),
            ViewLookupRequest {
                view: native_plan.definition.identity.clone(),
                directory: directory(&chan_dir),
                generation: native_plan.generation.clone(),
                name: "Feed Alpha".into(),
            },
        )
        .await
        .unwrap()
        .entry
        .unwrap();
    let native_day = store
        .lookup_mount(
            native_view.clone(),
            ViewLookupRequest {
                view: native_plan.definition.identity.clone(),
                directory: directory(&feed_dir),
                generation: native_plan.generation.clone(),
                name: "2026-06-02".into(),
            },
        )
        .await
        .unwrap()
        .entry
        .unwrap();
    let native_entries = native_views
        .materialize_directory(
            &native_plan.definition.identity,
            &directory(&native_day),
            &native_plan.generation,
            16,
        )
        .await
        .unwrap();
    let native_names: Vec<&str> = native_entries.iter().map(|e| e.name.as_str()).collect();
    assert_eq!(native_names, vec!["3761.mp4", "9001.bin"]);
    assert_eq!(
        store
            .lookup_mount(
                native_view.clone(),
                ViewLookupRequest {
                    view: native_plan.definition.identity.clone(),
                    directory: directory(&native_day),
                    generation: native_plan.generation.clone(),
                    name: "3761.mp4".into(),
                },
            )
            .await
            .unwrap()
            .entry
            .as_ref()
            .map(|e| e.name.as_str()),
        Some("3761.mp4")
    );

    // 3. Verify `rated`: rated video renders flat as `3761.mp4` and supports cold lookup.
    let rated_plan = store.open_mount(rated_view.clone()).await.unwrap();
    let rated_compiler = ViewCompiler::new(
        owner.clone(),
        library.space(),
        weft_core::items::ItemReadVersion {
            epoch: rated_plan.generation.epoch.clone(),
            change_head: rated_plan.generation.change_head,
        },
    );
    let rated_views = rated_compiler.views(&rated_plan).unwrap();
    let rated_entries = rated_views
        .materialize_directory(
            &rated_plan.definition.identity,
            &rated_plan.root,
            &rated_plan.generation,
            16,
        )
        .await
        .unwrap();
    assert_eq!(rated_entries.len(), 1);
    assert_eq!(rated_entries[0].name, "3761.mp4");
    assert_eq!(
        store
            .lookup_mount(
                rated_view.clone(),
                ViewLookupRequest {
                    view: rated_plan.definition.identity.clone(),
                    directory: rated_plan.root.clone(),
                    generation: rated_plan.generation.clone(),
                    name: "3761.mp4".into(),
                },
            )
            .await
            .unwrap()
            .entry
            .as_ref()
            .map(|e| e.name.as_str()),
        Some("3761.mp4")
    );

    // 4. Verify stored `presentation_facts.original_name` was never mutated.
    let stored_art = library.get(created["video-art"].clone()).await.unwrap();
    assert_eq!(
        stored_art.properties[PRESENTATION_FACTS]["original_name"],
        serde_json::json!("3761.bin")
    );

    owner.close().await.unwrap();
}
