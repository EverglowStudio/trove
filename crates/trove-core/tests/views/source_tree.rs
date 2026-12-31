use super::*;
use std::collections::{BTreeMap, BTreeSet};

#[tokio::test]
async fn native_location_tree_serves_local_and_source_tree_providers_with_cold_lookup() {
    boxed_fixture(native_location_tree_fixture).await;
}

async fn native_location_tree_fixture() {
    let temp = tempfile::tempdir().unwrap();
    let db = format!("sqlite:{}", temp.path().join("location-tree.db").display());
    let owner = Owner::open(&db).await.unwrap();
    let library = Library::new(Client::direct(owner.clone()), "location-tree");
    initialize(&library).await;

    let preferred_file = ItemMutation::Create {
        temp_id: "preferred-file".into(),
        kind: ItemContentKind::File,
        types: vec![FILE_TYPE.into()],
        title: "preferred.jpg".into(),
        properties: ItemProperties::new(),
        file: Some(ItemFile {
            hash: "aa".repeat(32),
            size: 100,
            media_type: "image/jpeg".into(),
        }),
    };
    let secondary_file = ItemMutation::Create {
        temp_id: "secondary-file".into(),
        kind: ItemContentKind::File,
        types: vec![FILE_TYPE.into()],
        title: "resized.webp".into(),
        properties: ItemProperties::new(),
        file: Some(ItemFile {
            hash: "bb".repeat(32),
            size: 50,
            media_type: "image/webp".into(),
        }),
    };
    let records = vec![
        item(
            "Local Work",
            [(SOURCE_PROVIDER.into(), serde_json::json!("local"))].into(),
            vec![WORK_TYPE.into()],
            "local-work",
        ),
        item(
            "Local Artifact 1",
            [(SOURCE_PROVIDER.into(), serde_json::json!("local"))].into(),
            vec![ARTIFACT_TYPE.into()],
            "local-art-1",
        ),
        item(
            "Local Artifact 2",
            [(SOURCE_PROVIDER.into(), serde_json::json!("local"))].into(),
            vec![ARTIFACT_TYPE.into()],
            "local-art-2",
        ),
        item(
            "leaf.jpg",
            [
                (SOURCE_PROVIDER.into(), serde_json::json!("local")),
                (
                    SOURCE_PARENT_DIR.into(),
                    serde_json::json!("organized/2026"),
                ),
                (
                    SOURCE_REL_PATH.into(),
                    serde_json::json!("organized/2026/leaf.jpg"),
                ),
            ]
            .into(),
            vec![SOURCE_LOCATION_TYPE.into()],
            "loc-1",
        ),
        item(
            "leaf.jpg",
            [
                (SOURCE_PROVIDER.into(), serde_json::json!("local")),
                (
                    SOURCE_PARENT_DIR.into(),
                    serde_json::json!("organized/2026"),
                ),
                (
                    SOURCE_REL_PATH.into(),
                    serde_json::json!("organized/2026/leaf.jpg"),
                ),
            ]
            .into(),
            vec![SOURCE_LOCATION_TYPE.into()],
            "loc-2",
        ),
        item(
            "Cloud Work",
            [(SOURCE_PROVIDER.into(), serde_json::json!("cloud"))].into(),
            vec![WORK_TYPE.into()],
            "cloud-work",
        ),
        item(
            "Cloud Artifact",
            [(SOURCE_PROVIDER.into(), serde_json::json!("cloud"))].into(),
            vec![ARTIFACT_TYPE.into()],
            "cloud-art",
        ),
        item(
            "remote.mp4",
            [
                (SOURCE_PROVIDER.into(), serde_json::json!("cloud")),
                (SOURCE_PARENT_DIR.into(), serde_json::json!("drive/clips")),
                (
                    SOURCE_REL_PATH.into(),
                    serde_json::json!("drive/clips/remote.mp4"),
                ),
            ]
            .into(),
            vec![SOURCE_LOCATION_TYPE.into()],
            "cloud-loc",
        ),
        preferred_file,
        secondary_file,
    ];
    let ids = library
        .apply("records".into(), None, records)
        .await
        .unwrap()
        .created_items;

    let mut rep_preferred = ItemProperties::new();
    rep_preferred.insert(MEDIA_KIND.into(), serde_json::json!("image"));
    rep_preferred.insert(MEDIA_ROLE.into(), serde_json::json!("primary"));
    rep_preferred.insert(VARIANT_KEY.into(), serde_json::json!("original"));
    rep_preferred.insert(IS_PREFERRED.into(), serde_json::json!(true));

    let mut rep_secondary = ItemProperties::new();
    rep_secondary.insert(MEDIA_KIND.into(), serde_json::json!("image"));
    rep_secondary.insert(MEDIA_ROLE.into(), serde_json::json!("primary"));
    rep_secondary.insert(VARIANT_KEY.into(), serde_json::json!("resized"));
    rep_secondary.insert(IS_PREFERRED.into(), serde_json::json!(false));

    let links = vec![
        link(
            "lw1",
            &ids["local-work"],
            &ids["local-art-1"],
            presets::ARTIFACT_RELATION,
            ItemProperties::new(),
        ),
        link(
            "lw2",
            &ids["local-work"],
            &ids["local-art-2"],
            presets::ARTIFACT_RELATION,
            ItemProperties::new(),
        ),
        link(
            "lr1-sec",
            &ids["local-art-1"],
            &ids["secondary-file"],
            presets::FILE_RELATION,
            rep_secondary,
        ),
        link(
            "lr1-pref",
            &ids["local-art-1"],
            &ids["preferred-file"],
            presets::FILE_RELATION,
            rep_preferred.clone(),
        ),
        link(
            "lr2-pref",
            &ids["local-art-2"],
            &ids["preferred-file"],
            presets::FILE_RELATION,
            rep_preferred.clone(),
        ),
        link(
            "ll1",
            &ids["local-art-1"],
            &ids["loc-1"],
            LOCATED_AT_RELATION,
            ItemProperties::new(),
        ),
        link(
            "ll2",
            &ids["local-art-2"],
            &ids["loc-2"],
            LOCATED_AT_RELATION,
            ItemProperties::new(),
        ),
        link(
            "cw",
            &ids["cloud-work"],
            &ids["cloud-art"],
            presets::ARTIFACT_RELATION,
            ItemProperties::new(),
        ),
        link(
            "cr",
            &ids["cloud-art"],
            &ids["preferred-file"],
            presets::FILE_RELATION,
            rep_preferred,
        ),
        link(
            "cl",
            &ids["cloud-art"],
            &ids["cloud-loc"],
            LOCATED_AT_RELATION,
            ItemProperties::new(),
        ),
    ];
    library.apply("links".into(), None, links).await.unwrap();

    let views = library.views_with_providers(&test_providers()).unwrap();
    let plan = views
        .open(&ViewRef {
            id: presets::NATIVE_VIEW.into(),
            version: 1,
        })
        .await
        .unwrap();
    let roots = page(&views, &plan, plan.root.clone(), String::new(), 128).await;
    let local = directory(roots.entries.iter().find(|r| r.name == "local").unwrap());
    let cloud = directory(roots.entries.iter().find(|r| r.name == "cloud").unwrap());

    // Cold lookup inside built-in "local" before listing any directory.
    let organized = readable::lookup(&views, &plan, local.clone(), "organized").await;
    let organized_key = directory(&organized);
    assert_eq!(
        page(&views, &plan, local.clone(), String::new(), 128)
            .await
            .entries,
        vec![organized]
    );
    let year = readable::lookup(&views, &plan, organized_key.clone(), "2026").await;
    let year_key = directory(&year);
    plan.validate_descendant(&local, &year_key).unwrap();

    // Two distinct locations with the same leaf name disambiguate cleanly and select the preferred File.
    let first_leaf = readable::lookup(&views, &plan, year_key.clone(), "leaf.jpg").await;
    let second_leaf = readable::lookup(&views, &plan, year_key.clone(), "leaf (2).jpg").await;
    for entry in [&first_leaf, &second_leaf] {
        let EntryIdentity::LocationOccurrence { file, .. } = &entry.identity else {
            panic!("expected LocationOccurrence identity");
        };
        assert_eq!(file, &ids["preferred-file"]);
    }
    assert_eq!(
        readable::entries(&views, &plan, year_key.clone(), 1).await,
        BTreeMap::from([
            ("leaf.jpg".into(), first_leaf),
            ("leaf (2).jpg".into(), second_leaf),
        ])
    );

    // Configured SourceTree provider "cloud" resolves drive/clips/remote.mp4.
    let drive = readable::lookup(&views, &plan, cloud, "drive").await;
    let clips = readable::lookup(&views, &plan, directory(&drive), "clips").await;
    let remote = readable::lookup(&views, &plan, directory(&clips), "remote.mp4").await;
    assert!(matches!(
        remote.identity,
        EntryIdentity::LocationOccurrence { ref location, .. } if location == &ids["cloud-loc"]
    ));

    // Moving a source_location removes it from the old directory immediately.
    library
        .apply(
            "move-loc".into(),
            None,
            vec![
                ItemMutation::SetProperty {
                    item: ItemRef::Id(ids["cloud-loc"].clone()),
                    key: SOURCE_PARENT_DIR.into(),
                    value: Some(serde_json::json!("archive")),
                },
                ItemMutation::SetProperty {
                    item: ItemRef::Id(ids["cloud-loc"].clone()),
                    key: SOURCE_REL_PATH.into(),
                    value: Some(serde_json::json!("archive/moved.mp4")),
                },
            ],
        )
        .await
        .unwrap();
    let updated = views.open(&plan.definition.identity).await.unwrap();
    let updated_roots = page(&views, &updated, updated.root.clone(), String::new(), 128).await;
    let updated_cloud = directory(
        updated_roots
            .entries
            .iter()
            .find(|r| r.name == "cloud")
            .unwrap(),
    );
    assert!(
        boxed_fixture(|| views.lookup(ViewLookupRequest {
            view: updated.definition.identity.clone(),
            directory: updated_cloud.clone(),
            generation: updated.generation.clone(),
            name: "drive".into(),
        }))
        .await
        .unwrap()
        .entry
        .is_none()
    );
    let archive = readable::lookup(&views, &updated, updated_cloud, "archive").await;
    let moved = readable::lookup(&views, &updated, directory(&archive), "moved.mp4").await;
    assert_eq!(moved.name, "moved.mp4");

    drop(views);
    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn native_supports_all_seven_layouts_unknown_providers_partitioned_refresh_and_ext_isolation()
{
    boxed_fixture(all_native_layouts_fixture).await;
}

async fn all_native_layouts_fixture() {
    let temp = tempfile::tempdir().unwrap();
    let db = format!("sqlite:{}", temp.path().join("native-layouts.db").display());
    let owner = Owner::open(&db).await.unwrap();
    let library = Library::new(Client::direct(owner.clone()), "native-layouts");
    initialize(&library).await;

    let providers = vec![
        ProviderViewSpec {
            id: "p_works".into(),
            label: "p_works".into(),
            short_code: Some("pw".into()),
            layout: NativeViewLayout::CreatorWorks,
            creator_role: None,
            group_as_work_in_date_type: true,
            date_keep_videos_flat: false,
            date_creator_split_at: None,
            date_source_label: None,
        },
        ProviderViewSpec {
            id: "p_hybrid".into(),
            label: "p_hybrid".into(),
            short_code: Some("ph".into()),
            layout: NativeViewLayout::CreatorMediaHybrid,
            creator_role: None,
            group_as_work_in_date_type: true,
            date_keep_videos_flat: true,
            date_creator_split_at: None,
            date_source_label: None,
        },
        ProviderViewSpec {
            id: "p_cflat".into(),
            label: "p_cflat".into(),
            short_code: Some("pf".into()),
            layout: NativeViewLayout::CreatorFlat,
            creator_role: None,
            group_as_work_in_date_type: false,
            date_keep_videos_flat: true,
            date_creator_split_at: None,
            date_source_label: None,
        },
        ProviderViewSpec {
            id: "p_chan".into(),
            label: "p_chan".into(),
            short_code: Some("pc".into()),
            layout: NativeViewLayout::ChannelDateFlat,
            creator_role: None,
            group_as_work_in_date_type: false,
            date_keep_videos_flat: false,
            date_creator_split_at: None,
            date_source_label: None,
        },
        ProviderViewSpec {
            id: "p_year".into(),
            label: "p_year".into(),
            short_code: Some("py".into()),
            layout: NativeViewLayout::YearFlat,
            creator_role: None,
            group_as_work_in_date_type: false,
            date_keep_videos_flat: true,
            date_creator_split_at: None,
            date_source_label: None,
        },
        ProviderViewSpec {
            id: "p_flat".into(),
            label: "p_flat".into(),
            short_code: Some("pl".into()),
            layout: NativeViewLayout::FlatWorks,
            creator_role: None,
            group_as_work_in_date_type: false,
            date_keep_videos_flat: false,
            date_creator_split_at: None,
            date_source_label: None,
        },
    ];

    let work_props = |provider: &str, pub_date: &str| {
        fact_properties(&Facts {
            source: Some(SourceFacts {
                provider: Some(provider.into()),
                key: "fixture-work".into(),
            }),
            times: vec![publication(pub_date)],
            ..Default::default()
        })
        .unwrap()
    };
    let art_props = |provider: &str, kind: MediaKind| {
        fact_properties(&Facts {
            source: Some(SourceFacts {
                provider: Some(provider.into()),
                key: format!("{provider}-art"),
            }),
            media: Some(MediaFacts {
                kind,
                mime: None,
                role: MediaRole::Primary,
                display_unit_ref: None,
                page_ordinal: None,
            }),
            ..Default::default()
        })
        .unwrap()
    };
    let rep_props = |provider: &str, kind: MediaKind, mime: &str, original: &str| {
        fact_properties(&Facts {
            source: Some(SourceFacts {
                provider: Some(provider.into()),
                key: format!("{provider}-rep"),
            }),
            media: Some(MediaFacts {
                kind,
                mime: Some(mime.into()),
                role: MediaRole::Primary,
                display_unit_ref: None,
                page_ordinal: None,
            }),
            presentation: Some(PresentationFacts {
                original_name: Some(original.into()),
                ..Default::default()
            }),
            ..Default::default()
        })
        .unwrap()
    };

    let mut records = vec![
        composite::file(),
        item(
            "Alice",
            ItemProperties::new(),
            vec![AUTHOR_TYPE.into()],
            "alice",
        ),
        item(
            "Main Channel",
            ItemProperties::new(),
            vec![COLLECTION_TYPE.into()],
            "channel",
        ),
        // 1. CreatorWorks
        item(
            "Sketchbook",
            work_props("p_works", "2026-04-10T10:00:00+08:00"),
            vec![WORK_TYPE.into()],
            "w_works",
        ),
        item(
            "a",
            art_props("p_works", MediaKind::Image),
            vec![ARTIFACT_TYPE.into()],
            "a_works",
        ),
        // 2. CreatorMediaHybrid: one pure-video work (flat) + one image work (folder)
        item(
            "Solo Clip",
            work_props("p_hybrid", "2026-04-11T10:00:00+08:00"),
            vec![WORK_TYPE.into()],
            "w_hyb_vid",
        ),
        item(
            "a",
            art_props("p_hybrid", MediaKind::Video),
            vec![ARTIFACT_TYPE.into()],
            "a_hyb_vid",
        ),
        item(
            "Photo Set",
            work_props("p_hybrid", "2026-04-12T10:00:00+08:00"),
            vec![WORK_TYPE.into()],
            "w_hyb_img",
        ),
        item(
            "a",
            art_props("p_hybrid", MediaKind::Image),
            vec![ARTIFACT_TYPE.into()],
            "a_hyb_img",
        ),
        // 3. CreatorFlat
        item(
            "Flat Reel",
            work_props("p_cflat", "2026-04-13T10:00:00+08:00"),
            vec![WORK_TYPE.into()],
            "w_cflat",
        ),
        item(
            "a",
            art_props("p_cflat", MediaKind::Video),
            vec![ARTIFACT_TYPE.into()],
            "a_cflat",
        ),
        // 4. ChannelDateFlat
        item(
            "Broadcast",
            work_props("p_chan", "2026-04-14T10:00:00+08:00"),
            vec![WORK_TYPE.into()],
            "w_chan",
        ),
        item(
            "a",
            art_props("p_chan", MediaKind::Video),
            vec![ARTIFACT_TYPE.into()],
            "a_chan",
        ),
        // 5. YearFlat
        item(
            "Annual Movie",
            work_props("p_year", "2025-07-04T10:00:00+08:00"),
            vec![WORK_TYPE.into()],
            "w_year",
        ),
        item(
            "a",
            art_props("p_year", MediaKind::Video),
            vec![ARTIFACT_TYPE.into()],
            "a_year",
        ),
        // 6. FlatWorks
        item(
            "Standalone",
            work_props("p_flat", "2026-04-15T10:00:00+08:00"),
            vec![WORK_TYPE.into()],
            "w_flat",
        ),
        item(
            "a",
            art_props("p_flat", MediaKind::Video),
            vec![ARTIFACT_TYPE.into()],
            "a_flat",
        ),
        // 7. Unknown provider auto-grouped by trove:source_provider (NOT dumped into "other")
        item(
            "Mystery Clip",
            work_props("custom_feed", "2026-04-16T10:00:00+08:00"),
            vec![WORK_TYPE.into()],
            "w_unk",
        ),
        item(
            "a",
            art_props("custom_feed", MediaKind::Video),
            vec![ARTIFACT_TYPE.into()],
            "a_unk",
        ),
    ];
    let ids = library
        .apply("records".into(), None, std::mem::take(&mut records))
        .await
        .unwrap()
        .created_items;

    let creator_edge = [(ROLE_PROPERTY.into(), serde_json::json!("creator"))]
        .into_iter()
        .collect::<ItemProperties>();
    let links = vec![
        link(
            "aw1",
            &ids["alice"],
            &ids["w_works"],
            AUTHORED_RELATION,
            creator_edge.clone(),
        ),
        link(
            "aw2",
            &ids["alice"],
            &ids["w_hyb_vid"],
            AUTHORED_RELATION,
            creator_edge.clone(),
        ),
        link(
            "aw3",
            &ids["alice"],
            &ids["w_hyb_img"],
            AUTHORED_RELATION,
            creator_edge.clone(),
        ),
        link(
            "aw4",
            &ids["alice"],
            &ids["w_cflat"],
            AUTHORED_RELATION,
            creator_edge,
        ),
        link(
            "cw1",
            &ids["channel"],
            &ids["w_chan"],
            IN_COLLECTION_RELATION,
            ItemProperties::new(),
        ),
        link(
            "wa1",
            &ids["w_works"],
            &ids["a_works"],
            presets::ARTIFACT_RELATION,
            ItemProperties::new(),
        ),
        link(
            "wa2",
            &ids["w_hyb_vid"],
            &ids["a_hyb_vid"],
            presets::ARTIFACT_RELATION,
            ItemProperties::new(),
        ),
        link(
            "wa3",
            &ids["w_hyb_img"],
            &ids["a_hyb_img"],
            presets::ARTIFACT_RELATION,
            ItemProperties::new(),
        ),
        link(
            "wa4",
            &ids["w_cflat"],
            &ids["a_cflat"],
            presets::ARTIFACT_RELATION,
            ItemProperties::new(),
        ),
        link(
            "wa5",
            &ids["w_chan"],
            &ids["a_chan"],
            presets::ARTIFACT_RELATION,
            ItemProperties::new(),
        ),
        link(
            "wa6",
            &ids["w_year"],
            &ids["a_year"],
            presets::ARTIFACT_RELATION,
            ItemProperties::new(),
        ),
        link(
            "wa7",
            &ids["w_flat"],
            &ids["a_flat"],
            presets::ARTIFACT_RELATION,
            ItemProperties::new(),
        ),
        link(
            "wa8",
            &ids["w_unk"],
            &ids["a_unk"],
            presets::ARTIFACT_RELATION,
            ItemProperties::new(),
        ),
        link(
            "rf1",
            &ids["a_works"],
            &ids["file"],
            presets::FILE_RELATION,
            rep_props("p_works", MediaKind::Image, "image/jpeg", "p1.jpg"),
        ),
        link(
            "rf2",
            &ids["a_hyb_vid"],
            &ids["file"],
            presets::FILE_RELATION,
            rep_props("p_hybrid", MediaKind::Video, "video/mp4", "solo.mp4"),
        ),
        link(
            "rf3",
            &ids["a_hyb_img"],
            &ids["file"],
            presets::FILE_RELATION,
            rep_props("p_hybrid", MediaKind::Image, "image/png", "photo.png"),
        ),
        link(
            "rf4",
            &ids["a_cflat"],
            &ids["file"],
            presets::FILE_RELATION,
            rep_props("p_cflat", MediaKind::Video, "video/mp4", "reel.mp4"),
        ),
        link(
            "rf5",
            &ids["a_chan"],
            &ids["file"],
            presets::FILE_RELATION,
            rep_props("p_chan", MediaKind::Video, "video/mp4", "msg.mp4"),
        ),
        link(
            "rf6",
            &ids["a_year"],
            &ids["file"],
            presets::FILE_RELATION,
            rep_props("p_year", MediaKind::Video, "video/mp4", "movie.mp4"),
        ),
        link(
            "rf7",
            &ids["a_flat"],
            &ids["file"],
            presets::FILE_RELATION,
            rep_props("p_flat", MediaKind::Video, "video/mp4", "one.mp4"),
        ),
        link(
            "rf8",
            &ids["a_unk"],
            &ids["file"],
            presets::FILE_RELATION,
            rep_props("custom_feed", MediaKind::Video, "video/mp4", "unk.mp4"),
        ),
    ];
    library.apply("links".into(), None, links).await.unwrap();

    let views = library.views_with_providers(&providers).unwrap();
    let plan = views
        .open(&ViewRef {
            id: presets::NATIVE_VIEW.into(),
            version: 1,
        })
        .await
        .unwrap();
    assert!(plan.has_partitioned_native(&plan.root));
    assert!(plan.is_partitioned(&plan.root));

    // Root contains configured providers + built-in "local" + auto-grouped "custom_feed" (never "other").
    let root_entries = page(&views, &plan, plan.root.clone(), String::new(), 128).await;
    let root_names: BTreeSet<&str> = root_entries
        .entries
        .iter()
        .map(|e| e.name.as_str())
        .collect();
    assert!(root_names.contains("local"));
    assert!(root_names.contains("custom_feed"));
    assert!(!root_names.contains("other"));

    // Verify CreatorMediaHybrid: under Alice, Solo Clip is a flat file AND Photo Set
    // lives inside `Alice/other/<pub> Photo Set/` (never directly under `Alice/`).
    let p_hybrid = directory(
        root_entries
            .entries
            .iter()
            .find(|e| e.name == "p_hybrid")
            .unwrap(),
    );
    let alice_entry = readable::lookup(&views, &plan, p_hybrid, "Alice").await;
    assert!(alice_entry.mtime_ns.is_some());
    let hybrid_items = page(&views, &plan, directory(&alice_entry), String::new(), 128).await;
    assert_eq!(hybrid_items.entries.len(), 2);
    let other_entry = hybrid_items
        .entries
        .iter()
        .find(|e| matches!(e.target, ViewTarget::Directory { .. }) && e.name == "other")
        .expect("expected `other` directory under Alice for non-video works");
    assert!(
        hybrid_items
            .entries
            .iter()
            .any(|e| matches!(e.target, ViewTarget::File { .. }) && e.name.ends_with(".mp4"))
    );
    let other_items = page(&views, &plan, directory(other_entry), String::new(), 128).await;
    assert_eq!(other_items.entries.len(), 1);
    assert!(
        matches!(other_items.entries[0].target, ViewTarget::Directory { .. })
            && other_items.entries[0].name.contains("Photo Set")
    );

    // Verify CreatorFlat: under Alice, Flat Reel is a flat file.
    let p_cflat = directory(
        root_entries
            .entries
            .iter()
            .find(|e| e.name == "p_cflat")
            .unwrap(),
    );
    let cflat_alice = readable::lookup(&views, &plan, p_cflat, "Alice").await;
    let cflat_files = page(&views, &plan, directory(&cflat_alice), String::new(), 128).await;
    assert_eq!(cflat_files.entries.len(), 1);
    assert!(matches!(
        cflat_files.entries[0].target,
        ViewTarget::File { .. }
    ));

    // Verify ChannelDateFlat: Main Channel -> 2026-04-14 -> flat file.
    let p_chan = directory(
        root_entries
            .entries
            .iter()
            .find(|e| e.name == "p_chan")
            .unwrap(),
    );
    let chan = readable::lookup(&views, &plan, p_chan, "Main Channel").await;
    let day = readable::lookup(&views, &plan, directory(&chan), "2026-04-14").await;
    assert!(day.mtime_ns.is_some());
    let chan_files = page(&views, &plan, directory(&day), String::new(), 128).await;
    assert_eq!(chan_files.entries.len(), 1);
    assert!(matches!(
        chan_files.entries[0].target,
        ViewTarget::File { .. }
    ));

    // Verify YearFlat: 2025 -> flat file.
    let p_year = directory(
        root_entries
            .entries
            .iter()
            .find(|e| e.name == "p_year")
            .unwrap(),
    );
    let y2025 = readable::lookup(&views, &plan, p_year, "2025").await;
    assert!(y2025.mtime_ns.is_some());
    let year_files = page(&views, &plan, directory(&y2025), String::new(), 128).await;
    assert_eq!(year_files.entries.len(), 1);
    assert!(matches!(
        year_files.entries[0].target,
        ViewTarget::File { .. }
    ));

    // Verify FlatWorks: Standalone is directly a Work directory under p_flat (no creator level).
    let p_flat = directory(
        root_entries
            .entries
            .iter()
            .find(|e| e.name == "p_flat")
            .unwrap(),
    );
    let flat_works = page(&views, &plan, p_flat, String::new(), 128).await;
    assert_eq!(flat_works.entries.len(), 1);
    assert!(matches!(
        flat_works.entries[0].target,
        ViewTarget::Directory { .. }
    ));
    assert!(flat_works.entries[0].name.contains("Standalone"));
    let flat_work_files = page(
        &views,
        &plan,
        directory(&flat_works.entries[0]),
        String::new(),
        128,
    )
    .await;
    assert_eq!(flat_work_files.entries.len(), 1);
    assert!(matches!(
        flat_work_files.entries[0].target,
        ViewTarget::File { .. }
    ));

    // Verify unknown provider "custom_feed" auto-groups cleanly.
    let custom = directory(
        root_entries
            .entries
            .iter()
            .find(|e| e.name == "custom_feed")
            .unwrap(),
    );
    let custom_works = page(&views, &plan, custom, String::new(), 128).await;
    assert_eq!(custom_works.entries.len(), 1);
    assert!(custom_works.entries[0].name.contains("Mystery Clip"));

    // Verify generalized partitioned_refresh returns native partitions & footprint excludes ext/summary!
    let footprint = ViewFootprint::of(&plan, &plan.root).unwrap();
    assert!(!footprint.properties.contains(EXT_PROPERTY));
    assert!(!footprint.properties.contains(SUMMARY_PROPERTY));
    assert!(!footprint.properties.contains(BODY_FORMAT_PROPERTY));
    assert!(!footprint.properties.contains(USER_NOTE_PROPERTY));
    assert!(footprint.properties.contains(SOURCE_PROVIDER));
    assert!(footprint.properties.contains(SOURCE_PARENT_DIR));

    let partitions = views
        .partitioned_refresh(
            &plan.definition.identity,
            vec![ids["w_hyb_vid"].clone(), ids["w_unk"].clone()],
        )
        .await
        .unwrap();
    assert!(partitions.root_entries.iter().any(|e| e.name == "p_hybrid"));
    assert!(
        partitions
            .root_entries
            .iter()
            .any(|e| e.name == "custom_feed")
    );
    assert_eq!(partitions.subtrees.len(), 2);
    // Unaffected configured providers are NOT included in the dirty root_entries/subtrees.
    assert!(!partitions.root_entries.iter().any(|e| e.name == "p_flat"));

    // Verify synchronous `plan.retained_native_partitions` computes the same provider subtrees
    // from retained work properties before an edit/delete.
    let w_flat_props = library.get(ids["w_flat"].clone()).await.unwrap().properties;
    let retained = plan.retained_native_partitions(&[w_flat_props]).unwrap();
    assert_eq!(retained.root_entries.len(), 1);
    assert_eq!(retained.root_entries[0].name, "p_flat");
    assert_eq!(retained.subtrees.len(), 1);

    drop(views);
    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn location_tree_pagination_preserves_nested_subdirectories_across_pages() {
    boxed_fixture(location_tree_pagination_fixture).await;
}

async fn location_tree_pagination_fixture() {
    let temp = tempfile::tempdir().unwrap();
    let db = format!(
        "sqlite:{}",
        temp.path().join("location-tree-paging.db").display()
    );
    let owner = Owner::open(&db).await.unwrap();
    let library = Library::new(Client::direct(owner.clone()), "location-tree-paging");
    initialize(&library).await;

    let file = ItemMutation::Create {
        temp_id: "file".into(),
        kind: ItemContentKind::File,
        types: vec![FILE_TYPE.into()],
        title: "sample.jpg".into(),
        properties: ItemProperties::new(),
        file: Some(ItemFile {
            hash: "cc".repeat(32),
            size: 64,
            media_type: "image/jpeg".into(),
        }),
    };
    // Force more than a full group window under one directory. The seek
    // past "source-a/" must include its exact upper neighbor "source-a0".
    let nested: Vec<_> = (0..20)
        .map(|i| {
            (
                format!("a{i}"),
                format!("source-a/子{i}"),
                format!("source-a/子{i}/x.jpg"),
            )
        })
        .collect();
    let mut paths = vec![
        ("a", "source-a/sub", "source-a/sub/f1.jpg", "f1.jpg"),
        (
            "a-next",
            "source-a0",
            "source-a0/neighbor.jpg",
            "neighbor.jpg",
        ),
        ("b", "source-b/sub", "source-b/sub/f2.jpg", "f2.jpg"),
        ("c", "source-c/sub", "source-c/sub/f3.jpg", "f3.jpg"),
        ("d1", "source-d", "source-d/direct.jpg", "direct.jpg"),
        ("d2", "source-d/sub", "source-d/sub/f4.jpg", "f4.jpg"),
        ("dx", "source-d-extra", "source-d-extra/f5.jpg", "f5.jpg"),
        ("root", "", "root.jpg", "root.jpg"),
    ];
    paths.extend(
        nested
            .iter()
            .map(|(tag, parent, rel)| (tag.as_str(), parent.as_str(), rel.as_str(), "x.jpg")),
    );
    let mut records = vec![file];
    for &(tag, parent_dir, rel_path, leaf) in &paths {
        records.push(item(
            &format!("Work {tag}"),
            [(SOURCE_PROVIDER.into(), serde_json::json!("local"))].into(),
            vec![WORK_TYPE.into()],
            &format!("w-{tag}"),
        ));
        records.push(item(
            &format!("Artifact {tag}"),
            [(SOURCE_PROVIDER.into(), serde_json::json!("local"))].into(),
            vec![ARTIFACT_TYPE.into()],
            &format!("a-{tag}"),
        ));
        records.push(item(
            leaf,
            [
                (SOURCE_PROVIDER.into(), serde_json::json!("local")),
                (SOURCE_PARENT_DIR.into(), serde_json::json!(parent_dir)),
                (SOURCE_REL_PATH.into(), serde_json::json!(rel_path)),
            ]
            .into(),
            vec![SOURCE_LOCATION_TYPE.into()],
            &format!("l-{tag}"),
        ));
    }
    let ids = library
        .apply("records".into(), None, records)
        .await
        .unwrap()
        .created_items;

    let mut rep = ItemProperties::new();
    rep.insert(MEDIA_KIND.into(), serde_json::json!("image"));
    rep.insert(MEDIA_ROLE.into(), serde_json::json!("primary"));
    rep.insert(VARIANT_KEY.into(), serde_json::json!("original"));
    rep.insert(IS_PREFERRED.into(), serde_json::json!(true));

    let mut links = Vec::new();
    for (tag, _, _, _) in paths {
        links.push(link(
            &format!("wa-{tag}"),
            &ids[&format!("w-{tag}")],
            &ids[&format!("a-{tag}")],
            presets::ARTIFACT_RELATION,
            ItemProperties::new(),
        ));
        links.push(link(
            &format!("af-{tag}"),
            &ids[&format!("a-{tag}")],
            &ids["file"],
            presets::FILE_RELATION,
            rep.clone(),
        ));
        links.push(link(
            &format!("al-{tag}"),
            &ids[&format!("a-{tag}")],
            &ids[&format!("l-{tag}")],
            LOCATED_AT_RELATION,
            ItemProperties::new(),
        ));
    }
    library.apply("links".into(), None, links).await.unwrap();

    let views = library.views().unwrap();
    let plan = views
        .open(&ViewRef {
            id: presets::NATIVE_VIEW.into(),
            version: 1,
        })
        .await
        .unwrap();
    let roots = page(&views, &plan, plan.root.clone(), String::new(), 128).await;
    let local = directory(roots.entries.iter().find(|r| r.name == "local").unwrap());

    let collect_all = |dir: DirectoryKey, limit: u32| {
        let views = &views;
        let plan = &plan;
        async move {
            let mut out = Vec::new();
            let mut after = String::new();
            for _ in 0..32 {
                let p = page(views, plan, dir.clone(), after, limit).await;
                out.extend(p.entries);
                if !p.has_more {
                    return out;
                }
                after = p.through;
            }
            panic!("location tree pagination exceeded step bound");
        }
    };

    let full = collect_all(local.clone(), 16).await;
    let paged_1 = collect_all(local.clone(), 1).await;
    let paged_2 = collect_all(local.clone(), 2).await;
    fn names(entries: &[ViewEntry]) -> Vec<&str> {
        entries.iter().map(|entry| entry.name.as_str()).collect()
    }
    assert_eq!(
        names(&full),
        vec![
            "source-a",
            "source-a0",
            "source-b",
            "source-c",
            "source-d",
            "source-d-extra",
            "root.jpg",
        ]
    );
    assert_eq!(paged_1, full);
    assert_eq!(paged_2, full);

    let source_a = directory(full.iter().find(|entry| entry.name == "source-a").unwrap());
    let children = collect_all(source_a.clone(), 64).await;
    assert_eq!(children.len(), 21);
    assert_eq!(collect_all(source_a, 7).await, children);
    let source_d = directory(full.iter().find(|entry| entry.name == "source-d").unwrap());
    let source_d_full = collect_all(source_d.clone(), 16).await;
    let source_d_paged_1 = collect_all(source_d, 1).await;
    assert_eq!(names(&source_d_full), vec!["sub", "direct.jpg"]);
    assert_eq!(source_d_paged_1, source_d_full);

    drop(views);
    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn source_tree_mixed_work_keeps_unlocated_sibling_without_duplicating_located_artifact() {
    boxed_fixture(source_tree_mixed_work_fixture).await;
}

async fn source_tree_mixed_work_fixture() {
    let temp = tempfile::tempdir().unwrap();
    let db = format!(
        "sqlite:{}",
        temp.path().join("mixed-source-tree.db").display()
    );
    let owner = Owner::open(&db).await.unwrap();
    let library = Library::new(Client::direct(owner.clone()), "mixed-source-tree");
    initialize(&library).await;

    let mut work_props = ItemProperties::new();
    work_props.insert(SOURCE_PROVIDER.into(), serde_json::json!("local"));

    let seed = library
        .apply(
            "seed-mixed-work".into(),
            None,
            vec![
                ItemMutation::Create {
                    temp_id: "file-loc".into(),
                    kind: ItemContentKind::File,
                    types: vec![FILE_TYPE.into()],
                    title: "located.mp4".into(),
                    properties: ItemProperties::new(),
                    file: Some(ItemFile {
                        hash: "11".repeat(32),
                        size: 100,
                        media_type: "video/mp4".into(),
                    }),
                },
                ItemMutation::Create {
                    temp_id: "file-unloc".into(),
                    kind: ItemContentKind::File,
                    types: vec![FILE_TYPE.into()],
                    title: "unlocated.mp4".into(),
                    properties: ItemProperties::new(),
                    file: Some(ItemFile {
                        hash: "22".repeat(32),
                        size: 200,
                        media_type: "video/mp4".into(),
                    }),
                },
                item(
                    "Mixed Work",
                    work_props.clone(),
                    vec![WORK_TYPE.into()],
                    "w-mixed",
                ),
                item(
                    "Located Only Work",
                    work_props.clone(),
                    vec![WORK_TYPE.into()],
                    "w-only-loc",
                ),
                item(
                    "Art Located",
                    work_props.clone(),
                    vec![ARTIFACT_TYPE.into()],
                    "a-loc",
                ),
                item(
                    "Art Unlocated",
                    work_props.clone(),
                    vec![ARTIFACT_TYPE.into()],
                    "a-unloc",
                ),
                item(
                    "Art Pure Loc",
                    work_props.clone(),
                    vec![ARTIFACT_TYPE.into()],
                    "a-pure",
                ),
                item(
                    "located.mp4",
                    [
                        (SOURCE_PROVIDER.into(), serde_json::json!("local")),
                        (SOURCE_PARENT_DIR.into(), serde_json::json!("nested")),
                        (
                            SOURCE_REL_PATH.into(),
                            serde_json::json!("nested/located.mp4"),
                        ),
                    ]
                    .into(),
                    vec![SOURCE_LOCATION_TYPE.into()],
                    "l-mixed",
                ),
                item(
                    "pure.mp4",
                    [
                        (SOURCE_PROVIDER.into(), serde_json::json!("local")),
                        (SOURCE_PARENT_DIR.into(), serde_json::json!("nested")),
                        (SOURCE_REL_PATH.into(), serde_json::json!("nested/pure.mp4")),
                    ]
                    .into(),
                    vec![SOURCE_LOCATION_TYPE.into()],
                    "l-pure",
                ),
            ],
        )
        .await
        .unwrap()
        .created_items;

    let make_rep = |orig_name: &str| {
        let mut props = fact_properties(&Facts {
            media: Some(MediaFacts {
                kind: MediaKind::Video,
                mime: Some("video/mp4".into()),
                role: MediaRole::Primary,
                display_unit_ref: None,
                page_ordinal: None,
            }),
            presentation: Some(PresentationFacts {
                original_name: Some(orig_name.into()),
                ..Default::default()
            }),
            ..Default::default()
        })
        .unwrap();
        props.insert(VARIANT_KEY.into(), serde_json::json!("original"));
        props.insert(IS_PREFERRED.into(), serde_json::json!(true));
        props
    };

    library
        .apply(
            "link-mixed-work".into(),
            None,
            vec![
                link(
                    "m1",
                    &seed["w-mixed"],
                    &seed["a-loc"],
                    presets::ARTIFACT_RELATION,
                    ItemProperties::new(),
                ),
                link(
                    "m2",
                    &seed["w-mixed"],
                    &seed["a-unloc"],
                    presets::ARTIFACT_RELATION,
                    ItemProperties::new(),
                ),
                link(
                    "m3",
                    &seed["a-loc"],
                    &seed["file-loc"],
                    presets::FILE_RELATION,
                    make_rep("located.mp4"),
                ),
                link(
                    "m4",
                    &seed["a-unloc"],
                    &seed["file-unloc"],
                    presets::FILE_RELATION,
                    make_rep("unlocated.mp4"),
                ),
                link(
                    "m5",
                    &seed["a-loc"],
                    &seed["l-mixed"],
                    LOCATED_AT_RELATION,
                    ItemProperties::new(),
                ),
                link(
                    "p1",
                    &seed["w-only-loc"],
                    &seed["a-pure"],
                    presets::ARTIFACT_RELATION,
                    ItemProperties::new(),
                ),
                link(
                    "p2",
                    &seed["a-pure"],
                    &seed["file-loc"],
                    presets::FILE_RELATION,
                    make_rep("pure.mp4"),
                ),
                link(
                    "p3",
                    &seed["a-pure"],
                    &seed["l-pure"],
                    LOCATED_AT_RELATION,
                    ItemProperties::new(),
                ),
            ],
        )
        .await
        .unwrap();

    let views = library.views().unwrap();
    let plan = views
        .open(&ViewRef {
            id: presets::NATIVE_VIEW.into(),
            version: 1,
        })
        .await
        .unwrap();
    let roots = page(&views, &plan, plan.root.clone(), String::new(), 128).await;
    let local = directory(roots.entries.iter().find(|r| r.name == "local").unwrap());
    let local_entries = page(&views, &plan, local.clone(), String::new(), 128)
        .await
        .entries;
    let local_names: Vec<_> = local_entries.iter().map(|e| e.name.as_str()).collect();
    assert_eq!(
        local_names,
        vec!["nested", "Mixed Work"],
        "located-only Work must not appear in works fallback, while mixed Work stays visible"
    );

    // LocationTree contains both located files.
    let nested = directory(local_entries.iter().find(|e| e.name == "nested").unwrap());
    let nested_entries = page(&views, &plan, nested, String::new(), 128)
        .await
        .entries;
    let nested_names: Vec<_> = nested_entries.iter().map(|e| e.name.as_str()).collect();
    assert_eq!(nested_names, vec!["located.mp4", "pure.mp4"]);

    // Mixed Work folder ONLY contains the unlocated sibling artifact (never duplicating located.mp4!).
    let mixed_dir = directory(
        local_entries
            .iter()
            .find(|e| e.name == "Mixed Work")
            .unwrap(),
    );
    let mixed_files = page(&views, &plan, mixed_dir, String::new(), 128)
        .await
        .entries;
    let mixed_file_names: Vec<_> = mixed_files.iter().map(|e| e.name.as_str()).collect();
    assert_eq!(mixed_file_names, vec!["unlocated.mp4"]);

    drop(views);
    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn work_file_leaf_cold_lookup_handles_uppercase_extension_and_surrounding_whitespace() {
    boxed_fixture(work_file_leaf_lookup_fixture).await;
}

async fn work_file_leaf_lookup_fixture() {
    let temp = tempfile::tempdir().unwrap();
    let db = format!("sqlite:{}", temp.path().join("work-file-leaf.db").display());
    let owner = Owner::open(&db).await.unwrap();
    let library = Library::new(Client::direct(owner.clone()), "work-file-leaf");
    initialize(&library).await;

    let provider = presets::ProviderViewSpec {
        id: "tube".into(),
        label: "Tube".into(),
        short_code: Some("tb".into()),
        layout: presets::NativeViewLayout::CreatorFlat,
        creator_role: None,
        group_as_work_in_date_type: false,
        date_keep_videos_flat: false,
        date_source_label: None,
        date_creator_split_at: None,
    };

    let seed = library
        .apply(
            "seed-wfl".into(),
            None,
            vec![
                ItemMutation::Create {
                    temp_id: "file".into(),
                    kind: ItemContentKind::File,
                    types: vec![FILE_TYPE.into()],
                    title: "raw.mp4".into(),
                    properties: ItemProperties::new(),
                    file: Some(ItemFile {
                        hash: "33".repeat(32),
                        size: 512,
                        media_type: "video/mp4".into(),
                    }),
                },
                item(
                    "Creator One",
                    [(SOURCE_PROVIDER.into(), serde_json::json!("tube"))].into(),
                    vec![AUTHOR_TYPE.into(), PUBLIC_IDENTITY_TYPE.into()],
                    "author",
                ),
                item(
                    "  Clip.MP4  ",
                    [
                        (SOURCE_PROVIDER.into(), serde_json::json!("tube")),
                        (MEDIA_KIND.into(), serde_json::json!("video")),
                    ]
                    .into(),
                    vec![WORK_TYPE.into()],
                    "work",
                ),
                item(
                    "Art",
                    [(SOURCE_PROVIDER.into(), serde_json::json!("tube"))].into(),
                    vec![ARTIFACT_TYPE.into()],
                    "art",
                ),
            ],
        )
        .await
        .unwrap()
        .created_items;

    let mut rep = fact_properties(&Facts {
        media: Some(MediaFacts {
            kind: MediaKind::Video,
            mime: Some("video/mp4".into()),
            role: MediaRole::Primary,
            display_unit_ref: None,
            page_ordinal: None,
        }),
        presentation: Some(PresentationFacts {
            original_name: Some("raw.mp4".into()),
            ..Default::default()
        }),
        ..Default::default()
    })
    .unwrap();
    rep.insert(VARIANT_KEY.into(), serde_json::json!("original"));
    rep.insert(IS_PREFERRED.into(), serde_json::json!(true));
    let mut authored = ItemProperties::new();
    authored.insert(ROLE_PROPERTY.into(), serde_json::json!("creator"));
    library
        .apply(
            "link-wfl".into(),
            None,
            vec![
                link(
                    "au",
                    &seed["author"],
                    &seed["work"],
                    AUTHORED_RELATION,
                    authored,
                ),
                link(
                    "wa",
                    &seed["work"],
                    &seed["art"],
                    presets::ARTIFACT_RELATION,
                    ItemProperties::new(),
                ),
                link(
                    "af",
                    &seed["art"],
                    &seed["file"],
                    presets::FILE_RELATION,
                    rep,
                ),
            ],
        )
        .await
        .unwrap();

    let views = library
        .views_with_providers(std::slice::from_ref(&provider))
        .unwrap();
    let plan = views
        .open(&ViewRef {
            id: presets::NATIVE_VIEW.into(),
            version: 1,
        })
        .await
        .unwrap();
    let roots = page(&views, &plan, plan.root.clone(), String::new(), 128).await;
    let tube_dir = directory(roots.entries.iter().find(|e| e.name == "Tube").unwrap());
    let creator_dir = directory(&readable::lookup(&views, &plan, tube_dir, "Creator One").await);

    // Cold lookup resolves "  Clip.MP4  " rendered via `[Publication, WorkFileLeaf]`
    // cleanly as "Clip.mp4" (omitting missing publication date) without listing the directory first!
    let found = readable::lookup(&views, &plan, creator_dir.clone(), "Clip.mp4").await;
    assert_eq!(found.name, "Clip.mp4");
    let listed = page(&views, &plan, creator_dir, String::new(), 128)
        .await
        .entries;
    assert_eq!(listed, vec![found]);

    drop(views);
    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn custom_id_native_view_emits_batched_group_mtimes_and_retained_partitions_keep_colliding_labels_and_undated_days()
 {
    boxed_fixture(custom_native_mtimes_and_partitions_fixture).await;
}

async fn custom_native_mtimes_and_partitions_fixture() {
    let temp = tempfile::tempdir().unwrap();
    let db = format!("sqlite:{}", temp.path().join("custom-mtimes.db").display());
    let owner = Owner::open(&db).await.unwrap();
    let library = Library::new(Client::direct(owner.clone()), "custom-mtimes");
    initialize(&library).await;

    // Registered provider "alpha" has label "Shared", colliding with unregistered provider "Shared".
    let alpha = presets::ProviderViewSpec {
        id: "alpha".into(),
        label: "Shared".into(),
        short_code: Some("al".into()),
        layout: presets::NativeViewLayout::CreatorWorks,
        creator_role: None,
        group_as_work_in_date_type: false,
        date_keep_videos_flat: false,
        date_source_label: None,
        date_creator_split_at: None,
    };

    let day_early_ms = chrono::DateTime::parse_from_rfc3339("2026-05-01T10:00:00+08:00")
        .unwrap()
        .timestamp_millis();
    let day_late_ms = chrono::DateTime::parse_from_rfc3339("2026-06-15T14:30:00+08:00")
        .unwrap()
        .timestamp_millis();
    let expected_late_mtime =
        trove_core::library::views::date_layout::calendar_mtime_ns(DateGroupKey::Day {
            year: 2026,
            month: 6,
            day: 15,
        })
        .unwrap();
    let expected_early_mtime =
        trove_core::library::views::date_layout::calendar_mtime_ns(DateGroupKey::Day {
            year: 2026,
            month: 5,
            day: 1,
        })
        .unwrap();

    let seed = library
        .apply(
            "seed-custom-mtimes".into(),
            None,
            vec![
                item(
                    "Creator A",
                    [(SOURCE_PROVIDER.into(), serde_json::json!("alpha"))].into(),
                    vec![AUTHOR_TYPE.into(), PUBLIC_IDENTITY_TYPE.into()],
                    "author-a",
                ),
                item(
                    "Work Early",
                    [
                        (SOURCE_PROVIDER.into(), serde_json::json!("alpha")),
                        (
                            TimeField::Published.property().into(),
                            serde_json::json!(day_early_ms),
                        ),
                    ]
                    .into(),
                    vec![WORK_TYPE.into()],
                    "w-early",
                ),
                item(
                    "Work Late",
                    [
                        (SOURCE_PROVIDER.into(), serde_json::json!("alpha")),
                        (
                            TimeField::Published.property().into(),
                            serde_json::json!(day_late_ms),
                        ),
                    ]
                    .into(),
                    vec![WORK_TYPE.into()],
                    "w-late",
                ),
                item(
                    "Work Unregistered Shared",
                    [
                        (SOURCE_PROVIDER.into(), serde_json::json!("Shared")),
                        (
                            TimeField::Published.property().into(),
                            serde_json::json!(day_early_ms),
                        ),
                    ]
                    .into(),
                    vec![WORK_TYPE.into()],
                    "w-unreg",
                ),
                item(
                    "Work Before Shared",
                    [
                        (SOURCE_PROVIDER.into(), serde_json::json!("Before")),
                        (
                            TimeField::Published.property().into(),
                            serde_json::json!(day_late_ms),
                        ),
                    ]
                    .into(),
                    vec![WORK_TYPE.into()],
                    "w-before",
                ),
                // Undated Artifact for retained_import_day_partitions regression (#22).
                item(
                    "Undated Art",
                    [(SOURCE_PROVIDER.into(), serde_json::json!("local"))].into(),
                    vec![ARTIFACT_TYPE.into()],
                    "art-undated",
                ),
            ],
        )
        .await
        .unwrap()
        .created_items;

    let mut authored = ItemProperties::new();
    authored.insert(ROLE_PROPERTY.into(), serde_json::json!("creator"));
    library
        .apply(
            "link-custom-mtimes".into(),
            None,
            vec![
                link(
                    "au1",
                    &seed["author-a"],
                    &seed["w-early"],
                    AUTHORED_RELATION,
                    authored.clone(),
                ),
                link(
                    "au2",
                    &seed["author-a"],
                    &seed["w-late"],
                    AUTHORED_RELATION,
                    authored,
                ),
            ],
        )
        .await
        .unwrap();

    // 1. Custom-ID saved native view still emits batched semantic mtimes for BOTH relation
    //    groups (creators) AND property groups (unknown providers) (#24, #25).
    let mut custom_def = presets::native_with_providers(std::slice::from_ref(&alpha));
    custom_def.identity.id = "custom:native-clone".into();
    let store = library.view_store();
    store.initialize().await.unwrap();
    let matching = presets::registry()
        .unwrap()
        .compile(&custom_def.query)
        .unwrap();
    let view_id = store
        .create(
            "custom-native".into(),
            None,
            ViewSpec::for_mount(
                "custom-native",
                custom_def.clone(),
                matching,
                Vec::new(),
                true,
            ),
            false,
        )
        .await
        .unwrap()
        .created_items[CREATED_VIEW]
        .clone();
    let custom_plan = store.open_mount(view_id.clone()).await.unwrap();
    let root_request = ViewPageRequest {
        view: custom_plan.definition.identity.clone(),
        directory: custom_plan.root.clone(),
        generation: Some(custom_plan.generation.clone()),
        after: String::new(),
        limit: 128,
    };
    let mounted = store
        .page_mount(view_id.clone(), root_request.clone())
        .await
        .unwrap();
    let display = store
        .page_directory_for_display(view_id.clone(), root_request.clone())
        .await
        .unwrap();
    assert_eq!(display, mounted);
    let custom_roots = mounted.entries;

    // The first three names are unique, but the final provider collides across pages.
    let mut request = ViewPageRequest {
        limit: 3,
        ..root_request
    };
    for (expected_more, expected_entries) in
        [(true, &custom_roots[..3]), (false, &custom_roots[3..])]
    {
        let mounted = store
            .page_mount(view_id.clone(), request.clone())
            .await
            .unwrap();
        let display = store
            .page_directory_for_display(view_id.clone(), request.clone())
            .await
            .unwrap();
        assert_eq!(display, mounted);
        assert_eq!(display.has_more, expected_more);
        assert_eq!(display.entries, expected_entries);
        assert!(display.entries.last().unwrap().mtime_ns.is_some());
        request.after = display.through;
    }

    // Verify unknown provider "Shared" got exact semantic mtime via Tier 1B property batching!
    let shared_entries: Vec<_> = custom_roots
        .iter()
        .filter(|entry| entry.name.starts_with("Shared"))
        .collect();
    assert_eq!(
        shared_entries.len(),
        2,
        "both registered alpha (label=Shared) and unregistered Shared must appear, got {shared_entries:?}"
    );
    let alpha_entry = shared_entries
        .iter()
        .find(|entry| matches!(&entry.identity, EntryIdentity::Directory { key } if key.groups.iter().any(|g| matches!(&g.value, GroupValue::Branch { id } if id == "alpha"))))
        .expect("registered alpha partition missing");
    let unreg_entry = shared_entries
        .iter()
        .find(|entry| matches!(&entry.identity, EntryIdentity::Directory { key } if key.groups.iter().any(|g| matches!(&g.value, GroupValue::Scalar { value: ItemScalar::String(v) } if v == "Shared"))))
        .expect("unregistered Shared partition missing");
    assert_eq!(unreg_entry.name, "Shared");
    assert_eq!(alpha_entry.name, "Shared (2)");
    assert_eq!(
        unreg_entry.mtime_ns,
        Some(expected_early_mtime),
        "unknown provider in custom-ID native view must emit semantic mtime via property batching"
    );

    // Verify creator directory under alpha got exact latest semantic mtime (2026-06-15) via Tier 1A relation batching!
    let alpha_dir = directory(alpha_entry);
    let creators = store
        .page_mount(
            view_id,
            ViewPageRequest {
                view: custom_plan.definition.identity.clone(),
                directory: alpha_dir,
                generation: Some(custom_plan.generation.clone()),
                after: String::new(),
                limit: 128,
            },
        )
        .await
        .unwrap()
        .entries;
    assert_eq!(creators.len(), 1);
    assert_eq!(creators[0].name, "Creator A");
    assert_eq!(
        creators[0].mtime_ns,
        Some(expected_late_mtime),
        "creator relation group in custom-ID native view must emit latest semantic mtime via relation batching"
    );

    // 2. retained_native_partitions preserves BOTH colliding DirectoryKeys (registered alpha + unregistered Shared) (#21).
    let views = library
        .views_with_providers(std::slice::from_ref(&alpha))
        .unwrap();
    let native_plan = views
        .open(&ViewRef {
            id: presets::NATIVE_VIEW.into(),
            version: 1,
        })
        .await
        .unwrap();
    let partitions = native_plan
        .retained_native_partitions(&[
            ItemProperties::from([(SOURCE_PROVIDER.into(), serde_json::json!("alpha"))]),
            ItemProperties::from([(SOURCE_PROVIDER.into(), serde_json::json!("Shared"))]),
        ])
        .expect("retained_native_partitions must succeed");
    assert_eq!(
        partitions.root_entries.len(),
        2,
        "colliding registered/unregistered provider labels must both be retained"
    );
    assert_eq!(partitions.subtrees.len(), 2);

    // 3. retained_import_day_partitions returns unknown-date for undated Artifacts (#22).
    let date_views = library.views().unwrap();
    let date_plan = date_views
        .open(&ViewRef {
            id: presets::DATE_TYPE_VIEW.into(),
            version: presets::DATE_TYPE_VIEW_VERSION,
        })
        .await
        .unwrap();
    let undated_item = library.get(seed["art-undated"].clone()).await.unwrap();
    let undated_partitions = date_plan
        .retained_import_day_partitions(&[undated_item.properties])
        .expect("undated artifact must retain unknown-date partition");
    assert_eq!(undated_partitions.days.len(), 1);
    assert_eq!(undated_partitions.days[0].name, "unknown-date");
    assert_eq!(undated_partitions.days[0].mtime_ns, None);
    assert_eq!(
        undated_partitions.subtrees.len(),
        1,
        "the day listing covers videos and only the other directory needs subtree invalidation"
    );

    drop(date_views);
    drop(views);
    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn creator_media_hybrid_renders_flat_videos_and_omits_empty_other_directory() {
    boxed_fixture(creator_media_hybrid_fixture).await;
}

async fn creator_media_hybrid_fixture() {
    let temp = tempfile::tempdir().unwrap();
    let db = format!("sqlite:{}", temp.path().join("creator-hybrid.db").display());
    let owner = Owner::open(&db).await.unwrap();
    let library = Library::new(Client::direct(owner.clone()), "creator-hybrid");
    initialize(&library).await;

    let providers = vec![ProviderViewSpec {
        id: "p_hyb".into(),
        label: "p_hyb".into(),
        short_code: Some("ph".into()),
        layout: NativeViewLayout::CreatorMediaHybrid,
        creator_role: Some("creator".into()),
        group_as_work_in_date_type: true,
        date_keep_videos_flat: true,
        date_creator_split_at: None,
        date_source_label: None,
    }];

    let work_props = |pub_date: &str| {
        fact_properties(&Facts {
            source: Some(SourceFacts {
                provider: Some("p_hyb".into()),
                key: "fixture-work".into(),
            }),
            times: vec![publication(pub_date)],
            ..Default::default()
        })
        .unwrap()
    };
    let art_props = |kind: MediaKind, role: MediaRole, page_ordinal: Option<i64>| {
        fact_properties(&Facts {
            source: Some(SourceFacts {
                provider: Some("p_hyb".into()),
                key: "a".into(),
            }),
            media: Some(MediaFacts {
                kind,
                mime: None,
                role,
                display_unit_ref: None,
                page_ordinal,
            }),
            ..Default::default()
        })
        .unwrap()
    };
    let rep_props = |kind: MediaKind,
                     role: MediaRole,
                     mime: &str,
                     original: &str,
                     page_ordinal: Option<i64>| {
        fact_properties(&Facts {
            source: Some(SourceFacts {
                provider: Some("p_hyb".into()),
                key: "r".into(),
            }),
            media: Some(MediaFacts {
                kind,
                mime: Some(mime.into()),
                role,
                display_unit_ref: None,
                page_ordinal,
            }),
            presentation: Some(PresentationFacts {
                original_name: Some(original.into()),
                ..Default::default()
            }),
            ..Default::default()
        })
        .unwrap()
    };
    let file_item = |temp_id: &str, name: &str, byte: u8, mime: &str| ItemMutation::Create {
        temp_id: temp_id.into(),
        kind: ItemContentKind::File,
        types: vec![FILE_TYPE.into()],
        title: name.into(),
        properties: ItemProperties::new(),
        file: Some(ItemFile {
            hash: format!("{byte:02x}").repeat(32),
            size: 1024,
            media_type: mime.into(),
        }),
    };

    let records = vec![
        // Creators covering all 5 layout scenarios:
        item(
            "PureVidCreator",
            ItemProperties::new(),
            vec![AUTHOR_TYPE.into()],
            "c_pure",
        ),
        item(
            "MultiVidCreator",
            ItemProperties::new(),
            vec![AUTHOR_TYPE.into()],
            "c_multi",
        ),
        item(
            "MixedCreator",
            ItemProperties::new(),
            vec![AUTHOR_TYPE.into()],
            "c_mixed",
        ),
        item(
            "ThumbCreator",
            ItemProperties::new(),
            vec![AUTHOR_TYPE.into()],
            "c_thumb",
        ),
        item(
            "CoverOnlyCreator",
            ItemProperties::new(),
            vec![AUTHOR_TYPE.into()],
            "c_cover",
        ),
        // Files
        file_item("f_pure", "pure.mp4", 0x11, "video/mp4"),
        file_item("f_multi_1", "part1.mp4", 0x21, "video/mp4"),
        file_item("f_multi_2", "part2.mp4", 0x22, "video/mp4"),
        file_item("f_mix_vid", "clip.mp4", 0x31, "video/mp4"),
        file_item("f_mix_img1", "photo1.jpg", 0x32, "image/jpeg"),
        file_item("f_mix_img2", "photo2.png", 0x33, "image/png"),
        file_item("f_thumb_vid", "main.mp4", 0x41, "video/mp4"),
        file_item("f_thumb_img", "thumb.jpg", 0x42, "image/jpeg"),
        file_item("f_cover_only", "poster.jpg", 0x51, "image/jpeg"),
        // 1. Pure-video work
        item(
            "Pure Clip",
            work_props("2026-04-01T10:00:00Z"),
            vec![WORK_TYPE.into()],
            "w_pure",
        ),
        item(
            "a_pure",
            art_props(MediaKind::Video, MediaRole::Primary, None),
            vec![ARTIFACT_TYPE.into()],
            "a_pure",
        ),
        // 2. Multi-video work (2 primary videos on one work)
        item(
            "Double Reel",
            work_props("2026-04-02T10:00:00Z"),
            vec![WORK_TYPE.into()],
            "w_multi",
        ),
        item(
            "a_multi_1",
            art_props(MediaKind::Video, MediaRole::Primary, Some(1)),
            vec![ARTIFACT_TYPE.into()],
            "a_multi_1",
        ),
        item(
            "a_multi_2",
            art_props(MediaKind::Video, MediaRole::Primary, Some(2)),
            vec![ARTIFACT_TYPE.into()],
            "a_multi_2",
        ),
        // 3. Mixed video + 2 images on one work
        item(
            "Mixed Post",
            work_props("2026-04-03T10:00:00Z"),
            vec![WORK_TYPE.into()],
            "w_mixed",
        ),
        item(
            "a_mix_vid",
            art_props(MediaKind::Video, MediaRole::Primary, Some(1)),
            vec![ARTIFACT_TYPE.into()],
            "a_mix_vid",
        ),
        item(
            "a_mix_img1",
            art_props(MediaKind::Image, MediaRole::Primary, Some(2)),
            vec![ARTIFACT_TYPE.into()],
            "a_mix_img1",
        ),
        item(
            "a_mix_img2",
            art_props(MediaKind::Image, MediaRole::Attachment, Some(3)),
            vec![ARTIFACT_TYPE.into()],
            "a_mix_img2",
        ),
        // 4. Video + thumbnail image work (must NOT create `other/`)
        item(
            "Thumb Clip",
            work_props("2026-04-04T10:00:00Z"),
            vec![WORK_TYPE.into()],
            "w_thumb",
        ),
        item(
            "a_thumb_vid",
            art_props(MediaKind::Video, MediaRole::Primary, None),
            vec![ARTIFACT_TYPE.into()],
            "a_thumb_vid",
        ),
        item(
            "a_thumb_img",
            art_props(MediaKind::Image, MediaRole::Thumbnail, None),
            vec![ARTIFACT_TYPE.into()],
            "a_thumb_img",
        ),
        // 5. Cover-only fallback work (must render inside `other/`)
        item(
            "Poster Only",
            work_props("2026-04-05T10:00:00Z"),
            vec![WORK_TYPE.into()],
            "w_cover",
        ),
        item(
            "a_cover_only",
            art_props(MediaKind::Image, MediaRole::Cover, None),
            vec![ARTIFACT_TYPE.into()],
            "a_cover_only",
        ),
    ];
    let ids = library
        .apply("hybrid-records".into(), None, records)
        .await
        .unwrap()
        .created_items;

    let creator_edge = [(ROLE_PROPERTY.into(), serde_json::json!("creator"))]
        .into_iter()
        .collect::<ItemProperties>();
    let links = vec![
        link(
            "au1",
            &ids["c_pure"],
            &ids["w_pure"],
            AUTHORED_RELATION,
            creator_edge.clone(),
        ),
        link(
            "au2",
            &ids["c_multi"],
            &ids["w_multi"],
            AUTHORED_RELATION,
            creator_edge.clone(),
        ),
        link(
            "au3",
            &ids["c_mixed"],
            &ids["w_mixed"],
            AUTHORED_RELATION,
            creator_edge.clone(),
        ),
        link(
            "au4",
            &ids["c_thumb"],
            &ids["w_thumb"],
            AUTHORED_RELATION,
            creator_edge.clone(),
        ),
        link(
            "au5",
            &ids["c_cover"],
            &ids["w_cover"],
            AUTHORED_RELATION,
            creator_edge,
        ),
        // Work -> Artifact
        link(
            "wa1",
            &ids["w_pure"],
            &ids["a_pure"],
            presets::ARTIFACT_RELATION,
            ItemProperties::new(),
        ),
        link(
            "wa2",
            &ids["w_multi"],
            &ids["a_multi_1"],
            presets::ARTIFACT_RELATION,
            ItemProperties::new(),
        ),
        link(
            "wa3",
            &ids["w_multi"],
            &ids["a_multi_2"],
            presets::ARTIFACT_RELATION,
            ItemProperties::new(),
        ),
        link(
            "wa4",
            &ids["w_mixed"],
            &ids["a_mix_vid"],
            presets::ARTIFACT_RELATION,
            ItemProperties::new(),
        ),
        link(
            "wa5",
            &ids["w_mixed"],
            &ids["a_mix_img1"],
            presets::ARTIFACT_RELATION,
            ItemProperties::new(),
        ),
        link(
            "wa6",
            &ids["w_mixed"],
            &ids["a_mix_img2"],
            presets::ARTIFACT_RELATION,
            ItemProperties::new(),
        ),
        link(
            "wa7",
            &ids["w_thumb"],
            &ids["a_thumb_vid"],
            presets::ARTIFACT_RELATION,
            ItemProperties::new(),
        ),
        link(
            "wa8",
            &ids["w_thumb"],
            &ids["a_thumb_img"],
            presets::ARTIFACT_RELATION,
            ItemProperties::new(),
        ),
        link(
            "wa9",
            &ids["w_cover"],
            &ids["a_cover_only"],
            presets::ARTIFACT_RELATION,
            ItemProperties::new(),
        ),
        // Artifact -> File
        link(
            "af1",
            &ids["a_pure"],
            &ids["f_pure"],
            presets::FILE_RELATION,
            rep_props(
                MediaKind::Video,
                MediaRole::Primary,
                "video/mp4",
                "pure.mp4",
                None,
            ),
        ),
        link(
            "af2",
            &ids["a_multi_1"],
            &ids["f_multi_1"],
            presets::FILE_RELATION,
            rep_props(
                MediaKind::Video,
                MediaRole::Primary,
                "video/mp4",
                "part1.mp4",
                Some(1),
            ),
        ),
        link(
            "af3",
            &ids["a_multi_2"],
            &ids["f_multi_2"],
            presets::FILE_RELATION,
            rep_props(
                MediaKind::Video,
                MediaRole::Primary,
                "video/mp4",
                "part2.mp4",
                Some(2),
            ),
        ),
        link(
            "af4",
            &ids["a_mix_vid"],
            &ids["f_mix_vid"],
            presets::FILE_RELATION,
            rep_props(
                MediaKind::Video,
                MediaRole::Primary,
                "video/mp4",
                "clip.mp4",
                Some(1),
            ),
        ),
        link(
            "af5",
            &ids["a_mix_img1"],
            &ids["f_mix_img1"],
            presets::FILE_RELATION,
            rep_props(
                MediaKind::Image,
                MediaRole::Primary,
                "image/jpeg",
                "photo1.jpg",
                Some(2),
            ),
        ),
        link(
            "af6",
            &ids["a_mix_img2"],
            &ids["f_mix_img2"],
            presets::FILE_RELATION,
            rep_props(
                MediaKind::Image,
                MediaRole::Attachment,
                "image/png",
                "photo2.png",
                Some(3),
            ),
        ),
        link(
            "af7",
            &ids["a_thumb_vid"],
            &ids["f_thumb_vid"],
            presets::FILE_RELATION,
            rep_props(
                MediaKind::Video,
                MediaRole::Primary,
                "video/mp4",
                "main.mp4",
                None,
            ),
        ),
        link(
            "af8",
            &ids["a_thumb_img"],
            &ids["f_thumb_img"],
            presets::FILE_RELATION,
            rep_props(
                MediaKind::Image,
                MediaRole::Thumbnail,
                "image/jpeg",
                "thumb.jpg",
                None,
            ),
        ),
        link(
            "af9",
            &ids["a_cover_only"],
            &ids["f_cover_only"],
            presets::FILE_RELATION,
            rep_props(
                MediaKind::Image,
                MediaRole::Cover,
                "image/jpeg",
                "poster.jpg",
                None,
            ),
        ),
    ];
    library
        .apply("hybrid-links".into(), None, links)
        .await
        .unwrap();

    let views = library.views_with_providers(&providers).unwrap();
    let plan = views
        .open(&ViewRef {
            id: presets::NATIVE_VIEW.into(),
            version: 1,
        })
        .await
        .unwrap();
    let root = page(&views, &plan, plan.root.clone(), String::new(), 128).await;
    let p_hyb = directory(root.entries.iter().find(|e| e.name == "p_hyb").unwrap());

    // 1. Pure-video creator: flat .mp4 directly under creator, NO `other/` folder (page & lookup).
    let pure_dir =
        directory(&readable::lookup(&views, &plan, p_hyb.clone(), "PureVidCreator").await);
    let pure_entries = page(&views, &plan, pure_dir.clone(), String::new(), 128).await;
    assert_eq!(pure_entries.entries.len(), 1);
    assert!(matches!(
        pure_entries.entries[0].target,
        ViewTarget::File { .. }
    ));
    assert!(pure_entries.entries[0].name.ends_with(".mp4"));
    assert!(
        views
            .lookup(ViewLookupRequest {
                view: plan.definition.identity.clone(),
                directory: pure_dir,
                generation: plan.generation.clone(),
                name: "other".into(),
            })
            .await
            .unwrap()
            .entry
            .is_none(),
        "empty `other/` directory must be omitted from lookup too"
    );

    // 2. Multi-video work: both videos flat under creator with deterministic `(2)` suffix, NO `other/`.
    let multi_dir =
        directory(&readable::lookup(&views, &plan, p_hyb.clone(), "MultiVidCreator").await);
    let multi_entries = page(&views, &plan, multi_dir.clone(), String::new(), 128).await;
    assert_eq!(multi_entries.entries.len(), 2);
    assert!(
        multi_entries
            .entries
            .iter()
            .all(|e| matches!(e.target, ViewTarget::File { .. }))
    );
    let multi_names: Vec<&str> = multi_entries
        .entries
        .iter()
        .map(|e| e.name.as_str())
        .collect();
    assert_eq!(
        multi_names,
        vec![
            "26-04-02 10:00 Double Reel.mp4",
            "26-04-02 10:00 Double Reel (2).mp4",
        ]
    );
    assert!(
        views
            .lookup(ViewLookupRequest {
                view: plan.definition.identity.clone(),
                directory: multi_dir,
                generation: plan.generation.clone(),
                name: "other".into(),
            })
            .await
            .unwrap()
            .entry
            .is_none()
    );

    // 3. Mixed video+image work: video flat under creator, ONLY images inside `other/<work>/`.
    let mixed_dir =
        directory(&readable::lookup(&views, &plan, p_hyb.clone(), "MixedCreator").await);
    let mixed_entries = page(&views, &plan, mixed_dir.clone(), String::new(), 128).await;
    assert_eq!(mixed_entries.entries.len(), 2);
    assert!(
        mixed_entries
            .entries
            .iter()
            .any(|e| matches!(e.target, ViewTarget::File { .. })
                && e.name == "26-04-03 10:00 Mixed Post.mp4"),
        "expected flat video under MixedCreator, got {:?}",
        mixed_entries.entries
    );
    let mixed_other = readable::lookup(&views, &plan, mixed_dir, "other").await;
    let mixed_other_works = page(&views, &plan, directory(&mixed_other), String::new(), 128).await;
    assert_eq!(mixed_other_works.entries.len(), 1);
    assert!(mixed_other_works.entries[0].name.contains("Mixed Post"));
    let mixed_other_files = page(
        &views,
        &plan,
        directory(&mixed_other_works.entries[0]),
        String::new(),
        128,
    )
    .await;
    let mixed_other_names: BTreeSet<&str> = mixed_other_files
        .entries
        .iter()
        .map(|e| e.name.as_str())
        .collect();
    assert_eq!(
        mixed_other_names,
        BTreeSet::from(["0002.jpg", "photo2.png"]),
        "video must not duplicate inside `other/`"
    );

    // 4. Video + thumbnail work: flat video ONLY, NO `other/` folder.
    let thumb_dir =
        directory(&readable::lookup(&views, &plan, p_hyb.clone(), "ThumbCreator").await);
    let thumb_entries = page(&views, &plan, thumb_dir.clone(), String::new(), 128).await;
    assert_eq!(thumb_entries.entries.len(), 1);
    assert!(matches!(
        thumb_entries.entries[0].target,
        ViewTarget::File { .. }
    ));
    assert!(thumb_entries.entries[0].name.ends_with(".mp4"));
    assert!(
        views
            .lookup(ViewLookupRequest {
                view: plan.definition.identity.clone(),
                directory: thumb_dir,
                generation: plan.generation.clone(),
                name: "other".into(),
            })
            .await
            .unwrap()
            .entry
            .is_none()
    );

    // 5. Cover-only fallback work: renders inside `other/<work>/`, never vanishes.
    let cover_dir = directory(&readable::lookup(&views, &plan, p_hyb, "CoverOnlyCreator").await);
    let cover_entries = page(&views, &plan, cover_dir.clone(), String::new(), 128).await;
    assert_eq!(cover_entries.entries.len(), 1);
    assert_eq!(cover_entries.entries[0].name, "other");
    let cover_works = page(
        &views,
        &plan,
        directory(&cover_entries.entries[0]),
        String::new(),
        128,
    )
    .await;
    assert_eq!(cover_works.entries.len(), 1);
    assert!(cover_works.entries[0].name.contains("Poster Only"));
    let cover_files = page(
        &views,
        &plan,
        directory(&cover_works.entries[0]),
        String::new(),
        128,
    )
    .await;
    assert_eq!(cover_files.entries.len(), 1);
    assert_eq!(cover_files.entries[0].name, "cover.jpg");

    // 6. `omit_if_empty: true` multi-branch pagination with `limit = 1` skips empty branches
    //    and reports exact `through`, `has_more`, and `lookup` parity.
    let make_work_branch_node = |id: &str| Node {
        id: id.into(),
        operation: Operation::Members {
            name: NameTemplate {
                tokens: vec![NameToken::Title],
                separator: " ".into(),
            },
            open: MemberOpen::Directory {
                next: Box::new(Node {
                    id: format!("{id}:f"),
                    operation: Operation::ExpandWork {
                        policy: RepresentationPolicy {
                            roles: vec![MediaRole::Primary],
                            artifacts: presets::ARTIFACT_RELATION.into(),
                            files: presets::FILE_RELATION.into(),
                            order: Vec::new(),
                            artifact_predicate: None,
                        },
                        name: NameTemplate {
                            tokens: vec![NameToken::WorkLeaf],
                            separator: " ".into(),
                        },
                    },
                }),
            },
        },
    };
    let branch_def = ViewDefinition {
        identity: ViewRef {
            id: "test:omit_empty_branches".into(),
            version: 1,
        },
        query: presets::native().query,
        unit: DateUnitSelector::Identity,
        dates: presets::native().dates,
        minimum_date: None,
        order: Vec::new(),
        providers: Vec::new(),
        tree: Node {
            id: "root".into(),
            operation: Operation::Branch {
                directories: true,
                branches: vec![
                    Branch {
                        id: "b1_empty".into(),
                        label: "a-empty".into(),
                        predicate: ItemPredicate::from(ItemFilter {
                            types: Vec::new(),
                            properties: vec![ItemPropertyFilter {
                                path: vec![SOURCE_PROVIDER.into()],
                                operator: ItemPropertyOperator::Eq,
                                value: ItemScalar::String("no_such_provider_1".into()),
                            }],
                        }),
                        date_sources: Vec::new(),
                        independent: true,
                        omit_if_empty: true,
                        next: make_work_branch_node("n1"),
                    },
                    Branch {
                        id: "b2_live".into(),
                        label: "b-live".into(),
                        predicate: ItemPredicate::from(ItemFilter {
                            types: Vec::new(),
                            properties: vec![ItemPropertyFilter {
                                path: vec![SOURCE_PROVIDER.into()],
                                operator: ItemPropertyOperator::Eq,
                                value: ItemScalar::String("p_hyb".into()),
                            }],
                        }),
                        date_sources: Vec::new(),
                        independent: true,
                        omit_if_empty: true,
                        next: make_work_branch_node("n2"),
                    },
                    Branch {
                        id: "b3_empty".into(),
                        label: "c-empty".into(),
                        predicate: ItemPredicate::from(ItemFilter {
                            types: Vec::new(),
                            properties: vec![ItemPropertyFilter {
                                path: vec![SOURCE_PROVIDER.into()],
                                operator: ItemPropertyOperator::Eq,
                                value: ItemScalar::String("no_such_provider_2".into()),
                            }],
                        }),
                        date_sources: Vec::new(),
                        independent: true,
                        omit_if_empty: true,
                        next: make_work_branch_node("n3"),
                    },
                    Branch {
                        id: "b4_keep".into(),
                        label: "d-keep-even-empty".into(),
                        predicate: ItemPredicate::from(ItemFilter {
                            types: Vec::new(),
                            properties: vec![ItemPropertyFilter {
                                path: vec![SOURCE_PROVIDER.into()],
                                operator: ItemPropertyOperator::Eq,
                                value: ItemScalar::String("no_such_provider_3".into()),
                            }],
                        }),
                        date_sources: Vec::new(),
                        independent: true,
                        omit_if_empty: false,
                        next: make_work_branch_node("n4"),
                    },
                ],
            },
        },
    };
    let branch_views = Views::new(
        &library,
        presets::registry().unwrap(),
        vec![branch_def.clone()],
    )
    .unwrap();
    let branch_plan = branch_views.open(&branch_def.identity).await.unwrap();
    let p1 = page(
        &branch_views,
        &branch_plan,
        branch_plan.root.clone(),
        String::new(),
        1,
    )
    .await;
    assert_eq!(p1.entries.len(), 1);
    assert_eq!(p1.entries[0].name, "b-live");
    assert!(p1.has_more);
    let p2 = page(
        &branch_views,
        &branch_plan,
        branch_plan.root.clone(),
        p1.through,
        1,
    )
    .await;
    assert_eq!(p2.entries.len(), 1);
    assert_eq!(p2.entries[0].name, "d-keep-even-empty");
    assert!(!p2.has_more);
    assert!(
        branch_views
            .lookup(ViewLookupRequest {
                view: branch_def.identity.clone(),
                directory: branch_plan.root.clone(),
                generation: branch_plan.generation.clone(),
                name: "a-empty".into(),
            })
            .await
            .unwrap()
            .entry
            .is_none()
    );
    assert!(
        branch_views
            .lookup(ViewLookupRequest {
                view: branch_def.identity,
                directory: branch_plan.root,
                generation: branch_plan.generation,
                name: "b-live".into(),
            })
            .await
            .unwrap()
            .entry
            .is_some()
    );

    drop(branch_views);
    drop(views);
    drop(library);
    owner.close().await.unwrap();
}
