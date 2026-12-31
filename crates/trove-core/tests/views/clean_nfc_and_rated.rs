use super::*;
use serde_json::json;
use std::collections::BTreeMap;
use unicode_normalization::UnicodeNormalization;

fn assert_clean_nfc_name(name: &str) {
    assert!(
        !name.contains("%E3%")
            && !name.contains("%CC%")
            && !name.contains("%28")
            && !name.contains("%29")
            && !name.contains("%2F"),
        "unexpected percent-encoded sequence in rendered name: {name:?}"
    );
    assert!(
        unicode_normalization::is_nfc(name),
        "rendered name is not NFC: {name:?}"
    );
    assert!(
        name.len() <= 255,
        "rendered name exceeds 255 bytes: {name:?} ({})",
        name.len()
    );
    assert!(name.nfd().collect::<String>().len() <= 255, "{name:?}");
}

async fn verify_dir_parity(
    views: &Views<'_, Library>,
    plan: &ViewPlan,
    dir: &DirectoryKey,
) -> Vec<ViewEntry> {
    let materialized = views
        .materialize_directory_bounded(
            &plan.definition.identity,
            dir,
            &plan.generation,
            MaterializeBudget::new(10_000, 64 * 1024),
        )
        .await
        .unwrap();
    let listed = materialized.read_page(0, materialized.len()).unwrap();

    // Parity with page(limit = 1) and page(limit = 128).
    for limit in [1u32, 128u32] {
        let mut paged = Vec::new();
        let mut after = String::new();
        loop {
            let p = page(views, plan, dir.clone(), after.clone(), limit).await;
            paged.extend(p.entries);
            if !p.has_more {
                break;
            }
            assert_ne!(p.through, after);
            after = p.through;
        }
        assert_eq!(
            paged, listed,
            "page(limit={limit}) must match materialize_directory_bounded for {dir:?}"
        );
    }

    // Parity with cold lookup for every entry.
    for entry in &listed {
        for name in BTreeSet::from([entry.name.clone(), entry.name.nfd().collect()]) {
            assert_eq!(
                materialized.lookup_name(&name).unwrap().as_ref(),
                Some(entry)
            );
            let hit = views
                .lookup(ViewLookupRequest {
                    view: plan.definition.identity.clone(),
                    directory: dir.clone(),
                    generation: plan.generation.clone(),
                    name,
                })
                .await
                .unwrap()
                .entry;
            assert_eq!(hit.as_ref(), Some(entry));
        }
    }

    listed
}

fn file_item(temp_id: &str, hash_byte: &str, media_type: &str) -> ItemMutation {
    ItemMutation::Create {
        temp_id: temp_id.into(),
        kind: ItemContentKind::File,
        types: vec![FILE_TYPE.into()],
        title: format!("{temp_id}.bin"),
        properties: ItemProperties::new(),
        file: Some(ItemFile {
            hash: hash_byte.repeat(32),
            size: 128,
            media_type: media_type.into(),
        }),
    }
}

#[tokio::test]
async fn rated_hybrid_and_all_user_views_render_clean_nfc_with_full_parity() {
    boxed_fixture(rated_hybrid_and_all_user_views_fixture).await;
}

async fn rated_hybrid_and_all_user_views_fixture() {
    let temp = tempfile::tempdir().unwrap();
    let db = format!(
        "sqlite:{}",
        temp.path().join("clean-nfc-rated.db").display()
    );
    let owner = Owner::open(&db).await.unwrap();
    let library = Library::new(Client::direct(owner.clone()), "clean-nfc-rated");
    initialize(&library).await;

    let import_ms = chrono::DateTime::parse_from_rfc3339("2026-12-03T12:00:00+08:00")
        .unwrap()
        .timestamp_millis();

    let nfd_gallery_title = "か\u{3099}き\u{3099} Gallery (2007) / Set";
    let expected_gallery_dir = "がぎ Gallery (2007) Set";
    let nfd_video_title = "Cafe\u{301} Reel (2007) / Cut";
    let expected_video_leaf = "Café Reel (2007) Cut.mp4";
    let creator_with_slash = format!("Artist / Band (2007) {}", "か\u{3099}".repeat(40));
    let expected_creator_dir = format!("Artist Band (2007) {}…", "が".repeat(37));
    // 240 bytes in NFC (<= 255B) whose NFD form is 480 bytes (> 255B raw!).
    let long_nfc_title = "が".repeat(80);
    let long_nfd_title = "か\u{3099}".repeat(80);
    assert_eq!(long_nfc_title.len(), 240);
    assert_eq!(long_nfd_title.len(), 480);

    let seed = library
        .apply(
            "seed-clean-nfc-rated".into(),
            None,
            vec![
                file_item("f-img-1", "11", "image/png"),
                file_item("f-img-2", "12", "image/png"),
                file_item("f-vid-1", "13", "video/mp4"),
                file_item("f-cover", "14", "image/jpeg"),
                file_item("f-mix-vid", "15", "video/mp4"),
                file_item("f-mix-img", "16", "image/webp"),
                file_item("f-loc-nfd", "17", "image/jpeg"),
                file_item("f-loc-nfc", "18", "image/jpeg"),
                file_item("f-loc-lit2", "19", "image/jpeg"),
                file_item("f-vid-att", "1a", "video/mp4"),
                file_item("f-vid-att-cov", "1b", "image/jpeg"),
                file_item("f-vid-cov-only", "1c", "video/mp4"),
                item(
                    &creator_with_slash,
                    [(SOURCE_PROVIDER.into(), json!("alpha"))].into(),
                    vec![AUTHOR_TYPE.into(), PUBLIC_IDENTITY_TYPE.into()],
                    "creator",
                ),
                // 1. Rated multi-page image gallery work (no publication date -> native omits unknown-date!).
                item(
                    nfd_gallery_title,
                    [
                        (SOURCE_PROVIDER.into(), json!("alpha")),
                        (RATING100.into(), json!(90)),
                    ]
                    .into(),
                    vec![WORK_TYPE.into()],
                    "w-gallery",
                ),
                item(
                    "art-img-1",
                    [
                        (SOURCE_PROVIDER.into(), json!("alpha")),
                        (MEDIA_KIND.into(), json!("image")),
                        (MEDIA_ROLE.into(), json!("primary")),
                        (MEDIA_MIME.into(), json!("image/png")),
                        (PAGE_ORDINAL.into(), json!(1)),
                        (TimeField::LatestImport.property().into(), json!(import_ms)),
                        (TimeField::FirstImport.property().into(), json!(import_ms)),
                    ]
                    .into(),
                    vec![ARTIFACT_TYPE.into()],
                    "art-img-1",
                ),
                item(
                    "art-img-2",
                    [
                        (SOURCE_PROVIDER.into(), json!("alpha")),
                        (MEDIA_KIND.into(), json!("image")),
                        (MEDIA_ROLE.into(), json!("primary")),
                        (MEDIA_MIME.into(), json!("image/png")),
                        (PAGE_ORDINAL.into(), json!(2)),
                        (
                            TimeField::LatestImport.property().into(),
                            json!(import_ms + 1_000),
                        ),
                        (
                            TimeField::FirstImport.property().into(),
                            json!(import_ms + 1_000),
                        ),
                    ]
                    .into(),
                    vec![ARTIFACT_TYPE.into()],
                    "art-img-2",
                ),
                // 2. Rated single video work with a cover thumbnail -> MUST render flat as `<title>.mp4`!
                item(
                    nfd_video_title,
                    [
                        (SOURCE_PROVIDER.into(), json!("alpha")),
                        (RATING100.into(), json!(80)),
                    ]
                    .into(),
                    vec![WORK_TYPE.into()],
                    "w-video",
                ),
                item(
                    "art-vid-1",
                    [
                        (SOURCE_PROVIDER.into(), json!("alpha")),
                        (MEDIA_KIND.into(), json!("video")),
                        (MEDIA_ROLE.into(), json!("primary")),
                        (MEDIA_MIME.into(), json!("video/mp4")),
                        (TimeField::LatestImport.property().into(), json!(import_ms)),
                        (TimeField::FirstImport.property().into(), json!(import_ms)),
                    ]
                    .into(),
                    vec![ARTIFACT_TYPE.into()],
                    "art-vid-1",
                ),
                item(
                    "art-vid-cover",
                    [
                        (SOURCE_PROVIDER.into(), json!("alpha")),
                        (MEDIA_KIND.into(), json!("image")),
                        (MEDIA_ROLE.into(), json!("cover")),
                        (MEDIA_MIME.into(), json!("image/jpeg")),
                        (TimeField::LatestImport.property().into(), json!(import_ms)),
                        (TimeField::FirstImport.property().into(), json!(import_ms)),
                    ]
                    .into(),
                    vec![ARTIFACT_TYPE.into()],
                    "art-vid-cover",
                ),
                // 3. Rated mixed video + image work -> MUST render as a folder containing both media!
                item(
                    "Mixed Bundle (2007)",
                    [
                        (SOURCE_PROVIDER.into(), json!("alpha")),
                        (RATING100.into(), json!(70)),
                    ]
                    .into(),
                    vec![WORK_TYPE.into()],
                    "w-mixed",
                ),
                item(
                    "art-mix-vid",
                    [
                        (SOURCE_PROVIDER.into(), json!("alpha")),
                        (MEDIA_KIND.into(), json!("video")),
                        (MEDIA_ROLE.into(), json!("primary")),
                        (MEDIA_MIME.into(), json!("video/mp4")),
                    ]
                    .into(),
                    vec![ARTIFACT_TYPE.into()],
                    "art-mix-vid",
                ),
                item(
                    "art-mix-img",
                    [
                        (SOURCE_PROVIDER.into(), json!("alpha")),
                        (MEDIA_KIND.into(), json!("image")),
                        (MEDIA_ROLE.into(), json!("primary")),
                        (MEDIA_MIME.into(), json!("image/webp")),
                    ]
                    .into(),
                    vec![ARTIFACT_TYPE.into()],
                    "art-mix-img",
                ),
                // 4. Rated work with zero artifacts -> falls into `other-works` folder arm (never dropped!).
                item(
                    "Notes Only / Draft",
                    [
                        (SOURCE_PROVIDER.into(), json!("alpha")),
                        (RATING100.into(), json!(50)),
                    ]
                    .into(),
                    vec![WORK_TYPE.into()],
                    "w-empty-rated",
                ),
                // 4b. Rated video-only work whose video is an `attachment` (+ image cover) -> MUST stay visible flat!
                item(
                    "Bonus Clip (Attachment)",
                    [
                        (SOURCE_PROVIDER.into(), json!("beta")),
                        (RATING100.into(), json!(75)),
                    ]
                    .into(),
                    vec![WORK_TYPE.into()],
                    "w-vid-attachment",
                ),
                item(
                    "art-vid-att",
                    [
                        (SOURCE_PROVIDER.into(), json!("beta")),
                        (MEDIA_KIND.into(), json!("video")),
                        (MEDIA_ROLE.into(), json!("attachment")),
                        (MEDIA_MIME.into(), json!("video/mp4")),
                    ]
                    .into(),
                    vec![ARTIFACT_TYPE.into()],
                    "art-vid-att",
                ),
                item(
                    "art-vid-att-cov",
                    [
                        (SOURCE_PROVIDER.into(), json!("beta")),
                        (MEDIA_KIND.into(), json!("image")),
                        (MEDIA_ROLE.into(), json!("cover")),
                        (MEDIA_MIME.into(), json!("image/jpeg")),
                    ]
                    .into(),
                    vec![ARTIFACT_TYPE.into()],
                    "art-vid-att-cov",
                ),
                // 4c. Rated cover-only video work -> lands in `other-works` folder so it never vanishes!
                item(
                    "Preview Cover Only",
                    [
                        (SOURCE_PROVIDER.into(), json!("beta")),
                        (RATING100.into(), json!(65)),
                    ]
                    .into(),
                    vec![WORK_TYPE.into()],
                    "w-vid-cover-only",
                ),
                item(
                    "art-vid-cov-only",
                    [
                        (SOURCE_PROVIDER.into(), json!("beta")),
                        (MEDIA_KIND.into(), json!("video")),
                        (MEDIA_ROLE.into(), json!("cover")),
                        (MEDIA_MIME.into(), json!("video/mp4")),
                    ]
                    .into(),
                    vec![ARTIFACT_TYPE.into()],
                    "art-vid-cov-only",
                ),
                // 4d. Rated work whose NFC title fits but whose NFD spelling needs shortening.
                item(
                    &long_nfd_title,
                    [
                        (SOURCE_PROVIDER.into(), json!("beta")),
                        (RATING100.into(), json!(60)),
                    ]
                    .into(),
                    vec![WORK_TYPE.into()],
                    "w-long-nfd",
                ),
                // 5. Unrated work with NFD + NFC colliding SourceLocations for `imported-file` LocationTree.
                item(
                    "Unrated Local Album",
                    [(SOURCE_PROVIDER.into(), json!("local"))].into(),
                    vec![WORK_TYPE.into()],
                    "w-unrated-local",
                ),
                item(
                    "art-loc-nfd",
                    [
                        (SOURCE_PROVIDER.into(), json!("local")),
                        (MEDIA_KIND.into(), json!("image")),
                        (MEDIA_ROLE.into(), json!("primary")),
                    ]
                    .into(),
                    vec![ARTIFACT_TYPE.into()],
                    "art-loc-nfd",
                ),
                item(
                    "art-loc-nfc",
                    [
                        (SOURCE_PROVIDER.into(), json!("local")),
                        (MEDIA_KIND.into(), json!("image")),
                        (MEDIA_ROLE.into(), json!("primary")),
                    ]
                    .into(),
                    vec![ARTIFACT_TYPE.into()],
                    "art-loc-nfc",
                ),
                item(
                    "art-loc-lit2",
                    [
                        (SOURCE_PROVIDER.into(), json!("local")),
                        (MEDIA_KIND.into(), json!("image")),
                        (MEDIA_ROLE.into(), json!("primary")),
                    ]
                    .into(),
                    vec![ARTIFACT_TYPE.into()],
                    "art-loc-lit2",
                ),
                item(
                    "loc-nfd",
                    [
                        (SOURCE_PROVIDER.into(), json!("local")),
                        (SOURCE_PARENT_DIR.into(), json!("アルハ\u{3099}ム (2007)")),
                        (
                            SOURCE_REL_PATH.into(),
                            json!("アルハ\u{3099}ム (2007)/Cafe\u{301} (100%).jpg"),
                        ),
                    ]
                    .into(),
                    vec![SOURCE_LOCATION_TYPE.into()],
                    "loc-nfd",
                ),
                item(
                    "loc-nfc",
                    [
                        (SOURCE_PROVIDER.into(), json!("local")),
                        (SOURCE_PARENT_DIR.into(), json!("アルハ\u{3099}ム (2007)")),
                        (
                            SOURCE_REL_PATH.into(),
                            json!("アルハ\u{3099}ム (2007)/Café (100%).jpg"),
                        ),
                    ]
                    .into(),
                    vec![SOURCE_LOCATION_TYPE.into()],
                    "loc-nfc",
                ),
                item(
                    "loc-lit2",
                    [
                        (SOURCE_PROVIDER.into(), json!("local")),
                        (SOURCE_PARENT_DIR.into(), json!("アルハ\u{3099}ム (2007)")),
                        (
                            SOURCE_REL_PATH.into(),
                            json!("アルハ\u{3099}ム (2007)/Café (100%) (2).jpg"),
                        ),
                    ]
                    .into(),
                    vec![SOURCE_LOCATION_TYPE.into()],
                    "loc-lit2",
                ),
            ],
        )
        .await
        .unwrap()
        .created_items;

    let rep_props = |role: &str, ordinal: Option<i64>, orig: &str, mime: &str| {
        let mut p = ItemProperties::new();
        p.insert(MEDIA_ROLE.into(), json!(role));
        p.insert(MEDIA_MIME.into(), json!(mime));
        p.insert(IS_PREFERRED.into(), json!(true));
        p.insert(VARIANT_KEY.into(), json!("original"));
        if let Some(ord) = ordinal {
            p.insert(PAGE_ORDINAL.into(), json!(ord));
        }
        p.insert(
            PRESENTATION_FACTS.into(),
            serde_json::to_value(PresentationFacts {
                original_name: Some(orig.into()),
                ..Default::default()
            })
            .unwrap(),
        );
        p
    };
    let authored_props: ItemProperties = [(ROLE_PROPERTY.into(), json!("creator"))].into();

    library
        .apply(
            "link-clean-nfc-rated".into(),
            None,
            vec![
                link(
                    "au-gal",
                    &seed["creator"],
                    &seed["w-gallery"],
                    AUTHORED_RELATION,
                    authored_props.clone(),
                ),
                link(
                    "au-vid",
                    &seed["creator"],
                    &seed["w-video"],
                    AUTHORED_RELATION,
                    authored_props.clone(),
                ),
                link(
                    "au-mix",
                    &seed["creator"],
                    &seed["w-mixed"],
                    AUTHORED_RELATION,
                    authored_props,
                ),
                link(
                    "wa-img-1",
                    &seed["w-gallery"],
                    &seed["art-img-1"],
                    presets::ARTIFACT_RELATION,
                    ItemProperties::new(),
                ),
                link(
                    "wa-img-2",
                    &seed["w-gallery"],
                    &seed["art-img-2"],
                    presets::ARTIFACT_RELATION,
                    ItemProperties::new(),
                ),
                link(
                    "af-img-1",
                    &seed["art-img-1"],
                    &seed["f-img-1"],
                    presets::FILE_RELATION,
                    rep_props("primary", Some(1), "p1.png", "image/png"),
                ),
                link(
                    "af-img-2",
                    &seed["art-img-2"],
                    &seed["f-img-2"],
                    presets::FILE_RELATION,
                    rep_props("primary", Some(2), "p2.png", "image/png"),
                ),
                link(
                    "wa-vid-1",
                    &seed["w-video"],
                    &seed["art-vid-1"],
                    presets::ARTIFACT_RELATION,
                    ItemProperties::new(),
                ),
                link(
                    "wa-vid-cov",
                    &seed["w-video"],
                    &seed["art-vid-cover"],
                    presets::ARTIFACT_RELATION,
                    ItemProperties::new(),
                ),
                link(
                    "af-vid-1",
                    &seed["art-vid-1"],
                    &seed["f-vid-1"],
                    presets::FILE_RELATION,
                    rep_props("primary", None, "raw.mp4", "video/mp4"),
                ),
                link(
                    "af-vid-cov",
                    &seed["art-vid-cover"],
                    &seed["f-cover"],
                    presets::FILE_RELATION,
                    rep_props("cover", None, "thumb.jpg", "image/jpeg"),
                ),
                link(
                    "wa-mix-v",
                    &seed["w-mixed"],
                    &seed["art-mix-vid"],
                    presets::ARTIFACT_RELATION,
                    ItemProperties::new(),
                ),
                link(
                    "wa-mix-i",
                    &seed["w-mixed"],
                    &seed["art-mix-img"],
                    presets::ARTIFACT_RELATION,
                    ItemProperties::new(),
                ),
                link(
                    "af-mix-v",
                    &seed["art-mix-vid"],
                    &seed["f-mix-vid"],
                    presets::FILE_RELATION,
                    rep_props("primary", None, "bonus.mp4", "video/mp4"),
                ),
                link(
                    "af-mix-i",
                    &seed["art-mix-img"],
                    &seed["f-mix-img"],
                    presets::FILE_RELATION,
                    rep_props("primary", Some(1), "frame.webp", "image/webp"),
                ),
                link(
                    "wa-lnfd",
                    &seed["w-unrated-local"],
                    &seed["art-loc-nfd"],
                    presets::ARTIFACT_RELATION,
                    ItemProperties::new(),
                ),
                link(
                    "wa-lnfc",
                    &seed["w-unrated-local"],
                    &seed["art-loc-nfc"],
                    presets::ARTIFACT_RELATION,
                    ItemProperties::new(),
                ),
                link(
                    "wa-llit",
                    &seed["w-unrated-local"],
                    &seed["art-loc-lit2"],
                    presets::ARTIFACT_RELATION,
                    ItemProperties::new(),
                ),
                link(
                    "af-lnfd",
                    &seed["art-loc-nfd"],
                    &seed["f-loc-nfd"],
                    presets::FILE_RELATION,
                    rep_props("primary", None, "Cafe\u{301} (100%).jpg", "image/jpeg"),
                ),
                link(
                    "af-lnfc",
                    &seed["art-loc-nfc"],
                    &seed["f-loc-nfc"],
                    presets::FILE_RELATION,
                    rep_props("primary", None, "Café (100%).jpg", "image/jpeg"),
                ),
                link(
                    "af-llit",
                    &seed["art-loc-lit2"],
                    &seed["f-loc-lit2"],
                    presets::FILE_RELATION,
                    rep_props("primary", None, "Café (100%) (2).jpg", "image/jpeg"),
                ),
                link(
                    "al-lnfd",
                    &seed["art-loc-nfd"],
                    &seed["loc-nfd"],
                    LOCATED_AT_RELATION,
                    ItemProperties::new(),
                ),
                link(
                    "al-lnfc",
                    &seed["art-loc-nfc"],
                    &seed["loc-nfc"],
                    LOCATED_AT_RELATION,
                    ItemProperties::new(),
                ),
                link(
                    "al-llit",
                    &seed["art-loc-lit2"],
                    &seed["loc-lit2"],
                    LOCATED_AT_RELATION,
                    ItemProperties::new(),
                ),
                link(
                    "wa-vatt",
                    &seed["w-vid-attachment"],
                    &seed["art-vid-att"],
                    presets::ARTIFACT_RELATION,
                    ItemProperties::new(),
                ),
                link(
                    "wa-vatt-cov",
                    &seed["w-vid-attachment"],
                    &seed["art-vid-att-cov"],
                    presets::ARTIFACT_RELATION,
                    ItemProperties::new(),
                ),
                link(
                    "af-vatt",
                    &seed["art-vid-att"],
                    &seed["f-vid-att"],
                    presets::FILE_RELATION,
                    rep_props("attachment", None, "bonus_att.mp4", "video/mp4"),
                ),
                link(
                    "af-vatt-cov",
                    &seed["art-vid-att-cov"],
                    &seed["f-vid-att-cov"],
                    presets::FILE_RELATION,
                    rep_props("cover", None, "bonus_cov.jpg", "image/jpeg"),
                ),
                link(
                    "wa-vcov",
                    &seed["w-vid-cover-only"],
                    &seed["art-vid-cov-only"],
                    presets::ARTIFACT_RELATION,
                    ItemProperties::new(),
                ),
                link(
                    "af-vcov",
                    &seed["art-vid-cov-only"],
                    &seed["f-vid-cov-only"],
                    presets::FILE_RELATION,
                    rep_props("cover", None, "preview.mp4", "video/mp4"),
                ),
            ],
        )
        .await
        .unwrap();

    Box::pin(verify_rated_view(
        &library,
        expected_gallery_dir,
        expected_video_leaf,
        &long_nfd_title,
    ))
    .await;
    Box::pin(verify_rated_view_replace_preserves_root_key(&library)).await;
    Box::pin(verify_native_and_date_type_views(
        &library,
        &expected_creator_dir,
        expected_gallery_dir,
    ))
    .await;
    Box::pin(verify_imported_file_view(&library)).await;
    Box::pin(verify_objects_view(&library)).await;

    drop(library);
    owner.close().await.unwrap();
}

async fn verify_rated_view(
    library: &Library,
    expected_gallery_dir: &str,
    expected_video_leaf: &str,
    long_nfd_title: &str,
) {
    // 1. Verify `rated` hybrid view (`presets::rated_program()`).
    let (rated_def, rated_matching) = presets::rated_program().unwrap();
    assert_eq!(
        rated_def.tree.id, "rated:files",
        "rated root node ID must stay `rated:files` for live generation swap"
    );
    let rated_reg = QueryRegistry::new(vec![presets::rated_query()]).unwrap();
    let rated_views = Views::new(library, rated_reg, vec![rated_def.clone()]).unwrap();
    let rated_plan = rated_views.open(&rated_def.identity).await.unwrap();
    assert_eq!(rated_plan.matching, rated_matching);
    assert_eq!(rated_plan.root.node, "rated:files");

    let rated_root = verify_dir_parity(&rated_views, &rated_plan, &rated_plan.root).await;
    assert_eq!(
        rated_root.len(),
        7,
        "expected exactly 7 rated works (gallery, mixed, empty, cover-only, long-nfd folders + primary & attachment flat videos), got: {rated_root:?}"
    );
    let rated_by_name: BTreeMap<&str, &ViewEntry> =
        rated_root.iter().map(|e| (e.name.as_str(), e)).collect();
    for name in rated_by_name.keys() {
        assert_clean_nfc_name(name);
    }

    // Multi-page image gallery -> folder containing 0001.png and 0002.png.
    let gallery_entry = rated_by_name[expected_gallery_dir];
    assert!(matches!(gallery_entry.target, ViewTarget::Directory { .. }));
    let gallery_files =
        verify_dir_parity(&rated_views, &rated_plan, &directory(gallery_entry)).await;
    let gallery_file_names: Vec<&str> = gallery_files.iter().map(|e| e.name.as_str()).collect();
    assert_eq!(gallery_file_names, vec!["0001.png", "0002.png"]);

    // Single video with cover -> flat `<title>.mp4` directly in `/rated/`.
    let video_entry = rated_by_name[expected_video_leaf];
    assert!(matches!(video_entry.target, ViewTarget::File { .. }));
    assert!(
        !rated_by_name.contains_key("cover.jpg"),
        "cover thumbnail must not leak flat into /rated/"
    );

    // Video-only work with `media_role == "attachment"` (+ cover) -> flat `<title>.mp4` (never disappears!).
    let att_video_entry = rated_by_name["Bonus Clip (Attachment).mp4"];
    assert!(matches!(att_video_entry.target, ViewTarget::File { .. }));

    // Cover-only video work -> folder in `other-works` containing `cover.mp4` (never disappears!).
    let cov_only_entry = rated_by_name["Preview Cover Only"];
    assert!(matches!(
        cov_only_entry.target,
        ViewTarget::Directory { .. }
    ));
    let cov_only_files =
        verify_dir_parity(&rated_views, &rated_plan, &directory(cov_only_entry)).await;
    assert_eq!(
        cov_only_files
            .iter()
            .map(|e| e.name.as_str())
            .collect::<Vec<_>>(),
        vec!["cover.mp4"]
    );

    // Mixed video + image -> folder containing both representations.
    let mixed_entry = rated_by_name["Mixed Bundle (2007)"];
    assert!(matches!(mixed_entry.target, ViewTarget::Directory { .. }));
    let mixed_files = verify_dir_parity(&rated_views, &rated_plan, &directory(mixed_entry)).await;
    let mixed_names: BTreeSet<&str> = mixed_files.iter().map(|e| e.name.as_str()).collect();
    assert_eq!(mixed_names, BTreeSet::from(["bonus.mp4", "0001.webp"]));

    // Artifact-less rated work -> folder in `other-works` arm.
    let empty_entry = rated_by_name["Notes Only Draft"];
    assert!(matches!(empty_entry.target, ViewTarget::Directory { .. }));

    // NFD lookup resolves NFC rendered entry cleanly in `/rated/`.
    let nfd_lookup = rated_views
        .lookup(ViewLookupRequest {
            view: rated_plan.definition.identity.clone(),
            directory: rated_plan.root.clone(),
            generation: rated_plan.generation.clone(),
            name: "Cafe\u{301} Reel (2007) Cut.mp4".into(),
        })
        .await
        .unwrap()
        .entry;
    assert_eq!(nfd_lookup.as_ref(), Some(video_entry));

    // Both lookup paths accept the displayed name's decomposed spelling.
    let displayed = format!("{}…", "が".repeat(40));
    let long_entry = rated_by_name[displayed.as_str()];
    let displayed_nfd = displayed.nfd().collect::<String>();
    let materialized = rated_views
        .materialize_directory_bounded(
            &rated_plan.definition.identity,
            &rated_plan.root,
            &rated_plan.generation,
            MaterializeBudget::new(10_000, 64 * 1024),
        )
        .await
        .unwrap();
    let long_stateless = rated_views
        .lookup(ViewLookupRequest {
            view: rated_plan.definition.identity.clone(),
            directory: rated_plan.root.clone(),
            generation: rated_plan.generation.clone(),
            name: displayed_nfd.clone(),
        })
        .await
        .unwrap()
        .entry;
    let long_indexed = materialized.lookup_name(&displayed_nfd).unwrap();
    assert_eq!(long_stateless.as_ref(), Some(long_entry));
    assert_eq!(long_indexed.as_ref(), Some(long_entry));
    assert!(materialized.lookup_name(long_nfd_title).unwrap().is_none());

    // NFD lookup whose NFC form exceeds 255B (258B NFC) is rejected identically by both.
    let over_255_nfd = "か\u{3099}".repeat(86);
    assert_eq!(
        rated_views
            .lookup(ViewLookupRequest {
                view: rated_plan.definition.identity.clone(),
                directory: rated_plan.root.clone(),
                generation: rated_plan.generation.clone(),
                name: over_255_nfd.clone(),
            })
            .await
            .unwrap_err()
            .code,
        weft_core::ErrorCode::InvalidArgument
    );
    assert_eq!(
        materialized.lookup_name(&over_255_nfd).unwrap_err().code,
        weft_core::ErrorCode::InvalidArgument
    );
}

async fn verify_rated_view_replace_preserves_root_key(library: &Library) {
    let store = library.view_store();
    store.initialize().await.unwrap();
    let (hybrid_def, hybrid_matching) = presets::rated_program().unwrap();
    let mut legacy_def = hybrid_def.clone();
    legacy_def.tree = Node {
        id: "rated:files".into(),
        operation: Operation::ExpandWork {
            policy: presets::primary_representations(),
            name: NameTemplate {
                tokens: vec![NameToken::WorkFileLeaf],
                separator: " ".into(),
            },
        },
    };
    let created = store
        .create(
            "create-legacy-rated".into(),
            None,
            ViewSpec::for_mount(
                "rated",
                legacy_def,
                hybrid_matching.clone(),
                Vec::new(),
                true,
            ),
            true,
        )
        .await
        .unwrap();
    let item_id = created.created_items[CREATED_VIEW].clone();
    let old_plan = store.open_mount(item_id.clone()).await.unwrap();
    assert_eq!(old_plan.root.node, "rated:files");

    store
        .replace(
            "replace-with-hybrid-rated".into(),
            None,
            ViewRecord {
                item_id: item_id.clone(),
                spec: ViewSpec::for_mount("rated", hybrid_def, hybrid_matching, Vec::new(), true),
                enabled: true,
            },
        )
        .await
        .unwrap();
    let new_plan = store.open_mount(item_id).await.unwrap();
    assert_eq!(
        new_plan.root, old_plan.root,
        "in-place replace of trove:rated must keep the exact same encoded root DirectoryKey"
    );
}

async fn verify_native_and_date_type_views(
    library: &Library,
    expected_creator_dir: &str,
    expected_gallery_dir: &str,
) {
    // 2. Verify `native` view: clean NFC creator with `/` + omitted `unknown-date` on undated works.
    let alpha_spec = ProviderViewSpec {
        id: "alpha".into(),
        label: "Alpha".into(),
        short_code: Some("al".into()),
        layout: NativeViewLayout::CreatorWorks,
        creator_role: None,
        group_as_work_in_date_type: false,
        date_keep_videos_flat: false,
        date_source_label: None,
        date_creator_split_at: Some(10),
    };
    let native_views = library
        .views_with_providers(std::slice::from_ref(&alpha_spec))
        .unwrap();
    let native_plan = native_views
        .open(&presets::native().identity)
        .await
        .unwrap();
    let native_root = verify_dir_parity(&native_views, &native_plan, &native_plan.root).await;
    let alpha_entry = native_root.iter().find(|e| e.name == "Alpha").unwrap();
    let creators = verify_dir_parity(&native_views, &native_plan, &directory(alpha_entry)).await;
    assert_eq!(creators.len(), 2);
    for entry in &creators {
        assert_clean_nfc_name(&entry.name);
        assert!(
            !entry.name.contains("unknown-date"),
            "undated native entry must omit unknown-date prefix: {:?}",
            entry.name
        );
    }
    let creator_entry = creators
        .iter()
        .find(|e| e.name == expected_creator_dir)
        .expect("creator folder with sanitized slash");
    assert!(creators.iter().any(|e| e.name == "Notes Only Draft"));

    let creator_works =
        verify_dir_parity(&native_views, &native_plan, &directory(creator_entry)).await;
    for work in &creator_works {
        assert_clean_nfc_name(&work.name);
        assert!(
            !work.name.contains("unknown-date"),
            "undated native work must omit unknown-date prefix: {:?}",
            work.name
        );
    }
    let creator_work_names: BTreeSet<&str> =
        creator_works.iter().map(|e| e.name.as_str()).collect();
    assert!(creator_work_names.contains(expected_gallery_dir));
    assert!(creator_work_names.contains("Café Reel (2007) Cut"));

    // 3. Verify `date-type` view: creator folder with `/` renders cleanly (zero `%2F`!).
    let date_plan = native_views
        .open(&presets::date_type().identity)
        .await
        .unwrap();
    let day = native_views
        .lookup(ViewLookupRequest {
            view: date_plan.definition.identity.clone(),
            directory: date_plan.root.clone(),
            generation: date_plan.generation.clone(),
            name: "2026-12-03".into(),
        })
        .await
        .unwrap()
        .entry
        .unwrap();
    let other_kind = native_views
        .lookup(ViewLookupRequest {
            view: date_plan.definition.identity.clone(),
            directory: directory(&day),
            generation: date_plan.generation.clone(),
            name: "other".into(),
        })
        .await
        .unwrap()
        .entry
        .unwrap();
    let date_other_entries =
        verify_dir_parity(&native_views, &date_plan, &directory(&other_kind)).await;
    assert_eq!(date_other_entries.len(), 1);
    assert_eq!(date_other_entries[0].name, expected_creator_dir);
    assert_clean_nfc_name(&date_other_entries[0].name);
}

async fn verify_imported_file_view(library: &Library) {
    // 4. Verify `imported-file` (`LocationTree`): clean NFC dir & files + NFD/NFC collision + literal (2).
    let imp_query_ref = QueryRef {
        id: "trove:imported_file:works".into(),
        version: 1,
    };
    let imp_reg = QueryRegistry::new(vec![QuerySpec {
        identity: imp_query_ref.clone(),
        scope: ItemQueryScope::All,
        predicate: ItemPredicate::from(ItemFilter {
            types: vec![WORK_TYPE.into()],
            properties: Vec::new(),
        })
        .into(),
        result_unit: ResultUnit::Work,
    }])
    .unwrap();
    let imp_def = ViewDefinition {
        identity: ViewRef {
            id: "trove:imported_file".into(),
            version: 1,
        },
        query: imp_query_ref,
        unit: DateUnitSelector::Identity,
        dates: presets::native_dates(),
        minimum_date: None,
        order: vec![ItemQueryOrder::Title {
            direction: ItemSortDirection::Asc,
        }],
        providers: Vec::new(),
        tree: Node {
            id: "imported-file:locations".into(),
            operation: Operation::LocationTree {
                tree: presets::location_tree_spec(),
                name: NameTemplate {
                    tokens: vec![NameToken::OriginalName],
                    separator: " ".into(),
                },
            },
        },
    };
    let matching = imp_reg.compile(&imp_def.query).unwrap();
    let imp_views = Views::new(library, imp_reg, vec![imp_def.clone()]).unwrap();
    let imp_plan = imp_views.open(&imp_def.identity).await.unwrap();
    let imp_root = verify_dir_parity(&imp_views, &imp_plan, &imp_plan.root).await;
    assert_eq!(imp_root.len(), 1);
    assert_eq!(imp_root[0].name, "アルバム (2007)");
    assert_clean_nfc_name(&imp_root[0].name);
    // Lookup by NFD directory spelling works cleanly.
    let imp_dir_nfd = imp_views
        .lookup(ViewLookupRequest {
            view: imp_plan.definition.identity.clone(),
            directory: imp_plan.root.clone(),
            generation: imp_plan.generation.clone(),
            name: "アルハ\u{3099}ム (2007)".into(),
        })
        .await
        .unwrap()
        .entry;
    assert_eq!(imp_dir_nfd.as_ref(), Some(&imp_root[0]));

    let imp_files = verify_dir_parity(&imp_views, &imp_plan, &directory(&imp_root[0])).await;
    let imp_file_names: BTreeSet<&str> = imp_files.iter().map(|e| e.name.as_str()).collect();
    assert_eq!(
        imp_file_names,
        BTreeSet::from([
            "Café (100%).jpg",
            "Café (100%) (2).jpg",
            "Café (100%) (3).jpg",
        ])
    );
    for entry in &imp_files {
        assert_clean_nfc_name(&entry.name);
    }

    // The UI keys by occurrence, including across pages. It can show duplicate literal
    // titles without probing other pages for a free mount suffix.
    let store = library.view_store();
    let id = store
        .create(
            "save-imported-display".into(),
            None,
            ViewSpec::for_mount("imported-file", imp_def, matching, Vec::new(), true),
            false,
        )
        .await
        .unwrap()
        .created_items[CREATED_VIEW]
        .clone();
    let plan = store.open_mount(id.clone()).await.unwrap();
    let mut request = ViewPageRequest {
        view: plan.definition.identity.clone(),
        directory: plan.root,
        generation: Some(plan.generation),
        after: String::new(),
        limit: 1,
    };
    let root = store
        .page_directory_for_display(id.clone(), request.clone())
        .await
        .unwrap();
    request.directory = directory(&root.entries[0]);
    let mut titles = Vec::new();
    loop {
        let page = store
            .page_directory_for_display(id.clone(), request.clone())
            .await
            .unwrap();
        let mut mounted = store.page_mount(id.clone(), request.clone()).await.unwrap();
        assert_eq!(page.entries.len(), 1);
        titles.push(page.entries[0].name.clone());
        mounted.entries[0].name.clone_from(&page.entries[0].name);
        assert_eq!(
            page, mounted,
            "identities, targets, generations and cursors must agree"
        );
        if !page.has_more {
            break;
        }
        request.after = page.through;
    }
    titles.sort();
    assert_eq!(
        titles,
        ["Café (100%) (2).jpg", "Café (100%).jpg", "Café (100%).jpg"]
    );
}

async fn verify_objects_view(library: &Library) {
    // 5. Verify `_objects` (`FileHash`) remains pure 64-hex with full parity.
    let obj_query_ref = QueryRef {
        id: "trove:objects:files".into(),
        version: 1,
    };
    let obj_reg = QueryRegistry::new(vec![QuerySpec {
        identity: obj_query_ref.clone(),
        scope: ItemQueryScope::All,
        predicate: ItemPredicate::from(ItemFilter {
            types: vec![FILE_TYPE.into()],
            properties: Vec::new(),
        })
        .into(),
        result_unit: ResultUnit::Artifact,
    }])
    .unwrap();
    let obj_def = ViewDefinition {
        identity: ViewRef {
            id: "trove:objects".into(),
            version: 1,
        },
        query: obj_query_ref,
        unit: DateUnitSelector::Identity,
        dates: presets::native_dates(),
        minimum_date: None,
        order: Vec::new(),
        providers: Vec::new(),
        tree: Node {
            id: "objects:files".into(),
            operation: Operation::Members {
                name: NameTemplate {
                    tokens: vec![NameToken::FileHash],
                    separator: " ".into(),
                },
                open: MemberOpen::File,
            },
        },
    };
    let obj_views = Views::new(library, obj_reg, vec![obj_def.clone()]).unwrap();
    let obj_plan = obj_views.open(&obj_def.identity).await.unwrap();
    assert!(
        obj_plan
            .digest_inputs()
            .unwrap()
            .runtime_components
            .is_empty()
    );
    let obj_entries = verify_dir_parity(&obj_views, &obj_plan, &obj_plan.root).await;
    assert_eq!(obj_entries.len(), 12);
    for entry in &obj_entries {
        assert_eq!(entry.name.len(), 64);
        assert!(entry.name.bytes().all(|b| b.is_ascii_hexdigit()));
    }
    let obj_mat = obj_views
        .materialize_directory_bounded(
            &obj_plan.definition.identity,
            &obj_plan.root,
            &obj_plan.generation,
            MaterializeBudget::new(10_000, 64 * 1024),
        )
        .await
        .unwrap();
    let over_255_ascii = "a".repeat(256);
    assert_eq!(
        obj_views
            .lookup(ViewLookupRequest {
                view: obj_plan.definition.identity.clone(),
                directory: obj_plan.root.clone(),
                generation: obj_plan.generation.clone(),
                name: over_255_ascii.clone(),
            })
            .await
            .unwrap_err()
            .code,
        weft_core::ErrorCode::InvalidArgument
    );
    assert_eq!(
        obj_mat.lookup_name(&over_255_ascii).unwrap_err().code,
        weft_core::ErrorCode::InvalidArgument
    );
}
