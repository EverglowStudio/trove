#![cfg(not(target_arch = "wasm32"))]

use trove_core::library::{
    ItemContentKind, ItemFile, ItemMutation, ItemOrderTarget, ItemProperties, ItemRef, Library,
    catalog::{
        self, ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, CONFIRMED_PROPERTY, FILE_TYPE,
        LOCATED_AT_RELATION, SOURCE_LOCATION_TYPE, SOURCE_PROPERTY, WORK_ARTIFACT_RELATION,
        WORK_TYPE,
        facts::{
            IS_PREFERRED, MEDIA_KIND, MEDIA_MIME, MEDIA_ROLE, PRESENTATION_FACTS,
            PresentationFacts, RATING100, SOURCE_PARENT_DIR, SOURCE_PROVIDER, SOURCE_REL_PATH,
            TimeField, VARIANT_KEY,
        },
    },
    views::{
        CREATED_VIEW, DirectoryKey, OrderDirection, OrderKind, ScopedOrder,
        VIEW_DEFINITION_PROPERTY, VIEW_ENABLED_PROPERTY, VIEW_TYPE, ViewLayout, ViewLookupRequest,
        ViewPageRequest, ViewSource, ViewSpec, ViewTarget, presets,
    },
};
use weft_core::{ErrorCode, client::Client, service::Owner};

fn new_id() -> String {
    uuid::Uuid::now_v7().to_string()
}

#[allow(clippy::too_many_arguments)]
async fn seed_work_with_file(
    library: &Library,
    title: &str,
    provider: &str,
    import_ms: i64,
    rating100: Option<i64>,
    file_name: &str,
    hash_seed: &[u8],
    size: u64,
    source_rel_path: Option<(&str, &str)>, // (parent_dir, rel_path)
) -> (String, String, String) {
    let hash = blake3::hash(hash_seed).to_hex().to_string();
    let mut work_props: ItemProperties = [
        (SOURCE_PROVIDER.into(), provider.into()),
        (TimeField::Published.property().into(), import_ms.into()),
    ]
    .into();
    if let Some(r) = rating100 {
        work_props.insert(RATING100.into(), r.into());
    }
    let pres = serde_json::to_value(PresentationFacts {
        original_name: Some(file_name.into()),
        ..Default::default()
    })
    .unwrap();
    let art_props: ItemProperties = [
        (SOURCE_PROVIDER.into(), provider.into()),
        (MEDIA_KIND.into(), "image".into()),
        (MEDIA_MIME.into(), "image/jpeg".into()),
        (MEDIA_ROLE.into(), "primary".into()),
        (TimeField::LatestImport.property().into(), import_ms.into()),
        (PRESENTATION_FACTS.into(), pres.clone()),
    ]
    .into();

    let mut muts = vec![
        ItemMutation::Create {
            temp_id: "w".into(),
            kind: ItemContentKind::Metadata,
            types: vec![catalog::CATALOG_TYPE.into(), WORK_TYPE.into()],
            title: title.into(),
            properties: work_props,
            file: None,
        },
        ItemMutation::Create {
            temp_id: "a".into(),
            kind: ItemContentKind::Metadata,
            types: vec![catalog::CATALOG_TYPE.into(), ARTIFACT_TYPE.into()],
            title: file_name.into(),
            properties: art_props,
            file: None,
        },
        ItemMutation::Create {
            temp_id: "f".into(),
            kind: ItemContentKind::File,
            types: vec![FILE_TYPE.into()],
            title: file_name.into(),
            properties: Default::default(),
            file: Some(ItemFile {
                hash,
                size,
                media_type: "image/jpeg".into(),
            }),
        },
        ItemMutation::Link {
            temp_id: "wa".into(),
            parent: ItemRef::Temp("w".into()),
            child: ItemRef::Temp("a".into()),
            relation: WORK_ARTIFACT_RELATION.into(),
            types: Vec::new(),
            name: String::new(),
            properties: [
                (SOURCE_PROPERTY.into(), "fixture".into()),
                (CONFIRMED_PROPERTY.into(), true.into()),
            ]
            .into(),
            order: ItemOrderTarget::End,
        },
        ItemMutation::Link {
            temp_id: "af".into(),
            parent: ItemRef::Temp("a".into()),
            child: ItemRef::Temp("f".into()),
            relation: ARTIFACT_FILE_RELATION.into(),
            types: Vec::new(),
            name: String::new(),
            properties: [
                (SOURCE_PROPERTY.into(), "fixture".into()),
                (CONFIRMED_PROPERTY.into(), true.into()),
                (MEDIA_ROLE.into(), "primary".into()),
                (VARIANT_KEY.into(), "original".into()),
                (IS_PREFERRED.into(), true.into()),
                (PRESENTATION_FACTS.into(), pres),
            ]
            .into(),
            order: ItemOrderTarget::End,
        },
    ];

    if let Some((parent_dir, rel_path)) = source_rel_path {
        muts.push(ItemMutation::Create {
            temp_id: "loc".into(),
            kind: ItemContentKind::Metadata,
            types: vec![SOURCE_LOCATION_TYPE.into()],
            title: file_name.into(),
            properties: [
                (SOURCE_PROVIDER.into(), provider.into()),
                (SOURCE_PARENT_DIR.into(), parent_dir.into()),
                (SOURCE_REL_PATH.into(), rel_path.into()),
            ]
            .into(),
            file: None,
        });
        muts.push(ItemMutation::Link {
            temp_id: "aloc".into(),
            parent: ItemRef::Temp("a".into()),
            child: ItemRef::Temp("loc".into()),
            relation: LOCATED_AT_RELATION.into(),
            types: Vec::new(),
            name: String::new(),
            properties: Default::default(),
            order: ItemOrderTarget::End,
        });
    }

    let created = library.apply(new_id(), None, muts).await.unwrap();
    (
        created.created_items["w"].clone(),
        created.created_items["a"].clone(),
        created.created_items["f"].clone(),
    )
}

#[tokio::test]
async fn f01_save_as_views_remain_isolated_across_edits_and_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("f01.db");
    let url = format!("sqlite:{}", db_path.display());

    let (mount_id, mount_digest_before, mount_entries_before, copy1_id, copy2_id) = {
        let owner = Owner::open(&url).await.unwrap();
        let library = Library::new(Client::direct(owner.clone()), "f01");
        library.catalog().initialize().await.unwrap();
        library.view_store().initialize().await.unwrap();

        let ts = 1_741_564_800_000i64;
        let _ = seed_work_with_file(
            &library,
            "Gal A",
            "local",
            ts,
            None,
            "a.jpg",
            b"f01-a",
            123,
            Some(("Gallery", "Gallery/a.jpg")),
        )
        .await;
        let _ = seed_work_with_file(
            &library,
            "Gal B",
            "local",
            ts + 1000,
            None,
            "b.jpg",
            b"f01-b",
            456,
            Some(("Gallery", "Gallery/b.jpg")),
        )
        .await;

        let def = presets::native_with_providers(&[]);
        let matching = presets::registry().unwrap().compile(&def.query).unwrap();
        let mount_spec = ViewSpec::for_mount(
            "Mounted Source Tree",
            def,
            matching,
            vec!["local".into(), "Gallery".into()],
            true,
        );
        let store = library.view_store();
        let mount_id = store
            .create(new_id(), None, mount_spec, true)
            .await
            .unwrap()
            .created_items[CREATED_VIEW]
            .clone();

        let mount_rec = store.get(mount_id.clone()).await.unwrap();
        let mount_digest_before = mount_rec.spec.mount_plan_digest().unwrap();
        let plan = store.open_mount(mount_id.clone()).await.unwrap();
        let subroot_key: DirectoryKey = store
            .resolve_subroot(&plan, &["local".into(), "Gallery".into()])
            .await
            .unwrap();
        let page = store
            .page_mount(
                mount_id.clone(),
                ViewPageRequest {
                    view: plan.definition.identity.clone(),
                    directory: subroot_key,
                    generation: Some(plan.generation.clone()),
                    after: String::new(),
                    limit: 64,
                },
            )
            .await
            .unwrap();
        let entries_before: Vec<String> = page.entries.iter().map(|e| e.name.clone()).collect();
        assert_eq!(entries_before, vec!["a.jpg", "b.jpg"]);

        // Save-As copy 1 and copy 2 from the same mounted view.
        let copy1 = store
            .save_as(mount_id.clone(), "Copy One".into(), None, true)
            .await
            .unwrap();
        let copy2 = store
            .save_as(mount_id.clone(), "Copy Two".into(), None, true)
            .await
            .unwrap();

        assert_ne!(copy1.item_id, mount_id);
        assert_ne!(copy2.item_id, mount_id);
        assert_ne!(copy1.item_id, copy2.item_id);
        assert!(copy1.record.spec.mount.is_none());
        assert!(copy2.record.spec.mount.is_none());
        assert_eq!(
            copy1.record.spec.source,
            ViewSource::Directory {
                view_id: Some(mount_id.clone()),
                subroot: vec!["local".into(), "Gallery".into()],
            }
        );

        // Edit copy 1 presentation and app-level sort order.
        let mut edited_rec = copy1.record.clone();
        edited_rec.spec.name = "Copy One Edited".into();
        edited_rec.spec.presentation.layout = ViewLayout::List;
        edited_rec.spec.query.orders = vec![ScopedOrder {
            scope: Vec::new(),
            kind: OrderKind::Field {
                field: "dir.name".into(),
                direction: OrderDirection::Desc,
            },
        }];
        let ver = Some(library.state().await.unwrap().applied_version);
        store.replace(new_id(), ver, edited_rec).await.unwrap();

        (
            mount_id,
            mount_digest_before,
            entries_before,
            copy1.item_id,
            copy2.item_id,
        )
    };

    // Reopen SQLite from disk and verify full persistence + isolation.
    let owner = Owner::open(&url).await.unwrap();
    let library = Library::new(Client::direct(owner), "f01");
    let store = library.view_store();

    let copy1_after = store.get(copy1_id).await.unwrap();
    let copy2_after = store.get(copy2_id).await.unwrap();
    let mount_after = store.get(mount_id.clone()).await.unwrap();

    assert_eq!(copy1_after.spec.name, "Copy One Edited");
    assert_eq!(copy1_after.spec.presentation.layout, ViewLayout::List);
    assert_eq!(copy1_after.spec.mount, None);

    // Copy 2 untouched.
    assert_eq!(copy2_after.spec.name, "Copy Two");
    assert_eq!(copy2_after.spec.presentation.layout, ViewLayout::Column);
    assert!(copy2_after.spec.query.orders.is_empty());
    assert_eq!(copy2_after.spec.mount, None);

    // Original mount untouched (digest, publish, entries, order, lookup).
    assert_eq!(
        mount_after.spec.mount_plan_digest().unwrap(),
        mount_digest_before
    );
    assert!(mount_after.spec.mount.as_ref().unwrap().publish);
    let plan_after = store.open_mount(mount_id.clone()).await.unwrap();
    let subroot_key = store
        .resolve_subroot(&plan_after, &["local".into(), "Gallery".into()])
        .await
        .unwrap();
    let page_after = store
        .page_mount(
            mount_id.clone(),
            ViewPageRequest {
                view: plan_after.definition.identity.clone(),
                directory: subroot_key.clone(),
                generation: Some(plan_after.generation.clone()),
                after: String::new(),
                limit: 64,
            },
        )
        .await
        .unwrap();
    let entries_after: Vec<String> = page_after.entries.iter().map(|e| e.name.clone()).collect();
    assert_eq!(entries_after, mount_entries_before);

    let lookup = store
        .lookup_mount(
            mount_id,
            ViewLookupRequest {
                view: plan_after.definition.identity.clone(),
                directory: subroot_key,
                generation: plan_after.generation.clone(),
                name: "a.jpg".into(),
            },
        )
        .await
        .unwrap();
    assert!(matches!(
        lookup.entry.map(|e| e.target),
        Some(ViewTarget::File { .. })
    ));
}

#[tokio::test]
async fn reading_an_old_inline_program_never_rewrites_or_publishes_it() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", dir.path().join("views.db").display());
    let owner = Owner::open(&url).await.unwrap();
    let library = Library::new(Client::direct(owner), "views");
    library.catalog().initialize().await.unwrap();
    let store = library.view_store();
    store.initialize().await.unwrap();
    let (definition, matching) = presets::rated_program().unwrap();
    let properties: ItemProperties = [
        (
            VIEW_DEFINITION_PROPERTY.into(),
            serde_json::json!({ "definition": definition, "matching": matching }),
        ),
        (VIEW_ENABLED_PROPERTY.into(), true.into()),
    ]
    .into();
    let created = library
        .apply(
            new_id(),
            None,
            vec![ItemMutation::Create {
                temp_id: "old".into(),
                kind: ItemContentKind::Metadata,
                types: vec![VIEW_TYPE.into()],
                title: "Original".into(),
                properties: properties.clone(),
                file: None,
            }],
        )
        .await
        .unwrap();
    let id = created.created_items["old"].clone();
    let before = library.state().await.unwrap().applied_version;
    assert_eq!(
        store.get(id.clone()).await.unwrap_err().code,
        ErrorCode::InvalidArgument
    );
    assert_eq!(
        store
            .get_with_runtime_providers(id.clone(), &[])
            .await
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument
    );
    assert_eq!(
        store.open_mount(id.clone()).await.unwrap_err().code,
        ErrorCode::InvalidArgument
    );
    assert_eq!(library.state().await.unwrap().applied_version, before);
    let original = library.get(id).await.unwrap();
    assert!(original.summary.alive);
    assert_eq!(original.properties, properties);
}
