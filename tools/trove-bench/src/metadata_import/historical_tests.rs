use super::*;
use serde_json::json;
use trove_core::library::{
    ItemEdge, ItemPredicate, ItemQuery, ItemQueryScope, ItemRef,
    catalog::{
        ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, CATALOG_TYPE, EXTERNAL_ID_PROPERTY,
        facts::{DATE_FACTS, MEDIA_KIND, MEDIA_MIME, MEDIA_ROLE, PRESENTATION_FACTS, TimeField},
        projection::{PUBLICATION_MEMBER_NAMESPACE, PublicationMetadata, PublishedFile},
    },
    views::{
        EntryIdentity, GroupValue, ProviderViewSpec, ViewLookupRequest, ViewPage, ViewPageRequest,
        ViewTarget,
        date_layout::{HISTORICAL_DATE_EXCLUDED, HISTORICAL_IMPORT_DAY, HISTORICAL_IMPORT_ORIGIN},
        presets,
        saved::CREATED_VIEW,
    },
};

#[test]
fn frozen_import_recovers_the_managed_date_paths_by_member() {
    // The artifact and the exact historical binding use the same physical
    // destination even when multiple artifacts share the same file hash.
    // Poll the combined importer, Catalog and view fixture with its own test stack.
    std::thread::Builder::new()
        .stack_size(16 * 1024 * 1024)
        .spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(Box::pin(historical_date_fixture()));
        })
        .unwrap()
        .join()
        .unwrap();
}

async fn historical_date_fixture() {
    let fixture = Fixture::new().await;
    let connection = source::connect(&fixture.source_path, false).await.unwrap();
    let shared = b"video fixture bytes";
    let illustration = b"illustration fixture bytes";
    let video_hash = blake3::hash(shared).as_bytes().to_vec();
    let image_hash = blake3::hash(illustration).as_bytes().to_vec();
    for (content, hash) in [
        (shared.as_slice(), &video_hash),
        (illustration.as_slice(), &image_hash),
    ] {
        insert(
            &connection,
            "blobs",
            &[
                ("hash", hash.clone().into()),
                ("size_bytes", (content.len() as i64).into()),
            ],
        )
        .await;
    }
    insert(
        &connection,
        "views",
        &[("id", 1_i64.into()), ("name", "date-type".into())],
    )
    .await;
    let members = [
        (
            1_i64,
            "stream",
            "video",
            "2026-06-02/video/stream/Recordings/Title/clip.mp4",
            "2026-06-02/video/stream/Recordings/clip.mp4",
            "source-original-one.mp4",
            None,
        ),
        (
            2,
            "stream",
            "video",
            "2026-06-02/video/stream/Recordings/Album/clip.mp4",
            "2026-06-02/video/stream/Recordings/clip__12345678.mp4",
            "source-original-two.mp4",
            None,
        ),
        (
            3,
            "stream",
            "video",
            "2026-06-02/video/st.group flat.mp4",
            "2026-06-02/video/st.group flat.mp4",
            "flat.mp4",
            Some("2026-06-02/video"),
        ),
        (
            4,
            "illustrator",
            "other",
            "2026-06-02/other/ilAuthor/102Titlep0005.jpg",
            "2026-06-02/other/ilAuthor/102Titlep0005.jpg",
            "source-image.jpg",
            Some("2026-06-02/other/ilAuthor"),
        ),
        (
            5,
            "illustrator",
            "other",
            "2026-06-02/other/logical work/cover.png",
            "2026-06-02/other/actual work/cover.png",
            "original-cover.png",
            None,
        ),
        (
            6,
            "stream",
            "other",
            "2026-06-02/other/stream/Collection/old-name.jpg",
            "2026-06-02/other/stream/Collection/exact-name.jpg",
            "source-original-six.jpg",
            Some("2026-06-02/other"),
        ),
        (
            7,
            "stream",
            "other",
            "2026-06-02/other/stream/Collection/Work/file.jpg",
            "2026-06-02/other/stream/Collection/Work/file__12345678.jpg",
            "source-original-seven.jpg",
            Some("2026-06-02/other"),
        ),
        (
            8,
            "stream",
            "video",
            "2026-09-23/video/initial-import-name.mp4",
            "2026-09-23/video/retained-import-name.mp4",
            "original-retained-import.mp4",
            None,
        ),
        (
            14,
            "archive",
            "video",
            "2026-06-02/video/archive/Collection/Original item/old-name.mp4",
            "2026-06-02/video/archive/Collection/Registered item/check.mp4",
            "source-original-registered.mp4",
            None,
        ),
        (
            9,
            "stream",
            "video",
            "2026-06-02/video/stream/Recordings/Original item/old-name.mp4",
            "2026-06-02/video/stream/Recordings/Registered item/check.mp4",
            "source-original-nine.mp4",
            None,
        ),
        (
            10,
            "archive",
            "video",
            "2026-06-02/video/archive/Collection/Folder/preserved.mp4",
            "2026-06-02/video/archive/Collection/preserved.mp4",
            "source-original-ten.mp4",
            None,
        ),
        (
            11,
            "archive",
            "video",
            "2026-06-02/video/archive/Collection/unmaterialized.mp4",
            "2026-06-02/video/archive/Collection/unmaterialized.mp4",
            "source-original-eleven.mp4",
            None,
        ),
        (
            12,
            "stream",
            "other",
            "2026-06-02/other/stream/Collection/unmaterialized.jpg",
            "2026-06-02/other/stream/Collection/unmaterialized.jpg",
            "source-original-twelve.jpg",
            None,
        ),
        (
            13,
            "stream",
            "other",
            "2026-06-02/other/stream/Collection/Work/unmaterialized.jpg",
            "2026-06-02/other/stream/Collection/Work/unmaterialized.jpg",
            "source-original-thirteen.jpg",
            None,
        ),
        (
            15,
            "stream",
            "other",
            "2026-06-02/other/clip attachment.mp4",
            "2026-06-02/other/clip attachment.mp4",
            "clip attachment.mp4",
            None,
        ),
    ];
    for (id, provider, folder, logical, destination, original, creator_group) in members {
        insert(
            &connection,
            "view_nodes",
            &[
                ("id", (100 + id).into()),
                ("view_id", 1_i64.into()),
                ("node_kind", "virtual_dir".into()),
                ("default_name", "parent".into()),
            ],
        )
        .await;
        let work_parent = (id == 5).then_some(id + 100);
        if let Some(parent) = work_parent {
            let folder = logical.rsplit_once('/').unwrap().0;
            insert(&connection, "view_edges", &[
                ("id", parent.into()), ("view_id", 1_i64.into()), ("child_node_id", parent.into()),
                ("name", "logical work".into()), ("edge_kind", "date_type_dir".into()),
                ("metadata_json", json!({"rule":"date_type","provider_work":{"provider":provider,"item_key":"work:42"}}).to_string().into()),
            ]).await;
            insert(
                &connection,
                "view_paths",
                &[
                    ("id", parent.into()),
                    ("view_id", 1_i64.into()),
                    ("node_id", parent.into()),
                    ("edge_id", parent.into()),
                    ("rel_path", folder.into()),
                ],
            )
            .await;
        }
        let leaf = logical.rsplit('/').next().unwrap();
        let (kind, mime, hash) = if matches!(id, 3 | 15) {
            ("file", None, &video_hash)
        } else if folder == "video" {
            ("video", Some("video/mp4"), &video_hash)
        } else {
            ("image", Some("image/jpeg"), &image_hash)
        };
        let role = if id == 15 { "attachment" } else { "content" };
        insert(
            &connection,
            "resources",
            &[
                ("id", id.into()),
                ("provider_id", provider.into()),
                ("title", "source work".into()),
            ],
        )
        .await;
        let imported_at = if id == 8 {
            "2026-05-28T04:00:00Z"
        } else {
            "2026-06-02T04:00:00Z"
        };
        let metadata = json!({"local_import":{"imported_at":imported_at}, "external_media":{"provider":provider}});
        insert(
            &connection,
            "artifacts",
            &[
                ("id", id.into()),
                ("resource_id", id.into()),
                ("kind", kind.into()),
                ("mime_type", mime.into()),
                ("original_filename", original.into()),
                ("metadata_json", metadata.to_string().into()),
            ],
        )
        .await;
        insert(
            &connection,
            "artifact_blobs",
            &[
                ("id", id.into()),
                ("artifact_id", id.into()),
                ("blob_hash", hash.clone().into()),
                ("role", role.into()),
            ],
        )
        .await;
        insert(
            &connection,
            "view_nodes",
            &[
                ("id", id.into()),
                ("view_id", 1_i64.into()),
                ("node_kind", "resource".into()),
                ("target_type", "artifact".into()),
                ("target_id", id.into()),
            ],
        )
        .await;
        let day = logical.split('/').next().unwrap();
        let metadata = json!({"rule":"date_type","date":day,"date_source_used":"imported_at","type":folder,"adaptive_group_path":creator_group,"adaptive_layout":creator_group.map(|_| "small"),"private_field":"excluded"});
        insert(
            &connection,
            "view_edges",
            &[
                ("id", id.into()),
                ("view_id", 1_i64.into()),
                ("parent_node_id", (100 + id).into()),
                ("child_node_id", id.into()),
                ("name", leaf.into()),
                ("edge_kind", "date_type".into()),
                ("metadata_json", metadata.to_string().into()),
            ],
        )
        .await;
        insert(
            &connection,
            "view_paths",
            &[
                ("id", id.into()),
                ("view_id", 1_i64.into()),
                ("node_id", id.into()),
                ("edge_id", id.into()),
                ("parent_path_id", work_parent.into()),
                ("rel_path", logical.into()),
                ("artifact_id", id.into()),
                ("blob_hash", hash.clone().into()),
                ("materialize_role", role.into()),
            ],
        )
        .await;
        if matches!(id, 11..=13) {
            continue;
        }
        insert(
            &connection,
            "managed_output_owners",
            &[
                ("output_id", id.into()),
                ("view_name", "date-type".into()),
                ("view_rel_path", logical.into()),
            ],
        )
        .await;
        insert(
            &connection,
            "managed_outputs",
            &[
                ("id", id.into()),
                (
                    "destination_rel_path",
                    format!("date-type/{destination}").into(),
                ),
                ("kind", "file".into()),
                ("state", "active".into()),
                ("blob_hash", hash.clone().into()),
            ],
        )
        .await;
    }
    // Two active names in the same flat directory select one content binding.
    let alias = "2026-06-02/video/st.group retained.mp4";
    insert(
        &connection,
        "view_edges",
        &[
            ("id", 83_i64.into()),
            ("view_id", 1_i64.into()),
            ("parent_node_id", 103_i64.into()),
            ("child_node_id", 3_i64.into()),
            ("name", "st.group retained.mp4".into()),
            ("edge_kind", "date_type".into()),
            (
                "metadata_json",
                json!({"rule":"date_type","date":"2026-06-02","type":"video"})
                    .to_string()
                    .into(),
            ),
        ],
    )
    .await;
    insert(
        &connection,
        "view_paths",
        &[
            ("id", 83_i64.into()),
            ("view_id", 1_i64.into()),
            ("node_id", 3_i64.into()),
            ("edge_id", 83_i64.into()),
            ("rel_path", alias.into()),
            ("artifact_id", 3_i64.into()),
            ("blob_hash", video_hash.clone().into()),
            ("materialize_role", "content".into()),
        ],
    )
    .await;
    insert(
        &connection,
        "managed_output_owners",
        &[
            ("output_id", 83_i64.into()),
            ("view_name", "date-type".into()),
            ("view_rel_path", alias.into()),
        ],
    )
    .await;
    insert(
        &connection,
        "managed_outputs",
        &[
            ("id", 83_i64.into()),
            ("destination_rel_path", format!("date-type/{alias}").into()),
            ("kind", "file".into()),
            ("state", "active".into()),
            ("blob_hash", video_hash.clone().into()),
        ],
    )
    .await;
    // The recorded path selects the content binding even when an alternate
    // role of this Artifact resolves to the same body.
    insert(
        &connection,
        "artifact_blobs",
        &[
            ("id", 90_i64.into()),
            ("artifact_id", 1_i64.into()),
            ("blob_hash", video_hash.clone().into()),
            ("role", "original".into()),
        ],
    )
    .await;
    // A current, primary source binding can share the retained date member's
    // bytes even though this Artifact never had an entry in the old date view.
    insert(
        &connection,
        "artifacts",
        &[
            ("id", 16_i64.into()),
            ("resource_id", 1_i64.into()),
            ("kind", "video".into()),
            ("mime_type", "video/mp4".into()),
            ("original_filename", "unplaced-at-freeze.mp4".into()),
            (
                "metadata_json",
                json!({"local_import":{"imported_at":"2026-06-03T04:00:00Z"}})
                    .to_string()
                    .into(),
            ),
        ],
    )
    .await;
    insert(
        &connection,
        "artifact_blobs",
        &[
            ("id", 16_i64.into()),
            ("artifact_id", 16_i64.into()),
            ("blob_hash", video_hash.clone().into()),
            ("role", "content".into()),
        ],
    )
    .await;
    // A stale registration and an unrelated owner share the video's hash.
    // Neither can furnish the selected member's displayed name.
    for (id, state, view, path) in [
        (81_i64, "conflict", "date-type", members[0].3),
        (82, "active", "other-view", members[1].3),
    ] {
        insert(
            &connection,
            "managed_output_owners",
            &[
                ("output_id", id.into()),
                ("view_name", view.into()),
                ("view_rel_path", path.into()),
            ],
        )
        .await;
        insert(
            &connection,
            "managed_outputs",
            &[
                ("id", id.into()),
                (
                    "destination_rel_path",
                    "date-type/2026-06-02/video/stream/Recordings/stale.mp4".into(),
                ),
                ("kind", "file".into()),
                ("state", state.into()),
                ("blob_hash", video_hash.clone().into()),
            ],
        )
        .await;
    }
    connection.close().await.unwrap();

    let open = fixture.open(false).await;
    open.engine(true, None)
        .run(&mut open.reports())
        .await
        .unwrap();
    let saved = open.library.saved_views();
    saved.initialize().await.unwrap();
    let providers: Vec<ProviderViewSpec> = serde_json::from_value(json!([
        {"id": "stream", "layout": "flat_works", "short_code": "st", "date_fold_historical_video": true, "date_source_label": {"separator": ".", "max_chars": 18}},
        {"id": "illustrator", "layout": "flat_works", "group_as_work_in_date_type": true, "date_creator_split_at": 500},
        {"id": "archive", "layout": "flat_works", "group_as_work_in_date_type": true}
    ])).unwrap();
    let definition = presets::date_type_with_providers(&providers);
    let matching = presets::registry()
        .unwrap()
        .compile(&definition.query)
        .unwrap();
    let view = saved
        .create("historical-date".into(), None, definition, matching, true)
        .await
        .unwrap()
        .created_items[CREATED_VIEW]
        .clone();
    open.close().await;

    let open = fixture.open(true).await;
    open.engine(false, None)
        .run(&mut open.reports())
        .await
        .unwrap();
    let saved = open.library.saved_views();
    let plan = saved.open(view.clone()).await.unwrap();
    let state = open.library.state().await.unwrap();
    let compiler = trove_core::library::views::ViewCompiler::new(
        open.owner.clone(),
        state.key.clone(),
        (&state).into(),
    );
    let views = compiler.views(&plan).unwrap();
    assert!(
        views
            .lookup(ViewLookupRequest {
                view: plan.definition.identity.clone(),
                directory: plan.root.clone(),
                generation: plan.generation.clone(),
                name: "2026-06-03".into(),
            })
            .await
            .unwrap()
            .entry
            .is_none()
    );
    let mut artifacts = BTreeSet::new();
    let mut videos = BTreeSet::new();
    for (id, _, kind, _, path, original, _) in members {
        let parts: Vec<_> = path.split('/').collect();
        let (leaf, parent) = parts.split_last().unwrap();
        let mut directory = plan.root.clone();
        for part in parent {
            let result = views
                .lookup(ViewLookupRequest {
                    view: plan.definition.identity.clone(),
                    directory: directory.clone(),
                    generation: plan.generation.clone(),
                    name: (*part).into(),
                })
                .await
                .unwrap();
            let ViewTarget::Directory { key } = result.entry.unwrap().target else {
                panic!("expected directory {part}")
            };
            directory = key;
        }
        let entry = views
            .lookup(ViewLookupRequest {
                view: plan.definition.identity.clone(),
                directory: directory.clone(),
                generation: plan.generation.clone(),
                name: (*leaf).into(),
            })
            .await
            .unwrap_or_else(|error| panic!("{path}: {error:?}"))
            .entry
            .unwrap();
        let page = views
            .page(ViewPageRequest {
                view: plan.definition.identity.clone(),
                directory: directory.clone(),
                generation: Some(plan.generation.clone()),
                after: String::new(),
                limit: 16,
            })
            .await
            .unwrap();
        assert!(
            page.entries
                .iter()
                .any(|listed| listed.name == *leaf && listed.identity == entry.identity)
        );
        let compiled = views
            .materialize_directory(&plan.definition.identity, &directory, &plan.generation, 16)
            .await
            .unwrap();
        if parent == ["2026-06-02", "video", "stream", "Recordings"] {
            assert_eq!(compiled.len(), 3);
        }
        assert!(
            compiled
                .iter()
                .any(|listed| listed.name == *leaf && listed.identity == entry.identity)
        );
        let EntryIdentity::Representation {
            artifact,
            binding,
            file,
            ..
        } = entry.identity
        else {
            panic!("expected representation")
        };
        assert!(artifacts.insert(artifact.clone()));
        if kind == "video" {
            videos.insert(file.clone());
        }
        if *leaf == "retained-import-name.mp4" {
            let item = open.library.get(artifact.clone()).await.unwrap();
            assert_eq!(
                item.properties[DATE_FACTS]["latest_import"]["raw"]["value"],
                "2026-05-28T04:00:00Z"
            );
            assert_eq!(
                item.properties[TimeField::LatestImport.property()],
                1_779_940_800_000_i64
            );
            assert_eq!(item.properties[HISTORICAL_IMPORT_DAY], 20_719);
            assert_eq!(
                item.properties[HISTORICAL_IMPORT_ORIGIN]["source_key"],
                "view_edges/8"
            );
            assert_eq!(
                item.properties[HISTORICAL_IMPORT_ORIGIN]["field"],
                "metadata_json#/date"
            );
        }
        let page = open
            .library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Children {
                        parent: artifact.clone(),
                        relation: ARTIFACT_FILE_RELATION.into(),
                    },
                    predicate: ItemPredicate::default(),
                    order: Vec::new(),
                },
                String::new(),
                2,
            )
            .await
            .unwrap();
        let binding_edge = page
            .entries
            .iter()
            .filter_map(|entry| entry.edge.as_ref())
            .find(|edge| edge.id == binding)
            .unwrap();
        assert_eq!(binding_edge.id, binding);
        assert_eq!(binding_edge.child, file);
        assert!(
            !binding_edge
                .properties
                .contains_key(HISTORICAL_DATE_EXCLUDED)
        );
        if id == 1 {
            let other = page
                .entries
                .iter()
                .filter_map(|entry| entry.edge.as_ref())
                .find(|edge| edge.id != binding)
                .unwrap();
            assert_eq!(other.child, file);
            assert_eq!(other.properties[MEDIA_ROLE], "primary");
            assert_eq!(other.properties[HISTORICAL_DATE_EXCLUDED], true);
            assert!(compiled.iter().all(|entry| !matches!(
                &entry.identity, EntryIdentity::Representation { binding, .. } if *binding == other.id
            )));
        }
        assert_eq!(
            binding_edge.properties[PRESENTATION_FACTS]["original_name"],
            original
        );
        if matches!(id, 3 | 15) {
            let item = open.library.get(artifact).await.unwrap();
            let expected = if id == 3 { "video" } else { "file" };
            assert_eq!(item.properties[MEDIA_KIND], expected);
            assert_eq!(binding_edge.properties[MEDIA_KIND], expected);
            assert!(!item.properties.contains_key(MEDIA_MIME));
            assert!(!binding_edge.properties.contains_key(MEDIA_MIME));
            assert_eq!(item.properties[PRESENTATION_FACTS]["raw_kind"], "file");
            assert_eq!(
                binding_edge.properties[PRESENTATION_FACTS]["raw_kind"],
                "file"
            );
            assert_eq!(
                binding_edge.properties[MEDIA_ROLE],
                if id == 3 { "primary" } else { "attachment" }
            );
        }
    }
    assert_eq!(artifacts.len(), members.len());
    assert_eq!(videos.len(), 1);
    let historical_file = videos.first().unwrap();
    Box::pin(live_content_keeps_both_historical_flat_names(
        &open,
        &view,
        &providers[0],
        historical_file,
        shared,
    ))
    .await;
    open.close().await;
}

async fn live_content_keeps_both_historical_flat_names(
    open: &Opened,
    saved_id: &str,
    provider: &ProviderViewSpec,
    historical_file: &str,
    bytes: &[u8],
) {
    let scratch = tempfile::tempdir().unwrap();
    open.owner
        .attach_files(weft_core::files::FileStore::open(scratch.path().join("cas")).unwrap())
        .unwrap();
    let input = scratch.path().join("fixture");
    std::fs::write(&input, bytes).unwrap();
    let files = open.owner.files().unwrap();
    let manifest = files.import_file(input).await.unwrap();
    let file = open
        .library
        .get(historical_file.into())
        .await
        .unwrap()
        .summary
        .file
        .unwrap();
    assert_eq!(file.hash, manifest.hash);
    assert_eq!(file.size, manifest.size);
    let key = |value: &str| json!({"namespace":"fixture.stream", "value":value});
    let public = PublicationMetadata::parse(&serde_json::to_vec(&json!({
        "author": {"external_id": key("author")},
        "work": {"external_id": key("work"), "title": "live work"},
        "media": {"external_id": key("live-video"), "name": "retained.mp4", "kind": "video", "collection": "group"}
    })).unwrap()).unwrap();
    let publication = PublishedFile {
        item_id: historical_file,
        file: Some(&file),
        first_published_at_ms: Some(1_780_372_800_000),
        view: Some(provider),
        ..Default::default()
    };
    open.library
        .catalog()
        .project_metadata("fixture.stream", publication, &public)
        .await
        .unwrap();
    let published_head = open.library.state().await.unwrap().change_head;
    open.library
        .catalog()
        .project_metadata("fixture.stream", publication, &public)
        .await
        .unwrap();
    assert_eq!(
        open.library.state().await.unwrap().change_head,
        published_head
    );
    let saved = open.library.saved_views();
    let plan = saved.open(saved_id.into()).await.unwrap();
    let state = open.library.state().await.unwrap();
    let compiler = trove_core::library::views::ViewCompiler::new(
        open.owner.clone(),
        state.key.clone(),
        (&state).into(),
    );
    let views = compiler.views(&plan).unwrap();
    let mut directory = plan.root.clone();
    for name in ["2026-06-02", "video"] {
        let entry = views
            .lookup(ViewLookupRequest {
                view: plan.definition.identity.clone(),
                directory: directory.clone(),
                generation: plan.generation.clone(),
                name: name.into(),
            })
            .await
            .unwrap()
            .entry
            .unwrap();
        let ViewTarget::Directory { key } = entry.target else {
            panic!()
        };
        directory = key;
    }
    let rows = views
        .materialize_directory(&plan.definition.identity, &directory, &plan.generation, 8)
        .await
        .unwrap();
    let mut paged = Vec::new();
    let mut after = String::new();
    loop {
        let page = views
            .page(ViewPageRequest {
                view: plan.definition.identity.clone(),
                directory: directory.clone(),
                generation: Some(plan.generation.clone()),
                after,
                limit: 1,
            })
            .await
            .unwrap();
        assert_eq!(page.entries.len(), 1);
        paged.extend(page.entries);
        if !page.has_more {
            break;
        }
        after = page.through;
    }
    assert_eq!(paged, rows);

    let primary = rows
        .iter()
        .find(|entry| entry.name == "st.group flat.mp4")
        .unwrap();
    let alias = rows
        .iter()
        .find(|entry| entry.name == "st.group retained.mp4")
        .unwrap();
    assert_ne!(primary.identity, alias.identity);
    let (
        EntryIdentity::Representation {
            work,
            artifact,
            binding,
            file,
            alias: None,
        },
        EntryIdentity::Representation {
            work: alternate_work,
            artifact: alternate_artifact,
            binding: alternate_binding,
            file: alternate_file,
            alias: Some(alternate),
        },
    ) = (&primary.identity, &alias.identity)
    else {
        panic!("expected a primary and an alias")
    };
    assert_eq!(
        (work, artifact, binding, file),
        (
            alternate_work,
            alternate_artifact,
            alternate_binding,
            alternate_file
        )
    );
    assert_eq!(alternate, &alias.name);

    let live = rows
        .iter()
        .find(|entry| entry.name.starts_with("st.group retained__") && entry.name.ends_with(".mp4"))
        .unwrap();
    assert!(matches!(
        &live.identity,
        EntryIdentity::Representation { artifact: incoming, alias: None, .. } if incoming != artifact
    ));
    for entry in [primary, alias, live] {
        let target = views
            .lookup(ViewLookupRequest {
                view: plan.definition.identity.clone(),
                directory: directory.clone(),
                generation: plan.generation.clone(),
                name: entry.name.clone(),
            })
            .await
            .unwrap()
            .entry
            .unwrap();
        assert_eq!(target.identity, entry.identity);
        let ViewTarget::File { item } = target.target else {
            panic!()
        };
        assert_eq!(item.id, historical_file);
        let file = item.file.unwrap();
        let mut reader = files.open_reader(&file.hash).await.unwrap();
        assert_eq!(reader.read_at(0, file.size).unwrap().as_ref(), bytes);
    }

    Box::pin(reimport_excluded_binding(
        open,
        saved_id,
        provider,
        publication,
        bytes,
    ))
    .await;
}

async fn reimport_excluded_binding(
    open: &Opened,
    saved_id: &str,
    provider: &ProviderViewSpec,
    publication: PublishedFile<'_>,
    bytes: &[u8],
) {
    let library = &open.library;
    let catalog = library.catalog();
    let artifact = imported_id(open, "artifacts", "[16]").await;
    let sibling = imported_id(open, "artifacts", "[1]").await;
    let work = imported_id(open, "resources", "[1]").await;
    let original = library.get(artifact.clone()).await.unwrap();
    assert_eq!(original.summary.title, "unplaced-at-freeze.mp4");
    assert_eq!(
        original.properties[DATE_FACTS]["latest_import"]["raw"]["value"],
        "2026-06-03T04:00:00Z"
    );
    let first = original.properties[TimeField::LatestImport.property()]
        .as_i64()
        .unwrap();
    let [before] = binding_edges(library, &artifact).await.try_into().unwrap();
    assert_eq!(before.child, publication.item_id);
    assert_eq!(before.properties[HISTORICAL_DATE_EXCLUDED], true);
    let sibling_edges = binding_edges(library, &sibling).await;
    assert_eq!(sibling_edges.len(), 2);
    assert!(sibling_edges.iter().any(|edge| {
        edge.child == publication.item_id
            && edge.properties.get(HISTORICAL_DATE_EXCLUDED) == Some(&true.into())
    }));
    let old_entries = dated_video_page(library, saved_id, "2026-06-02")
        .await
        .unwrap()
        .entries;
    assert!(
        dated_video_page(library, saved_id, "2026-06-03")
            .await
            .is_none()
    );

    let work_item = library.get(work.clone()).await.unwrap();
    let (work_namespace, work_key): (String, String) =
        serde_json::from_str(work_item.properties[EXTERNAL_ID_PROPERTY].as_str().unwrap()).unwrap();
    assert_eq!(
        work_namespace,
        format!("{}/resources", open.source.source_id)
    );
    let public = PublicationMetadata::parse(&serde_json::to_vec(&json!({
        "author": {"external_id": {"namespace": "fixture.stream", "value": "author"}},
        "work": {"external_id": {"namespace": work_namespace, "value": work_key}, "title": work_item.summary.title},
        "media": {"external_id": {"namespace": "fixture.stream", "value": "adopted-member"},
                  "name": original.summary.title, "kind": "video", "mime": "video/mp4"}
    })).unwrap()).unwrap();
    let member = public.member_external_id("fixture.stream").unwrap();
    assert_eq!(member.namespace, PUBLICATION_MEMBER_NAMESPACE);
    assert!(!original.properties.contains_key(EXTERNAL_ID_PROPERTY));
    assert!(
        !original
            .summary
            .types
            .iter()
            .any(|kind| kind == CATALOG_TYPE)
    );
    assert!(
        catalog
            .lookup(Some(ARTIFACT_TYPE.into()), member.clone(), String::new(), 2)
            .await
            .unwrap()
            .entries
            .is_empty()
    );

    // Explicitly associate the existing Artifact with the public identity so
    // the real publication lookup exercises the previously excluded binding.
    let attached = library
        .apply(
            "attach-imported-public-identity".into(),
            None,
            vec![
                ItemMutation::AddType {
                    item: ItemRef::Id(artifact.clone()),
                    type_id: CATALOG_TYPE.into(),
                },
                ItemMutation::SetProperty {
                    item: ItemRef::Id(artifact.clone()),
                    key: EXTERNAL_ID_PROPERTY.into(),
                    value: Some(member.key().unwrap().into()),
                },
            ],
        )
        .await
        .unwrap();
    assert!(attached.receipt.applied && attached.receipt.durable);
    let hits = catalog
        .lookup(Some(ARTIFACT_TYPE.into()), member, String::new(), 2)
        .await
        .unwrap();
    let [hit] = hits.entries.as_slice() else {
        panic!("expected the original imported artifact")
    };
    assert_eq!(hit.item.id, artifact);
    let publication = PublishedFile {
        first_published_at_ms: Some(first),
        ..publication
    };
    let project = |reimported_at_ms| {
        catalog.project_metadata(
            "fixture.stream",
            PublishedFile {
                reimported_at_ms,
                ..publication
            },
            &public,
        )
    };
    Box::pin(project(None)).await.unwrap();
    let head = library.state().await.unwrap().change_head;
    for reimported_at_ms in [None, Some(first - 1), Some(first)] {
        Box::pin(project(reimported_at_ms)).await.unwrap();
        assert_eq!(library.state().await.unwrap().change_head, head);
    }
    let [replayed] = binding_edges(library, &artifact).await.try_into().unwrap();
    assert_eq!(replayed.id, before.id);
    assert_eq!(replayed.properties[HISTORICAL_DATE_EXCLUDED], true);
    assert!(
        dated_video_page(library, saved_id, "2026-06-03")
            .await
            .is_none()
    );
    let native_before = native_work_bindings(library, provider, &work).await;
    assert!(native_before.contains(&before.id));

    let reimported_at_ms = Some(first + 86_400_000);
    Box::pin(project(reimported_at_ms)).await.unwrap();
    let [after] = binding_edges(library, &artifact).await.try_into().unwrap();
    assert_eq!(
        (&after.id, &after.parent, &after.child),
        (&before.id, &artifact, &before.child)
    );
    assert!(!after.properties.contains_key(HISTORICAL_DATE_EXCLUDED));
    assert_eq!(
        after.properties["file-store:row"],
        before.properties["file-store:row"]
    );
    assert_eq!(binding_edges(library, &sibling).await, sibling_edges);
    assert_eq!(
        native_work_bindings(library, provider, &work).await,
        native_before
    );
    assert_eq!(
        dated_video_page(library, saved_id, "2026-06-02")
            .await
            .unwrap()
            .entries,
        old_entries
    );
    assert!(
        dated_video_page(library, saved_id, "2026-06-03")
            .await
            .is_none()
    );
    let date = "2026-06-04";
    let day = dated_video_page(library, saved_id, date).await.unwrap();
    let [entry] = day.entries.as_slice() else {
        panic!("expected the one explicitly reimported historical member")
    };
    assert!(matches!(&entry.identity, EntryIdentity::Representation {
        artifact: anchor, binding, file, alias: None, ..
    } if anchor == &artifact && binding == &before.id && file == &before.child));
    let saved = library.saved_views();
    let located = saved
        .lookup(
            saved_id.into(),
            ViewLookupRequest {
                view: saved
                    .get(saved_id.into())
                    .await
                    .unwrap()
                    .definition
                    .identity,
                directory: day.directory,
                generation: day.generation,
                name: entry.name.clone(),
            },
        )
        .await
        .unwrap()
        .entry
        .unwrap();
    assert_eq!(&located, entry);
    let ViewTarget::File { item } = located.target else {
        panic!("expected readable File")
    };
    let file = item.file.unwrap();
    let files = open.owner.files().unwrap();
    let mut reader = files.open_reader(&file.hash).await.unwrap();
    assert_eq!(reader.read_at(0, file.size).unwrap().as_ref(), bytes);
    let renewed_head = library.state().await.unwrap().change_head;
    Box::pin(project(reimported_at_ms)).await.unwrap();
    assert_eq!(library.state().await.unwrap().change_head, renewed_head);
    println!(
        "{}",
        json!({
            "original_edge_id": before.id, "ordinary_replay_edge_id": replayed.id,
            "reimport_edge_id": after.id, "visible_day": date,
            "ordinary_replay_head": head, "reimport_replay_head": renewed_head,
        })
    );
}

async fn imported_id(open: &Opened, table: &str, key: &str) -> String {
    open.journal
        .get("entity", table, key)
        .await
        .unwrap()
        .unwrap()
        .id
}

async fn binding_edges(library: &Library, artifact: &str) -> Vec<ItemEdge> {
    let page = library
        .query(
            ItemQuery {
                scope: ItemQueryScope::Children {
                    parent: artifact.into(),
                    relation: ARTIFACT_FILE_RELATION.into(),
                },
                predicate: ItemPredicate::default(),
                order: Vec::new(),
            },
            String::new(),
            4,
        )
        .await
        .unwrap();
    assert!(!page.has_more);
    page.entries
        .into_iter()
        .map(|item| item.edge.unwrap())
        .collect()
}

async fn dated_video_page(library: &Library, id: &str, day: &str) -> Option<ViewPage> {
    let saved = library.saved_views();
    let plan = saved.open(id.into()).await.unwrap();
    let mut directory = plan.root;
    for name in [day, "video"] {
        let entry = saved
            .lookup(
                id.into(),
                ViewLookupRequest {
                    view: plan.definition.identity.clone(),
                    directory,
                    generation: plan.generation.clone(),
                    name: name.into(),
                },
            )
            .await
            .unwrap()
            .entry?;
        let ViewTarget::Directory { key } = entry.target else {
            panic!("expected date directory")
        };
        directory = key;
    }
    let page = saved
        .page(
            id.into(),
            ViewPageRequest {
                view: plan.definition.identity,
                directory,
                generation: Some(plan.generation),
                after: String::new(),
                limit: 32,
            },
        )
        .await
        .unwrap();
    assert!(!page.has_more);
    Some(page)
}

async fn native_work_bindings(
    library: &Library,
    provider: &ProviderViewSpec,
    work: &str,
) -> BTreeSet<String> {
    let views = library
        .views_with_providers(std::slice::from_ref(provider))
        .unwrap();
    let view = presets::native().identity;
    let plan = views.open(&view).await.unwrap();
    let page_request = |directory| ViewPageRequest {
        view: view.clone(),
        directory,
        generation: Some(plan.generation.clone()),
        after: String::new(),
        limit: 32,
    };
    let provider_entry = views
        .lookup(ViewLookupRequest {
            view: view.clone(),
            directory: plan.root.clone(),
            generation: plan.generation.clone(),
            name: provider.effective_label().into(),
        })
        .await
        .unwrap()
        .entry
        .unwrap();
    let ViewTarget::Directory { key } = provider_entry.target else {
        panic!("expected native provider")
    };
    let works = views.page(page_request(key)).await.unwrap();
    assert!(!works.has_more);
    let work_dir = works
        .entries
        .into_iter()
        .find_map(|entry| match entry.target {
            ViewTarget::Directory { key }
                if key
                    .groups
                    .iter()
                    .any(|group| matches!(&group.value, GroupValue::Item { id } if id == work)) =>
            {
                Some(key)
            }
            _ => None,
        })
        .unwrap();
    let files = views.page(page_request(work_dir)).await.unwrap();
    assert!(!files.has_more);
    files
        .entries
        .into_iter()
        .map(|file| match file.identity {
            EntryIdentity::Representation { binding, .. } => binding,
            _ => panic!("expected native binding identity"),
        })
        .collect()
}
