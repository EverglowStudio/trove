use super::*;
use serde_json::json;
use trove_core::library::{
    ItemContentKind, ItemFile, ItemMutation, ItemPredicate, ItemQuery, ItemQueryScope,
    catalog::{
        ARTIFACT_FILE_RELATION,
        facts::PRESENTATION_FACTS,
        projection::{PublicationMetadata, PublishedFile},
    },
    views::{
        EntryIdentity, ProviderViewSpec, ViewLookupRequest, ViewPageRequest, ViewTarget, presets,
        saved::CREATED_VIEW,
    },
};

#[tokio::test]
async fn frozen_import_recovers_the_managed_date_paths_by_member() {
    // The artifact and the exact historical binding use the same physical
    // destination even when multiple artifacts share the same file hash.
    Box::pin(historical_date_fixture()).await;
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
            None,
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
        let leaf = logical.rsplit('/').next().unwrap();
        let (kind, mime, hash) = if folder == "video" {
            ("video", "video/mp4", &video_hash)
        } else {
            ("image", "image/jpeg", &image_hash)
        };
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
        let metadata = json!({"local_import":{"imported_at":"2026-06-02T04:00:00Z"}, "external_media":{"provider":provider}});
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
                ("role", "content".into()),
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
        let metadata = json!({"rule":"date_type","date":"2026-06-02","type":folder,"adaptive_group_path":creator_group,"adaptive_layout":creator_group.map(|_| "small"),"private_field":"excluded"});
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
                ("rel_path", logical.into()),
                ("artifact_id", id.into()),
                ("blob_hash", hash.clone().into()),
                ("materialize_role", "content".into()),
            ],
        )
        .await;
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
        {"id": "illustrator", "layout": "flat_works", "group_as_work_in_date_type": true, "date_creator_split_at": 500}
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
    let mut artifacts = BTreeSet::new();
    let mut videos = BTreeSet::new();
    for (_, _, kind, _, path, original, _) in members {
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
            .unwrap()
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
        let page = open
            .library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Children {
                        parent: artifact,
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
        let binding_edge = page.entries[0].edge.as_ref().unwrap();
        assert_eq!(binding_edge.id, binding);
        assert_eq!(binding_edge.child, file);
        assert_eq!(
            binding_edge.properties[PRESENTATION_FACTS]["original_name"],
            original
        );
    }
    assert_eq!(artifacts.len(), 4);
    assert_eq!(videos.len(), 1);
    let historical_file = videos.first().unwrap();
    live_content_keeps_historical_flat_name(&open, &view, &providers[0], historical_file, shared)
        .await;
    open.close().await;
}

async fn live_content_keeps_historical_flat_name(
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
    let file = ItemFile {
        hash: manifest.hash,
        size: manifest.size,
        media_type: "video/mp4".into(),
    };
    let live = open
        .library
        .apply(
            "publish-colliding".into(),
            None,
            vec![ItemMutation::Create {
                temp_id: "file".into(),
                kind: ItemContentKind::File,
                types: Vec::new(),
                title: "flat.mp4".into(),
                file: Some(file.clone()),
                properties: Default::default(),
            }],
        )
        .await
        .unwrap();
    let id = &live.created_items["file"];
    let key = |value: &str| json!({"namespace":"fixture.stream", "value":value});
    let public = PublicationMetadata::parse(&serde_json::to_vec(&json!({
        "author": {"external_id": key("author")},
        "work": {"external_id": key("work"), "title": "live work"},
        "media": {"external_id": key("live-video"), "name": "flat.mp4", "kind": "video", "collection": "group"}
    })).unwrap()).unwrap();
    open.library
        .catalog()
        .project_metadata(
            "fixture.stream",
            PublishedFile {
                item_id: id,
                file: Some(&file),
                first_published_at_ms: Some(1_780_372_800_000),
                view: Some(provider),
                ..Default::default()
            },
            &public,
        )
        .await
        .unwrap();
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
    for (expected_id, exact_name) in [
        (historical_file, Some("st.group flat.mp4")),
        (id.as_str(), None),
    ] {
        let entry = rows.iter().find(|entry| matches!(&entry.identity, EntryIdentity::Representation { file, .. } if file == expected_id)).unwrap();
        if let Some(name) = exact_name {
            assert_eq!(entry.name, name);
        } else {
            assert!(entry.name.starts_with("st.group flat__"));
            assert!(entry.name.ends_with(".mp4"));
        }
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
        let file = item.file.unwrap();
        let mut reader = files.open_reader(&file.hash).await.unwrap();
        assert_eq!(reader.read_at(0, file.size).unwrap().as_ref(), bytes);
    }
}
