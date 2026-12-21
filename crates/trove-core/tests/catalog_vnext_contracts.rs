#![cfg(not(target_arch = "wasm32"))]

use serde_json::{Value, json};
use std::{collections::BTreeSet, fs, path::Path, sync::Arc};
use tempfile::tempdir;
use trove_core::library::{
    Library,
    catalog::{
        facts::*,
        identity::{
            self, AccountScope, LocalMemberIdentity, LocalPromotionEvidence, MemberIdentity,
            MemberIdentityClass,
        },
        projection::{
            LocalCompanionRole, LocalTargetMetadata, PUBLICATION_PROVIDER, PromotionOutcome,
            PromotionRequest, PublicationMetadata, PublishedFile,
        },
        search::SearchRequest,
        *,
    },
};
use weft_core::{
    ErrorCode,
    client::Client,
    files::FileStore,
    items::{
        ItemBodyKey, ItemContentKind, ItemEdge, ItemFile, ItemMutation, ItemOrderTarget, ItemQuery,
        ItemQueryScope, ItemRef,
    },
    service::Owner,
};

const SPACE: &str = "vnext-contracts";

async fn open_fixture(name: &str) -> (tempfile::TempDir, Arc<Owner>, Library) {
    let dir = tempdir().unwrap();
    let db = format!(
        "sqlite:{}",
        dir.path().join(format!("{name}.sqlite")).display()
    );
    let owner = Owner::open(&db).await.unwrap();
    owner
        .attach_files(FileStore::open(dir.path().join("cas")).unwrap())
        .unwrap();
    let library = Library::local(owner.clone(), SPACE);
    library.catalog().initialize().await.unwrap();
    (dir, owner, library)
}

async fn import_bytes(
    owner: &Owner,
    dir: &Path,
    filename: &str,
    bytes: &[u8],
) -> weft_core::files::Manifest {
    let path = dir.join(filename);
    fs::write(&path, bytes).unwrap();
    owner.files().unwrap().import_file(path).await.unwrap()
}

async fn publish_raw_file(
    library: &Library,
    manifest: &weft_core::files::Manifest,
    cmd: &str,
    name: &str,
    media_type: &str,
) -> (String, ItemFile) {
    let item_file = ItemFile {
        hash: manifest.hash.clone(),
        size: manifest.size,
        media_type: media_type.into(),
    };
    let applied = library
        .apply(
            cmd.into(),
            None,
            vec![ItemMutation::Create {
                temp_id: "file".into(),
                kind: ItemContentKind::File,
                types: Vec::new(),
                title: name.into(),
                properties: Default::default(),
                file: Some(item_file.clone()),
            }],
        )
        .await
        .unwrap();
    (applied.created_items["file"].clone(), item_file)
}

async fn child_edges(library: &Library, parent: &str, relation: &str) -> Vec<ItemEdge> {
    library
        .query(
            ItemQuery {
                scope: ItemQueryScope::Children {
                    parent: parent.into(),
                    relation: relation.into(),
                },
                predicate: Default::default(),
                order: Vec::new(),
            },
            String::new(),
            128,
        )
        .await
        .unwrap()
        .entries
        .into_iter()
        .map(|entry| entry.edge.unwrap())
        .collect()
}

async fn read_body_text(owner: &Arc<Owner>, library: &Library, body_id: &str) -> String {
    Client::direct(owner.clone())
        .item_body_get(ItemBodyKey {
            space: library.space(),
            item_id: body_id.into(),
        })
        .await
        .unwrap()
        .text
        .unwrap_or_default()
}

#[tokio::test]
async fn unified_identity_reconciles_historical_slug_live_plugin_and_subscription() {
    let (dir, owner, library) = open_fixture("p0-1-unified").await;
    let catalog = library.catalog();
    let manifest = import_bytes(&owner, dir.path(), "clip.mp4", b"identical media bytes").await;

    // 1. Simulate historical native_import writing canonical entities using short slug `"alpha"`
    //    and unified `identity::MemberIdentity` + `identity::file_external_id`.
    let author_ext = ExternalId {
        namespace: "trove.alpha".into(),
        value: "creator:1001".into(),
    };
    let work_ext = ExternalId {
        namespace: "trove.alpha".into(),
        value: "post:555".into(),
    };
    let media_ext = ExternalId {
        namespace: "trove.alpha".into(),
        value: "post:555:video:main".into(),
    };
    let historical_member_ext = MemberIdentity::platform(
        "alpha",
        AccountScope::Shared,
        work_ext.clone(),
        media_ext.clone(),
    )
    .external_id()
    .unwrap();
    let historical_file_ext =
        identity::file_external_id(&historical_member_ext, DEFAULT_VARIANT_KEY).unwrap();

    let imported = library
        .apply(
            "historical-import-alpha".into(),
            None,
            vec![
                record_mutation(
                    "author".into(),
                    Record {
                        type_id: PUBLIC_IDENTITY_TYPE.into(),
                        title: "Creator One".into(),
                        external_id: Some(author_ext.clone()),
                        properties: [
                            (SOURCE_PROVIDER.into(), "alpha".into()),
                            (PUBLICATION_PROVIDER.into(), "trove.alpha".into()),
                        ]
                        .into(),
                    },
                )
                .unwrap(),
                record_mutation(
                    "work".into(),
                    Record {
                        type_id: WORK_TYPE.into(),
                        title: "Post 555".into(),
                        external_id: Some(work_ext.clone()),
                        properties: [
                            (SOURCE_PROVIDER.into(), "alpha".into()),
                            (PUBLICATION_PROVIDER.into(), "trove.alpha".into()),
                        ]
                        .into(),
                    },
                )
                .unwrap(),
                record_mutation(
                    "artifact".into(),
                    Record {
                        type_id: ARTIFACT_TYPE.into(),
                        title: "main.mp4".into(),
                        external_id: Some(historical_member_ext.clone()),
                        properties: [
                            (SOURCE_PROVIDER.into(), "alpha".into()),
                            (PUBLICATION_PROVIDER.into(), "trove.alpha".into()),
                        ]
                        .into(),
                    },
                )
                .unwrap(),
                ItemMutation::Create {
                    temp_id: "file".into(),
                    kind: ItemContentKind::File,
                    types: vec![CATALOG_TYPE.into(), FILE_TYPE.into()],
                    title: "main.mp4".into(),
                    properties: [(
                        EXTERNAL_ID_PROPERTY.into(),
                        historical_file_ext.key().unwrap().into(),
                    )]
                    .into(),
                    file: Some(ItemFile {
                        hash: manifest.hash.clone(),
                        size: manifest.size,
                        media_type: "video/mp4".into(),
                    }),
                },
                assertion_mutation(
                    "auth".into(),
                    AUTHORED_RELATION.into(),
                    ItemRef::Temp("author".into()),
                    ItemRef::Temp("work".into()),
                    Assertion {
                        source: "trove.alpha".into(),
                        confirmed: true,
                        role: Some("creator".into()),
                        properties: Default::default(),
                    },
                )
                .unwrap(),
                assertion_mutation(
                    "wa".into(),
                    WORK_ARTIFACT_RELATION.into(),
                    ItemRef::Temp("work".into()),
                    ItemRef::Temp("artifact".into()),
                    Assertion {
                        source: "trove.alpha".into(),
                        confirmed: true,
                        role: None,
                        properties: Default::default(),
                    },
                )
                .unwrap(),
                assertion_mutation(
                    "rep".into(),
                    ARTIFACT_FILE_RELATION.into(),
                    ItemRef::Temp("artifact".into()),
                    ItemRef::Temp("file".into()),
                    Assertion {
                        source: "trove.alpha".into(),
                        confirmed: true,
                        role: None,
                        properties: [
                            (VARIANT_KEY.into(), DEFAULT_VARIANT_KEY.into()),
                            (IS_PREFERRED.into(), true.into()),
                            (MEDIA_KIND.into(), "video".into()),
                            (MEDIA_ROLE.into(), "primary".into()),
                        ]
                        .into(),
                    },
                )
                .unwrap(),
            ],
        )
        .await
        .unwrap();
    let hist_author_id = imported.created_items["author"].clone();
    let hist_work_id = imported.created_items["work"].clone();
    let hist_artifact_id = imported.created_items["artifact"].clone();
    let hist_file_id = imported.created_items["file"].clone();

    // 2. Ensure subscription under plugin ID `"trove.alpha"` binds cleanly onto historical
    //    `"alpha"` Author without drifting `trove:source_provider`.
    let sub = catalog
        .ensure_subscription(
            "ensure-alpha-creator".into(),
            SubscriptionDraft {
                kind: SubscriptionKind::PublicIdentity,
                title: "Creator One".into(),
                external_id: author_ext.clone(),
                source_provider: "trove.alpha".into(),
                config: SubscriptionConfig {
                    enabled: true,
                    interval_secs: 3600,
                    manual_only: false,
                    filters: SubscriptionFilters::default(),
                    route_policy: SubscriptionRoute::Direct,
                    execution_node_id: "node-a".into(),
                    parent_item_id: None,
                    account_ref: None,
                    initial_window: None,
                },
            },
        )
        .await
        .unwrap();
    assert_eq!(sub.item_id, hist_author_id);
    let author_after_sub = library.get(hist_author_id.clone()).await.unwrap();
    assert_eq!(author_after_sub.properties[SOURCE_PROVIDER], "alpha");
    assert_eq!(
        author_after_sub.properties[PUBLICATION_PROVIDER],
        "trove.alpha"
    );

    // 3. Live network projection arrives under `"trove.alpha"` with a new File holding identical bytes.
    //    It MUST resolve the exact same Author, Work, Artifact, and canonical File without duplicating any!
    let (live_file_id, live_file) =
        publish_raw_file(&library, &manifest, "live-file", "main.mp4", "video/mp4").await;
    let live_envelope = json!({
        "author": {"external_id": author_ext, "title": "Creator One", "role": "creator"},
        "work": {"external_id": work_ext, "title": "Post 555"},
        "media": {"external_id": media_ext, "name": "main.mp4", "kind": "video", "mime": "video/mp4"}
    });
    let live_meta =
        PublicationMetadata::parse(&serde_json::to_vec(&live_envelope).unwrap()).unwrap();
    assert_eq!(
        live_meta.member_external_id("trove.alpha").unwrap(),
        historical_member_ext,
        "historical import and live projection must derive identical member ExternalId"
    );
    catalog
        .project_metadata(
            "trove.alpha",
            PublishedFile {
                item_id: &live_file_id,
                file: Some(&live_file),
                first_published_at_ms: Some(1_760_000_000_000),
                ..PublishedFile::default()
            },
            &live_meta,
        )
        .await
        .unwrap();

    // Verify zero duplicate Works, Artifacts, or Representations, and clean provider normalization.
    let works = catalog
        .lookup(Some(WORK_TYPE.into()), work_ext, String::new(), 10)
        .await
        .unwrap();
    assert_eq!(works.entries.len(), 1);
    assert_eq!(works.entries[0].item.id, hist_work_id);
    let work_item = library.get(hist_work_id.clone()).await.unwrap();
    assert_eq!(work_item.properties[SOURCE_PROVIDER], "alpha");
    assert_eq!(work_item.properties[PUBLICATION_PROVIDER], "trove.alpha");

    let artifacts = catalog
        .lookup(
            Some(ARTIFACT_TYPE.into()),
            historical_member_ext,
            String::new(),
            10,
        )
        .await
        .unwrap();
    assert_eq!(artifacts.entries.len(), 1);
    assert_eq!(artifacts.entries[0].item.id, hist_artifact_id);
    let reps = child_edges(&library, &hist_artifact_id, ARTIFACT_FILE_RELATION).await;
    assert_eq!(reps.len(), 1);
    assert_eq!(reps[0].child, hist_file_id);
    assert!(
        child_edges(&library, &hist_work_id, WORK_FILE_RELATION)
            .await
            .is_empty()
    );

    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn account_scoped_locations_coexistence_replace_move_and_complete_scan() {
    let (dir, owner, library) = open_fixture("account-locations").await;
    let catalog = library.catalog();
    let shared_bytes = import_bytes(&owner, dir.path(), "shared.mp4", b"same video bytes").await;
    let other_bytes = import_bytes(&owner, dir.path(), "other.mp4", b"different video bytes").await;

    // --- Matrix 1: Cross-account same ID isolation + ProviderScopeMode enforcement ---
    let make_cloud_meta = |acct: Option<&str>, work_val: &str, media_val: &str, path: &str| {
        let mut payload = json!({
            "work": {
                "external_id": {
                    "namespace": match acct {
                        Some(a) => format!("trove.cloud:{a}"),
                        None => "trove.cloud".to_owned(),
                    },
                    "value": work_val
                },
                "title": "Cloud Clip"
            },
            "media": {
                "external_id": {
                    "namespace": match acct {
                        Some(a) => format!("trove.cloud:{a}"),
                        None => "trove.cloud".to_owned(),
                    },
                    "value": media_val
                },
                "name": "clip.mp4",
                "kind": "video",
                "mime": "video/mp4",
                "source_rel_path": path,
                "ext": {"root_folder_id": "drive-root"}
            },
            "scope_mode": "account_scoped"
        });
        if let Some(a) = acct {
            payload["account_scope"] = json!(a);
        }
        PublicationMetadata::parse(&serde_json::to_vec(&payload).unwrap()).unwrap()
    };

    let (file_acct_a, item_file_a) =
        publish_raw_file(&library, &shared_bytes, "f-acct-a", "clip.mp4", "video/mp4").await;
    let (file_acct_b, item_file_b) =
        publish_raw_file(&library, &shared_bytes, "f-acct-b", "clip.mp4", "video/mp4").await;

    // Missing account_scope on AccountScoped provider must fail closed!
    let missing_scope_meta = make_cloud_meta(None, "work:1", "file:1", "folder/clip.mp4");
    assert_eq!(
        catalog
            .project_metadata(
                "trove.cloud",
                PublishedFile {
                    item_id: &file_acct_a,
                    file: Some(&item_file_a),
                    ..PublishedFile::default()
                },
                &missing_scope_meta,
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument
    );

    let meta_a = make_cloud_meta(Some("acct-a"), "work:1", "file:1", "folder/clip.mp4");
    let meta_b = make_cloud_meta(Some("acct-b"), "work:1", "file:1", "folder/clip.mp4");
    catalog
        .project_metadata(
            "trove.cloud",
            PublishedFile {
                item_id: &file_acct_a,
                file: Some(&item_file_a),
                account_scope: Some("acct-a"),
                ..PublishedFile::default()
            },
            &meta_a,
        )
        .await
        .unwrap();
    catalog
        .project_metadata(
            "trove.cloud",
            PublishedFile {
                item_id: &file_acct_b,
                file: Some(&item_file_b),
                account_scope: Some("acct-b"),
                ..PublishedFile::default()
            },
            &meta_b,
        )
        .await
        .unwrap();

    let scope_a = AccountScope::account("acct-a").unwrap();
    let scope_b = AccountScope::account("acct-b").unwrap();
    let art_ext_a = meta_a
        .member_external_id_scoped("trove.cloud", &scope_a)
        .unwrap();
    let art_ext_b = meta_b
        .member_external_id_scoped("trove.cloud", &scope_b)
        .unwrap();
    assert_ne!(art_ext_a, art_ext_b);
    let art_a_id = catalog
        .lookup(
            Some(ARTIFACT_TYPE.into()),
            art_ext_a.clone(),
            String::new(),
            2,
        )
        .await
        .unwrap()
        .entries[0]
        .item
        .id
        .clone();
    let art_b_id = catalog
        .lookup(
            Some(ARTIFACT_TYPE.into()),
            art_ext_b.clone(),
            String::new(),
            2,
        )
        .await
        .unwrap()
        .entries[0]
        .item
        .id
        .clone();
    assert_ne!(art_a_id, art_b_id);
    assert_ne!(
        library.get(file_acct_a.clone()).await.unwrap().properties[EXTERNAL_ID_PROPERTY],
        library.get(file_acct_b.clone()).await.unwrap().properties[EXTERNAL_ID_PROPERTY]
    );
    let loc_a_edges = child_edges(&library, &art_a_id, LOCATED_AT_RELATION).await;
    let loc_b_edges = child_edges(&library, &art_b_id, LOCATED_AT_RELATION).await;
    assert_eq!(loc_a_edges.len(), 1);
    assert_eq!(loc_b_edges.len(), 1);
    assert_ne!(loc_a_edges[0].child, loc_b_edges[0].child);

    // --- Matrix 2: Same member, two paths under same root -> multi-path coexistence ---
    let meta_a_second_path = make_cloud_meta(Some("acct-a"), "work:1", "file:1", "mirror/clip.mp4");
    catalog
        .project_metadata(
            "trove.cloud",
            PublishedFile {
                item_id: &file_acct_a,
                file: Some(&item_file_a),
                account_scope: Some("acct-a"),
                ..PublishedFile::default()
            },
            &meta_a_second_path,
        )
        .await
        .unwrap();
    let coexist_edges = child_edges(&library, &art_a_id, LOCATED_AT_RELATION).await;
    assert_eq!(
        coexist_edges.len(),
        2,
        "observing a new path must coexist, not overwrite"
    );
    let mut coexist_paths = BTreeSet::new();
    for edge in &coexist_edges {
        let loc = library.get(edge.child.clone()).await.unwrap();
        coexist_paths.insert(loc.properties[SOURCE_REL_PATH].as_str().unwrap().to_owned());
    }
    assert_eq!(
        coexist_paths,
        ["folder/clip.mp4".to_owned(), "mirror/clip.mp4".to_owned()].into()
    );

    // --- Matrix 3: Same path replaced by a different member ---
    let (file_acct_a_new, item_file_a_new) = publish_raw_file(
        &library,
        &other_bytes,
        "f-acct-a-2",
        "clip.mp4",
        "video/mp4",
    )
    .await;
    let meta_a_replacement = make_cloud_meta(Some("acct-a"), "work:2", "file:2", "folder/clip.mp4");
    catalog
        .project_metadata(
            "trove.cloud",
            PublishedFile {
                item_id: &file_acct_a_new,
                file: Some(&item_file_a_new),
                account_scope: Some("acct-a"),
                ..PublishedFile::default()
            },
            &meta_a_replacement,
        )
        .await
        .unwrap();
    let art_a2_ext = meta_a_replacement
        .member_external_id_scoped("trove.cloud", &scope_a)
        .unwrap();
    let art_a2_id = catalog
        .lookup(Some(ARTIFACT_TYPE.into()), art_a2_ext, String::new(), 2)
        .await
        .unwrap()
        .entries[0]
        .item
        .id
        .clone();
    // Original member keeps ONLY its unaffected mirror path; replaced path now belongs solely to art_a2.
    let a1_after_replace = child_edges(&library, &art_a_id, LOCATED_AT_RELATION).await;
    assert_eq!(a1_after_replace.len(), 1);
    assert_eq!(
        library
            .get(a1_after_replace[0].child.clone())
            .await
            .unwrap()
            .properties[SOURCE_REL_PATH],
        "mirror/clip.mp4"
    );
    let a2_locs = child_edges(&library, &art_a2_id, LOCATED_AT_RELATION).await;
    assert_eq!(a2_locs.len(), 1);
    assert_eq!(
        library
            .get(a2_locs[0].child.clone())
            .await
            .unwrap()
            .properties[SOURCE_REL_PATH],
        "folder/clip.mp4"
    );

    // --- Matrix 4: Explicit move + idempotent replay + CompleteScan ---
    let prior_edge_id = a1_after_replace[0].id.clone();
    // Wrong prior_binding_edge_id fails closed before any write.
    let bad_move = make_cloud_meta(Some("acct-a"), "work:1", "file:1", "moved/clip.mp4")
        .with_source_location_move(
            Some("drive-root"),
            "moved/clip.mp4",
            Some("drive-root"),
            "mirror/clip.mp4",
            "wrong-edge-id",
        )
        .unwrap();
    assert_eq!(
        catalog
            .project_metadata(
                "trove.cloud",
                PublishedFile {
                    item_id: &file_acct_a,
                    file: Some(&item_file_a),
                    account_scope: Some("acct-a"),
                    ..PublishedFile::default()
                },
                &bad_move,
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::FailedPrecondition
    );

    let good_move = make_cloud_meta(Some("acct-a"), "work:1", "file:1", "moved/clip.mp4")
        .with_source_location_move(
            Some("drive-root"),
            "moved/clip.mp4",
            Some("drive-root"),
            "mirror/clip.mp4",
            &prior_edge_id,
        )
        .unwrap();
    catalog
        .project_metadata(
            "trove.cloud",
            PublishedFile {
                item_id: &file_acct_a,
                file: Some(&item_file_a),
                account_scope: Some("acct-a"),
                ..PublishedFile::default()
            },
            &good_move,
        )
        .await
        .unwrap();
    let v_after_move = library.state().await.unwrap().applied_version;
    // Replaying exact move is strictly idempotent.
    catalog
        .project_metadata(
            "trove.cloud",
            PublishedFile {
                item_id: &file_acct_a,
                file: Some(&item_file_a),
                account_scope: Some("acct-a"),
                ..PublishedFile::default()
            },
            &good_move,
        )
        .await
        .unwrap();
    assert_eq!(library.state().await.unwrap().applied_version, v_after_move);

    // CompleteScan retires absent paths on the same (account_scope, root_id) while preserving other roots.
    let other_root_obs = make_cloud_meta(Some("acct-a"), "work:1", "file:1", "keep/clip.mp4")
        .with_source_location(Some("second-root"), "keep/clip.mp4")
        .unwrap();
    catalog
        .project_metadata(
            "trove.cloud",
            PublishedFile {
                item_id: &file_acct_a,
                file: Some(&item_file_a),
                account_scope: Some("acct-a"),
                ..PublishedFile::default()
            },
            &other_root_obs,
        )
        .await
        .unwrap();
    let scan = make_cloud_meta(Some("acct-a"), "work:1", "file:1", "scanned/one.mp4")
        .with_source_location_complete_scan(
            Some("drive-root"),
            "scanned/one.mp4",
            vec!["scanned/two.mp4".into()],
        )
        .unwrap();
    catalog
        .project_metadata(
            "trove.cloud",
            PublishedFile {
                item_id: &file_acct_a,
                file: Some(&item_file_a),
                account_scope: Some("acct-a"),
                ..PublishedFile::default()
            },
            &scan,
        )
        .await
        .unwrap();
    let after_scan_edges = child_edges(&library, &art_a_id, LOCATED_AT_RELATION).await;
    let mut after_scan_coords = BTreeSet::new();
    for edge in after_scan_edges {
        let loc = library.get(edge.child).await.unwrap();
        after_scan_coords.insert((
            loc.properties[SOURCE_ROOT_ID].as_str().unwrap().to_owned(),
            loc.properties[SOURCE_REL_PATH].as_str().unwrap().to_owned(),
        ));
    }
    assert_eq!(
        after_scan_coords,
        [
            ("drive-root".into(), "scanned/one.mp4".into()),
            ("drive-root".into(), "scanned/two.mp4".into()),
            ("second-root".into(), "keep/clip.mp4".into()),
        ]
        .into()
    );

    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn local_rename_promotion_and_identical_bytes_isolation() {
    let (dir, owner, library) = open_fixture("local-rename-and-bytes").await;
    let catalog = library.catalog();
    let shared_bytes = import_bytes(&owner, dir.path(), "shared.mp4", b"same video bytes").await;

    // --- Matrix 5: Local unattributed member rename preserves durable UUID identity + promotion ---
    let (local_file_id, local_file) =
        publish_raw_file(&library, &shared_bytes, "f-local", "orig.mp4", "video/mp4").await;
    let local_id = LocalMemberIdentity::new_v7(LocalPromotionEvidence {
        source_url: Some("https://example.org/posts/777".into()),
        origin_host: Some("example.org".into()),
        download_client: Some("ArchiveClient".into()),
        original_name: Some("orig.mp4".into()),
        content_hash: Some(shared_bytes.hash.clone()),
    })
    .unwrap();
    let local_meta_v1 = PublicationMetadata::from_local_member(
        local_id.clone(),
        "orig.mp4",
        &local_file,
        Some("inbox"),
    )
    .unwrap()
    .with_source_location(Some("local-root"), "inbox/orig.mp4")
    .unwrap();
    catalog
        .project_metadata(
            "weft.local-import",
            PublishedFile {
                item_id: &local_file_id,
                file: Some(&local_file),
                first_published_at_ms: Some(1_760_000_000_000),
                ..PublishedFile::default()
            },
            &local_meta_v1,
        )
        .await
        .unwrap();

    let local_member_ext = local_id.external_id().unwrap();
    assert_eq!(
        identity::parse_member_identity_class(&local_member_ext),
        Some(MemberIdentityClass::Local {
            member_uuid: local_id.member_uuid.clone()
        })
    );
    let local_art_id = catalog
        .lookup(
            Some(ARTIFACT_TYPE.into()),
            local_member_ext.clone(),
            String::new(),
            2,
        )
        .await
        .unwrap()
        .entries[0]
        .item
        .id
        .clone();
    let local_orig_file_key =
        library.get(local_file_id.clone()).await.unwrap().properties[EXTERNAL_ID_PROPERTY].clone();

    // Rename local file on disk -> same durable local-member:<uuid>, same Artifact UUID, same File claim!
    let orig_local_edge_id = child_edges(&library, &local_art_id, LOCATED_AT_RELATION).await[0]
        .id
        .clone();
    let local_meta_renamed = PublicationMetadata::from_local_member(
        local_id.clone(),
        "renamed.mp4",
        &local_file,
        Some("sorted"),
    )
    .unwrap()
    .with_source_location_move(
        Some("local-root"),
        "sorted/renamed.mp4",
        Some("local-root"),
        "inbox/orig.mp4",
        &orig_local_edge_id,
    )
    .unwrap();
    catalog
        .project_metadata(
            "weft.local-import",
            PublishedFile {
                item_id: &local_file_id,
                file: Some(&local_file),
                first_published_at_ms: Some(1_760_000_000_000),
                ..PublishedFile::default()
            },
            &local_meta_renamed,
        )
        .await
        .unwrap();
    let local_art_after = library.get(local_art_id.clone()).await.unwrap();
    assert_eq!(local_art_after.summary.title, "renamed.mp4");
    assert_eq!(
        local_art_after.properties[EXTERNAL_ID_PROPERTY],
        local_member_ext.key().unwrap()
    );
    assert_eq!(
        library.get(local_file_id.clone()).await.unwrap().properties[EXTERNAL_ID_PROPERTY],
        local_orig_file_key
    );
    let renamed_locs = child_edges(&library, &local_art_id, LOCATED_AT_RELATION).await;
    assert_eq!(renamed_locs.len(), 1);
    assert_eq!(
        library
            .get(renamed_locs[0].child.clone())
            .await
            .unwrap()
            .properties[SOURCE_REL_PATH],
        "sorted/renamed.mp4"
    );

    // Promoting the renamed local member transfers its File claim and SourceLocation atomically!
    let promoted_envelope = json!({
        "work": {"external_id": {"namespace": "trove.gamma", "value": "post:777"}, "title": "Promoted"},
        "media": {"external_id": {"namespace": "trove.gamma", "value": "post:777:video:main"}, "name": "promoted.mp4", "kind": "video", "mime": "video/mp4"}
    });
    let promoted_meta =
        PublicationMetadata::parse(&serde_json::to_vec(&promoted_envelope).unwrap()).unwrap();
    let expected_ver = library.state().await.unwrap().applied_version;
    let outcome = catalog
        .promote_local_member(PromotionRequest {
            source_artifact_id: &local_art_id,
            provider: "trove.gamma",
            metadata: &promoted_meta,
            view: None,
            account_scope: None,
            target_deleted: false,
            expected_version: expected_ver,
            retained_work_id: None,
            block_work_retirement: false,
            retained_source_bindings: BTreeSet::new(),
        })
        .await
        .unwrap();
    let PromotionOutcome::CreatedCanonical {
        artifact_id: canonical_art_id,
        ..
    } = outcome
    else {
        panic!("expected CreatedCanonical, got {outcome:?}");
    };
    let canonical_member_ext = promoted_meta.member_external_id("trove.gamma").unwrap();
    assert_eq!(
        library.get(local_file_id.clone()).await.unwrap().properties[EXTERNAL_ID_PROPERTY],
        identity::file_external_id(&canonical_member_ext, DEFAULT_VARIANT_KEY)
            .unwrap()
            .key()
            .unwrap()
    );
    assert_eq!(
        child_edges(&library, &canonical_art_id, LOCATED_AT_RELATION)
            .await
            .len(),
        1
    );
    assert!(
        child_edges(&library, &local_art_id, LOCATED_AT_RELATION)
            .await
            .is_empty()
    );

    // --- Matrix 6: Distinct sources with identical bytes stay independent ---
    let (file_delta, item_file_delta) =
        publish_raw_file(&library, &shared_bytes, "f-delta", "same.mp4", "video/mp4").await;
    let delta_envelope = json!({
        "work": {"external_id": {"namespace": "trove.delta", "value": "post:777"}, "title": "Delta Copy"},
        "media": {"external_id": {"namespace": "trove.delta", "value": "post:777:video:main"}, "name": "same.mp4", "kind": "video", "mime": "video/mp4"}
    });
    let delta_meta =
        PublicationMetadata::parse(&serde_json::to_vec(&delta_envelope).unwrap()).unwrap();
    // Attempting to hijack gamma's File item fails closed.
    assert_eq!(
        catalog
            .project_metadata(
                "trove.delta",
                PublishedFile {
                    item_id: &local_file_id,
                    file: Some(&local_file),
                    ..PublishedFile::default()
                },
                &delta_meta,
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::FailedPrecondition
    );
    // Independent File item with identical CAS bytes succeeds cleanly.
    catalog
        .project_metadata(
            "trove.delta",
            PublishedFile {
                item_id: &file_delta,
                file: Some(&item_file_delta),
                ..PublishedFile::default()
            },
            &delta_meta,
        )
        .await
        .unwrap();
    assert_ne!(
        library.get(local_file_id).await.unwrap().properties[EXTERNAL_ID_PROPERTY],
        library.get(file_delta).await.unwrap().properties[EXTERNAL_ID_PROPERTY]
    );

    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn schema_enforces_representation_target_typed_relations_and_retires_work_file() {
    let (dir, owner, library) = open_fixture("schema-relations").await;
    let catalog = library.catalog();
    let manifest = import_bytes(&owner, dir.path(), "media.bin", b"bytes").await;
    let (untyped_file_id, _) =
        publish_raw_file(&library, &manifest, "untyped-file", "u.bin", "video/mp4").await;

    let seed = library
        .apply(
            "seed-a1".into(),
            None,
            vec![
                record_mutation(
                    "work-1".into(),
                    Record {
                        type_id: WORK_TYPE.into(),
                        title: "Work One".into(),
                        external_id: None,
                        properties: Default::default(),
                    },
                )
                .unwrap(),
                record_mutation(
                    "work-2".into(),
                    Record {
                        type_id: WORK_TYPE.into(),
                        title: "Work Two".into(),
                        external_id: None,
                        properties: Default::default(),
                    },
                )
                .unwrap(),
                record_mutation(
                    "art-1".into(),
                    Record {
                        type_id: ARTIFACT_TYPE.into(),
                        title: "Art One".into(),
                        external_id: None,
                        properties: Default::default(),
                    },
                )
                .unwrap(),
                record_mutation(
                    "art-2".into(),
                    Record {
                        type_id: ARTIFACT_TYPE.into(),
                        title: "Art Two".into(),
                        external_id: None,
                        properties: Default::default(),
                    },
                )
                .unwrap(),
                ItemMutation::Create {
                    temp_id: "typed-file".into(),
                    kind: ItemContentKind::File,
                    types: vec![CATALOG_TYPE.into(), FILE_TYPE.into()],
                    title: "typed.bin".into(),
                    properties: Default::default(),
                    file: Some(ItemFile {
                        hash: manifest.hash.clone(),
                        size: manifest.size,
                        media_type: "video/mp4".into(),
                    }),
                },
            ],
        )
        .await
        .unwrap();
    let work_1 = seed.created_items["work-1"].clone();
    let work_2 = seed.created_items["work-2"].clone();
    let art_1 = seed.created_items["art-1"].clone();
    let art_2 = seed.created_items["art-2"].clone();
    let typed_file = seed.created_items["typed-file"].clone();

    // 1. trove:representation rejects untyped File and non-File Metadata targets.
    assert_eq!(
        catalog
            .link(
                "rep-untyped".into(),
                ARTIFACT_FILE_RELATION.into(),
                art_1.clone(),
                untyped_file_id.clone(),
                Assertion {
                    source: "test".into(),
                    confirmed: true,
                    role: None,
                    properties: Default::default(),
                },
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument
    );
    assert!(
        library
            .apply(
                "raw-rep-untyped".into(),
                None,
                vec![ItemMutation::Link {
                    temp_id: "bad-rep".into(),
                    parent: ItemRef::Id(art_1.clone()),
                    child: ItemRef::Id(untyped_file_id),
                    relation: ARTIFACT_FILE_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                }],
            )
            .await
            .is_err(),
        "schema target_types=[trove:file] must reject untyped File items on trove:representation"
    );
    assert!(
        library
            .apply(
                "raw-rep-work".into(),
                None,
                vec![ItemMutation::Link {
                    temp_id: "bad-rep-work".into(),
                    parent: ItemRef::Id(art_1.clone()),
                    child: ItemRef::Id(work_2.clone()),
                    relation: ARTIFACT_FILE_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: Default::default(),
                    order: ItemOrderTarget::End,
                }],
            )
            .await
            .is_err()
    );

    // Valid File -> Artifact -> Work chain succeeds and traverses cleanly in both directions.
    catalog
        .link(
            "wa".into(),
            WORK_ARTIFACT_RELATION.into(),
            work_1.clone(),
            art_1.clone(),
            Assertion {
                source: "test".into(),
                confirmed: true,
                role: None,
                properties: Default::default(),
            },
        )
        .await
        .unwrap();
    catalog
        .link(
            "rep-typed".into(),
            ARTIFACT_FILE_RELATION.into(),
            art_1.clone(),
            typed_file.clone(),
            Assertion {
                source: "test".into(),
                confirmed: true,
                role: None,
                properties: Default::default(),
            },
        )
        .await
        .unwrap();
    assert_eq!(catalog.files_for_work(&work_1).await.unwrap().len(), 1);
    assert_eq!(
        catalog.works_for_file(&typed_file).await.unwrap()[0]
            .summary
            .id,
        work_1
    );

    // 2. Retired Work -> File and untyped related_to relations are rejected.
    assert_eq!(
        catalog
            .link(
                "retired-wf".into(),
                WORK_FILE_RELATION.into(),
                work_1.clone(),
                typed_file,
                Assertion {
                    source: "test".into(),
                    confirmed: true,
                    role: None,
                    properties: Default::default(),
                },
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument
    );
    assert_eq!(
        catalog
            .link(
                "retired-related".into(),
                "trove:related_to".into(),
                work_1.clone(),
                work_2.clone(),
                Assertion {
                    source: "test".into(),
                    confirmed: true,
                    role: None,
                    properties: Default::default(),
                },
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument
    );

    // 3. Typed directed related_work and related_artifact require valid relation_kind & endpoints.
    assert!(
        catalog
            .link(
                "rw-missing-kind".into(),
                RELATED_WORK_RELATION.into(),
                work_1.clone(),
                work_2.clone(),
                Assertion {
                    source: "test".into(),
                    confirmed: true,
                    role: None,
                    properties: Default::default(),
                },
            )
            .await
            .is_err()
    );
    assert!(
        catalog
            .link(
                "rw-wrong-endpoint".into(),
                RELATED_WORK_RELATION.into(),
                work_1.clone(),
                art_1.clone(),
                Assertion {
                    source: "test".into(),
                    confirmed: true,
                    role: None,
                    properties: [(RELATION_KIND_PROPERTY.into(), "reply_to".into())].into(),
                },
            )
            .await
            .is_err()
    );
    catalog
        .link(
            "rw-ok".into(),
            RELATED_WORK_RELATION.into(),
            work_1.clone(),
            work_2.clone(),
            Assertion {
                source: "test".into(),
                confirmed: true,
                role: None,
                properties: [(RELATION_KIND_PROPERTY.into(), "reply_to".into())].into(),
            },
        )
        .await
        .unwrap();
    catalog
        .link(
            "ra-ok".into(),
            RELATED_ARTIFACT_RELATION.into(),
            art_2.clone(),
            art_1.clone(),
            Assertion {
                source: "test".into(),
                confirmed: true,
                role: None,
                properties: [(RELATION_KIND_PROPERTY.into(), "thumbnail_of".into())].into(),
            },
        )
        .await
        .unwrap();
    assert!(
        library
            .schema_issues(String::new(), 128)
            .await
            .unwrap()
            .entries
            .is_empty()
    );

    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn zero_media_works_multi_author_roles_namespace_validation_and_structured_tags() {
    let (dir, owner, library) = open_fixture("zero-media-authors-tags").await;
    let catalog = library.catalog();
    let long_body = format!(
        "Long text-only essay opening. {} unique-zero-media-marker",
        "paragraph ".repeat(260)
    );
    assert!(long_body.len() > MAX_SUMMARY_BYTES);

    // 1. Unauthorized per-author namespace must be rejected before any write.
    let rogue_author = json!({
        "authors": [
            {"external_id": {"namespace": "trove.alpha", "value": "creator:1"}, "title": "Good", "role": "creator"},
            {"external_id": {"namespace": "trove.victim", "value": "creator:2"}, "title": "Spoof", "role": "performer"}
        ],
        "work": {"external_id": {"namespace": "trove.alpha", "value": "post:900"}, "title": "Text Post", "body": long_body}
    });
    let before = library.state().await.unwrap();
    assert_eq!(
        catalog
            .project_work_publication("trove.alpha", &serde_json::to_vec(&rogue_author).unwrap())
            .await
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument
    );
    assert_eq!(library.state().await.unwrap(), before);

    // 2. Zero-media work with multi-author (including one author holding TWO distinct roles!)
    //    and mixed plain + structured tags succeeds cleanly with zero Artifact/File items.
    let zero_media_payload = json!({
        "authors": [
            {"external_id": {"namespace": "trove.alpha", "value": "creator:1"}, "title": "Lead Artist", "role": "creator", "aliases": ["lead_a"]},
            {"external_id": {"namespace": "trove.alpha", "value": "creator:1"}, "title": "Lead Artist", "role": "performer"},
            {"external_id": {"namespace": "trove.alpha", "value": "studio:2"}, "title": "Co Studio", "role": "studio"}
        ],
        "work": {
            "external_id": {"namespace": "trove.alpha", "value": "post:900"},
            "title": "Announcement Post",
            "body": long_body,
            "body_format": "markdown"
        },
        "tags": [
            "announcement",
            {
                "name": "landscape",
                "namespace": "theme",
                "translated_name": "风景",
                "aliases": ["scenery"],
                "ext": {"priority": 1}
            }
        ]
    });
    let zero_media_bytes = serde_json::to_vec(&zero_media_payload).unwrap();
    let work_id = catalog
        .project_work_publication("trove.alpha", &zero_media_bytes)
        .await
        .unwrap();

    // Re-delivery is strictly idempotent.
    let v_after_zero = library.state().await.unwrap().applied_version;
    let work_id_replay = catalog
        .project_work_publication("trove.alpha", &zero_media_bytes)
        .await
        .unwrap();
    assert_eq!(work_id_replay, work_id);
    assert_eq!(library.state().await.unwrap().applied_version, v_after_zero);

    // Verify work_body, zero artifacts/files, 2 Author items with 3 distinct authored role edges, and structured tags.
    assert!(
        child_edges(&library, &work_id, WORK_ARTIFACT_RELATION)
            .await
            .is_empty()
    );
    assert!(catalog.files_for_work(&work_id).await.unwrap().is_empty());
    let body_edges = child_edges(&library, &work_id, HAS_BODY_RELATION).await;
    assert_eq!(body_edges.len(), 1);
    assert_eq!(
        read_body_text(&owner, &library, &body_edges[0].child).await,
        long_body
    );

    let author_1_id = catalog
        .lookup(
            Some(PUBLIC_IDENTITY_TYPE.into()),
            ExternalId {
                namespace: "trove.alpha".into(),
                value: "creator:1".into(),
            },
            String::new(),
            5,
        )
        .await
        .unwrap()
        .entries[0]
        .item
        .id
        .clone();
    let author_1_edges = child_edges(&library, &author_1_id, AUTHORED_RELATION).await;
    let author_1_roles: BTreeSet<_> = author_1_edges
        .iter()
        .map(|edge| edge.properties[ROLE_PROPERTY].as_str().unwrap())
        .collect();
    assert_eq!(author_1_roles, ["creator", "performer"].into());

    let studio_id = catalog
        .lookup(
            Some(PUBLIC_IDENTITY_TYPE.into()),
            ExternalId {
                namespace: "trove.alpha".into(),
                value: "studio:2".into(),
            },
            String::new(),
            5,
        )
        .await
        .unwrap()
        .entries[0]
        .item
        .id
        .clone();
    let studio_edges = child_edges(&library, &studio_id, AUTHORED_RELATION).await;
    assert_eq!(studio_edges.len(), 1);
    assert_eq!(studio_edges[0].properties[ROLE_PROPERTY], "studio");

    let structured_tag_id = catalog
        .lookup(
            Some(TAG_TYPE.into()),
            ExternalId {
                namespace: "trove.alpha".into(),
                value: "theme:landscape".into(),
            },
            String::new(),
            2,
        )
        .await
        .unwrap()
        .entries[0]
        .item
        .id
        .clone();
    let structured_tag = library.get(structured_tag_id).await.unwrap();
    assert_eq!(structured_tag.summary.title, "landscape");
    assert_eq!(
        structured_tag.properties[ALIASES_PROPERTY],
        json!(["scenery", "风景"])
    );
    assert_eq!(
        structured_tag.properties[PROVIDER_TAG_KEY],
        ProviderTagIdentity {
            provider: "alpha".into(),
            namespace: "theme".into(),
            normalized_name: "landscape".into(),
        }
        .key()
        .unwrap()
    );

    // 3. Later media arrives for the exact same Work and attaches into the SAME Work UUID!
    let manifest = import_bytes(&owner, dir.path(), "late.jpg", b"late arriving image").await;
    let (file_id, item_file) =
        publish_raw_file(&library, &manifest, "late-file", "late.jpg", "image/jpeg").await;
    let mut with_media = zero_media_payload;
    with_media["media"] = json!({
        "external_id": {"namespace": "trove.alpha", "value": "post:900:image:1"},
        "name": "late.jpg",
        "kind": "image",
        "mime": "image/jpeg"
    });
    let late_meta = PublicationMetadata::parse(&serde_json::to_vec(&with_media).unwrap()).unwrap();
    catalog
        .project_metadata(
            "trove.alpha",
            PublishedFile {
                item_id: &file_id,
                file: Some(&item_file),
                first_published_at_ms: Some(1_760_000_000_000),
                ..PublishedFile::default()
            },
            &late_meta,
        )
        .await
        .unwrap();

    let all_works = catalog
        .lookup(
            Some(WORK_TYPE.into()),
            ExternalId {
                namespace: "trove.alpha".into(),
                value: "post:900".into(),
            },
            String::new(),
            5,
        )
        .await
        .unwrap();
    assert_eq!(all_works.entries.len(), 1);
    assert_eq!(all_works.entries[0].item.id, work_id);
    assert_eq!(catalog.files_for_work(&work_id).await.unwrap().len(), 1);
    assert_eq!(
        read_body_text(&owner, &library, &body_edges[0].child).await,
        long_body
    );

    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn privacy_guard_blocks_all_leaks_from_graph_body_and_search_index() {
    let (dir, owner, library) = open_fixture("privacy-guard").await;
    let catalog = library.catalog();
    let manifest = import_bytes(&owner, dir.path(), "clean.mp4", b"clean bytes").await;
    let (file_id, item_file) =
        publish_raw_file(&library, &manifest, "clean-file", "clean.mp4", "video/mp4").await;

    // Seed one clean work with legitimate relative path so search index builds against real data.
    let clean_envelope = json!({
        "work": {
            "external_id": {"namespace": "trove.alpha", "value": "post:clean"},
            "title": "Harbor Archive Clean",
            "summary": "Public link https://example.org/posts/clean and path albums/2026/clean.mp4",
            "ext": {"source_rel_path": "albums/2026/clean.mp4", "nested": {"safe": "ok"}}
        },
        "media": {
            "external_id": {"namespace": "trove.alpha", "value": "post:clean:video"},
            "name": "clean.mp4",
            "kind": "video",
            "mime": "video/mp4",
            "source_rel_path": "albums/2026/clean.mp4"
        }
    });
    let clean_meta =
        PublicationMetadata::parse(&serde_json::to_vec(&clean_envelope).unwrap()).unwrap();
    catalog
        .project_metadata(
            "trove.alpha",
            PublishedFile {
                item_id: &file_id,
                file: Some(&item_file),
                ..PublishedFile::default()
            },
            &clean_meta,
        )
        .await
        .unwrap();
    let clean_work_id = catalog
        .lookup(
            Some(WORK_TYPE.into()),
            ExternalId {
                namespace: "trove.alpha".into(),
                value: "post:clean".into(),
            },
            String::new(),
            2,
        )
        .await
        .unwrap()
        .entries[0]
        .item
        .id
        .clone();

    let state_before_attacks = library.state().await.unwrap();

    // Attack vectors across nested ext, summary, work_body, and record properties.
    let rejected_envelopes: Vec<Value> = vec![
        json!({
            "work": {
                "external_id": {"namespace": "trove.alpha", "value": "post:bad-ext"},
                "title": "LeakMarkerExtOne",
                "ext": {"raw": {"provider": {"params": {"global_file_token": "LeakMarkerExtOne"}}}}
            }
        }),
        json!({
            "work": {
                "external_id": {"namespace": "trove.alpha", "value": "post:bad-hdr"},
                "title": "LeakMarkerHeaders",
                "ext": {"captures": [{"request_headers": {"Cookie": "sid=LeakMarkerHeaders"}}]}
            }
        }),
        json!({
            "work": {
                "external_id": {"namespace": "trove.alpha", "value": "post:bad-summary"},
                "title": "LeakMarkerSummary",
                "summary": "See https://cdn.example.org/v.mp4?Expires=1700000000&Signature=LeakMarkerSummary"
            }
        }),
        json!({
            "work": {
                "external_id": {"namespace": "trove.alpha", "value": "post:bad-body"},
                "title": "LeakMarkerBody",
                "body": format!("{} https://cdn.example.org/key=LeakMarkerBody/data=203.0.113.5/video.mp4", "text ".repeat(500))
            }
        }),
        json!({
            "work": {
                "external_id": {"namespace": "trove.alpha", "value": "post:bad-file-uri"},
                "title": "LeakMarkerFileUri",
                "summary": "Stored at file:///Users/alice/LeakMarkerFileUri.mp4"
            }
        }),
    ];

    for bad in rejected_envelopes {
        let bytes = serde_json::to_vec(&bad).unwrap();
        assert_eq!(
            catalog
                .project_work_publication("trove.alpha", &bytes)
                .await
                .unwrap_err()
                .code,
            ErrorCode::InvalidArgument
        );
    }

    // Direct upsert_work_body also rejects inline signed URLs / auth headers before writing body.
    assert_eq!(
        catalog
            .upsert_work_body(
                &clean_work_id,
                &format!(
                    "{} Authorization: Bearer LeakMarkerDirectBodyToken",
                    "body ".repeat(500)
                ),
                Some("plain"),
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument
    );

    // Direct record_mutation rejects nested secret properties.
    assert_eq!(
        record_mutation(
            "bad-rec".into(),
            Record {
                type_id: WORK_TYPE.into(),
                title: "LeakMarkerRecord".into(),
                external_id: None,
                properties: [(
                    EXT_PROPERTY.into(),
                    json!({"nested": [{"client_ip": "198.51.100.77"}]}),
                )]
                .into(),
            },
        )
        .unwrap_err()
        .code,
        ErrorCode::InvalidArgument
    );

    // Graph state is completely untouched by all rejected writes.
    assert_eq!(library.state().await.unwrap(), state_before_attacks);

    // Verify search index recalls clean work and returns ZERO hits for every rejected marker.
    let clean_hits = catalog
        .search(SearchRequest {
            text: "Harbor Archive Clean".into(),
            scope: ItemQueryScope::All,
            predicate: Default::default(),
            limit: 10,
            after: String::new(),
        })
        .await
        .unwrap();
    assert_eq!(clean_hits.total, 1);

    for marker in [
        "LeakMarkerExtOne",
        "LeakMarkerHeaders",
        "LeakMarkerSummary",
        "LeakMarkerBody",
        "LeakMarkerFileUri",
        "LeakMarkerDirectBodyToken",
        "LeakMarkerRecord",
    ] {
        let hits = catalog
            .search(SearchRequest {
                text: marker.into(),
                scope: ItemQueryScope::All,
                predicate: Default::default(),
                limit: 10,
                after: String::new(),
            })
            .await
            .unwrap();
        assert_eq!(
            hits.total, 0,
            "rejected marker {marker} leaked into search index"
        );
    }

    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn account_private_publications_isolate_work_author_and_body_across_accounts() {
    let (dir, owner, library) = open_fixture("account-work-author-isolation").await;
    let catalog = library.catalog();
    let bytes = import_bytes(&owner, dir.path(), "private.mp4", b"private clip bytes").await;
    let (file_alice, item_alice) =
        publish_raw_file(&library, &bytes, "f-alice", "clip.mp4", "video/mp4").await;
    let (file_bob, item_bob) =
        publish_raw_file(&library, &bytes, "f-bob", "clip.mp4", "video/mp4").await;

    let alice_body = format!("Alice private notes. {}", "alice-content ".repeat(260));
    let bob_body = format!("Bob private notes. {}", "bob-content ".repeat(260));
    assert!(alice_body.len() > MAX_SUMMARY_BYTES);
    assert!(bob_body.len() > MAX_SUMMARY_BYTES);

    // Both Alice and Bob publish UNSCOPED Work + Author external IDs under different account scopes.
    let make_meta = |author_title: &str, work_title: &str, body: &str| {
        let payload = json!({
            "author": {
                "external_id": {"namespace": "trove.cloud", "value": "user:shared-id"},
                "title": author_title
            },
            "work": {
                "external_id": {"namespace": "trove.cloud", "value": "work:shared-id"},
                "title": work_title,
                "body": body,
                "body_format": "markdown"
            },
            "media": {
                "external_id": {"namespace": "trove.cloud", "value": "file:shared-id"},
                "name": "clip.mp4",
                "kind": "video",
                "mime": "video/mp4"
            },
            "scope_mode": "account_scoped"
        });
        PublicationMetadata::parse(&serde_json::to_vec(&payload).unwrap()).unwrap()
    };

    let meta_alice = make_meta("Alice Creator", "Alice Title", &alice_body);
    let meta_bob = make_meta("Bob Creator", "Bob Title", &bob_body);

    catalog
        .project_metadata(
            "trove.cloud",
            PublishedFile {
                item_id: &file_alice,
                file: Some(&item_alice),
                account_scope: Some("alice"),
                ..PublishedFile::default()
            },
            &meta_alice,
        )
        .await
        .unwrap();
    catalog
        .project_metadata(
            "trove.cloud",
            PublishedFile {
                item_id: &file_bob,
                file: Some(&item_bob),
                account_scope: Some("bob"),
                ..PublishedFile::default()
            },
            &meta_bob,
        )
        .await
        .unwrap();

    let scope_alice = AccountScope::account("alice").unwrap();
    let scope_bob = AccountScope::account("bob").unwrap();

    let alice_work_ext = meta_alice
        .work_external_id_scoped("trove.cloud", &scope_alice)
        .unwrap();
    let bob_work_ext = meta_bob
        .work_external_id_scoped("trove.cloud", &scope_bob)
        .unwrap();
    assert_eq!(alice_work_ext.namespace, "trove.cloud:alice");
    assert_eq!(bob_work_ext.namespace, "trove.cloud:bob");
    assert_ne!(alice_work_ext, bob_work_ext);

    let alice_author_ext = &meta_alice
        .author_external_ids_scoped("trove.cloud", &scope_alice)
        .unwrap()[0];
    let bob_author_ext = &meta_bob
        .author_external_ids_scoped("trove.cloud", &scope_bob)
        .unwrap()[0];
    assert_eq!(alice_author_ext.namespace, "trove.cloud:alice");
    assert_eq!(bob_author_ext.namespace, "trove.cloud:bob");
    assert_ne!(alice_author_ext, bob_author_ext);

    let alice_work_id = catalog
        .lookup(Some(WORK_TYPE.into()), alice_work_ext, String::new(), 2)
        .await
        .unwrap()
        .entries[0]
        .item
        .id
        .clone();
    let bob_work_id = catalog
        .lookup(Some(WORK_TYPE.into()), bob_work_ext, String::new(), 2)
        .await
        .unwrap()
        .entries[0]
        .item
        .id
        .clone();
    assert_ne!(alice_work_id, bob_work_id);

    // Bob's projection MUST NOT overwrite Alice's Work title, summary, body, or Author.
    let alice_work = library.get(alice_work_id.clone()).await.unwrap();
    let bob_work = library.get(bob_work_id.clone()).await.unwrap();
    assert_eq!(alice_work.summary.title, "Alice Title");
    assert_eq!(bob_work.summary.title, "Bob Title");
    assert!(
        alice_work.properties[SUMMARY_PROPERTY]
            .as_str()
            .unwrap()
            .starts_with("Alice private notes.")
    );
    assert!(
        bob_work.properties[SUMMARY_PROPERTY]
            .as_str()
            .unwrap()
            .starts_with("Bob private notes.")
    );

    let alice_body_edges = child_edges(&library, &alice_work_id, HAS_BODY_RELATION).await;
    let bob_body_edges = child_edges(&library, &bob_work_id, HAS_BODY_RELATION).await;
    assert_eq!(alice_body_edges.len(), 1);
    assert_eq!(bob_body_edges.len(), 1);
    assert_ne!(alice_body_edges[0].child, bob_body_edges[0].child);
    let client = Client::direct(owner.clone());
    let alice_stored_body = client
        .item_body_get(ItemBodyKey {
            space: library.space(),
            item_id: alice_body_edges[0].child.clone(),
        })
        .await
        .unwrap()
        .text
        .unwrap();
    let bob_stored_body = client
        .item_body_get(ItemBodyKey {
            space: library.space(),
            item_id: bob_body_edges[0].child.clone(),
        })
        .await
        .unwrap()
        .text
        .unwrap();
    assert_eq!(alice_stored_body, alice_body);
    assert_eq!(bob_stored_body, bob_body);

    let alice_author_id = catalog
        .lookup(
            Some(PUBLIC_IDENTITY_TYPE.into()),
            alice_author_ext.clone(),
            String::new(),
            2,
        )
        .await
        .unwrap()
        .entries[0]
        .item
        .id
        .clone();
    let bob_author_id = catalog
        .lookup(
            Some(PUBLIC_IDENTITY_TYPE.into()),
            bob_author_ext.clone(),
            String::new(),
            2,
        )
        .await
        .unwrap()
        .entries[0]
        .item
        .id
        .clone();
    assert_ne!(alice_author_id, bob_author_id);
    assert_eq!(
        library.get(alice_author_id).await.unwrap().summary.title,
        "Alice Creator"
    );
    assert_eq!(
        library.get(bob_author_id).await.unwrap().summary.title,
        "Bob Creator"
    );

    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn live_local_import_persisted_uuid_survives_rename_and_rejects_path_fallback() {
    let (dir, owner, library) = open_fixture("local-uuid-rename").await;
    let catalog = library.catalog();
    let bytes = import_bytes(&owner, dir.path(), "local.mp4", b"local video bytes").await;
    let (file_id, item_file) =
        publish_raw_file(&library, &bytes, "f-local-uuid", "old.mp4", "video/mp4").await;

    // 1. Live `weft.local-import` MUST NOT fall back to path-derived SingleFileTarget.
    assert_eq!(
        PublicationMetadata::from_target(
            "weft.local-import",
            "inbox/old.mp4",
            "old.mp4",
            &item_file,
            Some("inbox"),
            &[],
        )
        .err()
        .unwrap()
        .code,
        ErrorCode::InvalidArgument
    );
    assert_eq!(
        PublicationMetadata::from_target(
            "weft.local-import",
            "inbox/old.srt",
            "old.srt",
            &item_file,
            Some("inbox"),
            br#"{"companion":"subtitle"}"#,
        )
        .err()
        .unwrap()
        .code,
        ErrorCode::InvalidArgument
    );
    assert_eq!(
        PublicationMetadata::target_member_external_id("weft.local-import", "inbox/old.mp4", &[])
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument
    );
    let legacy_single_file = PublicationMetadata::from_file(
        "weft.local-import",
        "inbox/old.mp4",
        "old.mp4",
        &item_file,
        Some("inbox"),
    );
    assert_eq!(
        catalog
            .project_metadata(
                "weft.local-import",
                PublishedFile {
                    item_id: &file_id,
                    file: Some(&item_file),
                    ..PublishedFile::default()
                },
                &legacy_single_file,
            )
            .await
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument
    );

    // 2. Persisted LocalTargetMetadata UUID resolves identical identity across renames
    //    for exclusion hooks, reclamation authority, and live projection.
    let local_id = LocalMemberIdentity::new_v7(LocalPromotionEvidence {
        original_name: Some("old.mp4".into()),
        ..Default::default()
    })
    .unwrap();
    let target_meta = LocalTargetMetadata::new(local_id.clone())
        .unwrap()
        .with_companion(LocalCompanionRole::Subtitle);
    let target_bytes = target_meta.to_bytes().unwrap();

    let ext_before_rename = PublicationMetadata::target_member_external_id(
        "weft.local-import",
        "inbox/old.mp4",
        &target_bytes,
    )
    .unwrap()
    .unwrap();
    let ext_after_rename = PublicationMetadata::target_member_external_id(
        "weft.local-import",
        "archive/2026/renamed.mp4",
        &target_bytes,
    )
    .unwrap()
    .unwrap();
    assert_eq!(ext_before_rename, ext_after_rename);
    assert_eq!(
        ext_before_rename,
        PublicationMetadata::local_member_external_id(&local_id.member_uuid).unwrap()
    );

    let pub_v1 = PublicationMetadata::from_target(
        "weft.local-import",
        "inbox/old.mp4",
        "old.mp4",
        &item_file,
        Some("inbox"),
        &target_bytes,
    )
    .unwrap()
    .with_source_location(Some("local-root"), "inbox/old.mp4")
    .unwrap();
    catalog
        .project_metadata(
            "weft.local-import",
            PublishedFile {
                item_id: &file_id,
                file: Some(&item_file),
                first_published_at_ms: Some(1_760_000_000_000),
                ..PublishedFile::default()
            },
            &pub_v1,
        )
        .await
        .unwrap();

    let art_id = catalog
        .lookup(
            Some(ARTIFACT_TYPE.into()),
            ext_before_rename.clone(),
            String::new(),
            2,
        )
        .await
        .unwrap()
        .entries[0]
        .item
        .id
        .clone();
    let work_id = catalog
        .works_for_file(&file_id)
        .await
        .unwrap()
        .pop()
        .unwrap()
        .summary
        .id;
    let orig_file_claim =
        library.get(file_id.clone()).await.unwrap().properties[EXTERNAL_ID_PROPERTY].clone();
    let orig_loc_edge_id = child_edges(&library, &art_id, LOCATED_AT_RELATION).await[0]
        .id
        .clone();

    // Rename & re-import with the same persisted local UUID -> identical Artifact, Work & File!
    let pub_v2 = PublicationMetadata::from_target(
        "weft.local-import",
        "archive/2026/renamed.mp4",
        "renamed.mp4",
        &item_file,
        Some("archive"),
        &target_bytes,
    )
    .unwrap()
    .with_source_location_move(
        Some("local-root"),
        "archive/2026/renamed.mp4",
        Some("local-root"),
        "inbox/old.mp4",
        &orig_loc_edge_id,
    )
    .unwrap();
    catalog
        .project_metadata(
            "weft.local-import",
            PublishedFile {
                item_id: &file_id,
                file: Some(&item_file),
                first_published_at_ms: Some(1_760_000_000_000),
                ..PublishedFile::default()
            },
            &pub_v2,
        )
        .await
        .unwrap();

    let arts_after = catalog
        .lookup(
            Some(ARTIFACT_TYPE.into()),
            ext_after_rename,
            String::new(),
            5,
        )
        .await
        .unwrap();
    assert_eq!(arts_after.entries.len(), 1);
    assert_eq!(arts_after.entries[0].item.id, art_id);
    assert_eq!(
        library.get(art_id.clone()).await.unwrap().summary.title,
        "renamed.mp4"
    );
    let works_after = catalog.works_for_file(&file_id).await.unwrap();
    assert_eq!(works_after.len(), 1);
    assert_eq!(works_after[0].summary.id, work_id);
    assert_eq!(works_after[0].summary.title, "renamed.mp4");
    assert_eq!(
        library.get(file_id).await.unwrap().properties[EXTERNAL_ID_PROPERTY],
        orig_file_claim
    );

    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn promotion_variant_mapping_resolves_deterministically_and_claims_each_file_once() {
    let (dir, owner, library) = open_fixture("promotion-variant-mapping").await;
    let catalog = library.catalog();
    let bytes_4k = import_bytes(&owner, dir.path(), "4k.mp4", b"4k-stream-bytes").await;
    let bytes_hdr = import_bytes(&owner, dir.path(), "hdr.mp4", b"hdr-stream-bytes").await;

    let (file_4k, item_file_4k) =
        publish_raw_file(&library, &bytes_4k, "f-4k", "clip.mp4", "video/mp4").await;
    let (file_hdr, item_file_hdr) =
        publish_raw_file(&library, &bytes_hdr, "f-hdr", "clip-hdr.mp4", "video/mp4").await;

    let local_1 = LocalMemberIdentity::new_v7(LocalPromotionEvidence::default()).unwrap();
    let local_meta_1 =
        PublicationMetadata::from_local_member(local_1.clone(), "clip.mp4", &item_file_4k, None)
            .unwrap();
    catalog
        .project_metadata(
            "weft.local-import",
            PublishedFile {
                item_id: &file_4k,
                file: Some(&item_file_4k),
                ..PublishedFile::default()
            },
            &local_meta_1,
        )
        .await
        .unwrap();
    let local_art_1 = catalog
        .lookup(
            Some(ARTIFACT_TYPE.into()),
            local_1.external_id().unwrap(),
            String::new(),
            2,
        )
        .await
        .unwrap()
        .entries[0]
        .item
        .id
        .clone();

    // Target metadata promotes local "original" -> canonical "4k".
    let promo_4k_payload = json!({
        "work": {"external_id": {"namespace": "trove.gamma", "value": "post:900"}, "title": "Clip 900"},
        "media": {
            "external_id": {"namespace": "trove.gamma", "value": "post:900:video"},
            "name": "clip.mp4",
            "kind": "video",
            "mime": "video/mp4",
            "variant_key": "4k"
        }
    });
    let promo_4k_meta =
        PublicationMetadata::parse(&serde_json::to_vec(&promo_4k_payload).unwrap()).unwrap();

    // Pre-admission variant resolution predicts ONLY ["4k"], never ["original", "4k"].
    let resolved_pre = catalog
        .resolve_local_promotion_variants(&local_art_1, &promo_4k_meta)
        .await
        .unwrap();
    assert_eq!(resolved_pre.len(), 1);
    assert_eq!(resolved_pre[0].file_id, file_4k);
    assert_eq!(resolved_pre[0].source_variant_key, DEFAULT_VARIANT_KEY);
    assert_eq!(resolved_pre[0].target_variant_key, "4k");
    assert!(resolved_pre[0].is_primary);

    // Branch 2 promotion transfers the File claim ONCE to `4k` with zero `original` binding left.
    let ver = library.state().await.unwrap().applied_version;
    let outcome = catalog
        .promote_local_member(PromotionRequest {
            source_artifact_id: &local_art_1,
            provider: "trove.gamma",
            metadata: &promo_4k_meta,
            view: None,
            account_scope: None,
            target_deleted: false,
            expected_version: ver,
            retained_work_id: None,
            block_work_retirement: false,
            retained_source_bindings: BTreeSet::new(),
        })
        .await
        .unwrap();
    let PromotionOutcome::CreatedCanonical {
        artifact_id: canonical_art_id,
        created_binding_edge_ids,
        ..
    } = outcome
    else {
        panic!("expected CreatedCanonical, got {outcome:?}");
    };
    assert_eq!(created_binding_edge_ids.len(), 1);

    let reps_after_branch2 = child_edges(&library, &canonical_art_id, ARTIFACT_FILE_RELATION).await;
    assert_eq!(
        reps_after_branch2.len(),
        1,
        "must not leave dual original + 4k representation edges"
    );
    assert_eq!(reps_after_branch2[0].child, file_4k);
    assert_eq!(reps_after_branch2[0].properties[VARIANT_KEY], "4k");
    let canonical_member_ext = promo_4k_meta.member_external_id("trove.gamma").unwrap();
    assert_eq!(
        library.get(file_4k.clone()).await.unwrap().properties[EXTERNAL_ID_PROPERTY],
        identity::file_external_id(&canonical_member_ext, "4k")
            .unwrap()
            .key()
            .unwrap()
    );

    // Branch 3 promotion of a second local shell (`original` -> `hdr`) merges ONCE under `hdr`.
    let local_2 = LocalMemberIdentity::new_v7(LocalPromotionEvidence::default()).unwrap();
    let local_meta_2 = PublicationMetadata::from_local_member(
        local_2.clone(),
        "clip-hdr.mp4",
        &item_file_hdr,
        None,
    )
    .unwrap();
    catalog
        .project_metadata(
            "weft.local-import",
            PublishedFile {
                item_id: &file_hdr,
                file: Some(&item_file_hdr),
                ..PublishedFile::default()
            },
            &local_meta_2,
        )
        .await
        .unwrap();
    let local_art_2 = catalog
        .lookup(
            Some(ARTIFACT_TYPE.into()),
            local_2.external_id().unwrap(),
            String::new(),
            2,
        )
        .await
        .unwrap()
        .entries[0]
        .item
        .id
        .clone();

    let mut promo_hdr_payload = promo_4k_payload.clone();
    promo_hdr_payload["media"]["variant_key"] = json!("hdr");
    let promo_hdr_meta =
        PublicationMetadata::parse(&serde_json::to_vec(&promo_hdr_payload).unwrap()).unwrap();
    let resolved_hdr = catalog
        .resolve_local_promotion_variants(&local_art_2, &promo_hdr_meta)
        .await
        .unwrap();
    assert_eq!(resolved_hdr.len(), 1);
    assert_eq!(resolved_hdr[0].target_variant_key, "hdr");

    let ver = library.state().await.unwrap().applied_version;
    let merge_outcome = catalog
        .promote_local_member(PromotionRequest {
            source_artifact_id: &local_art_2,
            provider: "trove.gamma",
            metadata: &promo_hdr_meta,
            view: None,
            account_scope: None,
            target_deleted: false,
            expected_version: ver,
            retained_work_id: None,
            block_work_retirement: false,
            retained_source_bindings: BTreeSet::new(),
        })
        .await
        .unwrap();
    let PromotionOutcome::MergedIntoExisting {
        artifact_id: merged_art_id,
        added_variants,
        ..
    } = merge_outcome
    else {
        panic!("expected MergedIntoExisting, got {merge_outcome:?}");
    };
    assert_eq!(merged_art_id, canonical_art_id);
    assert_eq!(added_variants, vec!["hdr".to_owned()]);
    assert_eq!(
        library.get(file_hdr.clone()).await.unwrap().properties[EXTERNAL_ID_PROPERTY],
        identity::file_external_id(&canonical_member_ext, "hdr")
            .unwrap()
            .key()
            .unwrap()
    );
    let final_variants: BTreeSet<_> =
        child_edges(&library, &canonical_art_id, ARTIFACT_FILE_RELATION)
            .await
            .into_iter()
            .map(|edge| edge.properties[VARIANT_KEY].as_str().unwrap().to_owned())
            .collect();
    assert_eq!(final_variants, ["4k".to_owned(), "hdr".to_owned()].into());

    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn explicit_move_replay_after_reobserving_old_path_preserves_both_bindings() {
    let (dir, owner, library) = open_fixture("explicit-move-replay").await;
    let catalog = library.catalog();
    let bytes = import_bytes(&owner, dir.path(), "move.mp4", b"move replay bytes").await;
    let (file_id, item_file) =
        publish_raw_file(&library, &bytes, "f-move", "clip.mp4", "video/mp4").await;

    let make_meta = |path: &str| {
        let payload = json!({
            "work": {"external_id": {"namespace": "trove.cloud", "value": "w:move"}, "title": "Move"},
            "media": {
                "external_id": {"namespace": "trove.cloud", "value": "m:move"},
                "name": "clip.mp4",
                "kind": "video",
                "mime": "video/mp4",
                "source_rel_path": path,
                "ext": {"root_folder_id": "drive-root"}
            }
        });
        PublicationMetadata::parse(&serde_json::to_vec(&payload).unwrap()).unwrap()
    };

    // Empty prior_binding_edge_id is rejected upfront.
    assert_eq!(
        make_meta("b/clip.mp4")
            .with_source_location_move(
                Some("drive-root"),
                "b/clip.mp4",
                Some("drive-root"),
                "a/clip.mp4",
                "",
            )
            .err()
            .unwrap()
            .code,
        ErrorCode::InvalidArgument
    );

    // 1. Observe initial path A -> capture prior binding edge ID `edge_a1`.
    let meta_a = make_meta("a/clip.mp4");
    catalog
        .project_metadata(
            "trove.cloud",
            PublishedFile {
                item_id: &file_id,
                file: Some(&item_file),
                ..PublishedFile::default()
            },
            &meta_a,
        )
        .await
        .unwrap();
    let art_id = catalog
        .lookup(
            Some(ARTIFACT_TYPE.into()),
            meta_a.member_external_id("trove.cloud").unwrap(),
            String::new(),
            2,
        )
        .await
        .unwrap()
        .entries[0]
        .item
        .id
        .clone();
    let edge_a1 = child_edges(&library, &art_id, LOCATED_AT_RELATION).await[0]
        .id
        .clone();

    // 2. Apply explicit move A -> B referencing `edge_a1`.
    let move_a_to_b = make_meta("b/clip.mp4")
        .with_source_location_move(
            Some("drive-root"),
            "b/clip.mp4",
            Some("drive-root"),
            "a/clip.mp4",
            &edge_a1,
        )
        .unwrap();
    catalog
        .project_metadata(
            "trove.cloud",
            PublishedFile {
                item_id: &file_id,
                file: Some(&item_file),
                ..PublishedFile::default()
            },
            &move_a_to_b,
        )
        .await
        .unwrap();
    let after_move = child_edges(&library, &art_id, LOCATED_AT_RELATION).await;
    assert_eq!(after_move.len(), 1);
    assert_eq!(
        after_move[0].properties[MOVED_FROM_BINDINGS_PROPERTY],
        json!([edge_a1])
    );

    // 3. Observe a NEW copy of the same member at path A (coexistence with B).
    catalog
        .project_metadata(
            "trove.cloud",
            PublishedFile {
                item_id: &file_id,
                file: Some(&item_file),
                ..PublishedFile::default()
            },
            &meta_a,
        )
        .await
        .unwrap();
    let after_reobserve = child_edges(&library, &art_id, LOCATED_AT_RELATION).await;
    assert_eq!(after_reobserve.len(), 2);
    let edge_ids_before_replay: BTreeSet<String> =
        after_reobserve.iter().map(|e| e.id.clone()).collect();
    assert!(
        !edge_ids_before_replay.contains(&edge_a1),
        "newly observed A binding must have a distinct edge ID from retired edge_a1"
    );

    // 4. Replay the original move A -> B (`edge_a1`): MUST preserve BOTH exact existing
    //    bindings (new A and B), never unlinking new A!
    catalog
        .project_metadata(
            "trove.cloud",
            PublishedFile {
                item_id: &file_id,
                file: Some(&item_file),
                ..PublishedFile::default()
            },
            &move_a_to_b,
        )
        .await
        .unwrap();
    let final_edges = child_edges(&library, &art_id, LOCATED_AT_RELATION).await;
    let final_edge_ids: BTreeSet<String> = final_edges.iter().map(|e| e.id.clone()).collect();
    assert_eq!(
        final_edge_ids, edge_ids_before_replay,
        "replaying already-applied move must not unlink or replace the newly observed A binding"
    );
    let version_after_replay = library.state().await.unwrap().applied_version;
    catalog
        .project_metadata(
            "trove.cloud",
            PublishedFile {
                item_id: &file_id,
                file: Some(&item_file),
                ..PublishedFile::default()
            },
            &move_a_to_b,
        )
        .await
        .unwrap();
    assert_eq!(
        library.state().await.unwrap().applied_version,
        version_after_replay
    );
    let mut final_paths = BTreeSet::new();
    for edge in final_edges {
        let loc = library.get(edge.child).await.unwrap();
        final_paths.insert(loc.properties[SOURCE_REL_PATH].as_str().unwrap().to_owned());
    }
    assert_eq!(
        final_paths,
        ["a/clip.mp4".to_owned(), "b/clip.mp4".to_owned()].into()
    );

    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn nested_path_fields_and_live_body_format_updates_enforce_privacy_guard() {
    let (dir, owner, library) = open_fixture("path-and-body-format-guard").await;
    let catalog = library.catalog();
    let bytes = import_bytes(&owner, dir.path(), "clean.mp4", b"clean bytes").await;
    let (file_id, item_file) =
        publish_raw_file(&library, &bytes, "f-clean", "clean.mp4", "video/mp4").await;

    // 1. Nested path fields inside `ext` MUST reject absolute paths and URLs/tokens while
    //    allowing valid relative paths like "subdir/page_001.jpg".
    for bad_path in [
        "/Users/secret/file.jpg",
        "https://cdn.example.org/a?token=secret",
        "../secret/file.jpg",
    ] {
        let bad_payload = json!({
            "work": {
                "external_id": {"namespace": "trove.alpha", "value": "post:path-bad"},
                "title": "Bad Path",
                "ext": {"nested": {"source_rel_path": bad_path}}
            },
            "media": {
                "external_id": {"namespace": "trove.alpha", "value": "post:path-bad:m"},
                "name": "clean.mp4",
                "kind": "video",
                "mime": "video/mp4"
            }
        });
        assert_eq!(
            PublicationMetadata::parse(&serde_json::to_vec(&bad_payload).unwrap())
                .err()
                .unwrap()
                .code,
            ErrorCode::InvalidArgument,
            "expected nested source_rel_path={bad_path:?} to be rejected"
        );
    }

    let long_body = format!("Clean markdown body. {}", "paragraph ".repeat(260));
    let clean_payload = json!({
        "work": {
            "external_id": {"namespace": "trove.alpha", "value": "post:path-ok"},
            "title": "Clean Work",
            "body": long_body,
            "body_format": "markdown",
            "ext": {"nested": {"source_rel_path": "subdir/page_001.jpg"}}
        },
        "media": {
            "external_id": {"namespace": "trove.alpha", "value": "post:path-ok:m"},
            "name": "clean.mp4",
            "kind": "video",
            "mime": "video/mp4"
        }
    });
    let clean_meta =
        PublicationMetadata::parse(&serde_json::to_vec(&clean_payload).unwrap()).unwrap();
    catalog
        .project_metadata(
            "trove.alpha",
            PublishedFile {
                item_id: &file_id,
                file: Some(&item_file),
                ..PublishedFile::default()
            },
            &clean_meta,
        )
        .await
        .unwrap();

    let work_id = catalog
        .lookup(
            Some(WORK_TYPE.into()),
            ExternalId {
                namespace: "trove.alpha".into(),
                value: "post:path-ok".into(),
            },
            String::new(),
            2,
        )
        .await
        .unwrap()
        .entries[0]
        .item
        .id
        .clone();
    let state_before = library.state().await.unwrap();

    // 2. Attempting to update an existing Work with a credential-bearing URL in `body_format`
    //    MUST fail closed across both metadata parsing and `upsert_work_body`.
    let mut bad_update = clean_payload.clone();
    bad_update["work"]["body_format"] = json!("http://u:p@example.org");
    assert_eq!(
        PublicationMetadata::parse(&serde_json::to_vec(&bad_update).unwrap())
            .err()
            .unwrap()
            .code,
        ErrorCode::InvalidArgument
    );
    assert_eq!(
        catalog
            .upsert_work_body(&work_id, &long_body, Some("http://u:p@example.org"))
            .await
            .unwrap_err()
            .code,
        ErrorCode::InvalidArgument
    );
    assert_eq!(library.state().await.unwrap(), state_before);
    assert_eq!(
        library.get(work_id).await.unwrap().properties[BODY_FORMAT_PROPERTY],
        "markdown"
    );

    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn schema_v4_initialize_fails_closed_on_v3_workspace_without_partial_writes() {
    let dir = tempdir().unwrap();
    let db = format!("sqlite:{}", dir.path().join("v3-reject.sqlite").display());
    let owner = Owner::open(&db).await.unwrap();
    let library = Library::local(owner.clone(), "v3-workspace");

    // Seed an older v3 schema (carrying retired `trove:file` and `trove:related_to`
    // relations and untyped `trove:representation` target).
    let mut v3 = weft_core::items::schema::SchemaSet::new("trove:catalog:schema:v3");
    for name in [
        CATALOG_TYPE,
        PERSON_TYPE,
        PUBLIC_IDENTITY_TYPE,
        AUTHOR_TYPE,
        COLLECTION_TYPE,
        WORK_TYPE,
        WORK_BODY_TYPE,
        ARTIFACT_TYPE,
        FILE_TYPE,
        SOURCE_LOCATION_TYPE,
        TAG_TYPE,
    ] {
        v3.item_type(name);
    }
    v3.relation(
        WORK_FILE_RELATION,
        &[WORK_TYPE],
        &[],
        weft_core::items::ItemSchemaCardinality::Many,
    );
    v3.relation(
        "trove:related_to",
        &[WORK_TYPE],
        &[WORK_TYPE],
        weft_core::items::ItemSchemaCardinality::Many,
    );
    v3.relation(
        ARTIFACT_FILE_RELATION,
        &[ARTIFACT_TYPE],
        &[],
        weft_core::items::ItemSchemaCardinality::Many,
    );
    library
        .apply(
            "trove:catalog:schema:v3".into(),
            None,
            v3.mutations().unwrap(),
        )
        .await
        .unwrap();

    let state_before = library.state().await.unwrap();
    let err = library.catalog().initialize().await.unwrap_err();
    assert_eq!(err.code, ErrorCode::FailedPrecondition);
    assert_eq!(
        library.state().await.unwrap(),
        state_before,
        "failing v4 initialize on a v3 catalog must leave zero partial writes"
    );

    drop(library);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn subscription_binding_rejects_legacy_missing_publication_provider_and_binds_canonical() {
    let (_dir, owner, library) = open_fixture("subscription-strict-provider").await;
    let catalog = library.catalog();

    let legacy_ext = ExternalId {
        namespace: "trove.alpha".into(),
        value: "creator:legacy".into(),
    };
    let canonical_ext = ExternalId {
        namespace: "trove.alpha".into(),
        value: "creator:canonical".into(),
    };

    let legacy_id = catalog
        .create(
            "seed-legacy-author".into(),
            Record {
                type_id: PUBLIC_IDENTITY_TYPE.into(),
                title: "Legacy Author".into(),
                external_id: Some(legacy_ext.clone()),
                properties: [(SOURCE_PROVIDER.into(), "alpha".into())].into(),
            },
        )
        .await
        .unwrap()
        .created_items["record"]
        .clone();
    let canonical_id = catalog
        .create(
            "seed-canonical-author".into(),
            Record {
                type_id: PUBLIC_IDENTITY_TYPE.into(),
                title: "Canonical Author".into(),
                external_id: Some(canonical_ext.clone()),
                properties: [
                    (SOURCE_PROVIDER.into(), "alpha".into()),
                    (PUBLICATION_PROVIDER.into(), "trove.alpha".into()),
                ]
                .into(),
            },
        )
        .await
        .unwrap()
        .created_items["record"]
        .clone();

    let make_draft = |ext: ExternalId| SubscriptionDraft {
        kind: SubscriptionKind::PublicIdentity,
        title: "Creator".into(),
        external_id: ext,
        source_provider: "trove.alpha".into(),
        config: SubscriptionConfig {
            enabled: true,
            interval_secs: 3600,
            manual_only: false,
            filters: SubscriptionFilters::default(),
            route_policy: SubscriptionRoute::Direct,
            execution_node_id: "node-a".into(),
            parent_item_id: None,
            account_ref: None,
            initial_window: None,
        },
    };

    // Legacy record missing `trove:publication_provider` fails closed without backfilling!
    let state_before_legacy = library.state().await.unwrap();
    assert_eq!(
        catalog
            .ensure_subscription("bind-legacy".into(), make_draft(legacy_ext))
            .await
            .unwrap_err()
            .code,
        ErrorCode::FailedPrecondition
    );
    assert_eq!(library.state().await.unwrap(), state_before_legacy);
    let legacy_item = library.get(legacy_id).await.unwrap();
    assert!(!legacy_item.properties.contains_key(PUBLICATION_PROVIDER));
    assert!(
        !legacy_item
            .summary
            .types
            .iter()
            .any(|t| t == SUBSCRIPTION_TYPE)
    );

    // Current-format record with canonical `trove:publication_provider = "trove.alpha"` binds cleanly.
    let bound = catalog
        .ensure_subscription("bind-canonical".into(), make_draft(canonical_ext))
        .await
        .unwrap();
    assert_eq!(bound.item_id, canonical_id);
    let canonical_item = library.get(canonical_id).await.unwrap();
    assert_eq!(canonical_item.properties[SOURCE_PROVIDER], "alpha");
    assert_eq!(
        canonical_item.properties[PUBLICATION_PROVIDER],
        "trove.alpha"
    );
    assert!(
        canonical_item
            .summary
            .types
            .iter()
            .any(|t| t == SUBSCRIPTION_TYPE)
    );

    drop(library);
    owner.close().await.unwrap();
}
