//! Synthetic metadata contracts; no ZIP contents or provider processes are used.
use super::*;
use crate::{
    Args, Command, Resources, execute, metadata,
    source::FileOrigin,
    tests::{Fixture, close_source, connect, insert},
};
use clap::Parser;
use serde_json::json;
use trove_core::library::catalog::{
    self, ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, FILE_TYPE, WORK_ARTIFACT_RELATION,
    facts::PAGE_ORDINAL,
};
use weft_core::items::{
    ItemContentKind, ItemFile, ItemPeerVersion, ItemProperties, ItemQuery, ItemQueryScope,
};
use weft_storage::sea_orm::{
    ConnectionTrait,
    sea_query::{Alias, Expr, ExprTrait, Query},
};

fn origin(id: i64, path: &str, primary: bool) -> FileOrigin {
    FileOrigin {
        file_id: id,
        path: path.into(),
        size: 1,
        primary,
        zip_file_id: None,
        folder_zip_file_id: None,
        duration: None,
        format: None,
        md5: None,
        oshash: None,
    }
}

fn gallery(title: Option<&str>) -> Record {
    Record {
        entity: Entity::Gallery,
        id: 7,
        title: title.map(str::to_owned),
        rating: Some(80),
        files: vec![origin(1, "/data/[Author] Complete.title.ZIP", true)],
    }
}

#[test]
fn source_title_is_preserved_exactly_and_other_entities_keep_raw_titles() {
    let mut record = gallery(Some("  Original Stash title\n"));
    record.files.clear(); // A source title never depends on archive availability.
    assert_eq!(resolved_title(&record).unwrap(), "  Original Stash title\n");
    assert_eq!(record.key(), "galleries:7");
    for entity in [Entity::Scene, Entity::Image] {
        record.entity = entity;
        for title in [None, Some(""), Some(" \t"), Some("Source title")] {
            record.title = title.map(str::to_owned);
            assert_eq!(resolved_title(&record).unwrap(), title.unwrap_or_default());
        }
    }
}

#[test]
fn blank_gallery_title_uses_the_full_unique_primary_zip_stem() {
    for title in [None, Some(""), Some(" \t\n")] {
        let mut record = gallery(title);
        record.files = vec![
            origin(1, "/data/lowest-id.zip", false),
            origin(2, "/data/[Author] Complete.title .ZiP", true),
            origin(3, "/data/another.zip", false),
        ];
        assert_eq!(resolved_title(&record).unwrap(), "[Author] Complete.title ");
        assert_eq!(record.key(), "galleries:7");
        record.files.reverse();
        assert_eq!(resolved_title(&record).unwrap(), "[Author] Complete.title ");
    }
}

#[test]
fn missing_ambiguous_nested_or_invalid_primary_zip_is_rejected_anonymously() {
    let mut record = gallery(None);
    record.files[0].primary = false;
    assert_eq!(
        resolved_title(&record),
        Err(Failure("gallery_title_primary_missing"))
    );
    record.files.clear();
    assert_eq!(
        resolved_title(&record),
        Err(Failure("gallery_title_primary_missing"))
    );
    record.files = vec![
        origin(1, "/data/one.zip", true),
        origin(2, "/data/two.zip", true),
    ];
    assert_eq!(
        resolved_title(&record),
        Err(Failure("gallery_title_primary_ambiguous"))
    );
    for path in [
        "/data/one.rar",
        "/data/.zip",
        "/data/nul\0.zip",
        "/data/no-extension",
    ] {
        record.files = vec![origin(1, path, true)];
        assert_eq!(
            resolved_title(&record),
            Err(Failure("gallery_title_primary_not_zip"))
        );
    }
    for (zip, folder_zip) in [(Some(9), None), (None, Some(9)), (Some(9), Some(9))] {
        record.files = vec![origin(1, "/data/nested.zip", true)];
        record.files[0].zip_file_id = zip;
        record.files[0].folder_zip_file_id = folder_zip;
        assert_eq!(
            resolved_title(&record),
            Err(Failure("gallery_title_primary_not_zip"))
        );
    }
    for stem in [" \t".to_owned(), "界".repeat(MAX_ITEM_TITLE_BYTES / 3 + 1)] {
        record.files = vec![origin(1, &format!("/data/{stem}.zip"), true)];
        assert_eq!(
            resolved_title(&record),
            Err(Failure("gallery_title_stem_invalid"))
        );
    }
    record.files = vec![origin(
        1,
        &format!("/data/{}.zip", "a".repeat(MAX_ITEM_TITLE_BYTES)),
        true,
    )];
    assert_eq!(resolved_title(&record).unwrap().len(), MAX_ITEM_TITLE_BYTES);
    for title in [
        "bad\0title".to_owned(),
        "界".repeat(MAX_ITEM_TITLE_BYTES / 3 + 1),
    ] {
        record.title = Some(title);
        assert_eq!(
            resolved_title(&record),
            Err(Failure("source_title_capacity"))
        );
    }
}

#[test]
fn title_command_identity_binds_the_exact_payload_and_expected_version() {
    let space = ItemSpaceKey {
        app_id: "trove".into(),
        workspace_id: "synthetic".into(),
    };
    let version = Some(vec![ItemPeerVersion {
        peer_id: 1,
        counter: 1,
    }]);
    let mutations = vec![ItemMutation::SetTitle {
        item: ItemRef::Id("synthetic-work".into()),
        title: "Private synthetic title".into(),
    }];
    let id = command_id("snapshot", &space, &version, &mutations).unwrap();
    assert_eq!(
        id,
        command_id("snapshot", &space, &version, &mutations).unwrap()
    );
    assert!(!id.contains("Private"));
    for different in [
        None,
        Some(vec![ItemPeerVersion {
            peer_id: 1,
            counter: 2,
        }]),
    ] {
        assert_ne!(
            id,
            command_id("snapshot", &space, &different, &mutations).unwrap()
        );
    }
    for (item, title) in [
        ("synthetic-work", "Different title"),
        ("different-work", "Private synthetic title"),
    ] {
        let changed = vec![ItemMutation::SetTitle {
            item: ItemRef::Id(item.into()),
            title: title.into(),
        }];
        assert_ne!(
            id,
            command_id("snapshot", &space, &version, &changed).unwrap()
        );
    }
    assert_ne!(
        id,
        command_id("other-snapshot", &space, &version, &mutations).unwrap()
    );
    let other_space = ItemSpaceKey {
        workspace_id: "other-workspace".into(),
        ..space
    };
    assert_ne!(
        id,
        command_id("snapshot", &other_space, &version, &mutations).unwrap()
    );
}

async fn title_fixture() -> Fixture {
    let fixture = Fixture::new(2).await;
    let connection = connect(&fixture.snapshot).await;
    for (id, title) in [(2_i64, None), (3, Some(" \t"))] {
        connection
            .execute(
                &Query::update()
                    .table(Alias::new("galleries"))
                    .value(Alias::new("title"), title)
                    .and_where(Expr::col(Alias::new("id")).eq(id))
                    .to_owned(),
            )
            .await
            .unwrap();
    }
    for (id, gallery, name, primary) in [
        (20_i64, 2_i64, "Ignored alternate.zip", false),
        (21, 2, "[Author] Complete.title.ZIP", true),
        (22, 2, "Another alternate.zip", false),
        (23, 3, "Second complete title.zip", true),
    ] {
        insert(
            &connection,
            "files",
            &[
                ("id", id.into()),
                ("basename", name.into()),
                ("parent_folder_id", 1_i64.into()),
                ("size", 1_i64.into()),
            ],
        )
        .await;
        insert(
            &connection,
            "galleries_files",
            &[
                ("gallery_id", gallery.into()),
                ("file_id", id.into()),
                ("primary", primary.into()),
            ],
        )
        .await;
    }
    connection.close().await.unwrap();
    fixture
}

// Seed the original, immutable raw Create receipts without the final title step.
// Replaying import after repair must accept these exact command IDs and payloads.
async fn seed_raw(source: &Source, library: &Library) {
    check_receipt(&library.catalog().initialize().await.unwrap()).unwrap();
    check_receipt(
        &library
            .apply(
                format!("{}:properties", metadata::FORMAT),
                None,
                metadata::schema().unwrap(),
            )
            .await
            .unwrap(),
    )
    .unwrap();
    for entity in Entity::ALL {
        let records = source.page(entity, 0, IMPORT_PAGE).await.unwrap();
        assert!(!records.is_empty());
        let mutations = records
            .iter()
            .map(|record| {
                let mutation = metadata::mutation(source, record).unwrap();
                let ItemMutation::Create { title, .. } = &mutation else {
                    panic!("source Create required");
                };
                assert_eq!(title, &record.title.clone().unwrap_or_default());
                mutation
            })
            .collect();
        check_receipt(
            &library
                .apply(
                    format!(
                        "{}:{}:{}:{}",
                        metadata::FORMAT,
                        source.snapshot(),
                        entity.table(),
                        records[0].id
                    ),
                    None,
                    mutations,
                )
                .await
                .unwrap(),
        )
        .unwrap();
    }
}

async fn gallery_items(source: &Source, library: &Library) -> BTreeMap<String, Item> {
    let mut items = BTreeMap::new();
    for record in source.page(Entity::Gallery, 0, IMPORT_PAGE).await.unwrap() {
        let found = library
            .catalog()
            .lookup(
                Some(WORK_TYPE.into()),
                external(source, &record),
                String::new(),
                2,
            )
            .await
            .unwrap();
        assert_eq!(found.entries.len(), 1);
        assert!(!found.has_more);
        items.insert(
            record.key(),
            library.get(found.entries[0].item.id.clone()).await.unwrap(),
        );
    }
    items
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fresh_import_finishes_titles_and_replays_the_same_raw_create_receipts() {
    let fixture = title_fixture().await;
    let source = fixture.source().await;
    let (host, marker) = metadata::open_target(&fixture.root, &source, true)
        .await
        .unwrap();
    let library = Library::local(host.files().owner(), marker.workspace);
    let first = metadata::import(&source, &library).await.unwrap();
    assert_eq!(first.created, 9);
    assert_eq!((first.titles.updated, first.titles.zip_titles), (2, 2));
    assert!(first.titles.non_title_metadata_unchanged);
    let state = library.state().await.unwrap();
    let audit = metadata::audit(&source, &library, &host.files().owner())
        .await
        .unwrap();
    let repeated = metadata::import(&source, &library).await.unwrap();
    assert_eq!((repeated.created, repeated.reused), (0, 9));
    assert_eq!(
        (repeated.titles.updated, repeated.titles.already_desired),
        (0, 2)
    );
    assert_eq!(repeated.titles.commands, 0);
    assert_eq!(state, library.state().await.unwrap());
    assert!(
        audit.report
            == metadata::audit(&source, &library, &host.files().owner())
                .await
                .unwrap()
                .report
    );
    drop(library);
    host.close().await.unwrap();
    close_source(source).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn explicit_title_repair_precedes_audit_preserves_metadata_and_reopens_idempotently() {
    let fixture = title_fixture().await;
    let source_bytes = std::fs::read(&fixture.snapshot).unwrap();
    let source = fixture.source().await;
    let (host, marker) = metadata::open_target(&fixture.root, &source, true)
        .await
        .unwrap();
    let library = Library::local(host.files().owner(), marker.workspace.clone());
    seed_raw(&source, &library).await;
    let before = gallery_items(&source, &library).await;
    let gallery_id = before["galleries:2"].summary.id.clone();
    let artifact = catalog::record_mutation(
        "page-artifact".into(),
        catalog::Record {
            type_id: ARTIFACT_TYPE.into(),
            title: "page-0001.jpg".into(),
            external_id: None,
            properties: ItemProperties::new(),
        },
    )
    .unwrap();
    let file = ItemMutation::Create {
        temp_id: "page-file".into(),
        kind: ItemContentKind::File,
        types: vec![FILE_TYPE.into()],
        title: "page-0001.jpg".into(),
        properties: ItemProperties::new(),
        file: Some(ItemFile {
            hash: "ab".repeat(32),
            size: 1,
            media_type: "image/jpeg".into(),
        }),
    };
    let work_link = catalog::assertion_mutation(
        "page-artifact-link".into(),
        WORK_ARTIFACT_RELATION.into(),
        ItemRef::Id(gallery_id.clone()),
        ItemRef::Temp("page-artifact".into()),
        catalog::Assertion {
            source: "synthetic".into(),
            confirmed: true,
            role: None,
            properties: [(PAGE_ORDINAL.into(), json!(1))].into(),
        },
    )
    .unwrap();
    let rep_link = catalog::assertion_mutation(
        "page-rep-link".into(),
        ARTIFACT_FILE_RELATION.into(),
        ItemRef::Temp("page-artifact".into()),
        ItemRef::Temp("page-file".into()),
        catalog::Assertion {
            source: "synthetic".into(),
            confirmed: true,
            role: None,
            properties: [(PAGE_ORDINAL.into(), json!(1))].into(),
        },
    )
    .unwrap();
    let page_receipt = library
        .apply(
            "synthetic-page".into(),
            None,
            vec![artifact, file, work_link, rep_link],
        )
        .await
        .unwrap();
    check_receipt(&page_receipt).unwrap();
    let artifact_id = page_receipt.created_items["page-artifact"].clone();
    let query = ItemQuery {
        scope: ItemQueryScope::Children {
            parent: gallery_id,
            relation: WORK_ARTIFACT_RELATION.into(),
        },
        predicate: Default::default(),
        order: Vec::new(),
    };
    let rep_query = ItemQuery {
        scope: ItemQueryScope::Children {
            parent: artifact_id,
            relation: ARTIFACT_FILE_RELATION.into(),
        },
        predicate: Default::default(),
        order: Vec::new(),
    };
    let edge_before = library
        .query(query.clone(), String::new(), 128)
        .await
        .unwrap()
        .entries[0]
        .edge
        .clone();
    let rep_edge_before = library
        .query(rep_query.clone(), String::new(), 128)
        .await
        .unwrap()
        .entries[0]
        .edge
        .clone();
    assert!(edge_before.is_some());
    assert!(rep_edge_before.is_some());
    assert_eq!(
        metadata::audit(&source, &library, &host.files().owner())
            .await
            .err(),
        Some(Failure("audit_metadata_mismatch"))
    );
    let state_before = library.state().await.unwrap();
    let expected_version = Some(state_before.applied_version.clone());
    let changes = source
        .page(Entity::Gallery, 0, IMPORT_PAGE)
        .await
        .unwrap()
        .iter()
        .map(|record| ItemMutation::SetTitle {
            item: ItemRef::Id(before[&record.key()].summary.id.clone()),
            title: resolved_title(record).unwrap(),
        })
        .collect::<Vec<_>>();
    let repair_command = command_id(
        source.snapshot(),
        &library.space(),
        &expected_version,
        &changes,
    )
    .unwrap();
    drop(library);
    host.close().await.unwrap();
    drop(host);
    close_source(source).await;

    let args = Args {
        command: Command::RepairTitles,
        source: Some(fixture.snapshot.clone()),
        data_root: Some(fixture.root.clone()),
    };
    let mut resources = Resources::default();
    let report = execute(&args, &mut resources).await.unwrap();
    assert_eq!(report["titles"]["updated"], json!(2));
    assert_eq!(report["titles"]["commands"], json!(1));
    assert_eq!(report["titles"]["galleries"], json!(2));
    assert_eq!(
        report["titles"]["non_title_metadata_unchanged"],
        json!(true)
    );
    assert_ne!(
        report["titles"]["gallery_metadata_before_sha256"],
        report["titles"]["gallery_metadata_after_sha256"]
    );
    assert_eq!(report["audit"]["works"], json!(9));
    assert!(report["import"].is_null());
    let serialized = serde_json::to_string(&report).unwrap();
    for private in ["[Author]", "Second complete title", "galleries:2"] {
        assert!(!serialized.contains(private));
    }
    for outcome in resources.close().await.values() {
        assert!(outcome.ok);
    }

    let source = fixture.source().await;
    let (host, _) = metadata::open_target(&fixture.root, &source, false)
        .await
        .unwrap();
    let library = Library::local(host.files().owner(), marker.workspace);
    let state = library.state().await.unwrap();
    assert_eq!(
        (state.item_count, state.edge_count),
        (state_before.item_count, state_before.edge_count)
    );
    let after = gallery_items(&source, &library).await;
    assert_eq!(
        after["galleries:2"].summary.title,
        "[Author] Complete.title"
    );
    assert_eq!(after["galleries:3"].summary.title, "Second complete title");
    assert_eq!(without_titles(before), without_titles(after));
    assert_eq!(
        edge_before,
        library
            .query(query, String::new(), 128)
            .await
            .unwrap()
            .entries[0]
            .edge
    );
    assert_eq!(
        rep_edge_before,
        library
            .query(rep_query, String::new(), 128)
            .await
            .unwrap()
            .entries[0]
            .edge
    );
    let duplicate = library
        .apply(repair_command, expected_version, changes)
        .await
        .unwrap();
    check_receipt(&duplicate).unwrap();
    assert!(duplicate.receipt.duplicate);
    assert_eq!(duplicate.state, state);
    let repeat = repair_titles(&source, &library).await.unwrap();
    assert_eq!(
        (repeat.updated, repeat.already_desired, repeat.commands),
        (0, 2, 0)
    );
    assert_eq!(state, library.state().await.unwrap());
    assert_eq!(metadata::import(&source, &library).await.unwrap().reused, 9);
    let audit = metadata::audit(&source, &library, &host.files().owner())
        .await
        .unwrap();
    assert_eq!(
        report["audit"]["metadata_sha256"],
        json!(audit.report.metadata_sha256)
    );
    assert_eq!(state, library.state().await.unwrap());
    drop(library);
    host.close().await.unwrap();
    close_source(source).await;
    assert_eq!(source_bytes, std::fs::read(&fixture.snapshot).unwrap());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn user_nonblank_title_conflict_is_detected_before_any_title_write() {
    let fixture = title_fixture().await;
    let source = fixture.source().await;
    let (host, marker) = metadata::open_target(&fixture.root, &source, true)
        .await
        .unwrap();
    let library = Library::local(host.files().owner(), marker.workspace);
    seed_raw(&source, &library).await;
    let items = gallery_items(&source, &library).await;
    library
        .apply(
            "user-title".into(),
            None,
            vec![ItemMutation::SetTitle {
                item: ItemRef::Id(items["galleries:3"].summary.id.clone()),
                title: " User's title ".into(),
            }],
        )
        .await
        .unwrap();
    let before = gallery_items(&source, &library).await;
    let state = library.state().await.unwrap();
    assert_eq!(
        repair_titles(&source, &library).await.err(),
        Some(Failure("title_nonempty_conflict"))
    );
    assert_eq!(before, gallery_items(&source, &library).await);
    assert_eq!(state, library.state().await.unwrap());
    drop(library);
    host.close().await.unwrap();
    close_source(source).await;
}

#[tokio::test]
async fn repair_titles_parses_and_requires_an_existing_fingerprint_bound_target() {
    let fixture = title_fixture().await;
    let args = Args::try_parse_from([
        "stash_import",
        "repair-titles",
        "--source",
        fixture.snapshot.to_str().unwrap(),
        "--data-root",
        fixture.root.to_str().unwrap(),
    ])
    .unwrap();
    assert!(matches!(args.command, Command::RepairTitles));
    let mut resources = Resources::default();
    assert_eq!(
        execute(&args, &mut resources).await.err(),
        Some(Failure("target_missing"))
    );
    assert!(!fixture.root.exists());
    for outcome in resources.close().await.values() {
        assert!(outcome.ok);
    }
    let source = fixture.source().await;
    let (host, _) = metadata::open_target(&fixture.root, &source, true)
        .await
        .unwrap();
    host.close().await.unwrap();
    close_source(source).await;
    let marker_path = fixture.root.join("stash-import.json");
    let mut marker: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&marker_path).unwrap()).unwrap();
    marker["snapshot_sha256"] = json!("0".repeat(64));
    std::fs::write(marker_path, serde_json::to_vec(&marker).unwrap()).unwrap();
    let mut resources = Resources::default();
    assert_eq!(
        execute(&args, &mut resources).await.err(),
        Some(Failure("source_binding_mismatch"))
    );
    assert!(resources.host.is_none());
    for outcome in resources.close().await.values() {
        assert!(outcome.ok);
    }
}
