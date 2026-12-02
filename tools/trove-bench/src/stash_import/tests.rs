//! Real SQLite/Library contracts with synthetic data only.
use super::*;

use source::{Entity, FileOrigin, Record, Source};
use std::{fs, path::Path};
use trove_core::library::catalog::{
    WORK_TYPE,
    facts::{MEDIA_KIND, SOURCE_KEY},
};
use weft_core::items::*;
use weft_storage::sea_orm::{
    ConnectOptions, ConnectionTrait, Database, DatabaseConnection,
    sea_query::{Alias, ColumnDef, Expr, ExprTrait, Query, Table},
};
type Cell = weft_storage::sea_orm::Value;

fn assert_import_job_budget(host: &TroveHost) {
    assert_eq!(target::JOB_BUDGET, 8192);
    assert_eq!(
        host.management().store.job_budget().max_jobs(),
        target::JOB_BUDGET
    );
    assert_eq!(
        host.files().ingest().jobs().job_budget().max_jobs(),
        target::JOB_BUDGET
    );
}

#[test]
fn global_source_parses_before_and_after_the_subcommand() {
    for arguments in [
        vec![
            "stash_import",
            "inspect",
            "--source",
            "/synthetic/offline.sqlite",
        ],
        vec![
            "stash_import",
            "--source",
            "/synthetic/offline.sqlite",
            "inspect",
        ],
    ] {
        let args = Args::try_parse_from(arguments).unwrap();
        assert!(matches!(args.command, Command::Inspect));
        assert_eq!(
            args.source.as_deref(),
            Some(Path::new("/synthetic/offline.sqlite"))
        );
        assert!(args.data_root.is_none());
    }
    let args = Args::try_parse_from([
        "stash_import",
        "benchmark",
        "--source",
        "/synthetic/offline.sqlite",
        "--data-root",
        "/synthetic/target",
        "--samples",
        "1",
        "--warmup",
        "0",
    ])
    .unwrap();
    assert!(matches!(
        args.command,
        Command::Benchmark {
            seed: 26_819_649,
            page_size: 40,
            samples: 1,
            warmup: 0,
            expect_video_members: None,
        }
    ));
    assert_eq!(
        args.source.as_deref(),
        Some(Path::new("/synthetic/offline.sqlite"))
    );
    assert_eq!(
        args.data_root.as_deref(),
        Some(Path::new("/synthetic/target"))
    );
}

#[tokio::test]
async fn omitted_source_is_rejected_at_runtime_before_opening_resources() {
    let args = Args::try_parse_from(["stash_import", "inspect"]).unwrap();
    assert!(args.source.is_none());
    let mut resources = Resources::default();
    assert_eq!(
        execute(&args, &mut resources).await.err(),
        Some(Failure("source_required"))
    );
    assert!(resources.source.is_none());
    assert!(resources.host.is_none());
    assert!(resources.close().await.is_empty());
}

#[test]
fn bytes_and_explain_commands_parse_their_real_arguments() {
    let args = Args::try_parse_from([
        "stash_import",
        "bytes",
        "--source",
        "/synthetic/offline.sqlite",
        "--data-root",
        "/synthetic/target",
        "--file-id",
        "1",
        "--file-id",
        "2",
        "--map",
        "/data=/synthetic/media",
        "--map",
        "data=/synthetic/media",
        "--local-import-executable",
        "/synthetic/provider",
        "--local-import-artifact",
        "synthetic-artifact",
    ])
    .unwrap();
    let Command::Bytes(options) = args.command else {
        panic!("bytes command");
    };
    assert_eq!(options.file_id, vec![1, 2]);
    assert_eq!(options.mappings.len(), 2);
    assert_eq!(options.max_file_bytes, 64 * 1024 * 1024);
    let args = Args::try_parse_from([
        "stash_import",
        "explain",
        "--source",
        "/synthetic/offline.sqlite",
        "--data-root",
        "/synthetic/target",
        "--output",
        "/synthetic/plan.json",
    ])
    .unwrap();
    assert!(matches!(
        args.command,
        Command::Explain {
            seed: 26_819_649,
            page_size: 40,
            ..
        }
    ));
}

pub(super) struct Fixture {
    pub(super) directory: tempfile::TempDir,
    pub(super) snapshot: PathBuf,
    pub(super) root: PathBuf,
}

pub(super) async fn connect(path: &Path) -> DatabaseConnection {
    let mut url = url::Url::from_file_path(path).unwrap();
    url.set_query(Some("mode=rwc"));
    let mut options = ConnectOptions::new(format!("sqlite:{}", &url.as_str()[5..]));
    options
        .max_connections(1)
        .min_connections(1)
        .sqlx_logging(false)
        .record_stmt_in_spans(false)
        .map_sqlx_sqlite_opts(|options| {
            options
                .create_if_missing(true)
                .pragma("journal_mode", "DELETE")
        });
    Database::connect(options).await.unwrap()
}

pub(super) async fn insert(connection: &DatabaseConnection, table: &str, fields: &[(&str, Cell)]) {
    let mut statement = Query::insert();
    statement
        .into_table(Alias::new(table))
        .columns(fields.iter().map(|(name, _)| Alias::new(*name)))
        .values(fields.iter().map(|(_, value)| Expr::val(value.clone())))
        .unwrap();
    connection.execute(&statement).await.unwrap();
}

impl Fixture {
    pub(super) async fn new(qualifying_videos: u32) -> Self {
        assert!(qualifying_videos >= 2);
        let directory = tempfile::tempdir().unwrap();
        let snapshot = directory.path().join("source.sqlite");
        let root = directory.path().join("host");
        let connection = connect(&snapshot).await;
        for (table, fields) in [
            ("schema_migrations", vec![("version", 'i'), ("dirty", 'i')]),
            ("scenes", vec![("id", 'i'), ("title", 't'), ("rating", 'i')]),
            (
                "galleries",
                vec![("id", 'i'), ("title", 't'), ("rating", 'i')],
            ),
            ("images", vec![("id", 'i'), ("title", 't'), ("rating", 'i')]),
            (
                "scenes_files",
                vec![("scene_id", 'i'), ("file_id", 'i'), ("primary", 'i')],
            ),
            (
                "galleries_images",
                vec![("gallery_id", 'i'), ("image_id", 'i')],
            ),
            (
                "images_files",
                vec![("image_id", 'i'), ("file_id", 'i'), ("primary", 'i')],
            ),
            ("image_files", vec![("file_id", 'i'), ("format", 't')]),
            (
                "galleries_files",
                vec![("gallery_id", 'i'), ("file_id", 'i'), ("primary", 'i')],
            ),
            (
                "files",
                vec![
                    ("id", 'i'),
                    ("basename", 't'),
                    ("parent_folder_id", 'i'),
                    ("size", 'i'),
                    ("zip_file_id", 'i'),
                ],
            ),
            (
                "folders",
                vec![("id", 'i'), ("path", 't'), ("zip_file_id", 'i')],
            ),
            (
                "video_files",
                vec![("file_id", 'i'), ("duration", 'r'), ("format", 't')],
            ),
            (
                "files_fingerprints",
                vec![("file_id", 'i'), ("type", 't'), ("fingerprint", 't')],
            ),
        ] {
            let mut create = Table::create();
            create.table(Alias::new(table));
            for (field, kind) in fields {
                let mut column = ColumnDef::new(Alias::new(field));
                match kind {
                    'i' => {
                        column.integer();
                    }
                    't' => {
                        column.text();
                    }
                    'r' => {
                        column.custom(Alias::new("REAL"));
                    }
                    _ => unreachable!(),
                }
                create.col(&mut column);
            }
            connection.execute(&create).await.unwrap();
        }
        insert(
            &connection,
            "schema_migrations",
            &[("version", 45_i64.into()), ("dirty", false.into())],
        )
        .await;
        for (id, rating) in [
            (1, None),
            (2, Some(0)),
            (3, Some(59)),
            (4, Some(60)),
            (5, Some(100)),
            (6, Some(20)),
        ] {
            insert(
                &connection,
                "scenes",
                &[
                    ("id", Cell::BigInt(Some(id))),
                    ("title", format!("Synthetic scene {id}").into()),
                    ("rating", Cell::BigInt(rating)),
                ],
            )
            .await;
        }
        for offset in 0..qualifying_videos - 2 {
            let id = i64::from(offset) + 7;
            insert(
                &connection,
                "scenes",
                &[
                    ("id", id.into()),
                    ("title", format!("Synthetic scene {id}").into()),
                    ("rating", 60_i64.into()),
                ],
            )
            .await;
        }
        for (entity, rows) in [
            ("galleries", vec![(1, None), (2, Some(80)), (3, Some(20))]),
            ("images", vec![(1, None), (2, Some(100))]),
        ] {
            for (id, rating) in rows {
                insert(
                    &connection,
                    entity,
                    &[
                        ("id", Cell::BigInt(Some(id))),
                        ("title", format!("Synthetic {entity} {id}").into()),
                        ("rating", Cell::BigInt(rating)),
                    ],
                )
                .await;
            }
        }
        for (id, path) in [(1, "/data"), (2, "data")] {
            insert(
                &connection,
                "folders",
                &[
                    ("id", Cell::BigInt(Some(id))),
                    ("path", path.into()),
                    ("zip_file_id", Cell::BigInt(None)),
                ],
            )
            .await;
        }
        for (id, name, size, md5) in [
            (1, "shared.bin", 3, "900150983cd24fb0d6963f7d28e17f72"),
            (2, "alternate.bin", 4, "e2fc714c4727ee9395f324cd2e7f331f"),
        ] {
            insert(
                &connection,
                "files",
                &[
                    ("id", Cell::BigInt(Some(id))),
                    ("basename", name.into()),
                    ("parent_folder_id", Cell::BigInt(Some(id))),
                    ("size", Cell::BigInt(Some(size))),
                    ("zip_file_id", Cell::BigInt(None)),
                ],
            )
            .await;
            insert(
                &connection,
                "video_files",
                &[
                    ("file_id", Cell::BigInt(Some(id))),
                    ("duration", 1.5_f64.into()),
                    ("format", "synthetic".into()),
                ],
            )
            .await;
            insert(
                &connection,
                "files_fingerprints",
                &[
                    ("file_id", Cell::BigInt(Some(id))),
                    ("type", "md5".into()),
                    ("fingerprint", md5.into()),
                ],
            )
            .await;
            insert(
                &connection,
                "files_fingerprints",
                &[
                    ("file_id", Cell::BigInt(Some(id))),
                    ("type", "oshash".into()),
                    ("fingerprint", "0123456789abcdef".into()),
                ],
            )
            .await;
        }
        for (scene, file, primary) in [(4, 1, true), (4, 2, false), (5, 1, true)] {
            insert(
                &connection,
                "scenes_files",
                &[
                    ("scene_id", Cell::BigInt(Some(scene))),
                    ("file_id", Cell::BigInt(Some(file))),
                    ("primary", primary.into()),
                ],
            )
            .await;
        }
        connection.close().await.unwrap();
        Self {
            directory,
            snapshot,
            root,
        }
    }
    pub(super) async fn source(&self) -> Source {
        let mut source = Source::open(&self.snapshot).await.unwrap();
        source.inspect().await.unwrap();
        source
    }
    async fn update(&self, table: &str, field: &str, value: impl Into<Cell>, id: Option<i64>) {
        let connection = connect(&self.snapshot).await;
        let mut query = Query::update();
        query
            .table(Alias::new(table))
            .value(Alias::new(field), value.into());
        if let Some(id) = id {
            query.and_where(Expr::col(Alias::new("id")).eq(id));
        }
        connection.execute(&query).await.unwrap();
        connection.close().await.unwrap();
    }
}

pub(super) async fn close_source(source: Source) {
    for (name, result) in source.close().await {
        assert!(result.is_ok(), "{name}: {result:?}");
    }
}

// Exercise the public replication protocol to retain a real schema conflict.
// Both peers' local writes are valid; only their concurrent merge conflicts.
async fn forward_items(
    source: &weft_storage::Store,
    target: &weft_storage::Store,
    space: &ItemSpaceKey,
) {
    let mut after = 0;
    let mut epoch = None;
    loop {
        let page = source
            .item_page(space, epoch.as_deref(), after, 128)
            .await
            .unwrap();
        for batch in &page.entries {
            let manifest = &batch.manifest;
            target.item_receive_manifest(space, manifest).await.unwrap();
            for part in &manifest.parts {
                for offset in
                    (0..part.bytes).step_by(weft_storage::items::MAX_ITEM_FRAGMENT_CHUNK_BYTES)
                {
                    let chunk = source
                        .item_fragment(space, &manifest.batch_id, &part.doc_id, offset)
                        .await
                        .unwrap()
                        .unwrap();
                    assert!(
                        target
                            .item_receive_fragment(space, &chunk)
                            .await
                            .unwrap()
                            .durable
                    );
                }
            }
            target.item_receive_manifest(space, manifest).await.unwrap();
        }
        after = page.through;
        epoch = Some(page.state.epoch);
        if !page.has_more {
            break;
        }
    }
    assert_eq!(target.item_recover(space, 128).await.unwrap().pending, 0);
}

#[test]
fn adopt_requires_explicit_workspace_and_cas_binding() {
    let args = Args::try_parse_from([
        "stash_import",
        "adopt",
        "--source",
        "/synthetic/source.sqlite",
        "--data-root",
        "/synthetic/host",
        "--workspace-id",
        "synthetic-existing",
        "--cas-root",
        "/synthetic/cas",
    ])
    .unwrap();
    assert!(
        matches!(args.command, Command::Adopt { workspace_id, cas_root }
        if workspace_id == "synthetic-existing" && cas_root == Path::new("/synthetic/cas"))
    );
    assert!(Args::try_parse_from(["stash_import", "adopt"]).is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn import_into_binds_only_the_existing_replica_space() {
    let fixture = Fixture::new(2).await;
    let source = fixture.source().await;
    let host = TroveHost::initialize(target::config(&fixture.root))
        .await
        .unwrap();
    let owner = host.files().owner();
    let identity = owner.identity().to_owned();
    let library = Library::local(owner, "paired-workspace");
    library.catalog().initialize().await.unwrap();
    let previous = library
        .catalog()
        .create(
            "retained".into(),
            trove_core::library::catalog::Record {
                type_id: WORK_TYPE.into(),
                title: "Retained item".into(),
                external_id: None,
                properties: Default::default(),
            },
        )
        .await
        .unwrap()
        .created_items["record"]
        .clone();
    let existing = library.state().await.unwrap();
    host.close().await.unwrap();
    drop(host);

    assert_eq!(
        target::bind_replica(
            &fixture.root,
            &source,
            "paired-workspace",
            "wrong-owner",
            None
        )
        .await
        .err(),
        Some(Failure("replica_binding_mismatch"))
    );
    assert!(
        target::bind_replica(&fixture.root, &source, "missing", &identity, None)
            .await
            .is_err()
    );
    assert!(!fixture.root.join("stash-import.json").exists());

    let (bound, marker) =
        target::bind_replica(&fixture.root, &source, "paired-workspace", &identity, None)
            .await
            .unwrap();
    assert_eq!(marker.workspace, "paired-workspace");
    let library = Library::local(bound.files().owner(), &marker.workspace);
    assert_eq!(library.state().await.unwrap(), existing);
    let first = metadata::import(&source, &library).await.unwrap();
    assert!(first.created > 0);
    assert!(library.get(previous.clone()).await.unwrap().summary.alive);
    bound.close().await.unwrap();
    drop(bound);

    let (reopened, _) = target::open_target(&fixture.root, &source, false)
        .await
        .unwrap();
    let library = Library::local(reopened.files().owner(), "paired-workspace");
    let repeated = metadata::import(&source, &library).await.unwrap();
    assert_eq!(repeated.created, 0);
    assert_eq!(repeated.reused, first.created);
    assert!(library.get(previous).await.unwrap().summary.alive);
    reopened.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn adopt_merges_only_the_bound_snapshot_and_preserves_existing_work_and_issues() {
    use trove_core::library::catalog;
    let fixture = Fixture::new(2).await;
    let source = fixture.source().await;
    let cas = fixture.directory.path().join("external-cas");
    fs::create_dir(&cas).unwrap();
    let files = weft_file_host::FileHost::initialize_with_cas(
        target::config(&fixture.root).files,
        cas.clone(),
    )
    .await
    .unwrap();
    let library = Library::local(files.owner(), "existing-library");
    library.catalog().initialize().await.unwrap();
    let definition = |value_type| {
        serde_json::to_value(ItemPropertyDefinition {
            name: "legacy:score".into(),
            value_type,
            cardinality: ItemSchemaCardinality::One,
            ref_types: Vec::new(),
            value_index: false,
        })
        .unwrap()
    };
    let schema = library
        .apply(
            "legacy-schema".into(),
            None,
            vec![ItemMutation::Create {
                temp_id: "score".into(),
                kind: ItemContentKind::Metadata,
                types: vec![PROPERTY_SCHEMA_TYPE.into()],
                title: "legacy:score".into(),
                properties: [(
                    SCHEMA_DEFINITION_PROPERTY.into(),
                    definition(ItemSchemaValueType::Integer),
                )]
                .into(),
                file: None,
            }],
        )
        .await
        .unwrap();
    let schema_id = schema.created_items["score"].clone();
    let created = library
        .catalog()
        .create(
            "legacy-work".into(),
            catalog::Record {
                type_id: WORK_TYPE.into(),
                title: "Synthetic existing Work".into(),
                external_id: None,
                properties: [
                    ("legacy:unknown".into(), json!("synthetic-preserved")),
                    ("legacy:score".into(), json!(0)),
                ]
                .into(),
            },
        )
        .await
        .unwrap();
    let old_id = created.created_items["record"].clone();
    let peer_path = fixture.directory.path().join("synthetic-peer.sqlite");
    let peer_url = format!("sqlite://{}?mode=rwc", peer_path.display());
    let peer = weft_storage::Store::open(&peer_url).await.unwrap();
    forward_items(&files.platform(), &peer, &library.space()).await;
    library
        .apply(
            "legacy-tighten".into(),
            None,
            vec![ItemMutation::SetProperty {
                item: ItemRef::Id(schema_id.clone()),
                key: SCHEMA_DEFINITION_PROPERTY.into(),
                value: Some(definition(ItemSchemaValueType::Unsigned)),
            }],
        )
        .await
        .unwrap();
    peer.item_mutate(
        &library.space(),
        "legacy-offline-score",
        None,
        &[ItemMutation::SetProperty {
            item: ItemRef::Id(old_id.clone()),
            key: "legacy:score".into(),
            value: Some(json!(-1)),
        }],
    )
    .await
    .unwrap();
    forward_items(&peer, &files.platform(), &library.space()).await;
    files.owner().notify_storage_changed().await.unwrap();
    peer.close().await.unwrap();
    let old = library.get(old_id.clone()).await.unwrap();
    assert_eq!(old.properties["legacy:score"], json!(-1));
    let old_issues = library.schema_issues(String::new(), 128).await.unwrap();
    assert_eq!(
        old_issues.entries,
        vec![ItemSchemaIssue {
            subject: ItemGraphRef::Item(old_id.clone()),
            schema_id,
            code: ItemSchemaIssueCode::ValueType,
        }]
    );
    drop(library);
    files.close().await.unwrap();
    drop(files);
    assert!(
        TroveHost::open_with_cas(target::config(&fixture.root), cas.clone())
            .await
            .is_err()
    );
    assert_eq!(
        target::adopt(&fixture.root, &source, "missing-workspace", &cas)
            .await
            .err(),
        Some(Failure("workspace_binding_mismatch"))
    );
    assert!(!fixture.root.join("stash-import.json").exists());
    let (host, marker) = target::adopt(&fixture.root, &source, "existing-library", &cas)
        .await
        .unwrap();
    assert_import_job_budget(&host);
    assert_eq!(marker.workspace, "existing-library");
    let library = Library::local(host.files().owner(), &marker.workspace);
    assert_eq!(old, library.get(old_id.clone()).await.unwrap());
    let imported = metadata::import(&source, &library).await.unwrap();
    assert_eq!(imported.created, 9);
    let audit = metadata::audit(&source, &library, &host.files().owner())
        .await
        .unwrap();
    assert_eq!(audit.report.works, 9);
    assert_eq!(
        audit.report.unrelated_schema_issues,
        old_issues.entries.len() as u64
    );
    assert_eq!(old, library.get(old_id.clone()).await.unwrap());
    assert_eq!(
        old_issues,
        library.schema_issues(String::new(), 128).await.unwrap()
    );
    let state = library.state().await.unwrap();
    assert_eq!(metadata::import(&source, &library).await.unwrap().reused, 9);
    assert_eq!(state, library.state().await.unwrap());
    drop(library);
    host.close().await.unwrap();
    drop(host);
    let other_cas = fixture.directory.path().join("other-cas");
    fs::create_dir(&other_cas).unwrap();
    for (workspace, selected) in [("other-workspace", &cas), ("existing-library", &other_cas)] {
        assert_eq!(
            target::adopt(&fixture.root, &source, workspace, selected)
                .await
                .err(),
            Some(Failure("adopt_binding_mismatch"))
        );
    }
    let (host, _) = target::adopt(&fixture.root, &source, "existing-library", &cas)
        .await
        .unwrap();
    assert_import_job_budget(&host);
    let library = Library::local(host.files().owner(), "existing-library");
    assert_eq!(old, library.get(old_id).await.unwrap());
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
    drop(host);
    close_source(source).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn adopt_refuses_half_product_schema_and_releases_the_host_after_failure() {
    let fixture = Fixture::new(2).await;
    let source = fixture.source().await;
    let cas = fixture.directory.path().join("external-cas");
    fs::create_dir(&cas).unwrap();
    let files = weft_file_host::FileHost::initialize_with_cas(
        target::config(&fixture.root).files,
        cas.clone(),
    )
    .await
    .unwrap();
    let library = Library::local(files.owner(), "existing-library");
    library.state().await.unwrap();
    let mut table = Table::create();
    table
        .table(Alias::new("trove_management_metadata"))
        .col(ColumnDef::new(Alias::new("id")).integer());
    files.platform().connection().execute(&table).await.unwrap();
    drop(library);
    files.close().await.unwrap();
    drop(files);
    assert_eq!(
        target::adopt(&fixture.root, &source, "existing-library", &cas)
            .await
            .err(),
        Some(Failure("adopt_bare_product_required"))
    );
    assert!(!fixture.root.join("stash-import.json").exists());
    assert!(
        TroveHost::open_with_cas(target::config(&fixture.root), cas.clone())
            .await
            .is_err()
    );
    let reopened =
        weft_file_host::FileHost::open_with_cas(target::config(&fixture.root).files, cas)
            .await
            .unwrap();
    reopened.close().await.unwrap();
    close_source(source).await;
}

async fn closed_bare_owner_library(fixture: &Fixture) -> PathBuf {
    use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
    let cas = fixture.directory.path().join("external-cas");
    fs::create_dir(&cas).unwrap();
    fs::DirBuilder::new()
        .mode(0o700)
        .create(&fixture.root)
        .unwrap();
    for dir in ["staging", "logs"] {
        fs::DirBuilder::new()
            .mode(0o700)
            .create(fixture.root.join(dir))
            .unwrap();
    }
    fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(fixture.root.join("host.lock"))
        .unwrap();
    let url = url::Url::from_file_path(fixture.root.join("library.sqlite")).unwrap();
    let owner = weft_core::service::Owner::open(&format!("sqlite://{}?mode=rwc", url.path()))
        .await
        .unwrap();
    let library = Library::local(owner.clone(), "existing-library");
    library.catalog().initialize().await.unwrap();
    drop(library);
    owner.close().await.unwrap();
    cas
}

// VACUUM INTO includes every table row and every schema object in one consistent
// image, including any committed WAL pages. Only the temporary copy is writable.
async fn library_snapshot(root: &Path) -> blake3::Hash {
    use weft_storage::sea_orm::sqlx::{
        ConnectOptions, Connection, query, sqlite::SqliteConnectOptions,
    };

    let mut db = SqliteConnectOptions::new()
        .filename(root.join("library.sqlite"))
        .read_only(true)
        .connect()
        .await
        .unwrap();
    let copy = tempfile::NamedTempFile::new().unwrap();
    query("VACUUM INTO ?")
        .bind(copy.path().to_str().unwrap())
        .execute(&mut db)
        .await
        .unwrap();
    db.close().await.unwrap();
    blake3::hash(&fs::read(copy.path()).unwrap())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn adopt_rejects_wrong_bare_workspace_without_changing_the_database() {
    let fixture = Fixture::new(2).await;
    let source = fixture.source().await;
    let cas = closed_bare_owner_library(&fixture).await;
    let before = library_snapshot(&fixture.root).await;

    assert_eq!(
        target::adopt(&fixture.root, &source, "wrong-workspace", &cas)
            .await
            .err(),
        Some(Failure("workspace_binding_mismatch"))
    );
    assert!(!fixture.root.join("stash-import.json").exists());
    assert_eq!(library_snapshot(&fixture.root).await, before);
    close_source(source).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn adopt_rejects_missing_ingest_quota_without_changing_the_database() {
    let fixture = Fixture::new(2).await;
    let source = fixture.source().await;
    let cas = fixture.directory.path().join("external-cas");
    fs::create_dir(&cas).unwrap();
    let files = weft_file_host::FileHost::initialize_with_cas(
        target::config(&fixture.root).files,
        cas.clone(),
    )
    .await
    .unwrap();
    Library::local(files.owner(), "existing-library")
        .state()
        .await
        .unwrap();
    files.close().await.unwrap();
    drop(files);

    let url = url::Url::from_file_path(fixture.root.join("library.sqlite")).unwrap();
    let db = Database::connect(format!("sqlite://{}?mode=rw", url.path()))
        .await
        .unwrap();
    db.execute(Table::drop().table(Alias::new("weft_ingest_quota")))
        .await
        .unwrap();
    db.close().await.unwrap();
    let before = library_snapshot(&fixture.root).await;

    assert_eq!(
        target::adopt(&fixture.root, &source, "existing-library", &cas)
            .await
            .err(),
        Some(Failure("adopt_file_host_open"))
    );
    assert!(!fixture.root.join("stash-import.json").exists());
    assert_eq!(library_snapshot(&fixture.root).await, before);
    close_source(source).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn adopt_initializes_ingest_and_product_schemas_for_bare_owner_library() {
    let fixture = Fixture::new(2).await;
    let source = fixture.source().await;
    let cas = closed_bare_owner_library(&fixture).await;
    let (host, marker) = target::adopt(&fixture.root, &source, "existing-library", &cas)
        .await
        .unwrap();
    assert_eq!(marker.workspace, "existing-library");
    host.close().await.unwrap();

    let (reopened, _) = target::open_target(&fixture.root, &source, false)
        .await
        .unwrap();
    reopened.close().await.unwrap();
    close_source(source).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn gallery_archive_metadata_and_zero_rating_are_preserved_without_ready_files() {
    let fixture = Fixture::new(2).await;
    fixture.update("galleries", "rating", 0_i64, Some(2)).await;
    let connection = connect(&fixture.snapshot).await;
    insert(
        &connection,
        "files",
        &[
            ("id", 3_i64.into()),
            ("basename", "synthetic.zip".into()),
            ("parent_folder_id", 1_i64.into()),
            ("size", 3_i64.into()),
            ("zip_file_id", Cell::BigInt(None)),
        ],
    )
    .await;
    insert(
        &connection,
        "galleries_files",
        &[
            ("gallery_id", 2_i64.into()),
            ("file_id", 3_i64.into()),
            ("primary", true.into()),
        ],
    )
    .await;
    connection.close().await.unwrap();
    let source = fixture.source().await;
    let galleries = source.page(Entity::Gallery, 0, 64).await.unwrap();
    assert_eq!(galleries[0].rating, Some(0));
    assert_eq!(galleries[0].files.len(), 1);
    assert_eq!(galleries[0].files[0].file_id, 3);
    assert_eq!(galleries[0].files[0].duration, None);
    assert_eq!(galleries[0].files[0].format, None);
    let (host, library) = imported(&fixture, &source).await;
    let audit = metadata::audit(&source, &library, &host.files().owner())
        .await
        .unwrap();
    assert_eq!(audit.report.rated_works, 8);
    assert_eq!(audit.report.gallery_file_links, 1);
    let gallery = library
        .catalog()
        .lookup(
            Some(WORK_TYPE.into()),
            metadata::external(&source, &galleries[0]),
            String::new(),
            2,
        )
        .await
        .unwrap();
    let item = library
        .get(gallery.entries[0].item.id.clone())
        .await
        .unwrap();
    assert_eq!(item.properties[metadata::RATING], json!(0));
    assert_eq!(item.properties[metadata::FILES], json!(galleries[0].files));
    assert!(item.summary.file.is_none());
    drop(library);
    host.close().await.unwrap();
    close_source(source).await;
}

pub(super) async fn imported(fixture: &Fixture, source: &Source) -> (Arc<TroveHost>, Library) {
    let (host, marker) = metadata::open_target(&fixture.root, source, true)
        .await
        .unwrap();
    assert_import_job_budget(&host);
    let library = Library::local(host.files().owner(), marker.workspace);
    metadata::import(source, &library).await.unwrap();
    (host, library)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_sqlite_import_preserves_ratings_sources_and_replays_without_new_facts() {
    let fixture = Fixture::new(2).await;
    let original = fs::read(&fixture.snapshot).unwrap();
    let source = fixture.source().await;
    let records = source.page(Entity::Scene, 0, 64).await.unwrap();
    assert_eq!(
        records.iter().map(|row| row.rating).collect::<Vec<_>>(),
        vec![None, Some(0), Some(59), Some(60), Some(100), Some(20)]
    );
    assert_eq!(records[3].files.len(), 2);
    assert_eq!(records[4].files.len(), 1);
    assert_eq!(records[3].files[0].file_id, records[4].files[0].file_id);
    assert_eq!(
        records[3].files[0].md5.as_deref(),
        Some("900150983cd24fb0d6963f7d28e17f72")
    );
    assert!(records[3].files[0].primary);
    assert!(!records[3].files[1].primary);
    let (host, library) = imported(&fixture, &source).await;
    let before = library.state().await.unwrap();
    let first = metadata::audit(&source, &library, &host.files().owner())
        .await
        .unwrap();
    assert_eq!(
        (
            first.report.works,
            first.report.rated_works,
            first.report.video_members,
            first.report.scene_file_links
        ),
        (9, 8, 2, 3)
    );
    for record in &records {
        let page = library
            .catalog()
            .lookup(
                Some(WORK_TYPE.into()),
                metadata::external(&source, record),
                String::new(),
                2,
            )
            .await
            .unwrap();
        assert_eq!(page.entries.len(), 1);
        assert!(!page.has_more);
        let item = library.get(page.entries[0].item.id.clone()).await.unwrap();
        assert_eq!(item.summary.kind, ItemContentKind::Metadata);
        assert!(item.summary.file.is_none());
        assert_eq!(
            item.properties
                .get(metadata::RATING)
                .and_then(Value::as_i64),
            record.rating
        );
        assert_eq!(item.properties[metadata::FILES], json!(record.files));
        assert_eq!(item.properties[MEDIA_KIND], json!("video"));
    }
    let repeat = metadata::import(&source, &library).await.unwrap();
    assert_eq!(repeat.created, 0);
    assert_eq!(repeat.reused, 9);
    assert_eq!(before, library.state().await.unwrap());
    let second = metadata::audit(&source, &library, &host.files().owner())
        .await
        .unwrap();
    assert!(first.report == second.report);
    assert_eq!(first.video_ratings, second.video_ratings);
    drop(library);
    host.close().await.unwrap();
    drop(host);
    close_source(source).await;
    let source = fixture.source().await;
    let (host, marker) = metadata::open_target(&fixture.root, &source, false)
        .await
        .unwrap();
    assert_import_job_budget(&host);
    let library = Library::local(host.files().owner(), marker.workspace);
    let reopened = metadata::audit(&source, &library, &host.files().owner())
        .await
        .unwrap();
    assert!(first.report == reopened.report);
    assert_eq!(first.video_ratings, reopened.video_ratings);
    assert_eq!(before, library.state().await.unwrap());
    drop(library);
    host.close().await.unwrap();
    drop(host);
    close_source(source).await;
    assert_eq!(original, fs::read(&fixture.snapshot).unwrap());
    for suffix in ["-wal", "-shm", "-journal"] {
        assert!(!PathBuf::from(format!("{}{suffix}", fixture.snapshot.display())).exists());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shuffle_has_exact_536_video_members_and_14_pages_with_seed_bound_cursors() {
    let fixture = Fixture::new(536).await;
    let source = fixture.source().await;
    let (host, library) = imported(&fixture, &source).await;
    let audit = metadata::audit(&source, &library, &host.files().owner())
        .await
        .unwrap();
    assert_eq!(audit.report.video_members, 536);
    // The oracle is the source predicate, not the target query under test.
    let mut hash = Sha256::new();
    hash.update(b"4:60\n5:100\n");
    for id in 7..=540 {
        hash.update(format!("{id}:60\n"));
    }
    assert_eq!(audit.report.source_id_rating_sha256, hex(&hash.finalize()));
    let options = query::Options {
        seed: 26_819_649,
        page_size: 40,
        samples: 1,
        warmup: 0,
    };
    let report = query::benchmark(
        &library,
        &host.files().owner(),
        &audit.video_ratings,
        options,
    )
    .await
    .unwrap();
    assert_eq!(
        (report.members, report.pages, report.last_page_entries),
        (536, 14, 16)
    );
    assert!(report.changed_seed_cursor_rejected);
    assert_eq!(report.first.entries, 40);
    assert_eq!(report.continuation.as_ref().unwrap().page_index, 2);
    assert_eq!(report.deep.as_ref().unwrap().page_index, 14);
    assert_eq!(report.first.summary.raw_ns.len(), 1);
    assert!(report.first.summary.p95_ns.is_none());
    assert_eq!(report.first.rating_hydration.raw_ns.len(), 1);
    assert_eq!(report.first.count.raw_ns.len(), 1);
    assert_eq!(report.combined.first_new_seed.page_index, 1);
    assert_eq!(report.combined.first_new_seed.entries, 40);
    assert_eq!(report.combined.first_new_seed.total, 536);
    assert_eq!(report.combined.initial_sequential.len(), 14);
    let empty = report.combined.initial_sequential.last().unwrap();
    assert_eq!((empty.page_index, empty.entries, empty.total), (15, 0, 536));
    assert_eq!(report.combined.initial_sequential[12].entries, 16);
    assert!(report.combined.changed_seed_cursor_rejected);
    assert_eq!(report.combined.first.total_call.raw_ns.len(), 1);
    assert!(report.combined.first.total_call.p95_ns.is_none());
    assert_eq!(report.combined.continuation.as_ref().unwrap().page_index, 2);
    assert_eq!(report.combined.deep.as_ref().unwrap().page_index, 14);
    let changed = query::benchmark(
        &library,
        &host.files().owner(),
        &audit.video_ratings,
        query::Options {
            seed: 56_819_649,
            ..options
        },
    )
    .await
    .unwrap();
    assert_eq!(report.members_sha256, changed.members_sha256);
    assert_ne!(report.order_sha256, changed.order_sha256);
    let serialized = serde_json::to_string(&report).unwrap();
    for forbidden in [
        "Synthetic",
        "shared.bin",
        "/data",
        fixture.directory.path().to_str().unwrap(),
    ] {
        assert!(!serialized.contains(forbidden));
    }
    drop(library);
    host.close().await.unwrap();
    drop(host);
    close_source(source).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn missing_nonvideo_ratings_are_omitted_but_all_nonempty_ratings_are_audited() {
    let fixture = Fixture::new(2).await;
    let source = fixture.source().await;
    let (host, library) = imported(&fixture, &source).await;
    for (entity, expected) in [
        (Entity::Gallery, vec![(2, 80), (3, 20)]),
        (Entity::Image, vec![(2, 100)]),
    ] {
        let records = source.page(entity, 0, 64).await.unwrap();
        assert_eq!(
            records
                .iter()
                .map(|record| (record.id, record.rating.unwrap()))
                .collect::<Vec<_>>(),
            expected
        );
        for record in records {
            let page = library
                .catalog()
                .lookup(
                    Some(WORK_TYPE.into()),
                    metadata::external(&source, &record),
                    String::new(),
                    2,
                )
                .await
                .unwrap();
            let item = library.get(page.entries[0].item.id.clone()).await.unwrap();
            assert_eq!(item.properties[MEDIA_KIND], json!(entity.media_kind()));
            assert_eq!(
                item.properties[metadata::RATING],
                json!(record.rating.unwrap())
            );
            assert_eq!(item.properties[SOURCE_KEY], json!(record.key()));
            if entity == Entity::Gallery {
                assert_eq!(item.properties[metadata::FILES], json!(record.files));
            } else {
                assert!(!item.properties.contains_key(metadata::FILES));
            }
        }
    }
    let videos = library
        .catalog()
        .works(query::specification(1), String::new(), 40)
        .await
        .unwrap();
    assert_eq!(videos.entries.len(), 2);
    assert!(!videos.has_more);
    drop(library);
    host.close().await.unwrap();
    drop(host);
    close_source(source).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn source_changes_are_refused_before_an_existing_target_is_opened() {
    let fixture = Fixture::new(2).await;
    let source = fixture.source().await;
    let (host, library) = imported(&fixture, &source).await;
    drop(library);
    host.close().await.unwrap();
    drop(host);
    close_source(source).await;
    let marker = fs::read(fixture.root.join("stash-import.json")).unwrap();
    fixture.update("scenes", "rating", 80_i64, Some(4)).await;
    let changed = fixture.source().await;
    let result = metadata::open_target(&fixture.root, &changed, true).await;
    assert_eq!(result.err(), Some(Failure("source_binding_mismatch")));
    assert_eq!(
        marker,
        fs::read(fixture.root.join("stash-import.json")).unwrap()
    );
    close_source(changed).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn schema_rating_and_snapshot_boundaries_reject_without_silent_conversion() {
    for (field, value, error) in [
        ("version", 44, "source_schema45_required"),
        ("dirty", 1, "source_schema45_required"),
    ] {
        let fixture = Fixture::new(2).await;
        fixture
            .update("schema_migrations", field, i64::from(value), None)
            .await;
        let mut source = Source::open(&fixture.snapshot).await.unwrap();
        assert_eq!(source.inspect().await.err(), Some(Failure(error)));
        close_source(source).await;
    }
    for rating in [-1, 101] {
        let fixture = Fixture::new(2).await;
        fixture
            .update("scenes", "rating", i64::from(rating), Some(4))
            .await;
        let mut source = Source::open(&fixture.snapshot).await.unwrap();
        assert_eq!(
            source.inspect().await.err(),
            Some(Failure("source_rating_range"))
        );
        close_source(source).await;
    }
    let fixture = Fixture::new(2).await;
    let wal = PathBuf::from(format!("{}-wal", fixture.snapshot.display()));
    fs::write(&wal, []).unwrap();
    assert_eq!(
        Source::open(&fixture.snapshot)
            .await
            .err()
            .map(|error| error.0),
        Some("source_not_offline")
    );
    fs::remove_file(wal).unwrap();
    let source = fixture.source().await;
    let renamed = fixture.directory.path().join("replacement.sqlite");
    fs::copy(&fixture.snapshot, &renamed).unwrap();
    fs::rename(renamed, &fixture.snapshot).unwrap();
    assert_eq!(source.check(), Err(Failure("source_changed")));
    let cleanup = source.close().await;
    assert_eq!(cleanup[0].1, Err(Failure("source_changed")));
    assert!(cleanup[1..].iter().all(|(_, result)| result.is_ok()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn oversized_work_sources_fail_before_apply_without_truncation() {
    let fixture = Fixture::new(2).await;
    let source = fixture.source().await;
    let file = FileOrigin {
        file_id: 1,
        path: "/synthetic/file".into(),
        size: 1,
        primary: true,
        zip_file_id: None,
        folder_zip_file_id: None,
        duration: Some(1.0),
        format: Some("synthetic".into()),
        md5: None,
        oshash: None,
    };
    let record = Record {
        entity: Entity::Scene,
        id: 1,
        title: Some("synthetic".into()),
        rating: Some(60),
        files: vec![file; 128],
    };
    assert_eq!(
        metadata::mutation(&source, &record).err(),
        Some(Failure("work_properties_exceed_16k"))
    );
    assert_eq!(record.files.len(), 128);
    assert!(!fixture.root.exists());
    close_source(source).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn explain_uses_real_store_plans_and_creates_only_a_private_new_artifact() {
    use std::os::unix::fs::PermissionsExt;
    let fixture = Fixture::new(2).await;
    let source = fixture.source().await;
    let (host, library) = imported(&fixture, &source).await;
    let before = library.state().await.unwrap();
    let output = fixture.directory.path().join("plan.json");
    let summary = explain::run(
        source.snapshot(),
        &library,
        &host.files().owner(),
        26_819_649,
        40,
        &output,
    )
    .await
    .unwrap();
    let data = fs::read(&output).unwrap();
    let artifact: Value = serde_json::from_slice(&data).unwrap();
    assert!(!artifact["page"]["plan"].as_array().unwrap().is_empty());
    assert!(!artifact["count"]["plan"].as_array().unwrap().is_empty());
    assert_eq!(artifact["page"]["after"], json!(""));
    assert!(artifact["sql"].is_null());
    assert_eq!(
        summary["artifact_sha256"],
        json!(hex(&Sha256::digest(&data)))
    );
    assert_eq!(summary["sql_available"], json!(false));
    assert_eq!(
        fs::metadata(&output).unwrap().permissions().mode() & 0o777,
        0o600
    );
    assert_eq!(
        explain::run(
            source.snapshot(),
            &library,
            &host.files().owner(),
            26_819_649,
            40,
            &output
        )
        .await
        .err(),
        Some(Failure("explain_output_create"))
    );
    assert_eq!(data, fs::read(&output).unwrap());
    assert_eq!(before, library.state().await.unwrap());
    assert!(
        !serde_json::to_string(&summary)
            .unwrap()
            .contains(fixture.directory.path().to_str().unwrap())
    );
    drop(library);
    host.close().await.unwrap();
    drop(host);
    close_source(source).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the centrally built, matching local-import process; no nested build"]
async fn management_cas_readback_repeat_and_reopen_preserve_work_and_file_metadata() {
    let executable =
        std::env::var_os("WEFT_LOCAL_IMPORT_EXECUTABLE").expect("central local-import executable");
    let artifact =
        std::env::var("WEFT_LOCAL_IMPORT_ARTIFACT").expect("central local-import artifact");
    let fixture = Fixture::new(2).await;
    let source = fixture.source().await;
    let media = fixture.directory.path().join("synthetic-bytes");
    fs::create_dir(&media).unwrap();
    fs::write(media.join("shared.bin"), b"abc").unwrap();
    fs::write(media.join("alternate.bin"), b"abcd").unwrap();
    let mut options = bytes::Options {
        file_id: vec![1, 2],
        mappings: vec![
            format!("/data={}", media.display()).parse().unwrap(),
            format!("data={}", media.display()).parse().unwrap(),
        ],
        local_import_executable: executable.into(),
        local_import_artifact: artifact,
        max_file_bytes: 1024,
        md5_program: std::env::var_os("STASH_MD5_PROGRAM")
            .map(PathBuf::from)
            .unwrap_or_else(|| "/usr/bin/openssl".into()),
    };
    let (host, library) = imported(&fixture, &source).await;
    let before = metadata::audit(&source, &library, &host.files().owner())
        .await
        .unwrap();
    let imported = bytes::run(&source, &host, &library, &options)
        .await
        .unwrap();
    assert_eq!(
        (
            imported.requested_files,
            imported.completed_files,
            imported.verified_bytes
        ),
        (2, 2, 7)
    );
    assert!(
        imported
            .files
            .iter()
            .all(|file| file.source_md5_verified && !file.reused_job)
    );
    assert_eq!(
        imported
            .files
            .iter()
            .map(|file| file.linked_works)
            .sum::<u64>(),
        3
    );
    let after = metadata::audit(&source, &library, &host.files().owner())
        .await
        .unwrap();
    assert!(before.report == after.report);
    assert_eq!(before.video_ratings, after.video_ratings);
    let state = library.state().await.unwrap();
    let serialized = serde_json::to_string(&imported).unwrap();
    assert!(!serialized.contains("shared.bin"));
    assert!(!serialized.contains(media.to_str().unwrap()));
    drop(library);
    host.close().await.unwrap();
    drop(host);
    let relocated = fixture.directory.path().join("relocated-synthetic-bytes");
    fs::rename(&media, &relocated).unwrap();
    options.mappings = vec![
        format!("/data={}", relocated.display()).parse().unwrap(),
        format!("data={}", relocated.display()).parse().unwrap(),
    ];
    let (host, marker) = metadata::open_target(&fixture.root, &source, false)
        .await
        .unwrap();
    let library = Library::local(host.files().owner(), marker.workspace);
    // The old physical root no longer exists. Source-tree backfill uses only
    // completed Management identities/mappings and published File metadata.
    let backfill = bytes::record_existing(
        &source,
        &host,
        &library,
        &bytes::ExistingOptions {
            file_id: vec![1, 2],
        },
    )
    .await
    .unwrap();
    assert_eq!(
        (
            backfill.completed_files,
            backfill.source_assertions,
            backfill.bytes_read
        ),
        (2, 3, 0)
    );
    assert_eq!(state, library.state().await.unwrap());
    let repeat = bytes::run(&source, &host, &library, &options)
        .await
        .unwrap();
    assert_eq!(repeat.completed_files, 2);
    assert!(repeat.files.iter().all(|file| file.reused_job));
    assert_eq!(
        repeat
            .files
            .iter()
            .map(|file| file.reused_links)
            .sum::<u64>(),
        3
    );
    assert_eq!(state, library.state().await.unwrap());
    let final_audit = metadata::audit(&source, &library, &host.files().owner())
        .await
        .unwrap();
    assert!(before.report == final_audit.report);
    drop(library);
    host.close().await.unwrap();
    drop(host);
    close_source(source).await;
    assert_eq!(fs::read(relocated.join("shared.bin")).unwrap(), b"abc");
    assert_eq!(fs::read(relocated.join("alternate.bin")).unwrap(), b"abcd");
}
