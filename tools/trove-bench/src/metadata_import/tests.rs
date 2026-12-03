//! Synthetic SQLite/Library contracts. No external source, mount or CAS is used.
#[path = "batch_tests.rs"]
mod batch_tests;
#[path = "candidate_tests.rs"]
mod candidate_tests;
#[path = "frozen_open_tests.rs"]
pub(crate) mod frozen_open_tests;
#[path = "historical_tests.rs"]
mod historical_tests;
#[path = "initialization_tests.rs"]
pub(crate) mod initialization_tests;
#[path = "source_record_tests.rs"]
mod source_record_tests;
#[path = "throughput_tests.rs"]
mod throughput_tests;

use super::*;
use crate::source;
use std::{path::PathBuf, sync::Arc};
use weft_core::service::Owner;
use weft_storage::sea_orm::{
    ConnectionTrait, DatabaseConnection,
    sea_query::{Alias, ColumnDef, Expr, ExprTrait, Query, Table},
};

type Cell = weft_storage::sea_orm::Value;

#[test]
fn command_apply_reports_only_static_item_or_connect_categories() {
    use weft_core::ConnectError;
    use weft_storage::items::ItemError;

    for (error, expected) in [
        (
            ConnectError::invalid_argument("private").with_source(ItemError::SchemaViolation),
            "command_apply:schema_violation",
        ),
        (
            ConnectError::failed_precondition("private").with_source(
                ItemError::PropertyNotIndexed {
                    property: "private".into(),
                },
            ),
            "command_apply:property_not_indexed",
        ),
        (
            ConnectError::unavailable("private"),
            "command_apply:unavailable",
        ),
    ] {
        let outcome = crate::Outcome::from_result(Err(command_apply_failure(error)));
        assert!(!outcome.ok);
        assert_eq!(outcome.error, Some(expected));
    }
}

#[test]
fn source_record_destinations_reject_old_formats_before_touching_lock_or_storage() {
    for format in [
        "trove-file-store-metadata-v3",
        "trove-file-store-metadata-v4",
        "trove-file-store-metadata-v5",
        "trove-file-store-metadata-v6",
        "trove-file-store-metadata-v7",
        "trove-file-store-metadata-v8",
        "trove-file-store-metadata-v9",
        "trove-file-store-metadata-v10",
        "trove-file-store-metadata-v11",
    ] {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().join("old-destination");
        std::fs::create_dir(&root).unwrap();
        let marker = crate::Marker {
            candidate: None,
            format: format.into(),
            source_id: "synthetic-source".into(),
            workspace_id: "synthetic-source".into(),
            schema_items: Some(16),
        };
        let bytes = serde_json::to_vec(&marker).unwrap();
        std::fs::write(root.join(crate::MARKER), &bytes).unwrap();
        for command in [
            crate::Command::Import,
            crate::Command::Audit,
            crate::Command::Reopen,
        ] {
            let args = crate::Args {
                candidate_postgres: None,
                apply_timing: false,
                command,
                source: None,
                data_root: Some(root.clone()),
                page_size: 64,
                batch_size: 512,
                limit: None,
            };
            let mut resources = crate::Resources::default();
            let error = crate::destination(&args, &mut resources, "synthetic-source", Ok(()), None)
                .err()
                .unwrap();
            assert_eq!(error.0, "destination_format");
            assert!(resources.lock.is_none());
            assert!(!resources.store_open_attempted);
            assert!(!root.join("import.lock").exists());
            assert!(!root.join("import.sqlite").exists());
            assert!(!root.join("library.sqlite").exists());
            assert_eq!(std::fs::read(root.join(crate::MARKER)).unwrap(), bytes);
        }
    }
}

async fn insert(connection: &DatabaseConnection, table: &str, fields: &[(&str, Cell)]) {
    let mut statement = Query::insert();
    statement
        .into_table(Alias::new(table))
        .columns(fields.iter().map(|(name, _)| Alias::new(*name)))
        .values(fields.iter().map(|(_, value)| Expr::val(value.clone())))
        .unwrap();
    connection.execute(&statement).await.unwrap();
}

struct Fixture {
    _directory: tempfile::TempDir,
    source_path: PathBuf,
    journal_path: PathBuf,
    store_path: PathBuf,
}

impl Fixture {
    async fn new() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let source_path = directory.path().join("source.sqlite");
        let journal_path = directory.path().join("journal.sqlite");
        let store_path = directory.path().join("library.sqlite");
        std::fs::File::create(&source_path).unwrap();
        std::fs::File::create(&journal_path).unwrap();
        let connection = source::connect(&source_path, false).await.unwrap();
        for table in TABLES {
            let mut create = Table::create();
            create.table(Alias::new(table.name));
            for (name, kind) in table.columns() {
                let mut column = ColumnDef::new(Alias::new(name));
                match kind {
                    "i" => column.integer(),
                    "r" => column.custom(Alias::new("REAL")),
                    "t" => column.text(),
                    "b" => column.blob(),
                    _ => unreachable!(),
                };
                create.col(&mut column);
            }
            if table.needs_metadata() {
                create.col(ColumnDef::new(Alias::new("metadata_json")).text());
            }
            connection.execute(&create).await.unwrap();
        }
        for (table, columns) in crate::historical::MANAGED_TABLES {
            let mut create = Table::create();
            create.table(Alias::new(*table));
            for (name, kind) in *columns {
                create.col(ColumnDef::new(Alias::new(*name)).custom(Alias::new(*kind)));
            }
            connection.execute(&create).await.unwrap();
        }
        let identity = Table::create()
            .table(Alias::new("filemgr_identity"))
            .col(ColumnDef::new(Alias::new("singleton")).integer())
            .col(ColumnDef::new(Alias::new("schema_name")).text())
            .col(ColumnDef::new(Alias::new("schema_version")).integer())
            .col(ColumnDef::new(Alias::new("schema_fingerprint")).text())
            .col(ColumnDef::new(Alias::new("created_at")).text())
            .to_owned();
        connection.execute(&identity).await.unwrap();
        insert(
            &connection,
            "filemgr_identity",
            &[
                ("singleton", 1_i64.into()),
                ("schema_name", "synthetic".into()),
                ("schema_version", 1_i64.into()),
                ("schema_fingerprint", "synthetic-v1".into()),
                ("created_at", "2026-10-26T00:00:00Z".into()),
            ],
        )
        .await;
        connection.close().await.unwrap();
        Self {
            _directory: directory,
            source_path,
            journal_path,
            store_path,
        }
    }

    async fn resource(&self) {
        let connection = source::connect(&self.source_path, false).await.unwrap();
        insert(
            &connection,
            "resources",
            &[("id", 7_i64.into()), ("title", "original A".into())],
        )
        .await;
        connection.close().await.unwrap();
    }

    async fn change_resource(&self, deleted: bool) {
        let connection = source::connect(&self.source_path, false).await.unwrap();
        if deleted {
            let delete = Query::delete()
                .from_table(Alias::new("resources"))
                .and_where(Expr::col(Alias::new("id")).eq(7_i64))
                .to_owned();
            connection.execute(&delete).await.unwrap();
        } else {
            let update = Query::update()
                .table(Alias::new("resources"))
                .value(Alias::new("title"), "replacement B")
                .and_where(Expr::col(Alias::new("id")).eq(7_i64))
                .to_owned();
            connection.execute(&update).await.unwrap();
        }
        connection.close().await.unwrap();
    }

    async fn open(&self, existing: bool) -> Opened {
        let mut source = Source::open(&self.source_path).await.unwrap();
        source.inspect(&self.source_path).await.unwrap();
        let journal = Journal::new(source::connect(&self.journal_path, false).await.unwrap());
        let url = format!("sqlite:{}", self.store_path.display());
        let owner = if existing {
            Owner::open_existing(&url).await.unwrap()
        } else {
            journal.initialize().await.unwrap();
            Owner::open(&url).await.unwrap()
        };
        let library = Library::local(owner.clone(), source.source_id.clone());
        let schema_items = crate::initialize_schema(&library).await.unwrap();
        Opened {
            source,
            journal,
            library,
            owner,
            schema_items,
            cancel: Default::default(),
        }
    }
}

struct Opened {
    source: Source,
    journal: Journal,
    library: Library,
    owner: Arc<Owner>,
    schema_items: u64,
    cancel: tokio_util::sync::CancellationToken,
}

impl Opened {
    fn engine(&self, write: bool, limit: Option<u64>) -> Engine<'_> {
        Engine {
            candidate: None,
            source: &self.source,
            journal: &self.journal,
            library: &self.library,
            page_size: 1,
            batch_target: 512,
            limit,
            write,
            cancel: &self.cancel,
        }
    }

    fn reports(&self) -> BTreeMap<String, TableReport> {
        self.source
            .counts
            .iter()
            .map(|(name, count)| {
                (
                    name.clone(),
                    TableReport {
                        source_total: *count,
                        ..Default::default()
                    },
                )
            })
            .collect()
    }

    async fn close(mut self) {
        drop(self.library);
        self.owner.close().await.unwrap();
        self.journal.connection.close().await.unwrap();
        self.source
            .transaction
            .take()
            .unwrap()
            .rollback()
            .await
            .unwrap();
        self.source.connection.close().await.unwrap();
    }
}

async fn prepare_resource(open: &Opened) -> Pending {
    let row = open.source.by_id("resources", 7).await.unwrap();
    let mutation = mapping::entity(&open.source.source_id, &row)
        .unwrap()
        .unwrap();
    let pending = open
        .engine(true, None)
        .pending(
            &row,
            "entity",
            mutation,
            Output::Item {
                temp_id: "record".into(),
            },
        )
        .unwrap();
    open.journal.prepare(&pending).await.unwrap();
    pending
}

async fn recovery_case(applied_before_restart: bool, deleted: bool) {
    let fixture = Fixture::new().await;
    fixture.resource().await;
    let open = fixture.open(false).await;
    let original = prepare_resource(&open).await;
    // Simulate both possible outcomes of a lost response. In the committed case
    // there is deliberately no journal finish after the real Library apply.
    if applied_before_restart {
        let receipt = open
            .engine(true, None)
            .apply_pending(&original)
            .await
            .unwrap();
        assert!(!receipt.receipt.duplicate);
    }
    assert!(
        open.journal
            .get("entity", "resources", "[7]")
            .await
            .unwrap()
            .is_none()
    );
    open.close().await;
    fixture.change_resource(deleted).await;

    let open = fixture.open(true).await;
    let pending = open.journal.next_pending().await.unwrap().unwrap();
    assert_eq!(
        serde_json::to_value(&pending).unwrap(),
        serde_json::to_value(&original).unwrap()
    );
    assert_eq!(open.source.counts["resources"], if deleted { 0 } else { 1 });
    for _ in 0..2 {
        // Empty reports deliberately make source-page traversal impossible. Recovery
        // must find the journal first, including deleted rows and --limit runs.
        let error = open
            .engine(true, Some(1))
            .run(&mut BTreeMap::new())
            .await
            .unwrap_err();
        assert_eq!(error.0, "source_changed");
        let saved = open
            .journal
            .get("entity", "resources", "[7]")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(saved.fingerprint, original.records[0].fingerprint);
        let item = open.library.get(saved.id.clone()).await.unwrap();
        assert_eq!(item.summary.title, "original A");
        assert_eq!(item.properties["file-store:row"]["title"], "original A");
        assert_eq!(open.journal.counts().await.unwrap(), (1, 0));
        let state = open.library.state().await.unwrap();
        assert_eq!(state.item_count, open.schema_items + 1);
        assert_eq!(state.edge_count, 0);
        let retry = open
            .engine(true, None)
            .apply_pending(&original)
            .await
            .unwrap();
        assert!(retry.receipt.duplicate);
        assert_eq!(retry.created_items["record"], saved.id);
        assert_eq!(retry.receipt.batch_id, saved.batch_id);
        assert!(open.journal.next_pending().await.unwrap().is_some());
    }
    open.close().await;
    // The rejection barrier survives another close/reopen, not just one session.
    let open = fixture.open(true).await;
    assert_eq!(
        open.engine(true, Some(1))
            .run(&mut BTreeMap::new())
            .await
            .unwrap_err()
            .0,
        "source_changed"
    );
    open.close().await;
}

#[tokio::test]
async fn perf_r1_02_committed_apply_without_journal_then_source_changes() {
    recovery_case(true, false).await;
}

#[tokio::test]
async fn perf_r1_02_lost_response_then_source_row_deleted() {
    recovery_case(true, true).await;
}

#[tokio::test]
async fn perf_r1_02_unknown_uncommitted_apply_then_source_changes() {
    recovery_case(false, false).await;
}

#[tokio::test]
async fn perf_r1_02_unknown_uncommitted_apply_then_source_row_deleted() {
    recovery_case(false, true).await;
}

#[tokio::test]
async fn perf_r1_02_unchanged_pending_retires_and_reopen_is_idempotent() {
    let fixture = Fixture::new().await;
    fixture.resource().await;
    let open = fixture.open(false).await;
    let original = prepare_resource(&open).await;
    open.close().await;
    let open = fixture.open(true).await;
    let error = open
        .engine(false, None)
        .run(&mut BTreeMap::new())
        .await
        .unwrap_err();
    assert_eq!(error.0, "pending_command");
    assert_eq!(
        open.library.state().await.unwrap().item_count,
        open.schema_items
    );
    let mut reports = open.reports();
    open.engine(true, None).run(&mut reports).await.unwrap();
    assert!(open.journal.next_pending().await.unwrap().is_none());
    assert_eq!(reports["resources"].entities_reused, 1);
    let saved = open
        .journal
        .get("entity", "resources", "[7]")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(saved.fingerprint, original.records[0].fingerprint);
    open.close().await;
    let open = fixture.open(true).await;
    open.engine(false, None)
        .run(&mut open.reports())
        .await
        .unwrap();
    assert_eq!(
        open.journal
            .get("entity", "resources", "[7]")
            .await
            .unwrap()
            .unwrap(),
        saved
    );
    assert_eq!(
        open.library.state().await.unwrap().item_count,
        open.schema_items + 1
    );
    open.close().await;
}

async fn add_tags(fixture: &Fixture) {
    let connection = source::connect(&fixture.source_path, false).await.unwrap();
    for (id, label) in [(1_i64, "broader tag"), (2_i64, "narrower tag")] {
        insert(
            &connection,
            "tag_concepts",
            &[("id", id.into()), ("label", label.into())],
        )
        .await;
    }
    for relation in ["broader", "implies", "related", "vendor:unknown"] {
        insert(
            &connection,
            "tag_edges",
            &[
                ("parent_concept_id", 1_i64.into()),
                ("child_concept_id", 2_i64.into()),
                ("relation", relation.into()),
            ],
        )
        .await;
    }
    connection.close().await.unwrap();
}

async fn edges(open: &Opened, parent: &str, relation: &str) -> Vec<weft_core::items::ItemEntry> {
    let page = open
        .library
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
        .unwrap();
    assert!(!page.has_more);
    page.entries
}

#[tokio::test]
async fn perf_r1_03_tag_relations_keep_independent_meaning_and_direction() {
    let fixture = Fixture::new().await;
    add_tags(&fixture).await;
    let open = fixture.open(false).await;
    open.engine(true, None)
        .run(&mut open.reports())
        .await
        .unwrap();
    let parent = open
        .journal
        .get("entity", "tag_concepts", "[1]")
        .await
        .unwrap()
        .unwrap()
        .id;
    let child = open
        .journal
        .get("entity", "tag_concepts", "[2]")
        .await
        .unwrap()
        .unwrap()
        .id;
    // Literal product/source expectations, deliberately independent of links().
    for (source_relation, relation, from, to) in [
        ("broader", "trove:tag_parent", &child, &parent),
        (
            "implies",
            "file-store:tag_relation:implies",
            &parent,
            &child,
        ),
        (
            "related",
            "file-store:tag_relation:related",
            &parent,
            &child,
        ),
        (
            "vendor:unknown",
            "file-store:tag_relation:vendor:unknown",
            &parent,
            &child,
        ),
    ] {
        let actual = edges(&open, from, relation).await;
        assert_eq!(actual.len(), 1);
        let edge = actual[0].edge.as_ref().unwrap();
        assert_eq!(&edge.parent, from);
        assert_eq!(&edge.child, to);
        assert_eq!(edge.relation, relation);
        assert_eq!(edge.properties["file-store:relation"], source_relation);
        assert_eq!(
            edge.properties["file-store:row"]["relation"],
            source_relation
        );
        assert_eq!(edge.properties["file-store:row"]["parent_concept_id"], 1);
        assert_eq!(edge.properties["file-store:row"]["child_concept_id"], 2);
        assert!(edges(&open, to, relation).await.is_empty());
    }
    assert_eq!(open.library.state().await.unwrap().edge_count, 4);
    assert_eq!(open.journal.counts().await.unwrap(), (2, 4));
    open.close().await;
    let open = fixture.open(true).await;
    open.engine(true, None)
        .run(&mut open.reports())
        .await
        .unwrap();
    assert_eq!(open.library.state().await.unwrap().edge_count, 4);
    assert_eq!(edges(&open, &child, "trove:tag_parent").await.len(), 1);
    open.close().await;
}

#[tokio::test]
async fn perf_r1_02_pending_edge_recovers_after_its_composite_source_key_is_deleted() {
    let fixture = Fixture::new().await;
    add_tags(&fixture).await;
    let open = fixture.open(false).await;
    for id in [1, 2] {
        let row = open.source.by_id("tag_concepts", id).await.unwrap();
        open.engine(true, None)
            .entity(&row, &mut TableReport::default(), false)
            .await
            .unwrap();
    }
    let parent = open
        .journal
        .get("entity", "tag_concepts", "[1]")
        .await
        .unwrap()
        .unwrap()
        .id;
    let child = open
        .journal
        .get("entity", "tag_concepts", "[2]")
        .await
        .unwrap()
        .unwrap()
        .id;
    let key = "[1,2,\"related\"]";
    let row = open.source.by_key("tag_edges", key).await.unwrap().unwrap();
    let link = mapping::links(&open.source, &row).await.unwrap().remove(0);
    let mutation = link
        .mutation(
            &open.source.source_id,
            &row,
            (parent.clone(), child.clone()),
            None,
            None,
            &BTreeMap::new(),
        )
        .unwrap();
    let pending = open
        .engine(true, None)
        .pending(
            &row,
            "link:relation",
            mutation,
            Output::Edge {
                temp_id: "assertion".into(),
                source: ItemRef::Id(parent.clone()),
                target: ItemRef::Id(child.clone()),
                relation: "file-store:tag_relation:related".into(),
            },
        )
        .unwrap();
    open.journal.prepare(&pending).await.unwrap();
    let applied = open
        .engine(true, None)
        .apply_pending(&pending)
        .await
        .unwrap();
    assert!(!applied.receipt.duplicate);
    open.close().await;
    let connection = source::connect(&fixture.source_path, false).await.unwrap();
    let delete = Query::delete()
        .from_table(Alias::new("tag_edges"))
        .and_where(Expr::col(Alias::new("relation")).eq("related"))
        .to_owned();
    connection.execute(&delete).await.unwrap();
    connection.close().await.unwrap();

    let open = fixture.open(true).await;
    assert_eq!(
        open.engine(true, Some(1))
            .run(&mut BTreeMap::new())
            .await
            .unwrap_err()
            .0,
        "source_changed"
    );
    let saved = open
        .journal
        .get("link:relation", "tag_edges", key)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(saved.id, applied.created_edges["assertion"]);
    assert_eq!(saved.batch_id, applied.receipt.batch_id);
    assert_eq!(saved.source.as_deref(), Some(parent.as_str()));
    assert_eq!(saved.target.as_deref(), Some(child.as_str()));
    assert_eq!(
        saved.relation.as_deref(),
        Some("file-store:tag_relation:related")
    );
    assert_eq!(open.journal.counts().await.unwrap(), (2, 1));
    let actual = edges(&open, &parent, "file-store:tag_relation:related").await;
    assert_eq!(actual.len(), 1);
    assert_eq!(actual[0].edge.as_ref().unwrap().id, saved.id);
    assert!(edges(&open, &child, "trove:tag_parent").await.is_empty());
    assert_eq!(
        serde_json::to_value(open.journal.next_pending().await.unwrap().unwrap()).unwrap(),
        serde_json::to_value(pending).unwrap()
    );
    open.close().await;
}

#[tokio::test]
async fn perf_r1_02_source_key_lookup_supports_nullable_composites_and_blob_hashes() {
    let fixture = Fixture::new().await;
    let connection = source::connect(&fixture.source_path, false).await.unwrap();
    insert(
        &connection,
        "tag_aliases",
        &[
            ("concept_id", 3_i64.into()),
            ("alias", "synthetic alias".into()),
        ],
    )
    .await;
    insert(
        &connection,
        "provider_tag_mappings",
        &[("provider_tag_id", 4_i64.into())],
    )
    .await;
    insert(
        &connection,
        "blobs",
        &[
            ("hash", vec![0xab_u8; 32].into()),
            ("size_bytes", 0_i64.into()),
        ],
    )
    .await;
    connection.close().await.unwrap();
    let open = fixture.open(false).await;
    for (table_name, key) in [
        (
            "tag_aliases",
            "[3,\"synthetic alias\",\"\",\"\"]".to_owned(),
        ),
        ("provider_tag_mappings", "[4,-1,-1]".to_owned()),
        ("blobs", format!("[\"{}\"]", "ab".repeat(32))),
    ] {
        let row = open.source.by_key(table_name, &key).await.unwrap().unwrap();
        assert_eq!(row.key, key);
        let table = *TABLES
            .iter()
            .find(|table| table.name == table_name)
            .unwrap();
        let page = open.source.page(table, None, 1).await.unwrap();
        assert_eq!(row.fingerprint, page[0].fingerprint);
    }
    assert!(
        open.source
            .by_key("tag_aliases", "[3,\"absent\",\"\",\"\"]")
            .await
            .unwrap()
            .is_none()
    );
    open.close().await;
}
