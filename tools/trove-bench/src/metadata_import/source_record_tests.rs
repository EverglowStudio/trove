//! Source-record contracts over synthetic SQLite and the real Library API.
#[path = "facts_tests.rs"]
mod facts_tests;
#[path = "source_paths_tests.rs"]
mod source_paths_tests;
use super::*;
use crate::source_records::{self, Anchor, FINGERPRINT_KEY, RECORD_KEY, ROW_KEY};
use serde_json::{Map, Value, json};
use trove_core::library::{Item, ItemEdge};
use weft_core::items::{ItemOrderTarget, ItemPropertyMutation, ItemPropertyValue};

const SOURCE_ID_KEY: &str = "file-store:source_id";
const TABLE_KEY: &str = "file-store:table";
const KEY_KEY: &str = "file-store:key";
const FULL_KEYS: [&str; 5] = [SOURCE_ID_KEY, TABLE_KEY, KEY_KEY, ROW_KEY, FINGERPRINT_KEY];
const ENTITY_TABLES: &[&str] = &[
    "persons",
    "actor_accounts",
    "resources",
    "tag_concepts",
    "provider_tags",
    "tag_aliases",
    "blobs",
    "artifacts",
    "artifact_variants",
    "views",
    "view_nodes",
    "artifact_sources",
    "provider_tag_mappings",
    "view_paths",
];

struct Seed {
    name: &'static str,
    table: &'static str,
    fields: Map<String, Value>,
}

fn seed(name: &'static str, table: &'static str, overrides: Value) -> Seed {
    let definition = TABLES
        .iter()
        .find(|candidate| candidate.name == table)
        .unwrap();
    let mut fields: Map<String, Value> = definition
        .columns()
        .into_iter()
        .map(|(name, kind)| {
            let value = match kind {
                "i" => json!(1),
                "r" => json!(0.375),
                "t" => json!(format!("{table}:{name}")),
                "b" => json!("ab".repeat(32)),
                _ => unreachable!(),
            };
            (name.into(), value)
        })
        .collect();
    if !definition.metadata_pointers().is_empty() {
        fields.insert("metadata_json".into(), json!({}));
    }
    for (name, value) in overrides.as_object().unwrap() {
        assert!(
            fields.contains_key(name),
            "unknown fixture field {table}.{name}"
        );
        fields.insert(name.clone(), value.clone());
    }
    Seed {
        name,
        table,
        fields,
    }
}

fn all_seeds() -> Vec<Seed> {
    // Distinct values fill every allowed column; explicit overrides define the
    // graph independently of mapping::links. Long fields belong to multi-edge rows.
    let long = "Cafe\u{301} / 完整来源字段 / ".repeat(200);
    // The source path is preserved in the raw row, presentation and indexed
    // scalar. Keep the complete owner inside the shared 16 KiB property bound.
    let source_path = format!("original/{}/leaf.bin", "Cafe\u{301}🦋".repeat(90));
    vec![
        seed("person", "persons", json!({})),
        seed(
            "account",
            "actor_accounts",
            json!({"merged_into_actor_account_id": 2}),
        ),
        seed(
            "merged-account",
            "actor_accounts",
            json!({"id": 2, "merged_into_actor_account_id": null}),
        ),
        seed("work", "resources", json!({})),
        seed("other-work", "resources", json!({"id": 2})),
        seed("tag", "tag_concepts", json!({})),
        seed("scope", "tag_concepts", json!({"id": 2})),
        seed("provider", "provider_tags", json!({})),
        seed(
            "alias",
            "tag_aliases",
            json!({"alias": "Cafe\u{301}", "language": null}),
        ),
        seed("blob", "blobs", json!({"size_bytes": 4096})),
        seed("artifact", "artifacts", json!({})),
        seed(
            "other-artifact",
            "artifacts",
            json!({"id": 2, "resource_id": 2}),
        ),
        seed("variant", "artifact_variants", json!({})),
        seed("view", "views", json!({"name": "source-view"})),
        seed(
            "node",
            "view_nodes",
            json!({"node_kind": "virtual_dir", "target_type": "resource"}),
        ),
        seed(
            "child-node",
            "view_nodes",
            json!({"id": 2, "node_kind": "virtual_dir", "target_type": "resource", "target_id": 2}),
        ),
        seed(
            "artifact-source",
            "artifact_sources",
            json!({"rel_path": source_path, "source_view": "source-view"}),
        ),
        seed("blob-row", "artifact_blobs", json!({"role": long})),
        seed(
            "artifact-link",
            "artifact_links",
            json!({"right_artifact_id": 2}),
        ),
        seed(
            "resource-edge",
            "resource_edges",
            json!({"child_resource_id": 2}),
        ),
        seed("person-actor", "person_actor_links", json!({})),
        seed(
            "authored",
            "resource_actor_roles",
            json!({"role": "author"}),
        ),
        seed(
            "mapping",
            "provider_tag_mappings",
            json!({"scope_concept_id": 2, "status": "verified", "source": long}),
        ),
        seed(
            "tag-edge",
            "tag_edges",
            json!({"child_concept_id": 2, "relation": "broader"}),
        ),
        seed(
            "tagging",
            "taggings",
            json!({"target_type": "resource", "scope_concept_id": 2, "source": long}),
        ),
        seed(
            "entry",
            "view_edges",
            json!({"child_node_id": 2, "name": "child directory"}),
        ),
        seed("entry-source", "view_edge_sources", json!({})),
        seed(
            "path",
            "view_paths",
            json!({"parent_path_id": null, "rel_path": source_path}),
        ),
        seed(
            "child-path",
            "view_paths",
            json!({"id": 2, "node_id": 2, "artifact_id": 2}),
        ),
    ]
}

async fn insert_seeds(fixture: &Fixture, seeds: &[Seed]) {
    let connection = source::connect(&fixture.source_path, false).await.unwrap();
    for seed in seeds {
        let table = TABLES
            .iter()
            .find(|table| table.name == seed.table)
            .unwrap();
        let mut fields: Vec<(&str, Cell)> = table
            .columns()
            .into_iter()
            .map(|(name, kind)| {
                let value = &seed.fields[name];
                let cell = match kind {
                    "i" => value.as_i64().into(),
                    "r" => value.as_f64().into(),
                    "t" => value.as_str().map(str::to_owned).into(),
                    "b" => value
                        .as_str()
                        .map(|hex| {
                            (0..hex.len())
                                .step_by(2)
                                .map(|index| {
                                    u8::from_str_radix(&hex[index..index + 2], 16).unwrap()
                                })
                                .collect::<Vec<_>>()
                        })
                        .into(),
                    _ => unreachable!(),
                };
                (name, cell)
            })
            .collect();
        if let Some(metadata) = seed.fields.get("metadata_json") {
            fields.push((
                "metadata_json",
                serde_json::to_string(metadata).unwrap().into(),
            ));
        }
        insert(&connection, seed.table, &fields).await;
    }
    connection.close().await.unwrap();
}

async fn read_rows(open: &Opened, seeds: &[Seed]) -> BTreeMap<&'static str, Row> {
    let mut rows = BTreeMap::new();
    for table in TABLES {
        let actual = open.source.page(*table, None, 128).await.unwrap();
        let expected: Vec<_> = seeds
            .iter()
            .filter(|seed| seed.table == table.name)
            .collect();
        assert_eq!(actual.len(), expected.len(), "{}", table.name);
        for seed in expected {
            // Independent raw-row oracle: original scalar columns plus only the
            // explicitly selected source pointers, preserving absent vs null.
            let mut expected_fields = seed.fields.clone();
            if let Some(metadata) = expected_fields.remove("metadata_json") {
                let pointers = table
                    .metadata_pointers()
                    .iter()
                    .filter_map(|(pointer, _)| {
                        metadata
                            .pointer(pointer)
                            .map(|value| ((*pointer).to_owned(), value.clone()))
                    })
                    .collect::<Map<_, _>>();
                expected_fields.insert(source::METADATA_POINTERS_KEY.into(), json!(pointers));
            }
            let matches: Vec<_> = actual
                .iter()
                .filter(|row| row.fields == expected_fields)
                .collect();
            assert_eq!(matches.len(), 1, "{} lost an allowed field", seed.name);
            assert_eq!(matches[0].fingerprint, digest(&expected_fields).unwrap());
            assert!(rows.insert(seed.name, matches[0].clone()).is_none());
        }
    }
    rows
}

// (source row, parent Item, child Item, relation, slot). These are product/source
// expectations, deliberately not generated with the importer's mapping functions.
type ExpectedLink = (
    &'static str,
    &'static str,
    &'static str,
    &'static str,
    &'static str,
);
const LINKS: &[ExpectedLink] = &[
    (
        "account",
        "account",
        "merged-account",
        "file-store:merged_into",
        "merged_into",
    ),
    (
        "artifact",
        "work",
        "artifact",
        "file-store:artifact",
        "resource",
    ),
    (
        "other-artifact",
        "other-work",
        "other-artifact",
        "file-store:artifact",
        "resource",
    ),
    (
        "variant",
        "artifact",
        "variant",
        "file-store:variant",
        "variant",
    ),
    ("alias", "alias", "tag", "trove:tag_alias", "alias"),
    (
        "artifact-source",
        "artifact-source",
        "artifact",
        "file-store:source_artifact",
        "artifact",
    ),
    (
        "artifact-source",
        "artifact-source",
        "view",
        "file-store:source_view",
        "view",
    ),
    ("node", "node", "view", "file-store:in_view", "view"),
    ("node", "node", "work", "file-store:target", "target"),
    (
        "child-node",
        "child-node",
        "view",
        "file-store:in_view",
        "view",
    ),
    (
        "child-node",
        "child-node",
        "other-work",
        "file-store:target",
        "target",
    ),
    ("blob-row", "artifact", "blob", "file-store:blob", "blob"),
    (
        "blob-row",
        "variant",
        "blob",
        "file-store:variant_blob",
        "variant_blob",
    ),
    ("blob-row", "work", "blob", "trove:file", "work_file"),
    (
        "artifact-link",
        "artifact",
        "other-artifact",
        "file-store:artifact_link",
        "assertion",
    ),
    (
        "resource-edge",
        "work",
        "other-work",
        "file-store:resource_edge",
        "assertion",
    ),
    (
        "person-actor",
        "person",
        "account",
        "trove:identity",
        "identity",
    ),
    ("authored", "account", "work", "trove:authored", "authored"),
    (
        "mapping",
        "mapping",
        "provider",
        "file-store:mapping_provider",
        "provider",
    ),
    (
        "mapping",
        "mapping",
        "tag",
        "file-store:mapping_concept",
        "concept",
    ),
    ("mapping", "provider", "tag", "trove:tag_alias", "alias"),
    (
        "mapping",
        "mapping",
        "scope",
        "file-store:mapping_scope",
        "scope",
    ),
    ("tag-edge", "scope", "tag", "trove:tag_parent", "parent"),
    ("tagging", "work", "tag", "trove:tagged", "tag"),
    (
        "entry",
        "node",
        "child-node",
        "weft:directory_entry",
        "entry",
    ),
    (
        "entry-source",
        "child-node",
        "artifact-source",
        "file-store:entry_source",
        "source",
    ),
    (
        "entry-source",
        "artifact-source",
        "path",
        "file-store:source_path",
        "source_path",
    ),
    ("path", "path", "node", "file-store:path_node", "node"),
    ("path", "path", "view", "file-store:path_view", "view"),
    (
        "path",
        "path",
        "artifact",
        "file-store:path_artifact",
        "artifact",
    ),
    ("path", "path", "blob", "file-store:path_blob", "blob"),
    (
        "child-path",
        "child-path",
        "child-node",
        "file-store:path_node",
        "node",
    ),
    (
        "child-path",
        "child-path",
        "view",
        "file-store:path_view",
        "view",
    ),
    (
        "child-path",
        "path",
        "child-path",
        "file-store:path_parent",
        "parent",
    ),
    (
        "child-path",
        "child-path",
        "other-artifact",
        "file-store:path_artifact",
        "artifact",
    ),
    (
        "child-path",
        "child-path",
        "blob",
        "file-store:path_blob",
        "blob",
    ),
];

fn assertion(source_id: &str, row: &Row, slot: &str) -> String {
    format!(
        "{source_id}/{}/{}/{slot}",
        row.table.name,
        digest(&row.key).unwrap()
    )
}

async fn imported_items(
    library: &Library,
    source_id: &str,
    rows: &BTreeMap<&'static str, Row>,
) -> BTreeMap<&'static str, Item> {
    let page = library
        .query(
            ItemQuery {
                scope: ItemQueryScope::All,
                predicate: Default::default(),
                order: Vec::new(),
            },
            String::new(),
            128,
        )
        .await
        .unwrap();
    assert!(!page.has_more);
    let mut items = BTreeMap::new();
    for entry in page.entries {
        let item = library.get(entry.item.id).await.unwrap();
        if !item.properties.contains_key(SOURCE_ID_KEY) {
            continue;
        }
        assert_eq!(item.properties[SOURCE_ID_KEY], source_id);
        let (&name, _) = rows
            .iter()
            .find(|(_, row)| {
                item.properties.get(TABLE_KEY) == Some(&json!(row.table.name))
                    && item.properties.get(KEY_KEY) == Some(&json!(row.key))
            })
            .expect("unexpected source-record Item");
        assert!(ENTITY_TABLES.contains(&rows[name].table.name));
        assert!(
            items.insert(name, item).is_none(),
            "duplicate Item for {name}"
        );
    }
    items
}

async fn query_edge(library: &Library, parent: &str, relation: &str, provenance: &str) -> ItemEdge {
    let page = library
        .query(
            ItemQuery {
                scope: ItemQueryScope::Children {
                    parent: parent.into(),
                    relation: relation.into(),
                },
                predicate: ItemPredicate::ScopeEdge {
                    predicate: ItemFilter {
                        types: Vec::new(),
                        properties: vec![ItemPropertyFilter {
                            path: vec![mapping::ASSERTION_KEY.into()],
                            operator: ItemPropertyOperator::Eq,
                            value: ItemScalar::String(provenance.into()),
                        }],
                    }
                    .into(),
                },
                order: Vec::new(),
            },
            String::new(),
            128,
        )
        .await
        .unwrap();
    assert!(!page.has_more);
    assert_eq!(page.entries.len(), 1, "{relation}: {provenance}");
    page.entries.into_iter().next().unwrap().edge.unwrap()
}

fn check_record(record: &source_records::Record, source_id: &str, row: &Row) {
    assert_eq!(record.source_id, source_id);
    assert_eq!(record.table, row.table.name);
    assert_eq!(record.key, row.key);
    assert_eq!(record.fields, row.fields);
    assert_eq!(record.fingerprint, row.fingerprint);
    assert_eq!(record.fingerprint, digest(&record.fields).unwrap());
    record.check(source_id, row).unwrap();
}

fn edge_anchor(edge: &ItemEdge) -> Anchor {
    Anchor::Edge {
        parent: edge.parent.clone(),
        child: edge.child.clone(),
        relation: edge.relation.clone(),
        assertion: edge.properties[mapping::ASSERTION_KEY]
            .as_str()
            .unwrap()
            .into(),
    }
}

struct Graph {
    items: BTreeMap<&'static str, Item>,
    edges: BTreeMap<(&'static str, &'static str), ItemEdge>,
}

impl Graph {
    fn ids(&self) -> BTreeMap<String, String> {
        self.items
            .iter()
            .map(|(name, item)| (format!("{name}/entity"), item.summary.id.clone()))
            .chain(
                self.edges
                    .iter()
                    .map(|((name, slot), edge)| (format!("{name}/{slot}"), edge.id.clone())),
            )
            .collect()
    }
}

async fn check_graph(
    library: &Library,
    source_id: &str,
    schema_items: u64,
    rows: &BTreeMap<&'static str, Row>,
) -> Graph {
    let state = library.state().await.unwrap();
    assert_eq!(rows.len(), 29);
    assert_eq!(
        state.item_count,
        schema_items + 20,
        "no extra source-record Items"
    );
    assert_eq!(
        state.edge_count, 36,
        "one tagging assertion and one proven Source-to-Path edge, no source-record Edges"
    );
    let items = imported_items(library, source_id, rows).await;
    assert_eq!(items.len(), 20);
    let mut full_rows = BTreeMap::<&str, usize>::new();
    for (&name, item) in &items {
        assert!(!item.properties.contains_key(RECORD_KEY));
        check_record(
            &source_records::resolve(library, &item.properties)
                .await
                .unwrap(),
            source_id,
            &rows[name],
        );
        assert_eq!(item.properties[ROW_KEY], json!(rows[name].fields));
        *full_rows.entry(name).or_default() += 1;
    }
    let mut actual_edges = BTreeMap::new();
    for &(name, parent, child, relation, slot) in LINKS {
        let row = &rows[name];
        let provenance = assertion(source_id, row, slot);
        let edge = query_edge(library, &items[parent].summary.id, relation, &provenance).await;
        assert_eq!(edge.parent, items[parent].summary.id);
        assert_eq!(edge.child, items[child].summary.id);
        assert_eq!(edge.relation, relation);
        assert!(edge.alive && edge.visible);
        assert_eq!(edge.properties["trove:source"], provenance);
        assert_eq!(edge.properties["trove:confirmed"], name == "mapping");
        if name == "authored" {
            assert_eq!(edge.properties["trove:role"], "author");
        }
        if name == "tag-edge" {
            assert_eq!(edge.properties["file-store:relation"], "broader");
        }
        if name == "tagging" {
            use trove_core::library::catalog::facts::{PROVIDER_TAG_REF, TAG_SCOPE_REF};
            assert_eq!(edge.properties[TAG_SCOPE_REF], items["scope"].summary.id);
            assert_eq!(
                edge.properties[PROVIDER_TAG_REF],
                items["provider"].summary.id
            );
        }
        let record = source_records::resolve(library, &edge.properties)
            .await
            .unwrap();
        check_record(&record, source_id, row);
        let primary = LINKS.iter().find(|link| link.0 == name).unwrap();
        if !items.contains_key(name) && primary.4 == slot {
            assert!(!edge.properties.contains_key(RECORD_KEY));
            assert_eq!(edge.properties[ROW_KEY], json!(row.fields));
            *full_rows.entry(name).or_default() += 1;
        } else {
            for key in FULL_KEYS {
                assert!(
                    !edge.properties.contains_key(key),
                    "{name}/{slot} duplicates {key}"
                );
            }
            let anchor = if let Some(item) = items.get(name) {
                Anchor::Item {
                    id: item.summary.id.clone(),
                }
            } else {
                Anchor::Edge {
                    parent: items[primary.1].summary.id.clone(),
                    child: items[primary.2].summary.id.clone(),
                    relation: primary.3.into(),
                    assertion: assertion(source_id, row, primary.4),
                }
            };
            assert_eq!(
                edge.properties[RECORD_KEY],
                serde_json::to_value(anchor).unwrap()
            );
        }
        assert!(actual_edges.insert((name, slot), edge).is_none());
    }
    assert_eq!(full_rows.len(), rows.len());
    assert!(full_rows.values().all(|count| *count == 1));
    assert_eq!(actual_edges.len(), 36);
    for relation in ["file-store:tag_scope", "file-store:tag_provider"] {
        let page = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Children {
                        parent: items["work"].summary.id.clone(),
                        relation: relation.into(),
                    },
                    predicate: Default::default(),
                    order: Vec::new(),
                },
                String::new(),
                1,
            )
            .await
            .unwrap();
        assert!(page.entries.is_empty() && !page.has_more);
    }
    assert_eq!(
        actual_edges[&("entry-source", "source")].properties["file-store:entry_id"],
        actual_edges[&("entry", "entry")].id
    );
    Graph {
        items,
        edges: actual_edges,
    }
}

async fn imported_fixture() -> (Fixture, Opened, BTreeMap<&'static str, Row>, Graph) {
    let fixture = Fixture::new().await;
    let seeds = all_seeds();
    insert_seeds(&fixture, &seeds).await;
    let open = fixture.open(false).await;
    let rows = read_rows(&open, &seeds).await;
    let mut engine = open.engine(true, None);
    engine.page_size = 128;
    engine.run(&mut open.reports()).await.unwrap();
    let graph = check_graph(
        &open.library,
        &open.source.source_id,
        open.schema_items,
        &rows,
    )
    .await;
    (fixture, open, rows, graph)
}

fn resource_view_seeds(parent_view: i64) -> [Seed; 6] {
    [
        seed("work", "resources", json!({})),
        seed("view", "views", json!({})),
        seed("other-view", "views", json!({"id": 2})),
        seed(
            "parent",
            "view_nodes",
            json!({"view_id": parent_view, "node_kind": "resource", "target_type": "resource"}),
        ),
        seed(
            "child",
            "view_nodes",
            json!({"id": 2, "node_kind": "resource", "target_type": "resource"}),
        ),
        seed(
            "entry",
            "view_edges",
            json!({"child_node_id": 2, "name": "child"}),
        ),
    ]
}

#[tokio::test]
async fn resource_view_nodes_own_directory_roles_only_when_they_have_entries() {
    let fixture = Fixture::new().await;
    let seeds = resource_view_seeds(1);
    insert_seeds(&fixture, &seeds).await;
    for reopen in [false, true] {
        let open = fixture.open(reopen).await;
        let mut reports = open.reports();
        open.engine(!reopen, None).run(&mut reports).await.unwrap();
        assert_eq!(reports["view_edges"].edges_sampled, 1);
        let rows = read_rows(&open, &seeds).await;
        assert!(rows["parent"].has_view_children);
        assert!(!rows["child"].has_view_children);
        let items = imported_items(&open.library, &open.source.source_id, &rows).await;
        let parent = &items["parent"].summary;
        let child = &items["child"].summary;
        let mut types = parent.types.clone();
        types.sort();
        assert_eq!(
            types,
            ["file-store:view_node", "trove:folder", "weft:directory"]
        );
        assert_eq!(child.types, ["file-store:view_node"]);
        let entries = edges(&open, &parent.id, "weft:directory_entry").await;
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].item.id, child.id);
        let issues = open.library.schema_issues(String::new(), 1).await.unwrap();
        assert!(issues.entries.is_empty() && !issues.has_more);
        open.close().await;
    }
}

#[tokio::test]
async fn a_cross_view_edge_reports_schema_violation_and_independent_close_timing() {
    let fixture = Fixture::new().await;
    let seeds = resource_view_seeds(2);
    insert_seeds(&fixture, &seeds).await;
    let timing = crate::apply_timing::Collector::default();
    let _subscriber = tracing::subscriber::set_default(timing.subscriber());
    let report = initialization_tests::execute_command(
        &fixture,
        &fixture._directory.path().join("destination"),
        crate::Command::Import,
        None,
    )
    .await;
    assert_eq!(
        report.operation.error,
        Some("command_apply:schema_violation")
    );
    assert!(report.metrics.operation_seconds > 0.0);
    assert!(report.metrics.owner_close_seconds > 0.0);
    assert!(report.metrics.cleanup_seconds >= report.metrics.owner_close_seconds);
    assert!(report.close["owner"].ok);
    let trace = crate::apply_timing::report(Some(&timing));
    assert_eq!(trace["enabled"], true);
    let phases = trace["phases"].as_array().unwrap();
    for outcome in ["transaction_commit", "transaction_rollback"] {
        let entry = phases
            .iter()
            .find(|entry| entry["phase"] == outcome)
            .unwrap();
        assert!(entry["count"].as_u64().unwrap() > 0, "{outcome}");
    }
}

#[tokio::test]
async fn all_tables_resolve_complete_rows_once_without_journal_after_reopen() {
    let (fixture, open, rows, graph) = imported_fixture().await;
    assert_eq!(TABLES.len(), 23);
    let mut reports = open.reports();
    open.engine(false, None).run(&mut reports).await.unwrap();
    for table in TABLES {
        let expected = LINKS
            .iter()
            .filter(|link| rows[link.0].table.name == table.name)
            .count();
        assert_eq!(
            reports[table.name].edges_sampled, expected as u64,
            "{} must audit every slot",
            table.name
        );
    }
    let source_id = open.source.source_id.clone();
    let schema_items = open.schema_items;
    open.close().await;

    // Reopen only the Library. The source snapshot and import journal are closed;
    // every resolver input below comes from a fresh get/query on that Library.
    let owner = Owner::open_existing(&format!("sqlite:{}", fixture.store_path.display()))
        .await
        .unwrap();
    let library = Library::local(owner.clone(), source_id.clone());
    let reopened = check_graph(&library, &source_id, schema_items, &rows).await;
    assert_eq!(reopened.ids(), graph.ids());
    drop(library);
    owner.close().await.unwrap();
}

async fn apply_changes(open: &Opened, mutations: Vec<ItemMutation>) -> ItemMutationResult {
    let result = open
        .library
        .apply(
            format!("source-record-test:{}", uuid::Uuid::now_v7()),
            None,
            mutations,
        )
        .await
        .unwrap();
    assert!(result.receipt.applied && result.receipt.durable);
    result
}

#[derive(Clone, Copy)]
enum Stored<'a> {
    Item(&'a Item),
    Edge(&'a ItemEdge),
}

impl Stored<'_> {
    fn edit(self, key: &str, value: Option<Value>) -> ItemMutation {
        match self {
            Self::Item(item) => ItemMutation::SetProperty {
                item: ItemRef::Id(item.summary.id.clone()),
                key: key.into(),
                value,
            },
            Self::Edge(edge) => ItemMutation::EditEdgeProperties {
                edge_id: edge.id.clone(),
                mutations: vec![match value {
                    Some(value) => ItemPropertyMutation::MapSet {
                        path: Vec::new(),
                        key: key.into(),
                        value: ItemPropertyValue::Json(value),
                    },
                    None => ItemPropertyMutation::MapDelete {
                        path: Vec::new(),
                        key: key.into(),
                    },
                }],
            },
        }
    }

    async fn read(self, library: &Library) -> ItemProperties {
        match self {
            Self::Item(item) => {
                library
                    .get(item.summary.id.clone())
                    .await
                    .unwrap()
                    .properties
            }
            Self::Edge(edge) => {
                query_edge(
                    library,
                    &edge.parent,
                    &edge.relation,
                    edge.properties[mapping::ASSERTION_KEY].as_str().unwrap(),
                )
                .await
                .properties
            }
        }
    }
}

async fn resolve_error(library: &Library, properties: &ItemProperties, expected: &str) {
    assert_eq!(
        source_records::resolve(library, properties)
            .await
            .unwrap_err()
            .0,
        expected
    );
}

async fn audit_rejects(open: &Opened) {
    let error = open
        .engine(false, None)
        .run(&mut open.reports())
        .await
        .unwrap_err();
    assert!(
        matches!(
            error.0,
            "source_record_anchor"
                | "source_record"
                | "source_record_mismatch"
                | "entity_audit"
                | "edge_audit"
        ),
        "unexpected audit failure: {error:?}"
    );
}

#[tokio::test]
async fn malformed_locators_and_duplicated_identity_are_rejected() {
    let (_fixture, open, _rows, graph) = imported_fixture().await;
    for original in [
        &graph.edges[&("mapping", "provider")].properties,
        &graph.edges[&("blob-row", "work_file")].properties,
    ] {
        for locator in [
            Value::Null,
            json!("not an address"),
            json!([]),
            json!({}),
            json!({"kind": "item"}),
            json!({"kind": "item", "id": 7}),
            json!({"kind": "Item", "id": graph.items["mapping"].summary.id}),
            json!({"kind": "item", "id": graph.items["mapping"].summary.id, "unknown": true}),
            json!({"kind": "edge", "parent": graph.items["artifact"].summary.id}),
            json!({"kind": "edge", "parent": "p", "child": "c", "relation": "r", "assertion": "a", "id": "forbidden-edge-uuid"}),
        ] {
            let mut properties = original.clone();
            properties.insert(RECORD_KEY.into(), locator);
            resolve_error(&open.library, &properties, "source_record_anchor").await;
        }
        for key in FULL_KEYS {
            let mut properties = original.clone();
            properties.insert(key.into(), json!("duplicated identity"));
            resolve_error(&open.library, &properties, "source_record_anchor").await;
        }
    }
    open.close().await;
}

#[tokio::test]
async fn item_anchors_reject_missing_wrong_deleted_and_indirect_targets() {
    let (_fixture, open, rows, graph) = imported_fixture().await;
    let derived = &graph.edges[&("mapping", "provider")].properties;
    for id in [uuid::Uuid::now_v7().to_string(), "not-an-item-id".into()] {
        let mut properties = derived.clone();
        properties.insert(
            RECORD_KEY.into(),
            serde_json::to_value(Anchor::Item { id }).unwrap(),
        );
        resolve_error(&open.library, &properties, "source_record_anchor").await;
    }
    let mut wrong = derived.clone();
    wrong.insert(
        RECORD_KEY.into(),
        serde_json::to_value(Anchor::Item {
            id: graph.items["provider"].summary.id.clone(),
        })
        .unwrap(),
    );
    resolve_error(&open.library, &wrong, "source_record_mismatch").await;

    let anchor = &graph.items["mapping"];
    apply_changes(
        &open,
        vec![Stored::Item(anchor).edit(
            RECORD_KEY,
            Some(json!({
                "kind": "item", "id": anchor.summary.id,
            })),
        )],
    )
    .await;
    resolve_error(&open.library, derived, "source_record_anchor").await;
    apply_changes(&open, vec![Stored::Item(anchor).edit(RECORD_KEY, None)]).await;

    apply_changes(
        &open,
        vec![ItemMutation::Delete {
            item: ItemRef::Id(anchor.summary.id.clone()),
        }],
    )
    .await;
    resolve_error(&open.library, derived, "source_record_anchor").await;
    apply_changes(
        &open,
        vec![ItemMutation::Restore {
            item: ItemRef::Id(anchor.summary.id.clone()),
        }],
    )
    .await;
    check_record(
        &source_records::resolve(&open.library, derived)
            .await
            .unwrap(),
        &open.source.source_id,
        &rows["mapping"],
    );
    open.close().await;
}

#[tokio::test]
async fn edge_anchors_reject_wrong_endpoints_missing_ambiguous_and_invisible_targets() {
    let (_fixture, open, rows, graph) = imported_fixture().await;
    let primary = &graph.edges[&("blob-row", "blob")];
    let derived = &graph.edges[&("blob-row", "work_file")].properties;
    let correct = serde_json::to_value(edge_anchor(primary)).unwrap();
    for (field, value) in [
        ("parent", graph.items["other-artifact"].summary.id.clone()),
        ("child", graph.items["variant"].summary.id.clone()),
        ("relation", "file-store:missing-relation".into()),
        ("assertion", "missing-assertion".into()),
        ("parent", uuid::Uuid::now_v7().to_string()),
        ("child", uuid::Uuid::now_v7().to_string()),
    ] {
        let mut locator = correct.clone();
        locator[field] = json!(value);
        let mut properties = derived.clone();
        properties.insert(RECORD_KEY.into(), locator);
        resolve_error(&open.library, &properties, "source_record_anchor").await;
    }
    let mut wrong = derived.clone();
    wrong.insert(
        RECORD_KEY.into(),
        serde_json::to_value(edge_anchor(&graph.edges[&("tagging", "tag")])).unwrap(),
    );
    resolve_error(&open.library, &wrong, "source_record_mismatch").await;

    let duplicate = apply_changes(
        &open,
        vec![ItemMutation::Link {
            temp_id: "duplicate".into(),
            parent: ItemRef::Id(primary.parent.clone()),
            child: ItemRef::Id(primary.child.clone()),
            relation: primary.relation.clone(),
            types: primary.types.clone(),
            name: primary.name.clone(),
            properties: primary.properties.clone(),
            order: ItemOrderTarget::End,
        }],
    )
    .await;
    resolve_error(&open.library, derived, "source_record_anchor").await;
    apply_changes(
        &open,
        vec![ItemMutation::Unlink {
            edge_id: duplicate.created_edges["duplicate"].clone(),
        }],
    )
    .await;

    apply_changes(
        &open,
        vec![Stored::Edge(primary).edit(RECORD_KEY, Some(correct))],
    )
    .await;
    resolve_error(&open.library, derived, "source_record_anchor").await;
    apply_changes(&open, vec![Stored::Edge(primary).edit(RECORD_KEY, None)]).await;
    apply_changes(
        &open,
        vec![ItemMutation::Unlink {
            edge_id: primary.id.clone(),
        }],
    )
    .await;
    resolve_error(&open.library, derived, "source_record_anchor").await;
    apply_changes(
        &open,
        vec![ItemMutation::RestoreEdge {
            edge_id: primary.id.clone(),
        }],
    )
    .await;

    // The derived work/file edge stays visible when the primary artifact is dead.
    apply_changes(
        &open,
        vec![ItemMutation::Delete {
            item: ItemRef::Id(primary.parent.clone()),
        }],
    )
    .await;
    let visible = query_edge(
        &open.library,
        &graph.items["work"].summary.id,
        "trove:file",
        derived[mapping::ASSERTION_KEY].as_str().unwrap(),
    )
    .await;
    resolve_error(&open.library, &visible.properties, "source_record_anchor").await;
    apply_changes(
        &open,
        vec![ItemMutation::Restore {
            item: ItemRef::Id(primary.parent.clone()),
        }],
    )
    .await;
    check_record(
        &source_records::resolve(&open.library, derived)
            .await
            .unwrap(),
        &open.source.source_id,
        &rows["blob-row"],
    );
    open.close().await;
}

#[tokio::test]
async fn v8_pointer_maps_resolve_sql_null_empty_and_all_scalar_kinds() {
    let fixture = Fixture::new().await;
    let mut seeds = Vec::new();
    for table in ["artifacts", "view_nodes"] {
        let mut absent = seed("sql-null", table, json!({"id": 1}));
        absent.fields.remove("metadata_json");
        seeds.push(absent);
        seeds.push(seed("empty", table, json!({"id": 2})));
        seeds.push(seed(
            "scalars",
            table,
            json!({"id": 3, "metadata_json": {
                "local_import": {
                    "first_imported_at": null,
                    "last_imported_at": "1969-12-31T23:59:59Z",
                    "filesystem": {
                        "source_created_time_ns": 9_007_199_254_740_993_i64,
                        "source_modified_time_ns": -0.375
                    }
                },
                "external_media": {
                    "provider": true,
                    "identity": {"provider_item_id": "item", "provider_file_id": null},
                    "media": {"index": -1, "local_filename": "Cafe\u{301}.jpg"}
                }
            }}),
        ));
    }
    insert_seeds(&fixture, &seeds).await;
    let open = fixture.open(false).await;
    for table in TABLES
        .iter()
        .filter(|table| ["artifacts", "view_nodes"].contains(&table.name))
    {
        let rows = open.source.page(*table, None, 128).await.unwrap();
        assert_eq!(rows.len(), 3);
        for row in rows {
            let mut expected = Map::new();
            if row.integer("id") == Some(3) {
                expected = json!({
                    "/local_import/first_imported_at": null,
                    "/local_import/last_imported_at": "1969-12-31T23:59:59Z",
                    "/local_import/filesystem/source_created_time_ns": 9_007_199_254_740_993_i64,
                    "/local_import/filesystem/source_modified_time_ns": -0.375
                })
                .as_object()
                .unwrap()
                .clone();
                if table.name == "artifacts" {
                    expected.extend(
                        json!({
                            "/external_media/provider": true,
                            "/external_media/identity/provider_item_id": "item",
                            "/external_media/identity/provider_file_id": null,
                            "/external_media/media/index": -1,
                            "/external_media/media/local_filename": "Cafe\u{301}.jpg"
                        })
                        .as_object()
                        .unwrap()
                        .clone(),
                    );
                }
            }
            assert_eq!(row.fields[source::METADATA_POINTERS_KEY], json!(expected));
            let properties = source_records::properties(&open.source.source_id, &row);
            let record = source_records::resolve(&open.library, &properties)
                .await
                .unwrap();
            check_record(&record, &open.source.source_id, &row);
        }
    }
    open.close().await;
}

#[tokio::test]
async fn v8_source_records_reject_noncanonical_shapes_with_valid_fingerprints() {
    let fixture = Fixture::new().await;
    let seeds = all_seeds();
    insert_seeds(&fixture, &seeds).await;
    let open = fixture.open(false).await;
    let rows = read_rows(&open, &seeds).await;
    for row in rows.values() {
        let record = source_records::resolve(
            &open.library,
            &source_records::properties(&open.source.source_id, row),
        )
        .await
        .unwrap();
        check_record(&record, &open.source.source_id, row);
    }

    let source_id = open.source.source_id.clone();
    let rewritten = |row: &Row, fields: Map<String, Value>| {
        let mut properties = source_records::properties(&source_id, row);
        // Recompute the full digest so malformed shapes cannot be rejected only
        // by a stale fingerprint. Each case keeps the original source key.
        properties.insert(FINGERPRINT_KEY.into(), json!(digest(&fields).unwrap()));
        properties.insert(ROW_KEY.into(), json!(fields));
        properties
    };
    for (name, scalar) in [("artifact", "original_filename"), ("node", "default_name")] {
        let row = &rows[name];
        let mut invalid = Vec::new();
        let mut missing_map = row.fields.clone();
        missing_map.remove(source::METADATA_POINTERS_KEY);
        invalid.push(missing_map);
        for map in [json!(null), json!([]), json!("{}"), json!(true), json!(1)] {
            let mut fields = row.fields.clone();
            fields.insert(source::METADATA_POINTERS_KEY.into(), map);
            invalid.push(fields);
        }
        for map in [
            json!({"/local_import/import_count": 1}),
            json!({"/local_import/first_imported_at": {"nested": "not scalar"}}),
            json!({"/local_import/first_imported_at": []}),
            json!({"/local_import/first_imported_at": "embedded\0nul"}),
        ] {
            let mut fields = row.fields.clone();
            fields.insert(source::METADATA_POINTERS_KEY.into(), map);
            invalid.push(fields);
        }
        for extra in ["metadata_json", "not_allowlisted"] {
            let mut fields = row.fields.clone();
            fields.insert(extra.into(), json!({}));
            invalid.push(fields);
        }
        let mut missing_scalar = row.fields.clone();
        missing_scalar.remove(scalar);
        invalid.push(missing_scalar.clone());
        // An unknown field must not replace a required column at the same length.
        missing_scalar.insert("replacement".into(), json!("scalar"));
        invalid.push(missing_scalar);
        for fields in invalid {
            resolve_error(&open.library, &rewritten(row, fields), "source_record").await;
        }

        let mut changed = row.fields.clone();
        changed.get_mut(source::METADATA_POINTERS_KEY).unwrap()["/local_import/first_imported_at"] =
            json!("2024-02-29");
        let mut stale = source_records::properties(&source_id, row);
        stale.insert(ROW_KEY.into(), json!(changed));
        resolve_error(&open.library, &stale, "source_record").await;
    }
    // Artifact-only pointers cannot be attached to a View node. Tables with no
    // selected pointers cannot gain even an empty metadata map.
    let row = &rows["node"];
    let mut fields = row.fields.clone();
    fields.insert(
        source::METADATA_POINTERS_KEY.into(),
        json!({"/external_media/provider": "site-a"}),
    );
    resolve_error(&open.library, &rewritten(row, fields), "source_record").await;
    for row in rows
        .values()
        .filter(|row| row.table.metadata_pointers().is_empty())
    {
        let mut fields = row.fields.clone();
        fields.insert(source::METADATA_POINTERS_KEY.into(), json!({}));
        resolve_error(&open.library, &rewritten(row, fields), "source_record").await;
    }
    for (name, column, invalid) in [
        (
            "artifact",
            "ordinal",
            vec![json!(true), json!("1"), json!(u64::MAX), json!([])],
        ),
        (
            "artifact",
            "original_filename",
            vec![json!(1), json!({}), json!("embedded\0nul")],
        ),
        (
            "alias",
            "confidence",
            vec![json!(false), json!("0.375"), json!([])],
        ),
        (
            "artifact-source",
            "rel_path_hash",
            vec![json!(1), json!({})],
        ),
    ] {
        let row = &rows[name];
        for value in invalid {
            let mut fields = row.fields.clone();
            fields.insert(column.into(), value);
            resolve_error(&open.library, &rewritten(row, fields), "source_record").await;
        }
    }
    open.close().await;
}

#[tokio::test]
async fn item_and_edge_records_reject_missing_fields_and_fingerprint_corruption() {
    let (_fixture, open, rows, graph) = imported_fixture().await;
    for (stored, original, derived, name, field) in [
        (
            Stored::Item(&graph.items["mapping"]),
            &graph.items["mapping"].properties,
            &graph.edges[&("mapping", "provider")].properties,
            "mapping",
            "source",
        ),
        (
            Stored::Edge(&graph.edges[&("blob-row", "blob")]),
            &graph.edges[&("blob-row", "blob")].properties,
            &graph.edges[&("blob-row", "work_file")].properties,
            "blob-row",
            "role",
        ),
    ] {
        for key in FULL_KEYS {
            apply_changes(&open, vec![stored.edit(key, None)]).await;
            resolve_error(
                &open.library,
                &stored.read(&open.library).await,
                "source_record",
            )
            .await;
            resolve_error(&open.library, derived, "source_record").await;
            apply_changes(&open, vec![stored.edit(key, Some(original[key].clone()))]).await;
        }
        let mut missing = rows[name].fields.clone();
        missing.remove(field);
        let mut extra = rows[name].fields.clone();
        extra.insert("not_allowlisted".into(), json!("must not survive"));
        let mut modified = rows[name].fields.clone();
        modified.insert(field.into(), json!("changed without a new fingerprint"));
        for (key, value) in [
            (FINGERPRINT_KEY, json!("0".repeat(64))),
            (KEY_KEY, json!("[999]")),
            (TABLE_KEY, json!("unknown-table")),
            (SOURCE_ID_KEY, json!(null)),
            (ROW_KEY, json!([])),
            (ROW_KEY, json!(missing)),
            (ROW_KEY, json!(extra)),
            (ROW_KEY, json!(modified)),
        ] {
            apply_changes(&open, vec![stored.edit(key, Some(value))]).await;
            resolve_error(
                &open.library,
                &stored.read(&open.library).await,
                "source_record",
            )
            .await;
            resolve_error(&open.library, derived, "source_record").await;
            audit_rejects(&open).await;
            apply_changes(&open, vec![stored.edit(key, Some(original[key].clone()))]).await;
        }
        check_record(
            &source_records::resolve(&open.library, derived)
                .await
                .unwrap(),
            &open.source.source_id,
            &rows[name],
        );
    }
    open.close().await;
}

#[tokio::test]
async fn source_identity_and_recomputed_fingerprints_must_match_original_rows() {
    let (_fixture, open, rows, graph) = imported_fixture().await;
    for (stored, original, derived, name, field) in [
        (
            Stored::Item(&graph.items["mapping"]),
            &graph.items["mapping"].properties,
            &graph.edges[&("mapping", "provider")].properties,
            "mapping",
            "source",
        ),
        (
            Stored::Edge(&graph.edges[&("blob-row", "blob")]),
            &graph.edges[&("blob-row", "blob")].properties,
            &graph.edges[&("blob-row", "work_file")].properties,
            "blob-row",
            "role",
        ),
    ] {
        apply_changes(
            &open,
            vec![stored.edit(SOURCE_ID_KEY, Some(json!("different-source")))],
        )
        .await;
        resolve_error(&open.library, derived, "source_record_mismatch").await;
        audit_rejects(&open).await;
        apply_changes(
            &open,
            vec![stored.edit(SOURCE_ID_KEY, Some(original[SOURCE_ID_KEY].clone()))],
        )
        .await;

        let mut changed = rows[name].fields.clone();
        changed.insert(
            field.into(),
            json!("valid full row from a different revision"),
        );
        apply_changes(
            &open,
            vec![
                stored.edit(FINGERPRINT_KEY, Some(json!(digest(&changed).unwrap()))),
                stored.edit(ROW_KEY, Some(json!(changed))),
            ],
        )
        .await;
        let resolved = source_records::resolve(&open.library, derived)
            .await
            .unwrap();
        assert_eq!(
            resolved
                .check(&open.source.source_id, &rows[name])
                .unwrap_err()
                .0,
            "source_record_mismatch"
        );
        audit_rejects(&open).await;
        apply_changes(
            &open,
            vec![
                stored.edit(FINGERPRINT_KEY, Some(original[FINGERPRINT_KEY].clone())),
                stored.edit(ROW_KEY, Some(original[ROW_KEY].clone())),
            ],
        )
        .await;
    }
    for (name, slot) in [("mapping", "provider"), ("blob-row", "work_file")] {
        let edge = &graph.edges[&(name, slot)];
        for assertion in [
            Value::Null,
            json!("different-source/table/key/slot"),
            json!(format!(
                "{}/extra",
                edge.properties[mapping::ASSERTION_KEY].as_str().unwrap()
            )),
        ] {
            let mut properties = edge.properties.clone();
            properties.insert(mapping::ASSERTION_KEY.into(), assertion);
            resolve_error(&open.library, &properties, "source_record_mismatch").await;
        }
    }
    open.engine(false, None)
        .run(&mut open.reports())
        .await
        .unwrap();
    open.close().await;
}

#[tokio::test]
async fn audit_checks_every_derived_slot_of_multi_edge_rows() {
    let (_fixture, open, rows, graph) = imported_fixture().await;
    for name in ["mapping", "blob-row", "tagging"] {
        for (_, _, _, _, slot) in LINKS.iter().filter(|link| link.0 == name) {
            let edge = &graph.edges[&(name, *slot)];
            if !edge.properties.contains_key(RECORD_KEY) {
                continue;
            }
            apply_changes(
                &open,
                vec![Stored::Edge(edge).edit(
                    RECORD_KEY,
                    Some(json!({
                        "kind": "item", "id": uuid::Uuid::now_v7().to_string(),
                    })),
                )],
            )
            .await;
            let actual = query_edge(
                &open.library,
                &edge.parent,
                &edge.relation,
                edge.properties[mapping::ASSERTION_KEY].as_str().unwrap(),
            )
            .await;
            resolve_error(&open.library, &actual.properties, "source_record_anchor").await;
            audit_rejects(&open).await;
            apply_changes(
                &open,
                vec![
                    Stored::Edge(edge).edit(RECORD_KEY, Some(edge.properties[RECORD_KEY].clone())),
                ],
            )
            .await;
            check_record(
                &source_records::resolve(&open.library, &edge.properties)
                    .await
                    .unwrap(),
                &open.source.source_id,
                &rows[name],
            );
        }
    }
    open.engine(false, None)
        .run(&mut open.reports())
        .await
        .unwrap();
    open.close().await;
}

fn limited_seeds(table: &str, missing: bool) -> Vec<Seed> {
    let names: &[&str] = if table == "taggings" {
        &["work", "tag", "scope", "provider", "tagging"]
    } else {
        &[
            "work",
            "blob",
            "artifact",
            "other-artifact",
            "variant",
            "blob-row",
        ]
    };
    let mut seeds: Vec<_> = all_seeds()
        .into_iter()
        .filter(|seed| names.contains(&seed.name))
        .collect();
    for seed in &mut seeds {
        match seed.name {
            "tagging" => {
                seed.fields.insert("concept_id".into(), json!(2));
                seed.fields.insert("scope_concept_id".into(), json!(1));
            }
            "other-artifact" => {
                seed.fields.insert("resource_id".into(), json!(1));
            }
            "blob-row" => {
                seed.fields.insert("artifact_id".into(), json!(2));
                if missing {
                    seed.fields
                        .insert("blob_hash".into(), json!("cd".repeat(32)));
                }
            }
            "variant" if table == "artifact_blobs" => {
                seed.fields.insert("artifact_id".into(), json!(2));
            }
            _ => {}
        }
    }
    if missing && table == "taggings" {
        seeds.retain(|seed| seed.name != "scope");
    }
    seeds
}

#[tokio::test]
async fn limit_skips_all_derived_edges_until_the_primary_endpoint_is_imported() {
    for table in ["taggings", "artifact_blobs"] {
        let fixture = Fixture::new().await;
        let seeds = limited_seeds(table, false);
        insert_seeds(&fixture, &seeds).await;
        let open = fixture.open(false).await;
        let rows = read_rows(&open, &seeds).await;
        let mut reports = open.reports();
        open.engine(true, Some(1)).run(&mut reports).await.unwrap();
        let expected_edges = if table == "taggings" { 1 } else { 3 };
        assert_eq!(reports[table].skipped_endpoints, expected_edges);
        assert_eq!(reports[table].edges_created, 0);
        let items = imported_items(&open.library, &open.source.source_id, &rows).await;
        // Every derived endpoint is present. Only the primary endpoint lies
        // outside the selected prefix, so per-edge skipping would leak pointers.
        let queries: &[(&str, &str)] = if table == "taggings" {
            &[
                ("work", "trove:tagged"),
                ("work", "file-store:tag_scope"),
                ("work", "file-store:tag_provider"),
            ]
        } else {
            &[
                ("artifact", "file-store:blob"),
                ("variant", "file-store:variant_blob"),
                ("work", "trove:file"),
            ]
        };
        for &(parent, relation) in queries {
            assert!(
                edges(&open, &items[parent].summary.id, relation)
                    .await
                    .is_empty()
            );
        }
        assert!(open.journal.next_pending().await.unwrap().is_none());
        open.close().await;

        let open = fixture.open(true).await;
        let mut engine = open.engine(true, None);
        engine.page_size = 2;
        let mut reports = open.reports();
        engine.run(&mut reports).await.unwrap();
        assert_eq!(reports[table].skipped_endpoints, 0);
        assert_eq!(reports[table].edges_created, expected_edges);
        let items = imported_items(&open.library, &open.source.source_id, &rows).await;
        let (name, expected): (&str, &[(&str, &str, &str, &str)]) = if table == "taggings" {
            ("tagging", &[("work", "scope", "trove:tagged", "tag")])
        } else {
            (
                "blob-row",
                &[
                    ("other-artifact", "blob", "file-store:blob", "blob"),
                    ("variant", "blob", "file-store:variant_blob", "variant_blob"),
                    ("work", "blob", "trove:file", "work_file"),
                ],
            )
        };
        let mut primary = None;
        for &(parent, child, relation, slot) in expected {
            let edge = query_edge(
                &open.library,
                &items[parent].summary.id,
                relation,
                &assertion(&open.source.source_id, &rows[name], slot),
            )
            .await;
            assert_eq!(edge.child, items[child].summary.id);
            check_record(
                &source_records::resolve(&open.library, &edge.properties)
                    .await
                    .unwrap(),
                &open.source.source_id,
                &rows[name],
            );
            if let Some(primary) = &primary {
                assert_eq!(
                    edge.properties[RECORD_KEY],
                    serde_json::to_value(primary).unwrap()
                );
                for key in FULL_KEYS {
                    assert!(!edge.properties.contains_key(key));
                }
            } else {
                assert!(!edge.properties.contains_key(RECORD_KEY));
                assert_eq!(edge.properties[ROW_KEY], json!(rows[name].fields));
                primary = Some(edge_anchor(&edge));
            }
        }
        open.close().await;
    }
}

#[tokio::test]
async fn unlimited_import_rejects_a_missing_primary_endpoint() {
    for table in ["taggings", "artifact_blobs"] {
        let fixture = Fixture::new().await;
        insert_seeds(&fixture, &limited_seeds(table, true)).await;
        let open = fixture.open(false).await;
        let mut reports = open.reports();
        assert_eq!(
            open.engine(true, None)
                .run(&mut reports)
                .await
                .unwrap_err()
                .0,
            "missing_endpoint"
        );
        assert_eq!(reports[table].skipped_endpoints, 0);
        assert_eq!(reports[table].edges_created, 0);
        open.close().await;
    }
}

async fn entity_fixture() -> (
    Fixture,
    Opened,
    BTreeMap<&'static str, Row>,
    BTreeMap<&'static str, Item>,
) {
    let fixture = Fixture::new().await;
    let seeds = all_seeds();
    insert_seeds(&fixture, &seeds).await;
    let open = fixture.open(false).await;
    let rows = read_rows(&open, &seeds).await;
    for row in rows
        .values()
        .filter(|row| ENTITY_TABLES.contains(&row.table.name))
    {
        open.engine(true, None)
            .entity(row, &mut TableReport::default(), false)
            .await
            .unwrap();
    }
    let items = imported_items(&open.library, &open.source.source_id, &rows).await;
    assert_eq!(items.len(), 20);
    assert_eq!(open.library.state().await.unwrap().edge_count, 0);
    (fixture, open, rows, items)
}

async fn blob_pending(
    open: &Opened,
    row: &Row,
    items: &BTreeMap<&'static str, Item>,
    slots: &[&str],
    command: &str,
) -> Pending {
    let primary = Anchor::Edge {
        parent: items["artifact"].summary.id.clone(),
        child: items["blob"].summary.id.clone(),
        relation: "file-store:blob".into(),
        assertion: assertion(&open.source.source_id, row, "blob"),
    };
    let links = mapping::links(&open.source, row).await.unwrap();
    let mut pending = Pending {
        source_id: open.source.source_id.clone(),
        scope: open.engine(true, None).scope().unwrap(),
        through: None,
        space: open.library.space(),
        command_id: command.into(),
        expected_version: None,
        mutations: vec![mapping::initial_property_registers()],
        records: Vec::new(),
    };
    for slot in slots {
        let link = links.iter().find(|link| link.slot == *slot).unwrap();
        let spec = LINKS
            .iter()
            .find(|link| link.0 == "blob-row" && link.4 == *slot)
            .unwrap();
        let parent = items[spec.1].summary.id.clone();
        let child = items[spec.2].summary.id.clone();
        let mut mutation = link
            .mutation(
                &open.source.source_id,
                row,
                parent.clone(),
                child.clone(),
                None,
                if *slot == "blob" {
                    None
                } else {
                    Some(&primary)
                },
                &[
                    ("work", items["work"].summary.id.clone()),
                    ("variant", items["variant"].summary.id.clone()),
                ]
                .into(),
            )
            .unwrap();
        let ItemMutation::Link {
            temp_id,
            properties,
            ..
        } = &mut mutation
        else {
            panic!("expected a link");
        };
        let temp = format!("blob-{slot}");
        *temp_id = temp.clone();
        if *slot == "blob" {
            assert_eq!(properties[ROW_KEY], json!(row.fields));
            assert!(!properties.contains_key(RECORD_KEY));
        } else {
            assert_eq!(
                properties[RECORD_KEY],
                serde_json::to_value(&primary).unwrap()
            );
            for key in FULL_KEYS {
                assert!(!properties.contains_key(key));
            }
        }
        pending.mutations.push(mutation);
        pending.records.push(PendingRecord {
            phase: format!("link:{slot}"),
            source_table: row.table.name.into(),
            source_key: row.key.clone(),
            fingerprint: row.fingerprint.clone(),
            output: Output::Edge {
                temp_id: temp,
                source: ItemRef::Id(parent),
                target: ItemRef::Id(child),
                relation: spec.3.into(),
            },
        });
    }
    pending
}

async fn commit_primary(
    open: &Opened,
    row: &Row,
    items: &BTreeMap<&'static str, Item>,
) -> (Pending, ItemMutationResult) {
    let pending = blob_pending(open, row, items, &["blob"], "source-record-primary").await;
    open.journal.prepare(&pending).await.unwrap();
    let applied = open
        .engine(true, None)
        .apply_pending(&pending)
        .await
        .unwrap();
    open.journal
        .finish(&pending, &applied, false)
        .await
        .unwrap();
    assert!(open.journal.next_pending().await.unwrap().is_none());
    (pending, applied)
}

async fn check_page_retries(
    open: &Opened,
    rows: &BTreeMap<&'static str, Row>,
    expected_ids: &BTreeMap<String, String>,
) {
    for (write, page_size) in [(true, 1), (true, 128), (false, 3)] {
        let mut engine = open.engine(write, None);
        engine.page_size = page_size;
        let mut metrics = Metrics::default();
        engine
            .run_measured(&mut open.reports(), &mut metrics)
            .await
            .unwrap();
        assert_eq!(metrics.normal.apply_calls, 0);
        assert_eq!(metrics.recovery.apply_calls, 0);
        assert_eq!(
            check_graph(
                &open.library,
                &open.source.source_id,
                open.schema_items,
                rows
            )
            .await
            .ids(),
            *expected_ids
        );
    }
}

#[tokio::test]
async fn primary_committed_before_cancel_resumes_derived_slots_after_reopen() {
    let (fixture, open, rows, items) = entity_fixture().await;
    let (primary, applied) = commit_primary(&open, &rows["blob-row"], &items).await;
    assert_eq!(open.library.state().await.unwrap().edge_count, 1);
    open.cancel.cancel();
    assert_eq!(
        open.engine(true, None)
            .run(&mut open.reports())
            .await
            .unwrap_err()
            .0,
        "cancelled"
    );
    assert!(open.journal.next_pending().await.unwrap().is_none());
    assert_eq!(open.library.state().await.unwrap().edge_count, 1);
    open.close().await;

    let open = fixture.open(true).await;
    let mut engine = open.engine(true, None);
    engine.page_size = 7;
    let mut reports = open.reports();
    engine.run(&mut reports).await.unwrap();
    assert_eq!(reports["artifact_blobs"].edges_created, 2);
    assert_eq!(reports["artifact_blobs"].edges_reused, 1);
    let graph = check_graph(
        &open.library,
        &open.source.source_id,
        open.schema_items,
        &rows,
    )
    .await;
    assert_eq!(
        graph.edges[&("blob-row", "blob")].id,
        applied.created_edges["blob-blob"]
    );
    let replay = open
        .engine(true, None)
        .apply_pending(&primary)
        .await
        .unwrap();
    assert!(replay.receipt.duplicate);
    assert_eq!(replay.created_edges, applied.created_edges);
    check_page_retries(&open, &rows, &graph.ids()).await;
    open.close().await;
}

async fn recover_unknown_edges(split: bool, applied_before_restart: bool) {
    let (fixture, open, rows, items) = entity_fixture().await;
    let primary = if split {
        Some(commit_primary(&open, &rows["blob-row"], &items).await)
    } else {
        None
    };
    let slots: &[&str] = if split {
        &["variant_blob", "work_file"]
    } else {
        &["blob", "variant_blob", "work_file"]
    };
    let pending = blob_pending(
        &open,
        &rows["blob-row"],
        &items,
        slots,
        "source-record-unknown-edges",
    )
    .await;
    let payload = serde_json::to_vec(&pending).unwrap();
    open.journal.prepare(&pending).await.unwrap();
    // Cover both possible outcomes after durable prepare. For the split case the
    // primary has already completed its separate durable batch in either case.
    let applied = if applied_before_restart {
        let applied = open
            .engine(true, None)
            .apply_pending(&pending)
            .await
            .unwrap();
        assert!(!applied.receipt.duplicate);
        Some(applied)
    } else {
        None
    };
    assert_eq!(
        open.library.state().await.unwrap().edge_count,
        if applied_before_restart {
            3
        } else {
            u64::from(split)
        }
    );
    assert_eq!(
        open.journal.counts().await.unwrap(),
        (20, if split { 1 } else { 0 })
    );
    if applied_before_restart {
        let derived = query_edge(
            &open.library,
            &items["work"].summary.id,
            "trove:file",
            &assertion(&open.source.source_id, &rows["blob-row"], "work_file"),
        )
        .await;
        check_record(
            &source_records::resolve(&open.library, &derived.properties)
                .await
                .unwrap(),
            &open.source.source_id,
            &rows["blob-row"],
        );
    }
    open.cancel.cancel();
    assert_eq!(
        open.engine(true, None)
            .run(&mut open.reports())
            .await
            .unwrap_err()
            .0,
        "cancelled"
    );
    assert_eq!(
        serde_json::to_vec(&open.journal.next_pending().await.unwrap().unwrap()).unwrap(),
        payload
    );
    open.close().await;

    let open = fixture.open(true).await;
    let restored = open.journal.next_pending().await.unwrap().unwrap();
    assert_eq!(serde_json::to_vec(&restored).unwrap(), payload);
    let mut engine = open.engine(true, None);
    engine.page_size = 2;
    let mut metrics = Metrics::default();
    engine
        .run_measured(&mut open.reports(), &mut metrics)
        .await
        .unwrap();
    assert_eq!(metrics.recovery.apply_calls, 1);
    assert_eq!(
        metrics.recovery.duplicate_batches,
        u64::from(applied_before_restart)
    );
    assert_eq!(
        metrics.recovery.applied_batches,
        u64::from(!applied_before_restart)
    );
    assert!(open.journal.next_pending().await.unwrap().is_none());
    let graph = check_graph(
        &open.library,
        &open.source.source_id,
        open.schema_items,
        &rows,
    )
    .await;
    if let Some((primary, result)) = primary {
        assert_eq!(
            graph.edges[&("blob-row", "blob")].id,
            result.created_edges["blob-blob"]
        );
        let replay = engine.apply_pending(&primary).await.unwrap();
        assert!(replay.receipt.duplicate);
        assert_eq!(replay.created_edges, result.created_edges);
    }
    let replay = engine.apply_pending(&restored).await.unwrap();
    assert!(replay.receipt.duplicate);
    for slot in slots {
        let saved = open
            .journal
            .get(
                &format!("link:{slot}"),
                "artifact_blobs",
                &rows["blob-row"].key,
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            graph.edges[&("blob-row", *slot)].id,
            replay.created_edges[&format!("blob-{slot}")]
        );
        assert_eq!(saved.id, replay.created_edges[&format!("blob-{slot}")]);
        assert_eq!(saved.batch_id, replay.receipt.batch_id);
        assert_eq!(saved.fingerprint, rows["blob-row"].fingerprint);
    }
    if let Some(applied) = applied {
        assert_eq!(replay.created_edges, applied.created_edges);
        assert_eq!(replay.receipt.batch_id, applied.receipt.batch_id);
    }
    assert_eq!(serde_json::to_vec(&restored).unwrap(), payload);
    let ids = graph.ids();
    open.close().await;

    let open = fixture.open(true).await;
    check_page_retries(&open, &rows, &ids).await;
    open.close().await;
}

#[tokio::test]
async fn unknown_primary_and_derived_payload_recovers_in_one_batch() {
    for applied in [false, true] {
        recover_unknown_edges(false, applied).await;
    }
}

#[tokio::test]
async fn unknown_derived_payload_recovers_after_a_committed_primary_batch() {
    for applied in [false, true] {
        recover_unknown_edges(true, applied).await;
    }
}
