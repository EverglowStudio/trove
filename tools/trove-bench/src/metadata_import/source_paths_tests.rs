//! Exact source ownership and v8 component projection; central execution only.
use super::*;
use crate::progress;
use trove_core::library::catalog::{
    facts::{SOURCE_DIR_COMPONENTS, SOURCE_REL_PATH},
    normalize::source_directory_components,
};
use trove_core::library::{
    ItemFilter, ItemPropertyFilter, ItemPropertyOperator, ItemQuery, ItemQueryScope, ItemScalar,
    ItemSpaceKey,
};

#[tokio::test]
async fn requested_path_pairs_keep_bounded_or_set_semantics() {
    let fixture = Fixture::new().await;
    let mut seeds = all_seeds();
    seeds.retain(|row| row.table != "view_edge_sources");
    for edge in 0..128 {
        seeds.push(seed(
            "bounded-entry-source",
            "view_edge_sources",
            json!({"edge_id": edge}),
        ));
    }
    insert_seeds(&fixture, &seeds).await;
    let open = fixture.open(false).await;
    let table = *TABLES
        .iter()
        .find(|table| table.name == "view_edge_sources")
        .unwrap();
    let page = open.source.page(table, None, 128).await.unwrap();
    assert_eq!(page.len(), 128);
    let expected = BTreeMap::from([((1, 1), 1)]);
    assert_eq!(
        open.source.exact_source_paths(&page).await.unwrap(),
        expected
    );
    assert!(
        open.source
            .exact_source_paths(&[])
            .await
            .unwrap()
            .is_empty()
    );

    // Repeating a request must not multiply a proven path or change the n+1 cap.
    let repeated = vec![page[1].clone(); 128];
    assert_eq!(
        open.source.exact_source_paths(&repeated).await.unwrap(),
        expected
    );
    let foreign = open.source.by_id("artifacts", 1).await.unwrap();
    assert_eq!(
        open.source
            .exact_source_paths(&[foreign, page[1].clone()])
            .await
            .unwrap(),
        expected
    );
    assert_eq!(
        open.source
            .exact_source_paths(&vec![page[1].clone(); 129])
            .await
            .unwrap_err()
            .0,
        "source_capacity"
    );
    open.close().await;
}

#[tokio::test]
async fn strict_tuple_pages_keep_prefix_ties_nullable_keys_and_blob_order() {
    let fixture = Fixture::new().await;
    let mut seeds = Vec::new();
    for (edge, source) in [(-2, -3), (-2, 0), (-2, 1), (0, -2), (0, 2), (1, -3)] {
        seeds.push(seed(
            "pair",
            "view_edge_sources",
            json!({"edge_id": edge, "source_id": source}),
        ));
    }
    for (provider, concept, scope) in [
        (7, None, None),
        (7, None, Some(2)),
        (7, Some(2), None),
        (8, None, None),
    ] {
        seeds.push(seed(
            "mapping",
            "provider_tag_mappings",
            json!({
                "provider_tag_id": provider, "concept_id": concept, "scope_concept_id": scope
            }),
        ));
    }
    for (concept, alias, provider, namespace) in [
        (3, "a", None, None),
        (3, "a", None, Some("z")),
        (3, "a", Some("p"), None),
        (3, "b", None, None),
        (4, "a", None, None),
    ] {
        seeds.push(seed("alias", "tag_aliases", json!({
            "concept_id": concept, "alias": alias, "provider_id": provider, "namespace": namespace
        })));
    }
    for id in [-2, 0, 3] {
        seeds.push(seed("person", "persons", json!({"id": id})));
    }
    for hash in ["01", "0200", "ff"] {
        seeds.push(seed("blob", "blobs", json!({"hash": hash})));
    }
    insert_seeds(&fixture, &seeds).await;
    let open = fixture.open(false).await;
    for (name, expected) in [
        (
            "view_edge_sources",
            vec![
                json!([-2, -3]),
                json!([-2, 0]),
                json!([-2, 1]),
                json!([0, -2]),
                json!([0, 2]),
                json!([1, -3]),
            ],
        ),
        (
            "provider_tag_mappings",
            vec![
                json!([7, -1, -1]),
                json!([7, -1, 2]),
                json!([7, 2, -1]),
                json!([8, -1, -1]),
            ],
        ),
        (
            "tag_aliases",
            vec![
                json!([3, "a", "", ""]),
                json!([3, "a", "", "z"]),
                json!([3, "a", "p", ""]),
                json!([3, "b", "", ""]),
                json!([4, "a", "", ""]),
            ],
        ),
        ("persons", vec![json!([-2]), json!([0]), json!([3])]),
        ("blobs", vec![json!(["01"]), json!(["0200"]), json!(["ff"])]),
    ] {
        let table = *TABLES.iter().find(|table| table.name == name).unwrap();
        for limit in [1, 2, 128] {
            let mut after = None;
            let mut actual = Vec::new();
            loop {
                let page = open
                    .source
                    .page_after(table, after.as_deref(), limit)
                    .await
                    .unwrap();
                if page.is_empty() {
                    break;
                }
                assert!(
                    actual.len() + page.len() <= expected.len(),
                    "{name}: repeated rows"
                );
                actual.extend(
                    page.iter()
                        .map(|row| serde_json::from_str::<Value>(&row.key).unwrap()),
                );
                after = page.last().map(|row| row.key.clone());
            }
            assert_eq!(actual, expected, "{name}: page size {limit}");
        }
    }
    open.close().await;
}

#[tokio::test]
async fn equal_paths_and_files_keep_two_sources_and_their_original_assertion_anchors() {
    let fixture = Fixture::new().await;
    let mut seeds = all_seeds();
    let mut second = seed("second-source", "artifact_sources", json!({}));
    second.fields = seeds
        .iter()
        .find(|row| row.name == "artifact-source")
        .unwrap()
        .fields
        .clone();
    second.fields.insert("id".into(), json!(2));
    second
        .fields
        .insert("owner_kind".into(), json!("media_canonical"));
    seeds.push(second);
    seeds.push(seed(
        "second-entry-source",
        "view_edge_sources",
        json!({"source_id": 2}),
    ));
    insert_seeds(&fixture, &seeds).await;
    let open = fixture.open(false).await;
    let rows = read_rows(&open, &seeds).await;
    let mut reports = open.reports();
    let mut engine = open.engine(true, None);
    engine.page_size = 128;
    engine.run(&mut reports).await.unwrap();
    assert_eq!(reports["view_edge_sources"].edges_created, 4);
    assert_eq!(reports["view_edge_sources"].source_path_unproven, 0);
    let items = imported_items(&open.library, &open.source.source_id, &rows).await;
    assert_ne!(
        items["artifact-source"].summary.id,
        items["second-source"].summary.id
    );
    let original_path = rows["artifact-source"].required_text("rel_path").unwrap();
    for (source, assertion_row) in [
        ("artifact-source", "entry-source"),
        ("second-source", "second-entry-source"),
    ] {
        assert_eq!(items[source].properties[SOURCE_REL_PATH], original_path);
        assert_eq!(
            items[source].properties[SOURCE_DIR_COMPONENTS],
            json!(source_directory_components(original_path))
        );
        let edge = query_edge(
            &open.library,
            &items[source].summary.id,
            "file-store:source_path",
            &assertion(&open.source.source_id, &rows[assertion_row], "source_path"),
        )
        .await;
        assert_eq!(edge.child, items["path"].summary.id);
        assert!(
            FULL_KEYS
                .iter()
                .all(|key| !edge.properties.contains_key(*key))
        );
        let anchor = source_records::resolve(&open.library, &edge.properties)
            .await
            .unwrap();
        check_record(&anchor, &open.source.source_id, &rows[assertion_row]);
    }
    let page = open
        .library
        .query(
            ItemQuery {
                scope: ItemQueryScope::All,
                predicate: ItemFilter {
                    types: Vec::new(),
                    properties: vec![ItemPropertyFilter {
                        path: vec![SOURCE_REL_PATH.into()],
                        operator: ItemPropertyOperator::Eq,
                        value: ItemScalar::String(original_path.into()),
                    }],
                }
                .into(),
                order: Vec::new(),
            },
            String::new(),
            128,
        )
        .await
        .unwrap();
    assert_eq!(page.entries.len(), 2);
    assert!(!page.has_more);
    for (component, expected) in [("original", 2), ("leaf.bin", 0)] {
        let indexed = open
            .library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::All,
                    predicate: ItemFilter {
                        types: Vec::new(),
                        properties: vec![ItemPropertyFilter {
                            path: vec![SOURCE_DIR_COMPONENTS.into()],
                            operator: ItemPropertyOperator::Eq,
                            value: ItemScalar::String(component.into()),
                        }],
                    }
                    .into(),
                    order: Vec::new(),
                },
                String::new(),
                128,
            )
            .await
            .unwrap();
        assert_eq!(indexed.entries.len(), expected);
        assert!(!indexed.has_more);
    }
    open.close().await;
    let open = fixture.open(true).await;
    let mut reports = open.reports();
    open.engine(false, None).run(&mut reports).await.unwrap();
    assert_eq!(reports["view_edge_sources"].edges_reused, 4);
    assert_eq!(reports["view_edge_sources"].source_path_unproven, 0);
    open.close().await;
}

#[tokio::test]
async fn shared_node_hash_or_artifact_never_substitutes_for_the_exact_source_path_join() {
    for (row_name, field, value) in [
        ("path", "edge_id", json!(2)),
        ("path", "artifact_id", json!(2)),
        ("path", "view_id", json!(2)),
        (
            "path",
            "rel_path",
            json!("different/path/with/the/same/hash"),
        ),
        (
            "artifact-source",
            "source_view",
            json!("different-view-name"),
        ),
    ] {
        let fixture = Fixture::new().await;
        let mut seeds = all_seeds();
        seeds
            .iter_mut()
            .find(|row| row.name == row_name)
            .unwrap()
            .fields
            .insert(field.into(), value);
        insert_seeds(&fixture, &seeds).await;
        let open = fixture.open(false).await;
        let rows = read_rows(&open, &seeds).await;
        let links = mapping::links(&open.source, &rows["entry-source"])
            .await
            .unwrap();
        assert_eq!(links.len(), 1, "{row_name}.{field}");
        assert_eq!(links[0].slot, "source");
        open.close().await;
    }
}

#[tokio::test]
async fn duplicate_exact_paths_are_rejected_and_unproven_assertions_remain_counted() {
    let fixture = Fixture::new().await;
    let mut seeds = all_seeds();
    let mut duplicate = seed("duplicate-path", "view_paths", json!({}));
    duplicate.fields = seeds
        .iter()
        .find(|row| row.name == "path")
        .unwrap()
        .fields
        .clone();
    duplicate.fields.insert("id".into(), json!(3));
    seeds.push(duplicate);
    insert_seeds(&fixture, &seeds).await;
    let open = fixture.open(false).await;
    let rows = read_rows(&open, &seeds).await;
    assert_eq!(
        open.source
            .exact_source_paths(&[rows["entry-source"].clone()])
            .await
            .unwrap_err()
            .0,
        "source_path_ambiguous"
    );
    open.close().await;

    let fixture = Fixture::new().await;
    let mut seeds = all_seeds();
    seeds
        .iter_mut()
        .find(|row| row.name == "path")
        .unwrap()
        .fields
        .insert("edge_id".into(), json!(2));
    insert_seeds(&fixture, &seeds).await;
    let open = fixture.open(false).await;
    let mut reports = open.reports();
    open.engine(true, None).run(&mut reports).await.unwrap();
    assert_eq!(reports["view_edge_sources"].source_path_unproven, 1);
    assert_eq!(reports["view_edge_sources"].edges_created, 1);
    open.close().await;
    let open = fixture.open(true).await;
    let mut reports = open.reports();
    open.engine(false, None).run(&mut reports).await.unwrap();
    assert_eq!(reports["view_edge_sources"].source_path_unproven, 1);
    assert_eq!(reports["view_edge_sources"].edges_reused, 1);
    open.close().await;
}

#[test]
fn old_progress_cannot_replay_or_be_reinterpreted_as_current_format() {
    let mut scope = progress::Scope {
        source_id: "fixture".into(),
        source_evidence: "a".repeat(64),
        space: ItemSpaceKey {
            app_id: "trove".into(),
            workspace_id: "fixture".into(),
        },
        mapping_version: 6,
        limit: None,
    };
    for old in [6, 7, 8, 9, 10, 11] {
        scope.mapping_version = old;
        assert_eq!(scope.validate().unwrap_err().0, "journal_scope");
    }
    assert_eq!(crate::FORMAT, "trove-file-store-metadata-v12");
    assert_eq!(progress::MAPPING_VERSION, 12);
}

#[tokio::test]
async fn component_projection_over_full_owner_budget_fails_without_truncation_or_pending_payload() {
    use weft_core::items::MAX_ITEM_PROPERTIES_BYTES;
    let mut seeds = all_seeds();
    let source = seeds
        .iter()
        .find(|row| row.name == "artifact-source")
        .unwrap();
    let mut row = crate::source::Row {
        table: *TABLES
            .iter()
            .find(|table| table.name == "artifact_sources")
            .unwrap(),
        fields: source.fields.clone(),
        key: "[1]".into(),
        fingerprint: "a".repeat(64),
        has_view_children: false,
        date_properties: Default::default(),
    };
    // Find an original complete owner that fitted v7, but whose required new
    // component array crosses the unchanged compact-JSON 16 KiB boundary.
    let path = (1024..8192)
        .step_by(128)
        .find_map(|size| {
            let path = format!("{}/leaf.bin", "x".repeat(size));
            row.fields.insert("rel_path".into(), json!(path));
            let ItemMutation::Create { mut properties, .. } =
                mapping::entity("fixture", &row).unwrap().unwrap()
            else {
                panic!("expected Source Item");
            };
            let complete = serde_json::to_vec(&properties).unwrap().len();
            properties.remove(SOURCE_DIR_COMPONENTS);
            let before = serde_json::to_vec(&properties).unwrap().len();
            (before <= MAX_ITEM_PROPERTIES_BYTES && complete > MAX_ITEM_PROPERTIES_BYTES)
                .then_some(path)
        })
        .expect("fixture crosses the additional projection budget");
    for name in ["artifact-source", "path"] {
        seeds
            .iter_mut()
            .find(|row| row.name == name)
            .unwrap()
            .fields
            .insert("rel_path".into(), json!(path));
    }
    let fixture = Fixture::new().await;
    insert_seeds(&fixture, &seeds).await;
    let open = fixture.open(false).await;
    let rows = read_rows(&open, &seeds).await;
    let row = &rows["artifact-source"];
    let ItemMutation::Create { properties, .. } = mapping::entity(&open.source.source_id, row)
        .unwrap()
        .unwrap()
    else {
        panic!("expected Source Item");
    };
    assert_eq!(properties[SOURCE_REL_PATH], path);
    assert_eq!(
        properties[SOURCE_DIR_COMPONENTS],
        json!(source_directory_components(&path))
    );
    assert!(serde_json::to_vec(&properties).unwrap().len() > MAX_ITEM_PROPERTIES_BYTES);
    let mut original_owner = properties.clone();
    original_owner.remove(SOURCE_DIR_COMPONENTS);
    assert!(serde_json::to_vec(&original_owner).unwrap().len() <= MAX_ITEM_PROPERTIES_BYTES);
    let mut reports = open.reports();
    assert_eq!(
        open.engine(true, None)
            .run(&mut reports)
            .await
            .unwrap_err()
            .0,
        "source_capacity"
    );
    assert_eq!(reports["artifact_sources"].entities_created, 0);
    assert!(
        open.journal
            .get("entity", "artifact_sources", &row.key)
            .await
            .unwrap()
            .is_none()
    );
    assert!(open.journal.next_pending().await.unwrap().is_none());
    open.close().await;
}
