//! Batch contracts use canonical receipts and real Library state, not timing gates.
use super::*;
use serde_json::json;
use std::collections::BTreeSet;
use weft_core::items::{DIRECTORY_RELATION, MAX_ITEM_TITLE_BYTES};

async fn add_resources(fixture: &Fixture, ids: &[i64]) {
    let connection = source::connect(&fixture.source_path, false).await.unwrap();
    for id in ids {
        insert(
            &connection,
            "resources",
            &[
                ("id", (*id).into()),
                ("title", format!("original resource {id}").into()),
            ],
        )
        .await;
    }
    connection.close().await.unwrap();
}

async fn saved_resource(open: &Opened, id: i64) -> Saved {
    open.journal
        .get("entity", "resources", &format!("[{id}]"))
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn perf_batch_entities_span_pages_and_retry_with_different_pages() {
    let fixture = Fixture::new().await;
    add_resources(&fixture, &[1, 2, 3, 4, 5]).await;
    let open = fixture.open(false).await;
    let mut engine = open.engine(true, None);
    engine.page_size = 2;
    let mut reports = open.reports();
    let mut metrics = Metrics::default();
    engine
        .run_measured(&mut reports, &mut metrics)
        .await
        .unwrap();
    assert_eq!(metrics.normal.prepare_calls, 1);
    assert_eq!(metrics.normal.apply_calls, 1);
    assert_eq!(metrics.normal.finish_calls, 1);
    assert_eq!(metrics.normal.entity_batches, 1);
    assert_eq!(metrics.normal.edge_batches, 0);
    assert_eq!(metrics.normal.max_mutations, 5);
    assert_eq!(metrics.normal.applied_mutations, 5);
    assert_eq!(metrics.recovery.apply_calls, 0);
    assert_eq!(reports["resources"].entities_created, 5);
    assert_eq!(reports["resources"].entities_reused, 0);
    assert_eq!(open.journal.counts().await.unwrap(), (5, 0));
    assert!(open.journal.next_pending().await.unwrap().is_none());
    let mut saved = Vec::new();
    for id in 1..=5 {
        let receipt = saved_resource(&open, id).await;
        let item = open.library.get(receipt.id.clone()).await.unwrap();
        assert_eq!(item.summary.title, format!("original resource {id}"));
        assert_eq!(item.properties["file-store:row"]["id"], id);
        saved.push(receipt);
    }
    assert_eq!(
        saved.iter().map(|s| &s.id).collect::<BTreeSet<_>>().len(),
        5
    );
    assert_eq!(saved[0].batch_id, saved[1].batch_id);
    assert_eq!(saved[2].batch_id, saved[3].batch_id);
    assert_eq!(saved[1].batch_id, saved[2].batch_id);
    assert_eq!(saved[3].batch_id, saved[4].batch_id);
    assert_eq!(
        saved
            .iter()
            .map(|s| &s.batch_id)
            .collect::<BTreeSet<_>>()
            .len(),
        1
    );
    assert_eq!(
        open.library.state().await.unwrap().item_count,
        open.schema_items + 5
    );
    open.close().await;

    let open = fixture.open(true).await;
    for (write, page_size) in [(true, 128), (false, 1)] {
        let mut engine = open.engine(write, None);
        engine.page_size = page_size;
        let mut reports = open.reports();
        let mut metrics = Metrics::default();
        engine
            .run_measured(&mut reports, &mut metrics)
            .await
            .unwrap();
        assert_eq!(metrics.normal.apply_calls, 0);
        assert_eq!(metrics.normal.prepare_calls, 0);
        assert_eq!(metrics.recovery.apply_calls, 0);
        assert_eq!(reports["resources"].entities_created, 0);
        assert_eq!(reports["resources"].entities_reused, 5);
        for (index, expected) in saved.iter().enumerate() {
            assert_eq!(&saved_resource(&open, index as i64 + 1).await, expected);
        }
    }
    assert_eq!(open.journal.counts().await.unwrap(), (5, 0));
    assert!(open.journal.next_pending().await.unwrap().is_none());
    open.close().await;
}

async fn prepare_resource_batch(open: &Opened) -> Pending {
    let mut mutations = vec![mapping::initial_property_registers()];
    let mut records = Vec::new();
    for id in [7, 8] {
        let row = open.source.by_id("resources", id).await.unwrap();
        let mut mutation = mapping::entity(&open.source.source_id, &row)
            .unwrap()
            .unwrap();
        let temp = format!("resource-{id}");
        let ItemMutation::Create { temp_id, .. } = &mut mutation else {
            panic!("expected a resource create");
        };
        *temp_id = temp.clone();
        mutations.push(mutation);
        records.push(PendingRecord {
            phase: "entity".into(),
            source_table: "resources".into(),
            source_key: row.key,
            fingerprint: row.fingerprint,
            output: Output::Item { temp_id: temp },
        });
    }
    let pending = Pending {
        source_id: open.source.source_id.clone(),
        scope: open.engine(true, None).scope().unwrap(),
        through: None,
        space: open.library.space(),
        command_id: "synthetic-resource-batch".into(),
        expected_version: None,
        mutations,
        records,
    };
    open.journal.prepare(&pending).await.unwrap();
    pending
}

async fn multi_record_recovery(applied_before_restart: bool, deleted: bool) {
    let fixture = Fixture::new().await;
    add_resources(&fixture, &[7, 8]).await;
    let open = fixture.open(false).await;
    let original = prepare_resource_batch(&open).await;
    if applied_before_restart {
        let applied = open
            .engine(true, None)
            .apply_pending(&original)
            .await
            .unwrap();
        assert_eq!(applied.created_items.len(), 2);
        assert!(!applied.receipt.duplicate);
    }
    assert_eq!(open.journal.counts().await.unwrap(), (0, 0));
    open.close().await;
    // Only one of the two original inputs changes; both original outputs must settle.
    fixture.change_resource(deleted).await;

    for page_size in [1, 128] {
        let open = fixture.open(true).await;
        let mut engine = open.engine(true, Some(1));
        engine.page_size = page_size;
        let mut metrics = Metrics::default();
        let error = engine
            .run_measured(&mut BTreeMap::new(), &mut metrics)
            .await
            .unwrap_err();
        assert_eq!(error.0, "source_changed");
        assert_eq!(metrics.recovery.apply_calls, 1);
        assert_eq!(metrics.recovery.finish_calls, 1);
        assert_eq!(metrics.recovery.max_mutations, 2);
        assert_eq!(metrics.normal.apply_calls, 0);
        let first = saved_resource(&open, 7).await;
        let second = saved_resource(&open, 8).await;
        assert_ne!(first.id, second.id);
        assert_eq!(first.batch_id, second.batch_id);
        for (id, saved) in [(7, &first), (8, &second)] {
            let item = open.library.get(saved.id.clone()).await.unwrap();
            assert_eq!(item.summary.title, format!("original resource {id}"));
            assert_eq!(item.properties["file-store:row"]["id"], id);
            let record = original
                .records
                .iter()
                .find(|r| r.source_key == format!("[{id}]"))
                .unwrap();
            assert_eq!(saved.fingerprint, record.fingerprint);
        }
        assert_eq!(open.journal.counts().await.unwrap(), (2, 0));
        assert_eq!(
            open.library.state().await.unwrap().item_count,
            open.schema_items + 2
        );
        let duplicate = engine.apply_pending(&original).await.unwrap();
        assert!(duplicate.receipt.duplicate);
        assert_eq!(duplicate.created_items["resource-7"], first.id);
        assert_eq!(duplicate.created_items["resource-8"], second.id);
        assert_eq!(duplicate.receipt.batch_id, first.batch_id);
        assert_eq!(
            serde_json::to_value(open.journal.next_pending().await.unwrap().unwrap()).unwrap(),
            serde_json::to_value(&original).unwrap()
        );
        open.close().await;
    }
}

#[tokio::test]
async fn perf_batch_committed_then_one_source_row_changes() {
    multi_record_recovery(true, false).await;
}

#[tokio::test]
async fn perf_batch_committed_then_one_source_row_is_deleted() {
    multi_record_recovery(true, true).await;
}

#[tokio::test]
async fn perf_batch_uncommitted_then_one_source_row_changes() {
    multi_record_recovery(false, false).await;
}

#[tokio::test]
async fn perf_batch_uncommitted_then_one_source_row_is_deleted() {
    multi_record_recovery(false, true).await;
}

#[tokio::test]
async fn perf_batch_pending_recovers_all_rows_before_a_smaller_limit() {
    let fixture = Fixture::new().await;
    add_resources(&fixture, &[7, 8]).await;
    let open = fixture.open(false).await;
    let pending = prepare_resource_batch(&open).await;
    open.close().await;

    let open = fixture.open(true).await;
    let mut engine = open.engine(true, Some(1));
    engine.page_size = 1;
    let mut reports = open.reports();
    engine.run(&mut reports).await.unwrap();
    assert_eq!(reports["resources"].selected, 1);
    assert_eq!(reports["resources"].entities_reused, 1);
    assert_eq!(open.journal.counts().await.unwrap(), (2, 0));
    assert!(open.journal.next_pending().await.unwrap().is_none());
    let first = saved_resource(&open, 7).await;
    let second = saved_resource(&open, 8).await;
    assert_ne!(first.id, second.id);
    assert_eq!(first.batch_id, second.batch_id);
    let duplicate = engine.apply_pending(&pending).await.unwrap();
    assert!(duplicate.receipt.duplicate);
    assert_eq!(duplicate.created_items["resource-8"], second.id);
    open.close().await;

    let open = fixture.open(true).await;
    let mut engine = open.engine(false, None);
    engine.page_size = 128;
    let mut reports = open.reports();
    engine.run(&mut reports).await.unwrap();
    assert_eq!(reports["resources"].entities_reused, 2);
    assert_eq!(
        open.library.state().await.unwrap().item_count,
        open.schema_items + 2
    );
    open.close().await;
}

#[tokio::test]
async fn perf_batch_multi_edge_rows_split_without_aliasing_outputs() {
    let fixture = Fixture::new().await;
    let connection = source::connect(&fixture.source_path, false).await.unwrap();
    // 171 rows produce 513 independent assertions, crossing the fixed batch bound.
    for id in 1_i64..=171 {
        insert(
            &connection,
            "tag_concepts",
            &[("id", id.into()), ("label", format!("tag {id}").into())],
        )
        .await;
        insert(
            &connection,
            "provider_tags",
            &[
                ("id", id.into()),
                ("raw_name", format!("provider tag {id}").into()),
            ],
        )
        .await;
        insert(
            &connection,
            "provider_tag_mappings",
            &[("provider_tag_id", id.into()), ("concept_id", id.into())],
        )
        .await;
    }
    connection.close().await.unwrap();
    let open = fixture.open(false).await;
    let mut engine = open.engine(true, None);
    engine.page_size = 128;
    let mut reports = open.reports();
    let mut metrics = Metrics::default();
    engine
        .run_measured(&mut reports, &mut metrics)
        .await
        .unwrap();
    assert_eq!(metrics.normal.apply_calls, 5);
    assert_eq!(metrics.normal.entity_batches, 3);
    assert_eq!(metrics.normal.edge_batches, 2);
    assert_eq!(metrics.normal.applied_entities, 513);
    assert_eq!(metrics.normal.applied_edges, 513);
    assert!(metrics.normal.max_mutations <= 512);
    assert_eq!(reports["provider_tag_mappings"].edges_created, 513);
    assert_eq!(reports["provider_tag_mappings"].skipped_endpoints, 0);
    assert_eq!(open.journal.counts().await.unwrap(), (513, 513));
    let mut ids = BTreeSet::new();
    let mut batch_sizes = BTreeMap::<String, usize>::new();
    for id in 1..=171 {
        let key = format!("[{id},{id},-1]");
        let mapping = open
            .journal
            .get("entity", "provider_tag_mappings", &key)
            .await
            .unwrap()
            .unwrap();
        let provider = open
            .journal
            .get("entity", "provider_tags", &format!("[{id}]"))
            .await
            .unwrap()
            .unwrap();
        let concept = open
            .journal
            .get("entity", "tag_concepts", &format!("[{id}]"))
            .await
            .unwrap()
            .unwrap();
        for (phase, relation, from, to) in [
            (
                "link:provider",
                "file-store:mapping_provider",
                &mapping.id,
                &provider.id,
            ),
            (
                "link:concept",
                "file-store:mapping_concept",
                &mapping.id,
                &concept.id,
            ),
            ("link:alias", "trove:tag_alias", &provider.id, &concept.id),
        ] {
            let saved = open
                .journal
                .get(phase, "provider_tag_mappings", &key)
                .await
                .unwrap()
                .unwrap();
            assert!(ids.insert(saved.id.clone()));
            *batch_sizes.entry(saved.batch_id.clone()).or_default() += 1;
            assert_eq!(saved.source.as_ref(), Some(from));
            assert_eq!(saved.target.as_ref(), Some(to));
            assert_eq!(saved.relation.as_deref(), Some(relation));
            let actual = edges(&open, from, relation).await;
            assert_eq!(actual.len(), 1);
            let edge = actual[0].edge.as_ref().unwrap();
            assert_eq!(edge.id, saved.id);
            assert_eq!(&edge.parent, from);
            assert_eq!(&edge.child, to);
        }
    }
    assert_eq!(ids.len(), 513);
    assert_eq!(batch_sizes.len(), 2);
    assert!(batch_sizes.values().all(|size| *size <= 512));
    assert_eq!(batch_sizes.values().sum::<usize>(), 513);
    assert!(open.journal.next_pending().await.unwrap().is_none());
    open.close().await;

    let open = fixture.open(true).await;
    let mut engine = open.engine(true, None);
    engine.page_size = 7;
    let mut reports = open.reports();
    engine.run(&mut reports).await.unwrap();
    assert_eq!(reports["provider_tag_mappings"].edges_created, 0);
    assert_eq!(reports["provider_tag_mappings"].edges_reused, 513);
    assert_eq!(open.journal.counts().await.unwrap(), (513, 513));
    assert_eq!(open.library.state().await.unwrap().edge_count, 513);
    open.close().await;
}

#[tokio::test]
async fn perf_batch_edge_outputs_recover_together_after_one_source_disappears() {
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
    let mut pending = Pending {
        source_id: open.source.source_id.clone(),
        scope: open.engine(true, None).scope().unwrap(),
        through: None,
        space: open.library.space(),
        command_id: "synthetic-edge-batch".into(),
        expected_version: None,
        mutations: vec![mapping::initial_property_registers()],
        records: Vec::new(),
    };
    for relation in ["related", "implies"] {
        let row = open
            .source
            .by_key("tag_edges", &format!("[1,2,\"{relation}\"]"))
            .await
            .unwrap()
            .unwrap();
        let link = mapping::links(&open.source, &row).await.unwrap().remove(0);
        let temp = format!("edge-{relation}");
        let mut mutation = link
            .mutation(
                &open.source.source_id,
                &row,
                parent.clone(),
                child.clone(),
                None,
                None,
                &BTreeMap::new(),
            )
            .unwrap();
        let ItemMutation::Link { temp_id, .. } = &mut mutation else {
            panic!("expected a tag relation");
        };
        *temp_id = temp.clone();
        pending.mutations.push(mutation);
        pending.records.push(PendingRecord {
            phase: "link:relation".into(),
            source_table: "tag_edges".into(),
            source_key: row.key,
            fingerprint: row.fingerprint,
            output: Output::Edge {
                temp_id: temp,
                source: ItemRef::Id(parent.clone()),
                target: ItemRef::Id(child.clone()),
                relation: format!("file-store:tag_relation:{relation}"),
            },
        });
    }
    open.journal.prepare(&pending).await.unwrap();
    let applied = open
        .engine(true, None)
        .apply_pending(&pending)
        .await
        .unwrap();
    assert_eq!(applied.created_edges.len(), 2);
    assert_eq!(open.journal.counts().await.unwrap(), (2, 0));
    open.close().await;

    let connection = source::connect(&fixture.source_path, false).await.unwrap();
    let delete = Query::delete()
        .from_table(Alias::new("tag_edges"))
        .and_where(Expr::col(Alias::new("relation")).eq("implies"))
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
    let mut ids = BTreeSet::new();
    for relation in ["related", "implies"] {
        let saved = open
            .journal
            .get(
                "link:relation",
                "tag_edges",
                &format!("[1,2,\"{relation}\"]"),
            )
            .await
            .unwrap()
            .unwrap();
        assert!(ids.insert(saved.id.clone()));
        assert_eq!(saved.id, applied.created_edges[&format!("edge-{relation}")]);
        assert_eq!(saved.batch_id, applied.receipt.batch_id);
        let actual = edges(
            &open,
            &parent,
            &format!("file-store:tag_relation:{relation}"),
        )
        .await;
        assert_eq!(actual.len(), 1);
        assert_eq!(actual[0].edge.as_ref().unwrap().id, saved.id);
    }
    assert_eq!(open.journal.counts().await.unwrap(), (2, 2));
    assert_eq!(open.library.state().await.unwrap().edge_count, 2);
    assert_eq!(
        serde_json::to_value(open.journal.next_pending().await.unwrap().unwrap()).unwrap(),
        serde_json::to_value(pending).unwrap()
    );
    open.close().await;
}

#[tokio::test]
async fn metadata_import_display_resource_titles_preserve_source_on_reopen() {
    let max = MAX_ITEM_TITLE_BYTES;
    // Keep every boundary case within the engine's real per-table audit sample.
    let cases = [
        ("a".repeat(max + 17), "a".repeat(max)),
        (
            format!("{}é-tail", "b".repeat(max - 1)),
            "b".repeat(max - 1),
        ),
        (
            format!("{}界-tail", "c".repeat(max - 2)),
            "c".repeat(max - 2),
        ),
        (
            format!("{}🦀-tail", "d".repeat(max - 3)),
            "d".repeat(max - 3),
        ),
        (
            format!("{}é", "e".repeat(max - 2)),
            format!("{}é", "e".repeat(max - 2)),
        ),
        (
            format!("{}界", "f".repeat(max - 3)),
            format!("{}界", "f".repeat(max - 3)),
        ),
        (
            format!("{}🦀", "g".repeat(max - 4)),
            format!("{}🦀", "g".repeat(max - 4)),
        ),
        (
            format!("{}e\u{301}tail", "h".repeat(max - 3)),
            format!("{}e\u{301}", "h".repeat(max - 3)),
        ),
    ];
    let count = cases.len() as u64;
    assert!(count <= SAMPLES_PER_TABLE);
    let fixture = Fixture::new().await;
    let connection = source::connect(&fixture.source_path, false).await.unwrap();
    for (index, (original, _)) in cases.iter().enumerate() {
        let id = index as i64 + 1;
        insert(
            &connection,
            "resources",
            &[
                ("id", id.into()),
                ("title", original.clone().into()),
                ("provider_id", "synthetic-display".into()),
                ("stable_key", format!("source-resource-{id}").into()),
            ],
        )
        .await;
    }
    connection.close().await.unwrap();

    let mut original_receipts = Vec::new();
    // Each retry and read-only audit strictly reopens the closed, existing Store.
    for (existing, write, page_size) in [(false, true, 3), (true, true, 128), (true, false, 1)] {
        let open = fixture.open(existing).await;
        let mut engine = open.engine(write, None);
        engine.page_size = page_size;
        let mut reports = open.reports();
        let mut metrics = Metrics::default();
        engine
            .run_measured(&mut reports, &mut metrics)
            .await
            .unwrap();
        assert_eq!(metrics.recovery.apply_calls, 0);
        if existing {
            assert_eq!(metrics.normal.apply_calls, 0);
            assert_eq!(metrics.normal.prepare_calls, 0);
            assert_eq!(metrics.normal.finish_calls, 0);
        } else {
            assert!(metrics.normal.apply_calls > 0);
            assert_eq!(metrics.normal.applied_entities, count);
            assert_eq!(metrics.normal.applied_edges, 0);
        }
        let report = &reports["resources"];
        assert_eq!(report.source_total, count);
        assert_eq!(report.selected, count);
        assert_eq!(report.entities_created, if existing { 0 } else { count });
        assert_eq!(report.entities_reused, if existing { count } else { 0 });
        assert_eq!(report.entities_sampled, count);
        assert_eq!(report.skipped_endpoints, 0);
        for (index, (original, expected)) in cases.iter().enumerate() {
            let id = index as i64 + 1;
            let row = open.source.by_id("resources", id).await.unwrap();
            assert_eq!(row.text("title"), Some(original.as_str()));
            let fingerprint = digest(&row.fields).unwrap();
            assert_eq!(row.fingerprint, fingerprint);
            let ItemMutation::Create {
                title, properties, ..
            } = mapping::entity(&open.source.source_id, &row)
                .unwrap()
                .unwrap()
            else {
                panic!("expected a catalog record");
            };
            assert_eq!(&title, expected);
            assert!(title.len() <= max);
            let saved = saved_resource(&open, id).await;
            assert_eq!(saved.fingerprint, fingerprint);
            let item = open.library.get(saved.id.clone()).await.unwrap();
            assert_eq!(&item.summary.title, expected);
            assert_eq!(item.properties, properties);
            assert_eq!(item.properties["file-store:row"], json!(row.fields));
            assert_eq!(item.properties["file-store:row"]["title"], json!(original));
            assert_eq!(
                item.properties["file-store:source_id"],
                json!(open.source.source_id)
            );
            assert_eq!(item.properties["file-store:table"], "resources");
            assert_eq!(item.properties["file-store:key"], row.key);
            assert_eq!(
                item.properties["trove:external_id"],
                serde_json::to_string(&(format!("{}/resources", open.source.source_id), &row.key,))
                    .unwrap()
            );
            if existing {
                assert_eq!(saved, original_receipts[index]);
            } else {
                original_receipts.push(saved);
            }
        }
        assert_eq!(open.journal.counts().await.unwrap(), (count, 0));
        assert!(open.journal.next_pending().await.unwrap().is_none());
        let state = open.library.state().await.unwrap();
        assert_eq!(state.item_count, open.schema_items + count);
        assert_eq!(state.edge_count, 0);
        open.close().await;
    }
}

#[tokio::test]
async fn metadata_import_display_plain_item_titles_preserve_decomposed_unicode() {
    let prefix = "Cafe\u{301}";
    let expected = format!(
        "{prefix}{}",
        "x".repeat(MAX_ITEM_TITLE_BYTES - prefix.len() - 1)
    );
    let original = format!("{expected}🦀tail");
    let title_fields = [
        ("artifacts", "original_filename"),
        ("views", "name"),
        ("view_nodes", "default_name"),
    ];
    let fixture = Fixture::new().await;
    let connection = source::connect(&fixture.source_path, false).await.unwrap();
    for (table, field) in title_fields {
        insert(
            &connection,
            table,
            &[("id", 1_i64.into()), (field, original.clone().into())],
        )
        .await;
    }
    connection.close().await.unwrap();
    let open = fixture.open(false).await;
    // These assertions exercise the ordinary Item mapping without applying links.
    for (table, field) in title_fields {
        let row = open.source.by_id(table, 1).await.unwrap();
        let fingerprint = digest(&row.fields).unwrap();
        let ItemMutation::Create {
            title, properties, ..
        } = mapping::entity(&open.source.source_id, &row)
            .unwrap()
            .unwrap()
        else {
            panic!("expected an ordinary Item create");
        };
        assert_eq!(title, expected, "{table}");
        assert_eq!(title.len(), MAX_ITEM_TITLE_BYTES - 1);
        assert_eq!(properties["file-store:row"], json!(row.fields));
        assert_eq!(properties["file-store:row"][field], original);
        assert_eq!(properties["file-store:source_id"], open.source.source_id);
        assert_eq!(properties["file-store:table"], table);
        assert_eq!(properties["file-store:key"], row.key);
        assert_eq!(row.fingerprint, fingerprint);
    }
    open.close().await;
}

#[tokio::test]
async fn metadata_import_display_directory_names_normalize_before_truncating() {
    let max = MAX_ITEM_TITLE_BYTES;
    let cases = [
        ("a".repeat(max + 17), "a".repeat(max)),
        (
            format!("{}é-tail", "b".repeat(max - 1)),
            "b".repeat(max - 1),
        ),
        (
            format!("{}界-tail", "c".repeat(max - 2)),
            "c".repeat(max - 2),
        ),
        (
            format!("{}🦀-tail", "d".repeat(max - 3)),
            "d".repeat(max - 3),
        ),
        ("Cafe\u{301}".into(), "Café".into()),
        // NFC first retains the composed character exactly at the byte bound.
        (
            format!("{}e\u{301}tail", "n".repeat(max - 2)),
            format!("{}é", "n".repeat(max - 2)),
        ),
        // Truncating first would incorrectly retain the unaccented base character.
        (
            format!("{}e\u{301}tail", "m".repeat(max - 1)),
            "m".repeat(max - 1),
        ),
    ];
    let count = cases.len() as u64;
    assert!(count <= SAMPLES_PER_TABLE);
    let rel_path = format!("folder/{}/Cafe\u{301}.txt", "p".repeat(max + 41));
    let fixture = Fixture::new().await;
    let connection = source::connect(&fixture.source_path, false).await.unwrap();
    insert(
        &connection,
        "views",
        &[("id", 1_i64.into()), ("name", "Display folder".into())],
    )
    .await;
    for (index, (original, _)) in cases.iter().enumerate() {
        let id = index as i64 + 1;
        insert(
            &connection,
            "view_nodes",
            &[
                ("id", id.into()),
                ("view_id", 1_i64.into()),
                ("node_kind", "virtual_dir".into()),
                ("default_name", format!("node {id}").into()),
            ],
        )
        .await;
        insert(
            &connection,
            "view_edges",
            &[
                ("id", id.into()),
                ("view_id", 1_i64.into()),
                ("child_node_id", id.into()),
                ("name", original.clone().into()),
                ("edge_kind", "contains".into()),
                ("sort_order", id.into()),
            ],
        )
        .await;
    }
    insert(
        &connection,
        "view_paths",
        &[
            ("id", 1_i64.into()),
            ("view_id", 1_i64.into()),
            ("node_id", 1_i64.into()),
            ("edge_id", 1_i64.into()),
            ("rel_path", rel_path.clone().into()),
        ],
    )
    .await;
    connection.close().await.unwrap();

    let mut original_entries = Vec::new();
    let mut original_path = None;
    for (existing, write, page_size) in [(false, true, 3), (true, true, 128), (true, false, 1)] {
        let open = fixture.open(existing).await;
        let mut engine = open.engine(write, None);
        engine.page_size = page_size;
        let mut reports = open.reports();
        let mut metrics = Metrics::default();
        engine
            .run_measured(&mut reports, &mut metrics)
            .await
            .unwrap();
        assert_eq!(metrics.recovery.apply_calls, 0);
        if existing {
            assert_eq!(metrics.normal.apply_calls, 0);
            assert_eq!(metrics.normal.prepare_calls, 0);
            assert_eq!(metrics.normal.finish_calls, 0);
        } else {
            assert!(metrics.normal.apply_calls > 0);
            assert_eq!(metrics.normal.applied_entities, count + 2);
            assert_eq!(metrics.normal.applied_edges, 2 * count + 2);
        }
        for (table, rows, entities, links) in [
            ("views", 1, 1, 0),
            ("view_nodes", count, count, count),
            ("view_edges", count, 0, count),
            ("view_paths", 1, 1, 2),
        ] {
            let report = &reports[table];
            assert_eq!(report.source_total, rows, "{table}");
            assert_eq!(report.selected, rows, "{table}");
            assert_eq!(report.entities_created, if existing { 0 } else { entities });
            assert_eq!(report.entities_reused, if existing { entities } else { 0 });
            assert_eq!(report.edges_created, if existing { 0 } else { links });
            assert_eq!(report.edges_reused, if existing { links } else { 0 });
            assert_eq!(report.entities_sampled, entities, "{table}");
            assert_eq!(report.edges_sampled, links, "{table}");
            assert_eq!(report.skipped_endpoints, 0, "{table}");
        }
        let view = open
            .journal
            .get("entity", "views", "[1]")
            .await
            .unwrap()
            .unwrap();
        let actual = edges(&open, &view.id, DIRECTORY_RELATION).await;
        assert_eq!(actual.len(), cases.len());
        for (index, (original, expected)) in cases.iter().enumerate() {
            let id = index as i64 + 1;
            let row = open.source.by_id("view_edges", id).await.unwrap();
            assert_eq!(row.text("name"), Some(original.as_str()));
            let fingerprint = digest(&row.fields).unwrap();
            assert_eq!(row.fingerprint, fingerprint);
            let links = mapping::links(&open.source, &row).await.unwrap();
            assert_eq!(links.len(), 1);
            assert_eq!(&links[0].name, expected);
            let child = open
                .journal
                .get("entity", "view_nodes", &row.key)
                .await
                .unwrap()
                .unwrap();
            let ItemMutation::Link {
                name, properties, ..
            } = links[0]
                .mutation(
                    &open.source.source_id,
                    &row,
                    view.id.clone(),
                    child.id.clone(),
                    None,
                    None,
                    &BTreeMap::new(),
                )
                .unwrap()
            else {
                panic!("expected a directory entry");
            };
            assert_eq!(&name, expected);
            assert!(name.len() <= max);
            let saved = open
                .journal
                .get("link:entry", "view_edges", &row.key)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(saved.fingerprint, fingerprint);
            let edge = actual
                .iter()
                .filter_map(|entry| entry.edge.as_ref())
                .find(|edge| edge.id == saved.id)
                .unwrap();
            assert_eq!(edge.parent, view.id);
            assert_eq!(edge.child, child.id);
            assert_eq!(edge.relation, DIRECTORY_RELATION);
            assert_eq!(edge.name, name);
            assert_eq!(edge.properties, properties);
            assert_eq!(edge.properties["file-store:row"], json!(row.fields));
            assert_eq!(edge.properties["file-store:row"]["name"], json!(original));
            assert_eq!(
                edge.properties["file-store:source_id"],
                open.source.source_id
            );
            assert_eq!(edge.properties["file-store:table"], "view_edges");
            assert_eq!(edge.properties["file-store:key"], row.key);
            let provenance = format!(
                "{}/view_edges/{}/entry",
                open.source.source_id,
                digest(&row.key).unwrap()
            );
            assert_eq!(edge.properties["file-store:assertion"], provenance);
            assert_eq!(edge.properties["trove:source"], provenance);
            assert_eq!(edge.properties["trove:confirmed"], false);
            if existing {
                assert_eq!(saved, original_entries[index]);
            } else {
                original_entries.push(saved);
            }
        }
        let row = open.source.by_id("view_paths", 1).await.unwrap();
        let path = open
            .journal
            .get("entity", "view_paths", &row.key)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(path.fingerprint, row.fingerprint);
        assert_eq!(path.fingerprint, digest(&row.fields).unwrap());
        let item = open.library.get(path.id.clone()).await.unwrap();
        assert_eq!(item.summary.title, "");
        assert_eq!(item.properties["file-store:row"], json!(row.fields));
        assert_eq!(item.properties["file-store:row"]["rel_path"], rel_path);
        assert_eq!(
            item.properties["file-store:source_id"],
            open.source.source_id
        );
        assert_eq!(item.properties["file-store:table"], "view_paths");
        assert_eq!(item.properties["file-store:key"], row.key);
        if existing {
            assert_eq!(Some(&path), original_path.as_ref());
        } else {
            original_path = Some(path);
        }
        assert_eq!(
            open.journal.counts().await.unwrap(),
            (count + 2, 2 * count + 2)
        );
        assert!(open.journal.next_pending().await.unwrap().is_none());
        let state = open.library.state().await.unwrap();
        assert_eq!(state.item_count, open.schema_items + count + 2);
        assert_eq!(state.edge_count, 2 * count + 2);
        open.close().await;
    }
}
