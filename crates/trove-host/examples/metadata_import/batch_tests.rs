//! Batch contracts use canonical receipts and real Library state, not timing gates.
use super::*;
use std::collections::BTreeSet;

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
async fn perf_batch_entities_group_per_page_and_retry_with_different_pages() {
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
    assert_eq!(metrics.normal.prepare_calls, 3);
    assert_eq!(metrics.normal.apply_calls, 3);
    assert_eq!(metrics.normal.finish_calls, 3);
    assert_eq!(metrics.normal.entity_batches, 3);
    assert_eq!(metrics.normal.edge_batches, 0);
    assert_eq!(metrics.normal.max_mutations, 2);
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
    assert_ne!(saved[1].batch_id, saved[2].batch_id);
    assert_ne!(saved[3].batch_id, saved[4].batch_id);
    assert_eq!(
        saved
            .iter()
            .map(|s| &s.batch_id)
            .collect::<BTreeSet<_>>()
            .len(),
        3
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
    let mut mutations = Vec::new();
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
    // 43 rows produce 129 independent assertions, crossing the fixed batch bound.
    for id in 1_i64..=43 {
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
    assert_eq!(metrics.normal.applied_entities, 129);
    assert_eq!(metrics.normal.applied_edges, 129);
    assert!(metrics.normal.max_mutations <= 128);
    assert_eq!(reports["provider_tag_mappings"].edges_created, 129);
    assert_eq!(reports["provider_tag_mappings"].skipped_endpoints, 0);
    assert_eq!(open.journal.counts().await.unwrap(), (129, 129));
    let mut ids = BTreeSet::new();
    let mut batch_sizes = BTreeMap::<String, usize>::new();
    for id in 1..=43 {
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
    assert_eq!(ids.len(), 129);
    assert_eq!(batch_sizes.len(), 2);
    assert!(batch_sizes.values().all(|size| *size <= 128));
    assert_eq!(batch_sizes.values().sum::<usize>(), 129);
    assert!(open.journal.next_pending().await.unwrap().is_none());
    open.close().await;

    let open = fixture.open(true).await;
    let mut engine = open.engine(true, None);
    engine.page_size = 7;
    let mut reports = open.reports();
    engine.run(&mut reports).await.unwrap();
    assert_eq!(reports["provider_tag_mappings"].edges_created, 0);
    assert_eq!(reports["provider_tag_mappings"].edges_reused, 129);
    assert_eq!(open.journal.counts().await.unwrap(), (129, 129));
    assert_eq!(open.library.state().await.unwrap().edge_count, 129);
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
        space: open.library.space(),
        command_id: "synthetic-edge-batch".into(),
        expected_version: None,
        mutations: Vec::new(),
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
