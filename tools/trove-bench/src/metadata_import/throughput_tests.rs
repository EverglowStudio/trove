//! Resume boundaries and journal atomicity use real SQLite and Library receipts.
use super::*;
use crate::progress::Progress;
use serde_json::json;

async fn resources(fixture: &Fixture, count: i64) {
    let connection = source::connect(&fixture.source_path, false).await.unwrap();
    for id in 1..=count {
        insert(
            &connection,
            "resources",
            &[("id", id.into()), ("title", format!("work {id}").into())],
        )
        .await;
    }
    connection.close().await.unwrap();
}

async fn table_page(open: &Opened, name: &str, size: u32) -> Vec<Row> {
    let table = *TABLES.iter().find(|table| table.name == name).unwrap();
    open.source.page(table, None, size).await.unwrap()
}

#[test]
fn batch_target_is_independent_of_source_page_and_explicitly_bounded() {
    use clap::Parser;
    for target in [1, 128, 512, 1024] {
        let args = crate::Args::try_parse_from([
            "metadata_import",
            "import",
            "--page-size",
            "1",
            "--batch-size",
            &target.to_string(),
        ])
        .unwrap();
        assert_eq!(args.page_size, 1);
        assert_eq!(args.batch_size, target);
    }
    for target in ["0", "1025", "-1", "invalid"] {
        assert!(
            crate::Args::try_parse_from(["metadata_import", "import", "--batch-size", target])
                .is_err()
        );
    }
}

#[tokio::test]
async fn committed_prefix_seeks_after_reopen_but_completed_retry_and_audit_read_every_row() {
    let fixture = Fixture::new().await;
    resources(&fixture, 5).await;
    let open = fixture.open(false).await;
    let engine = open.engine(true, None);
    let scope = engine.scope().unwrap();
    open.journal.scope_progress(&scope, true).await.unwrap();
    let page = table_page(&open, "resources", 2).await;
    let mut through = Progress::new(false, "resources");
    let mut batch = Batch::new(scope.clone(), 512).unwrap();
    let mut report = TableReport::default();
    let mut metrics = BatchMetrics::default();
    engine
        .entities_page(
            &page,
            &mut through,
            PageReceipts {
                track_progress: true,
                check_existing: true,
            },
            &mut batch,
            &mut report,
            &mut metrics,
        )
        .await
        .unwrap();
    assert!(
        open.journal
            .scope_progress(&scope, false)
            .await
            .unwrap()
            .is_empty()
    );
    engine
        .flush(&mut batch, &mut report, &mut metrics)
        .await
        .unwrap();
    assert_eq!(
        open.journal.scope_progress(&scope, false).await.unwrap()[&(false, "resources".into())],
        through
    );
    open.close().await;

    let open = fixture.open(true).await;
    let mut engine = open.engine(true, None);
    engine.page_size = 1;
    engine.batch_target = 1024;
    let mut reports = open.reports();
    engine.run(&mut reports).await.unwrap();
    assert_eq!(reports["resources"].selected, 5);
    assert_eq!(reports["resources"].rows_resumed, 2);
    assert_eq!(reports["resources"].entities_resumed, 2);
    assert_eq!(reports["resources"].entities_created, 3);
    assert_eq!(reports["resources"].entities_reused, 0);
    for write in [true, false] {
        let mut reports = open.reports();
        open.engine(write, None).run(&mut reports).await.unwrap();
        assert_eq!(reports["resources"].rows_resumed, 0);
        assert_eq!(reports["resources"].entities_reused, 5);
        assert_eq!(reports["resources"].entities_sampled, 5);
    }
    open.close().await;
}

#[tokio::test]
async fn original_pending_payload_and_watermark_recover_before_a_new_limit_and_batch_target() {
    let fixture = Fixture::new().await;
    resources(&fixture, 5).await;
    let open = fixture.open(false).await;
    let engine = open.engine(true, None);
    let scope = engine.scope().unwrap();
    open.journal.scope_progress(&scope, true).await.unwrap();
    let mut batch = Batch::new(scope.clone(), 512).unwrap();
    let mut through = Progress::new(false, "resources");
    engine
        .entities_page(
            &table_page(&open, "resources", 3).await,
            &mut through,
            PageReceipts {
                track_progress: true,
                check_existing: true,
            },
            &mut batch,
            &mut TableReport::default(),
            &mut BatchMetrics::default(),
        )
        .await
        .unwrap();
    let (pending, _) = batch.take().unwrap();
    let original = serde_json::to_value(&pending).unwrap();
    open.journal.prepare(&pending).await.unwrap();
    let applied = engine.apply_pending(&pending).await.unwrap();
    assert!(
        open.journal
            .scope_progress(&scope, false)
            .await
            .unwrap()
            .is_empty()
    );
    open.close().await;

    let open = fixture.open(true).await;
    assert_eq!(
        serde_json::to_value(open.journal.next_pending().await.unwrap().unwrap()).unwrap(),
        original
    );
    let mut engine = open.engine(true, Some(1));
    engine.batch_target = 1024;
    let mut reports = open.reports();
    let mut metrics = Metrics::default();
    engine
        .run_measured(&mut reports, &mut metrics)
        .await
        .unwrap();
    assert_eq!(metrics.recovery.duplicate_mutations, 3);
    assert_eq!(reports["resources"].selected, 1);
    assert_eq!(reports["resources"].rows_resumed, 0);
    assert!(open.journal.next_pending().await.unwrap().is_none());
    assert_eq!(
        open.journal.scope_progress(&scope, false).await.unwrap()[&(false, "resources".into())],
        through
    );
    for (temp, id) in applied.created_items {
        let index: usize = temp.trim_start_matches('m').parse().unwrap();
        assert_eq!(
            open.journal
                .get("entity", "resources", &format!("[{}]", index + 1))
                .await
                .unwrap()
                .unwrap()
                .id,
            id
        );
    }
    let mut full = open.reports();
    open.engine(true, None).run(&mut full).await.unwrap();
    assert_eq!(full["resources"].entities_resumed, 3);
    assert_eq!(full["resources"].entities_created, 2);
    assert_eq!(open.journal.counts().await.unwrap(), (5, 0));
    open.close().await;
}

#[tokio::test]
async fn changed_source_keeps_original_pending_and_never_advances_its_watermark() {
    let fixture = Fixture::new().await;
    fixture.resource().await;
    let open = fixture.open(false).await;
    let engine = open.engine(true, None);
    let scope = engine.scope().unwrap();
    open.journal.scope_progress(&scope, true).await.unwrap();
    let mut batch = Batch::new(scope.clone(), 512).unwrap();
    let mut through = Progress::new(false, "resources");
    engine
        .entities_page(
            &table_page(&open, "resources", 1).await,
            &mut through,
            PageReceipts {
                track_progress: true,
                check_existing: true,
            },
            &mut batch,
            &mut TableReport::default(),
            &mut BatchMetrics::default(),
        )
        .await
        .unwrap();
    let (pending, _) = batch.take().unwrap();
    open.journal.prepare(&pending).await.unwrap();
    open.close().await;
    fixture.change_resource(false).await;
    let open = fixture.open(true).await;
    let mut metrics = Metrics::default();
    let error = open
        .engine(true, Some(1))
        .run_measured(&mut open.reports(), &mut metrics)
        .await
        .unwrap_err();
    assert_eq!(error.0, "source_changed");
    assert_eq!(metrics.recovery.applied_mutations, 1);
    assert_eq!(metrics.normal.apply_calls, 0);
    let saved = open
        .journal
        .get("entity", "resources", "[7]")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        open.library.get(saved.id).await.unwrap().summary.title,
        "original A"
    );
    assert!(
        open.journal
            .scope_progress(&scope, false)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        serde_json::to_value(open.journal.next_pending().await.unwrap().unwrap()).unwrap(),
        serde_json::to_value(pending).unwrap()
    );
    open.close().await;
}

#[tokio::test]
async fn partial_row_replays_all_output_slots_without_advancing_until_the_last_slot() {
    let fixture = Fixture::new().await;
    let connection = source::connect(&fixture.source_path, false).await.unwrap();
    for (table, fields) in [
        (
            "provider_tags",
            vec![("id", 1_i64.into()), ("raw_name", "tag".into())],
        ),
        (
            "tag_concepts",
            vec![("id", 1_i64.into()), ("label", "concept".into())],
        ),
        (
            "provider_tag_mappings",
            vec![
                ("provider_tag_id", 1_i64.into()),
                ("concept_id", 1_i64.into()),
            ],
        ),
    ] {
        insert(&connection, table, &fields).await;
    }
    connection.close().await.unwrap();
    let open = fixture.open(false).await;
    let engine = open.engine(true, None);
    let scope = engine.scope().unwrap();
    open.journal.scope_progress(&scope, true).await.unwrap();
    for name in ["provider_tags", "tag_concepts", "provider_tag_mappings"] {
        for row in table_page(&open, name, 1).await {
            engine
                .entity(&row, &mut TableReport::default(), false)
                .await
                .unwrap();
        }
    }
    let page = table_page(&open, "provider_tag_mappings", 1).await;
    // A batch size of one forces two finishes in the middle of one row.
    let mut batch = Batch::new(scope.clone(), 1).unwrap();
    let mut through = Progress::new(true, "provider_tag_mappings");
    let mut report = TableReport::default();
    let mut metrics = BatchMetrics::default();
    let mut window = EdgeWindow::new(&scope);
    engine
        .links_page(&page, &mut through, true, &mut window, &mut report)
        .await
        .unwrap();
    engine
        .queue_edges(window.drain(), &mut batch, &mut report, &mut metrics)
        .await
        .unwrap();
    batch.through(through);
    assert_eq!(metrics.apply_calls, 2);
    assert!(
        !open
            .journal
            .scope_progress(&scope, false)
            .await
            .unwrap()
            .contains_key(&(true, "provider_tag_mappings".into()))
    );
    assert_eq!(open.journal.counts().await.unwrap(), (3, 2));
    drop(batch); // Simulate losing the unprepared last slot.
    open.close().await;

    let open = fixture.open(true).await;
    let mut reports = open.reports();
    open.engine(true, None).run(&mut reports).await.unwrap();
    assert_eq!(reports["provider_tag_mappings"].edges_reused, 2);
    assert_eq!(reports["provider_tag_mappings"].edges_created, 1);
    assert_eq!(open.journal.counts().await.unwrap(), (3, 3));
    let progress = open.journal.scope_progress(&scope, false).await.unwrap();
    let through = &progress[&(true, "provider_tag_mappings".into())];
    assert_eq!(through.seen, 1);
    assert_eq!(through.counts.edges, 3);
    assert!(through.done);
    open.close().await;
}

#[tokio::test]
async fn batch_sql_conflict_rolls_back_all_new_mappings_and_progress() {
    let fixture = Fixture::new().await;
    resources(&fixture, 100).await;
    let open = fixture.open(false).await;
    let engine = open.engine(true, None);
    let scope = engine.scope().unwrap();
    open.journal.scope_progress(&scope, true).await.unwrap();
    let mut batch = Batch::new(scope.clone(), 512).unwrap();
    let mut through = Progress::new(false, "resources");
    engine
        .entities_page(
            &table_page(&open, "resources", 100).await,
            &mut through,
            PageReceipts {
                track_progress: true,
                check_existing: true,
            },
            &mut batch,
            &mut TableReport::default(),
            &mut BatchMetrics::default(),
        )
        .await
        .unwrap();
    let (pending, _) = batch.take().unwrap();
    open.journal.prepare(&pending).await.unwrap();
    let applied = engine.apply_pending(&pending).await.unwrap();
    let conflicting = Saved {
        id: applied.created_items["m99"].clone(),
        fingerprint: "different".into(),
        batch_id: applied.receipt.batch_id.clone(),
        source: None,
        target: None,
        relation: None,
    };
    insert(
        &open.journal.connection,
        "import_receipts",
        &[
            ("phase", "entity".into()),
            ("source_table", "resources".into()),
            ("source_key", "[100]".into()),
            (
                "receipt",
                serde_json::to_string(&conflicting).unwrap().into(),
            ),
        ],
    )
    .await;
    assert_eq!(
        open.journal
            .finish(&pending, &applied, false)
            .await
            .unwrap_err()
            .0,
        "journal_conflict"
    );
    assert_eq!(open.journal.counts().await.unwrap(), (1, 0));
    assert!(
        open.journal
            .scope_progress(&scope, false)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(open.journal.next_pending().await.unwrap().is_some());
    let requested = vec![
        Key::new("entity", "resources", "[1]"),
        Key::new("entity", "resources", "[100]"),
        Key::new("entity", "resources", "[100]"),
    ];
    let saved = open.journal.get_many(&requested).await.unwrap();
    assert_eq!(saved.len(), 1);
    assert_eq!(saved[&requested[1]], conflicting);
    open.close().await;
}

#[tokio::test]
async fn source_fields_remain_complete_but_only_registered_assertions_are_queryable() {
    let fixture = Fixture::new().await;
    fixture.resource().await;
    let open = fixture.open(false).await;
    open.engine(true, None)
        .run(&mut open.reports())
        .await
        .unwrap();
    let saved = open
        .journal
        .get("entity", "resources", "[7]")
        .await
        .unwrap()
        .unwrap();
    let item = open.library.get(saved.id).await.unwrap();
    assert_eq!(
        item.properties["file-store:row"]["title"],
        json!("original A")
    );
    let query = |property: &str| ItemQuery {
        scope: ItemQueryScope::All,
        predicate: ItemFilter {
            types: Vec::new(),
            properties: vec![ItemPropertyFilter {
                path: vec![property.into()],
                operator: ItemPropertyOperator::Eq,
                value: ItemScalar::String("absent".into()),
            }],
        }
        .into(),
        order: Vec::new(),
    };
    assert!(
        open.library
            .query(query("file-store:assertion"), String::new(), 1)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    for property in [
        "file-store:row",
        "file-store:source_record",
        "file-store:fingerprint",
        "file-store:source_id",
    ] {
        assert!(
            open.library
                .query(query(property), String::new(), 1)
                .await
                .is_err()
        );
    }
    open.close().await;
}

#[tokio::test]
async fn zero_output_and_limited_skips_commit_progress_without_hiding_full_scope_errors() {
    let fixture = Fixture::new().await;
    let connection = source::connect(&fixture.source_path, false).await.unwrap();
    insert(
        &connection,
        "tag_edges",
        &[
            ("parent_concept_id", 1_i64.into()),
            ("child_concept_id", 2_i64.into()),
            ("relation", "broader".into()),
        ],
    )
    .await;
    connection.close().await.unwrap();
    let open = fixture.open(false).await;
    let engine = open.engine(true, Some(1));
    let mut reports = open.reports();
    let mut metrics = Metrics::default();
    engine
        .run_measured(&mut reports, &mut metrics)
        .await
        .unwrap();
    assert_eq!(metrics.normal.apply_calls, 0);
    assert_eq!(open.journal.counts().await.unwrap(), (0, 0));
    let progress = open
        .journal
        .scope_progress(&engine.scope().unwrap(), false)
        .await
        .unwrap();
    assert_eq!(progress[&(false, "tag_edges".into())].seen, 1);
    assert_eq!(progress[&(true, "tag_edges".into())].counts.skipped, 1);
    assert!(progress.values().all(|progress| progress.done));
    let full = open.engine(true, None);
    assert!(
        open.journal
            .scope_progress(&full.scope().unwrap(), false)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        full.run(&mut open.reports()).await.unwrap_err().0,
        "missing_endpoint"
    );
    open.close().await;
}

#[tokio::test]
async fn both_batch_targets_span_many_pages_and_batch_journal_reads_preserve_every_mapping() {
    for target in [512, 1024] {
        let fixture = Fixture::new().await;
        resources(&fixture, 1025).await;
        let open = fixture.open(false).await;
        let mut engine = open.engine(true, None);
        engine.page_size = 37;
        engine.batch_target = target;
        let mut metrics = Metrics::default();
        engine
            .run_measured(&mut open.reports(), &mut metrics)
            .await
            .unwrap();
        assert_eq!(metrics.normal.max_mutations, target as u64);
        assert_eq!(
            metrics.normal.apply_calls,
            1025_usize.div_ceil(target) as u64
        );
        assert_eq!(metrics.normal.applied_entities, 1025);
        let mut keys = (1..=1025)
            .map(|id| Key::new("entity", "resources", &format!("[{id}]")))
            .collect::<Vec<_>>();
        keys.push(keys[0].clone());
        keys.push(Key::new("entity", "resources", "[9999]"));
        let mappings = open.journal.get_many(&keys).await.unwrap();
        assert_eq!(mappings.len(), 1025);
        assert_eq!(
            mappings
                .values()
                .map(|saved| &saved.id)
                .collect::<BTreeSet<_>>()
                .len(),
            1025
        );
        assert_eq!(
            mappings
                .values()
                .map(|saved| &saved.batch_id)
                .collect::<BTreeSet<_>>()
                .len(),
            1025_usize.div_ceil(target)
        );
        for key in [
            keys[0].clone(),
            keys[79].clone(),
            keys[80].clone(),
            keys[1024].clone(),
        ] {
            assert_eq!(
                mappings[&key],
                open.journal
                    .get(&key.phase, &key.table, &key.key)
                    .await
                    .unwrap()
                    .unwrap()
            );
        }
        open.close().await;
    }
}

#[tokio::test]
async fn complete_command_bytes_flush_before_mutation_target_and_reject_oversized_source() {
    let fixture = Fixture::new().await;
    fixture.resource().await;
    let open = fixture.open(false).await;
    let mut row = open.source.by_id("resources", 7).await.unwrap();
    let mut batch = Batch::new(open.engine(true, None).scope().unwrap(), 1024).unwrap();
    let mut count = 0;
    loop {
        row.key = format!("[{count}]");
        let mut mutation = mapping::entity(&open.source.source_id, &row)
            .unwrap()
            .unwrap();
        let ItemMutation::Create { properties, .. } = &mut mutation else {
            unreachable!()
        };
        properties.insert("test:padding".into(), json!("x".repeat(12 * 1024)));
        let plan = Planned::new(&row, "entity", mutation, false).unwrap();
        if batch.try_push(plan, None).unwrap().is_some() {
            break;
        }
        count += 1;
    }
    assert!(count > 128 && count < 512);
    let (pending, _) = batch.take().unwrap();
    let actual = serde_json::to_vec(&(
        &pending.space,
        &pending.command_id,
        &pending.expected_version,
        &pending.mutations,
    ))
    .unwrap();
    assert_eq!(
        actual.len(),
        super::super::batching::command_len(&pending).unwrap()
    );
    assert!(actual.len() <= weft_storage::items::MAX_ITEM_COMMAND_BYTES);
    let mut mutation = mapping::entity(&open.source.source_id, &row)
        .unwrap()
        .unwrap();
    let ItemMutation::Create { properties, .. } = &mut mutation else {
        unreachable!()
    };
    properties.insert(
        "test:padding".into(),
        json!("x".repeat(weft_storage::items::MAX_ITEM_PROPERTIES_BYTES)),
    );
    assert!(matches!(
        Planned::new(&row, "entity", mutation, false),
        Err(Failure("source_capacity"))
    ));
    open.close().await;
}

#[tokio::test]
async fn reordered_edge_window_replays_pending_before_advancing_the_source_prefix() {
    let fixture = Fixture::new().await;
    resources(&fixture, 33).await;
    let db = source::connect(&fixture.source_path, false).await.unwrap();
    for parent in 1_i64..=32 {
        insert(
            &db,
            "resource_edges",
            &[
                ("parent_resource_id", parent.into()),
                ("child_resource_id", 33_i64.into()),
                ("edge_kind", "related".into()),
            ],
        )
        .await;
    }
    db.close().await.unwrap();

    let open = fixture.open(false).await;
    let engine = open.engine(true, None);
    let scope = engine.scope().unwrap();
    open.journal.scope_progress(&scope, true).await.unwrap();
    let mut metrics = BatchMetrics::default();
    let mut report = TableReport::default();
    let mut entities = Batch::new(scope.clone(), 1024).unwrap();
    engine
        .entities_page(
            &table_page(&open, "resources", 33).await,
            &mut Progress::new(false, "resources"),
            PageReceipts {
                track_progress: false,
                check_existing: false,
            },
            &mut entities,
            &mut report,
            &mut metrics,
        )
        .await
        .unwrap();
    engine
        .flush(&mut entities, &mut report, &mut metrics)
        .await
        .unwrap();
    let source_edges = table_page(&open, "resource_edges", 32).await;
    let mut small = open.engine(true, None);
    small.batch_target = 2;
    let mut by_page_size = Vec::new();
    for page_size in [3, 11] {
        let mut window = EdgeWindow::new(&scope);
        let mut through = Progress::new(true, "resource_edges");
        let mut commands = Vec::new();
        for page in source_edges.chunks(page_size) {
            for (marker, plans) in small
                .links_page(page, &mut through, false, &mut window, &mut report)
                .await
                .unwrap()
            {
                let mut batch = Batch::new(scope.clone(), small.batch_target).unwrap();
                for plan in plans {
                    if let Some(plan) = batch.try_push(plan, None).unwrap() {
                        commands.push(batch.take().unwrap().0.command_id);
                        assert!(batch.try_push(plan, None).unwrap().is_none());
                    }
                }
                if let Some(marker) = marker {
                    batch.through(marker);
                }
                commands.push(batch.take().unwrap().0.command_id);
            }
        }
        let mut tail = Batch::new(scope.clone(), small.batch_target).unwrap();
        for plan in window.drain() {
            if let Some(plan) = tail.try_push(plan, None).unwrap() {
                commands.push(tail.take().unwrap().0.command_id);
                assert!(tail.try_push(plan, None).unwrap().is_none());
            }
        }
        if !tail.is_empty() {
            commands.push(tail.take().unwrap().0.command_id);
        }
        assert!(window.is_empty());
        assert_eq!(commands.len(), 16);
        by_page_size.push(commands);
    }
    assert_eq!(by_page_size[0], by_page_size[1]);
    let mut through = Progress::new(true, "resource_edges");
    let mut window = EdgeWindow::new(&scope);
    for rows in source_edges.chunks(3) {
        engine
            .links_page(rows, &mut through, false, &mut window, &mut report)
            .await
            .unwrap();
    }
    let mut first = Batch::new(scope.clone(), 16).unwrap();
    for plan in window.drain().take(16) {
        assert!(first.try_push(plan, None).unwrap().is_none());
    }
    let (pending, _) = first.take().unwrap();
    assert!(pending.through.is_none());
    open.journal.prepare(&pending).await.unwrap();
    let applied = engine.apply_pending(&pending).await.unwrap();
    assert_eq!(applied.created_edges.len(), 16);
    assert_eq!(open.journal.counts().await.unwrap(), (33, 0));
    open.close().await;

    let open = fixture.open(true).await;
    let mut engine = open.engine(true, None);
    engine.page_size = 7;
    engine.batch_target = 9;
    let mut reports = open.reports();
    let mut timings = Metrics::default();
    engine
        .run_measured(&mut reports, &mut timings)
        .await
        .unwrap();
    assert_eq!(timings.recovery.duplicate_mutations, 16);
    assert_eq!(reports["resource_edges"].edges_reused, 16);
    assert_eq!(reports["resource_edges"].edges_created, 16);
    assert_eq!(reports["resource_edges"].selected, 32);
    assert_eq!(timings.tables["entities/resource_edges"].source_pages, 0);
    assert_eq!(timings.tables["edges/resources"].source_pages, 0);
    let progress = open.journal.scope_progress(&scope, false).await.unwrap();
    for (phase, table, seen, cursor) in [
        (false, "resource_edges", 32, "[32,33,\"related\"]"),
        (true, "resources", 33, "[33]"),
    ] {
        let marker = &progress[&(phase, table.into())];
        assert!(marker.done);
        assert_eq!(marker.seen, seen);
        assert_eq!(marker.cursor.as_deref(), Some(cursor));
    }
    for record in &pending.records {
        let Output::Edge { temp_id, .. } = &record.output else {
            panic!("expected edge")
        };
        let saved = open
            .journal
            .get(&record.phase, &record.source_table, &record.source_key)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(saved.id, applied.created_edges[temp_id]);
    }
    assert_eq!(open.journal.counts().await.unwrap(), (33, 32));
    assert!(open.journal.next_pending().await.unwrap().is_none());
    open.close().await;
    let open = fixture.open(true).await;
    let mut reports = open.reports();
    open.engine(false, None).run(&mut reports).await.unwrap();
    assert_eq!(reports["resource_edges"].edges_reused, 32);
    assert_eq!(reports["resource_edges"].edges_sampled, SAMPLES_PER_TABLE);
    open.close().await;
}

#[tokio::test]
async fn single_bucket_edge_window_partial_flush_recovers_without_advancing_watermark() {
    let fixture = Fixture::new().await;
    let total_edges = 48_i64;
    let total_resources = total_edges + 1;
    resources(&fixture, total_resources).await;
    let db = source::connect(&fixture.source_path, false).await.unwrap();
    for parent in 1..=total_edges {
        insert(
            &db,
            "resource_edges",
            &[
                ("parent_resource_id", parent.into()),
                ("child_resource_id", total_resources.into()),
                ("edge_kind", "related".into()),
            ],
        )
        .await;
    }
    db.close().await.unwrap();

    let open = fixture.open(false).await;
    let mut engine = open.engine(true, None);
    engine.batch_target = 2;
    let scope = engine.scope().unwrap();
    open.journal.scope_progress(&scope, true).await.unwrap();
    let mut metrics = BatchMetrics::default();
    let mut report = TableReport::default();
    let mut entities = Batch::new(scope.clone(), 1024).unwrap();
    engine
        .entities_page(
            &table_page(&open, "resources", total_resources as u32).await,
            &mut Progress::new(false, "resources"),
            PageReceipts {
                track_progress: false,
                check_existing: false,
            },
            &mut entities,
            &mut report,
            &mut metrics,
        )
        .await
        .unwrap();
    engine
        .flush(&mut entities, &mut report, &mut metrics)
        .await
        .unwrap();

    let source_edges = table_page(&open, "resource_edges", total_edges as u32).await;
    let mut window = EdgeWindow::new(&scope);
    let mut through = Progress::new(true, "resource_edges");
    let mut batch = Batch::new(scope.clone(), engine.batch_target).unwrap();
    let mut watermark_edges = 0_u64;
    let mut partial_flushed_edges = 0_u64;
    for page in source_edges.chunks(3) {
        let ready = engine
            .links_page(page, &mut through, false, &mut window, &mut report)
            .await
            .unwrap();
        for (marker, plans) in ready {
            let count = plans.len() as u64;
            engine
                .queue_edges(plans.into_iter(), &mut batch, &mut report, &mut metrics)
                .await
                .unwrap();
            if let Some(marker) = marker {
                watermark_edges = marker.seen;
                batch.through(marker);
                engine
                    .flush(&mut batch, &mut report, &mut metrics)
                    .await
                    .unwrap();
            } else {
                partial_flushed_edges += count;
                engine
                    .flush(&mut batch, &mut report, &mut metrics)
                    .await
                    .unwrap();
                assert!(!window.is_empty());
                break;
            }
        }
        if partial_flushed_edges > 0 {
            break;
        }
    }
    assert_eq!(watermark_edges, SAMPLES_PER_TABLE);
    assert!(partial_flushed_edges >= 2);
    let progress = open.journal.scope_progress(&scope, false).await.unwrap();
    let saved_marker = &progress[&(true, "resource_edges".into())];
    assert_eq!(saved_marker.seen, watermark_edges);
    assert!(!saved_marker.done);
    assert_eq!(
        open.journal.counts().await.unwrap(),
        (
            total_resources as u64,
            watermark_edges + partial_flushed_edges
        )
    );
    drop(window);
    open.close().await;

    let open = fixture.open(true).await;
    let mut reports = open.reports();
    let mut timings = Metrics::default();
    open.engine(true, None)
        .run_measured(&mut reports, &mut timings)
        .await
        .unwrap();
    assert_eq!(reports["resource_edges"].edges_resumed, watermark_edges);
    assert_eq!(
        reports["resource_edges"].edges_reused,
        partial_flushed_edges
    );
    assert_eq!(
        reports["resource_edges"].edges_created,
        total_edges as u64 - watermark_edges - partial_flushed_edges
    );
    assert_eq!(
        open.journal.counts().await.unwrap(),
        (total_resources as u64, total_edges as u64)
    );
    open.close().await;

    let open = fixture.open(true).await;
    let mut reports = open.reports();
    open.engine(false, None).run(&mut reports).await.unwrap();
    assert_eq!(reports["resource_edges"].edges_reused, total_edges as u64);
    assert_eq!(reports["resource_edges"].edges_sampled, SAMPLES_PER_TABLE);
    open.close().await;
}
