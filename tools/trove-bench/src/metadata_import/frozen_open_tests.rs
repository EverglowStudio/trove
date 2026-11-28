//! File replacement at the real execute open/inspect boundary uses isolated SQLite fixtures.
use super::*;
use crate::progress::Progress;
use std::{os::unix::fs::MetadataExt, path::Path};

tokio::task_local! {
    static REPLACE_AFTER_OPEN: PathBuf;
}

pub(crate) fn after_source_open(path: &Path) {
    let _ = REPLACE_AFTER_OPEN.try_with(|replacement| {
        std::fs::rename(replacement, path).unwrap();
    });
}

fn args(fixture: &Fixture, root: &Path, limit: Option<u64>) -> crate::Args {
    crate::Args {
        candidate_postgres: None,
        command: crate::Command::Import,
        source: Some(fixture.source_path.clone()),
        data_root: Some(root.into()),
        page_size: 3,
        batch_size: 512,
        limit,
        apply_timing: false,
    }
}

async fn invoke(args: &crate::Args) -> (Result<()>, crate::Resources, crate::Report) {
    let mut resources = crate::Resources::default();
    let mut report = crate::Report {
        command: args.command,
        source_id: None,
        source_evidence: None,
        workspace_id: None,
        page_size: args.page_size,
        batch_size: args.batch_size,
        limit: args.limit,
        coverage: if args.limit.is_some() {
            "limited"
        } else {
            "full"
        },
        operation: crate::Outcome {
            ok: false,
            error: Some("not_started"),
        },
        close: BTreeMap::new(),
        tables: BTreeMap::new(),
        metrics: Metrics::default(),
        audit: None,
        schema: None,
    };
    let result = crate::execute(args, &mut resources, &mut report, &Default::default()).await;
    (result, resources, report)
}

async fn close(resources: &mut crate::Resources, report: &mut crate::Report) {
    resources.close(report).await;
    assert!(report.close.values().all(|outcome| outcome.ok));
    assert!(resources.source.is_none());
    assert!(resources.journal.is_none());
    assert!(resources.owner.is_none());
    assert!(resources.lock.is_none());
}

async fn snapshot(path: &Path) -> (String, String, Vec<String>) {
    let path = path.canonicalize().unwrap();
    let mut source = Source::open(&path).await.unwrap();
    source.inspect(&path).await.unwrap();
    let rows = source
        .page(
            *TABLES
                .iter()
                .find(|table| table.name == "resources")
                .unwrap(),
            None,
            10,
        )
        .await
        .unwrap();
    let snapshot = (
        source.source_id.clone(),
        source.evidence().unwrap(),
        rows.into_iter().map(|row| row.fingerprint).collect(),
    );
    source.transaction.take().unwrap().rollback().await.unwrap();
    source.connection.close().await.unwrap();
    snapshot
}

async fn replacement_fixture() -> (Fixture, PathBuf, PathBuf) {
    let fixture = Fixture::new().await;
    let connection = source::connect(&fixture.source_path, false).await.unwrap();
    for id in 1..=10_i64 {
        insert(
            &connection,
            "resources",
            &[("id", id.into()), ("title", format!("work {id}").into())],
        )
        .await;
    }
    connection.close().await.unwrap();
    let original = fixture._directory.path().join("original.sqlite");
    let replacement = fixture._directory.path().join("replacement.sqlite");
    std::fs::copy(&fixture.source_path, &original).unwrap();
    std::fs::copy(&fixture.source_path, &replacement).unwrap();
    let connection = source::connect(&replacement, false).await.unwrap();
    connection
        .execute(
            &Query::update()
                .table(Alias::new("resources"))
                .value(Alias::new("title"), "replacement ninth row")
                .and_where(Expr::col(Alias::new("id")).eq(9_i64))
                .to_owned(),
        )
        .await
        .unwrap();
    connection.close().await.unwrap();
    (fixture, original, replacement)
}

#[tokio::test]
async fn execute_rejects_same_identity_replacement_between_connect_and_inspect() {
    let (fixture, _, replacement) = replacement_fixture().await;
    let original = snapshot(&fixture.source_path).await;
    let root = fixture._directory.path().join("destination");
    let (result, mut resources, mut report) = REPLACE_AFTER_OPEN
        .scope(replacement.clone(), invoke(&args(&fixture, &root, None)))
        .await;
    assert!(!replacement.exists(), "the controlled replacement ran");
    assert_eq!(result.unwrap_err().0, "source_changed");
    assert!(report.source_evidence.is_none());
    assert_eq!(report.metrics.normal.apply_calls, 0);
    assert!(!resources.store_open_attempted);
    assert!(
        !root.exists(),
        "no identity or watermark may bind A reads to B bytes"
    );
    let source = resources.source.as_ref().unwrap();
    assert_eq!(source.evidence().unwrap_err().0, "source_changed");
    // SQLite still reads A through its original handle, although the path now names B.
    assert_eq!(
        source.by_id("resources", 9).await.unwrap().text("title"),
        Some("work 9")
    );
    close(&mut resources, &mut report).await;

    let replaced = snapshot(&fixture.source_path).await;
    assert_eq!(original.0, replaced.0, "logical identity is unchanged");
    assert_ne!(original.1, replaced.1);
    assert_eq!(&original.2[..8], &replaced.2[..8]);
    assert_ne!(original.2[8], replaced.2[8]);
}

#[tokio::test]
async fn execute_replacement_preserves_pending_barrier_and_resumes_original_bytes() {
    for committed_before_restart in [false, true] {
        let (fixture, original_path, replacement) = replacement_fixture().await;
        let root = fixture._directory.path().join("destination");
        let original_stamp = std::fs::metadata(&fixture.source_path).unwrap();
        let (result, mut resources, mut report) = invoke(&args(&fixture, &root, Some(1))).await;
        result.unwrap();
        let schema_items = report.audit.as_ref().unwrap().schema_items;
        let library = Library::local(
            resources.owner.as_ref().unwrap().clone(),
            report.workspace_id.clone().unwrap(),
        );
        let cancel = Default::default();
        let engine = Engine {
            candidate: None,
            source: resources.source.as_ref().unwrap(),
            journal: resources.journal.as_ref().unwrap(),
            library: &library,
            page_size: 3,
            batch_target: 512,
            limit: None,
            write: true,
            cancel: &cancel,
        };
        let scope = engine.scope().unwrap();
        let before_progress = engine.journal.scope_progress(&scope, true).await.unwrap();
        assert!(before_progress.is_empty());
        let rows = engine
            .source
            .page(
                *TABLES
                    .iter()
                    .find(|table| table.name == "resources")
                    .unwrap(),
                None,
                9,
            )
            .await
            .unwrap();
        let mut through = Progress::new(false, "resources");
        let mut batch = Batch::new(scope.clone(), 512).unwrap();
        engine
            .entities_page(
                &rows,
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
        assert_eq!(through.seen, 9);
        assert_eq!(pending.record_mutations().unwrap().len(), 8);
        engine.journal.prepare(&pending).await.unwrap();
        if committed_before_restart {
            engine.apply_pending(&pending).await.unwrap();
        }
        let original_payload = serde_json::to_value(&pending).unwrap();
        drop(library);
        close(&mut resources, &mut report).await;
        let marker_bytes = std::fs::read(root.join(crate::MARKER)).unwrap();

        let (result, mut resources, mut report) = REPLACE_AFTER_OPEN
            .scope(replacement, invoke(&args(&fixture, &root, None)))
            .await;
        assert_eq!(result.unwrap_err().0, "source_changed");
        assert!(report.source_evidence.is_none());
        assert_eq!(report.metrics.recovery.apply_calls, 1);
        assert_eq!(report.metrics.normal.apply_calls, 0);
        if committed_before_restart {
            assert_eq!(report.metrics.recovery.duplicate_mutations, 8);
        } else {
            assert_eq!(report.metrics.recovery.applied_mutations, 8);
        }
        assert_eq!(
            std::fs::read(root.join(crate::MARKER)).unwrap(),
            marker_bytes
        );
        let journal = resources.journal.as_ref().unwrap();
        assert_eq!(
            serde_json::to_value(journal.next_pending().await.unwrap().unwrap()).unwrap(),
            original_payload
        );
        assert_eq!(
            journal.scope_progress(&scope, false).await.unwrap(),
            before_progress
        );
        assert_eq!(journal.counts().await.unwrap(), (9, 0));
        let library = Library::local(
            resources.owner.as_ref().unwrap().clone(),
            scope.source_id.clone(),
        );
        let saved = journal
            .get("entity", "resources", "[9]")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(library.get(saved.id).await.unwrap().summary.title, "work 9");
        assert_eq!(library.state().await.unwrap().item_count, schema_items + 9);
        drop(library);
        close(&mut resources, &mut report).await;

        let replaced = snapshot(&fixture.source_path).await;
        assert_eq!(replaced.0, scope.source_id);
        assert_ne!(replaced.1, scope.source_evidence);
        let journal = Journal::new(
            source::connect(&root.join("import.sqlite"), false)
                .await
                .unwrap(),
        );
        let mut replacement_scope = scope.clone();
        replacement_scope.source_evidence = replaced.1;
        assert_eq!(
            journal
                .scope_progress(&replacement_scope, true)
                .await
                .unwrap_err()
                .0,
            "source_changed"
        );
        assert_eq!(
            journal.scope_progress(&scope, false).await.unwrap(),
            before_progress
        );
        journal.connection.close().await.unwrap();

        // A new inode with A's exact bytes must recover: inode/device are not persisted.
        std::fs::rename(original_path, &fixture.source_path).unwrap();
        assert_ne!(
            std::fs::metadata(&fixture.source_path).unwrap().ino(),
            original_stamp.ino()
        );
        let (result, mut resources, mut report) = invoke(&args(&fixture, &root, None)).await;
        result.unwrap();
        assert_eq!(
            report.source_evidence.as_deref(),
            Some(scope.source_evidence.as_str())
        );
        assert_eq!(report.metrics.recovery.duplicate_mutations, 8);
        assert_eq!(report.tables["resources"].rows_resumed, 9);
        assert_eq!(report.tables["resources"].entities_created, 1);
        assert_eq!(report.audit.as_ref().unwrap().items, schema_items + 10);
        assert!(
            resources
                .journal
                .as_ref()
                .unwrap()
                .next_pending()
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            std::fs::read(root.join(crate::MARKER)).unwrap(),
            marker_bytes
        );
        close(&mut resources, &mut report).await;
    }
}
