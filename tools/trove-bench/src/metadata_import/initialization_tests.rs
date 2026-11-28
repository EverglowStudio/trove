//! Interrupted initialization must keep the original source and schema receipts.
#![cfg(test)]

use super::*;
use crate::Command;
use std::{collections::BTreeSet, path::Path};
use weft_core::items::ItemSpaceState;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Checkpoint {
    DestinationCreated,
    CatalogInitialized,
    SchemaInitialized,
}

tokio::task_local! {
    static INTERRUPT_AT: Checkpoint;
}

/// Only the execute future scoped by this test can hit the selected breakpoint.
pub(crate) fn checkpoint(point: Checkpoint) -> crate::Result<()> {
    INTERRUPT_AT
        .try_with(|selected| {
            if *selected == point {
                Err(crate::Failure("initialization_checkpoint"))
            } else {
                Ok(())
            }
        })
        .unwrap_or(Ok(()))
}

pub(super) async fn execute_command(
    fixture: &Fixture,
    root: &Path,
    command: Command,
    interrupt: Option<Checkpoint>,
) -> crate::Report {
    let args = crate::Args {
        candidate_postgres: None,
        command,
        source: Some(fixture.source_path.clone()),
        data_root: Some(root.to_owned()),
        page_size: 1,
        batch_size: 512,
        limit: None,
        apply_timing: false,
    };
    let mut report = crate::Report {
        command: args.command,
        source_id: None,
        source_evidence: None,
        workspace_id: None,
        page_size: args.page_size,
        batch_size: args.batch_size,
        limit: args.limit,
        coverage: "full",
        operation: crate::Outcome {
            ok: false,
            error: Some("not_started"),
        },
        close: BTreeMap::new(),
        tables: BTreeMap::new(),
        metrics: crate::engine::Metrics::default(),
        audit: None,
        schema: None,
    };
    let cancel = tokio_util::sync::CancellationToken::new();
    let mut resources = crate::Resources::default();
    let execute = crate::execute(&args, &mut resources, &mut report, &cancel);
    let operation = match interrupt {
        Some(point) => INTERRUPT_AT.scope(point, execute).await,
        None => execute.await,
    };
    report.operation = crate::Outcome::from_result(operation);
    let expected_cleanup = [
        ("journal", resources.journal.is_some()),
        ("lock", resources.lock.is_some()),
        ("owner", resources.owner.is_some()),
        ("source", resources.source.is_some()),
        (
            "source_transaction",
            resources
                .source
                .as_ref()
                .is_some_and(|source| source.transaction.is_some()),
        ),
    ]
    .into_iter()
    .filter_map(|(name, opened)| opened.then_some(name))
    .collect::<Vec<_>>();
    resources.close(&mut report).await;
    assert_eq!(
        report.close.keys().copied().collect::<Vec<_>>(),
        expected_cleanup
    );
    for (name, outcome) in &report.close {
        assert!(outcome.ok, "{name} cleanup failed: {:?}", outcome.error);
        assert!(outcome.error.is_none());
    }
    assert!(resources.source.is_none());
    assert!(resources.journal.is_none());
    assert!(resources.owner.is_none());
    assert!(resources.lock.is_none());
    report
}

#[derive(Debug, PartialEq, Eq)]
struct SchemaSnapshot {
    state: ItemSpaceState,
    catalog: ItemMutationResult,
    directory: ItemMutationResult,
    assertion: Option<ItemMutationResult>,
    item_ids: BTreeSet<String>,
}

impl SchemaSnapshot {
    fn item_count(&self) -> u64 {
        self.item_ids.len() as u64
    }
}

async fn schema_snapshot(
    root: &Path,
    workspace_id: &str,
    point: Checkpoint,
) -> Option<SchemaSnapshot> {
    if point == Checkpoint::DestinationCreated {
        // execute has created the file but has not opened Owner or written any
        // schema receipt. Observing this window must not initialize the database.
        assert!(
            std::fs::read(root.join("library.sqlite"))
                .unwrap()
                .is_empty()
        );
        return None;
    }
    let url = source::sqlite_url(&root.join("library.sqlite"), "rw").unwrap();
    let owner = Owner::open_existing(&url).await.unwrap();
    let library = Library::local(owner.clone(), workspace_id);
    let before = library.state().await;
    // Replay only commands that had committed before the interrupted execute.
    // Requiring duplicate receipts and an unchanged state prevents this observer
    // from silently filling in a missing initialization command.
    let catalog = library.catalog().initialize().await;
    let directory = crate::directory_schema_receipt(&library).await;
    let assertion = if point == Checkpoint::SchemaInitialized {
        Some(source_records::initialize(&library).await)
    } else {
        None
    };
    let installed = crate::schema_item_ids(&library).await.unwrap();
    let after = library.state().await;
    drop(library);
    owner.close().await.unwrap();

    let state = before.unwrap();
    assert_eq!(state, after.unwrap());
    assert_eq!(state.key.workspace_id, workspace_id);
    assert_eq!(state.pending, 0);
    let catalog = catalog.unwrap();
    let directory = directory.unwrap();
    let assertion = assertion.map(|result| result.unwrap());
    let mut item_ids = BTreeSet::new();
    for receipt in [&catalog, &directory].into_iter().chain(assertion.iter()) {
        assert!(receipt.receipt.duplicate);
        crate::confirm_schema_items(&mut item_ids, receipt, crate::Failure("schema_receipt"))
            .unwrap();
    }
    assert!(item_ids.is_subset(&installed));
    Some(SchemaSnapshot {
        state,
        catalog,
        directory,
        assertion,
        item_ids: installed,
    })
}

fn assert_same_receipt(before: &ItemMutationResult, after: &ItemMutationResult) {
    // Result.state is the current Library state; the command's original durable
    // receipt and canonical created IDs must survive subsequent import commands.
    assert_eq!(before.receipt, after.receipt);
    assert_eq!(before.created_items, after.created_items);
    assert_eq!(before.created_edges, after.created_edges);
}

async fn initialization_case(point: Checkpoint) {
    let source_a = Fixture::new().await;
    source_a.resource().await;
    let source_b = Fixture::new().await;
    source_b.resource().await;
    source_b.change_resource(false).await;
    assert_ne!(source_a.source_path, source_b.source_path);
    let root = source_a._directory.path().join("imported");

    let interrupted = execute_command(&source_a, &root, Command::Import, Some(point)).await;
    assert!(!interrupted.operation.ok);
    assert_eq!(
        interrupted.operation.error,
        Some("initialization_checkpoint")
    );
    assert!(interrupted.audit.is_none());
    let source_id = interrupted.source_id.as_ref().unwrap();
    let original_bytes = std::fs::read(root.join(crate::MARKER)).unwrap();
    let original: crate::Marker = serde_json::from_slice(&original_bytes).unwrap();
    assert_eq!(original.format, crate::FORMAT);
    assert_eq!(&original.source_id, source_id);
    assert_eq!(&original.workspace_id, source_id);
    assert!(original.schema_items.is_none());
    let original_schema = schema_snapshot(&root, source_id, point).await;
    if let Some(schema) = &original_schema {
        assert_eq!(schema.state.item_count, schema.item_count());
        assert_eq!(schema.state.edge_count, 0);
    }

    for command in [Command::Audit, Command::Reopen] {
        let incomplete = execute_command(&source_a, &root, command, None).await;
        assert_eq!(incomplete.operation.error, Some("destination_incomplete"));
        assert!(incomplete.audit.is_none());
        assert!(!incomplete.close.contains_key("owner"));
        assert!(!incomplete.close.contains_key("journal"));
    }

    let rejected = execute_command(&source_b, &root, Command::Import, None).await;
    assert!(!rejected.operation.ok);
    assert_eq!(rejected.operation.error, Some("source_changed"));
    assert_ne!(rejected.source_id.as_ref().unwrap(), source_id);
    assert_eq!(rejected.workspace_id.as_ref(), Some(source_id));
    assert!(rejected.audit.is_none());
    let rejected_bytes = std::fs::read(root.join(crate::MARKER)).unwrap();
    assert_eq!(rejected_bytes, original_bytes);
    let unchanged: crate::Marker = serde_json::from_slice(&rejected_bytes).unwrap();
    assert_eq!(unchanged.source_id, original.source_id);
    assert_eq!(unchanged.workspace_id, original.workspace_id);
    assert!(unchanged.schema_items.is_none());
    assert_eq!(
        schema_snapshot(&root, source_id, point).await,
        original_schema
    );

    let resumed = execute_command(&source_a, &root, Command::Import, None).await;
    assert!(resumed.operation.ok, "{:?}", resumed.operation.error);
    assert_eq!(resumed.source_id.as_ref(), Some(source_id));
    assert_eq!(resumed.workspace_id.as_ref(), Some(source_id));
    assert_eq!(resumed.tables["resources"].selected, 1);
    assert_eq!(resumed.tables["resources"].entities_created, 1);
    let complete = schema_snapshot(&root, source_id, Checkpoint::SchemaInitialized)
        .await
        .unwrap();
    let schema_items = complete.item_count();
    assert_eq!(complete.state.item_count, schema_items + 1);
    if let Some(schema) = &original_schema {
        assert_same_receipt(&schema.catalog, &complete.catalog);
        assert_same_receipt(&schema.directory, &complete.directory);
        if let Some(assertion) = &schema.assertion {
            assert_same_receipt(assertion, complete.assertion.as_ref().unwrap());
        }
    }
    let audit = resumed.audit.as_ref().unwrap();
    assert_eq!(audit.schema_items, schema_items);
    assert_eq!(audit.items, complete.state.item_count);
    assert_eq!(audit.edges, 0);
    assert_eq!(audit.ready_files, Some(0));
    let complete_bytes = std::fs::read(root.join(crate::MARKER)).unwrap();
    let marker: crate::Marker = serde_json::from_slice(&complete_bytes).unwrap();
    assert_eq!(marker.source_id, original.source_id);
    assert_eq!(marker.workspace_id, original.workspace_id);
    assert_eq!(marker.schema_items, Some(schema_items));

    let retried = execute_command(&source_a, &root, Command::Import, None).await;
    assert!(retried.operation.ok, "{:?}", retried.operation.error);
    assert_eq!(retried.tables["resources"].entities_created, 0);
    assert_eq!(retried.tables["resources"].entities_reused, 1);
    let audit = retried.audit.as_ref().unwrap();
    assert_eq!(audit.schema_items, schema_items);
    assert_eq!(audit.items, schema_items + 1);
    assert_eq!(audit.edges, 0);
    assert_eq!(
        std::fs::read(root.join(crate::MARKER)).unwrap(),
        complete_bytes
    );
    assert_eq!(
        schema_snapshot(&root, source_id, Checkpoint::SchemaInitialized)
            .await
            .unwrap(),
        complete
    );
}

#[tokio::test]
async fn fresh_import_audits_and_reopens_with_all_schema_items() {
    let fixture = Fixture::new().await;
    add_tags(&fixture).await;
    let root = fixture._directory.path().join("imported");
    let imported = execute_command(&fixture, &root, Command::Import, None).await;
    assert!(imported.operation.ok, "{:?}", imported.operation.error);
    let schema = schema_snapshot(
        &root,
        imported.workspace_id.as_ref().unwrap(),
        Checkpoint::SchemaInitialized,
    )
    .await
    .unwrap();
    let schema_items = schema.item_count();
    assert_eq!(schema.state.item_count, schema_items + 2);
    assert_eq!(schema.state.edge_count, 4);

    let marker_bytes = std::fs::read(root.join(crate::MARKER)).unwrap();
    let marker: crate::Marker = serde_json::from_slice(&marker_bytes).unwrap();
    assert_eq!(marker.schema_items, Some(schema_items));

    let audited = execute_command(&fixture, &root, Command::Audit, None).await;
    let reopened = execute_command(&fixture, &root, Command::Reopen, None).await;
    for report in [imported, audited, reopened] {
        assert!(report.operation.ok, "{:?}", report.operation.error);
        let audit = report.audit.unwrap();
        assert_eq!(audit.schema_items, schema_items);
        assert_eq!(audit.items, schema.state.item_count);
        assert_eq!(audit.edges, schema.state.edge_count);
        assert_eq!(audit.ready_files, Some(0));
    }
    assert_eq!(
        std::fs::read(root.join(crate::MARKER)).unwrap(),
        marker_bytes
    );
    assert_eq!(
        schema_snapshot(&root, &marker.workspace_id, Checkpoint::SchemaInitialized)
            .await
            .unwrap(),
        schema
    );
}

#[tokio::test]
async fn qi_r1_01_execute_recovers_after_destination_created() {
    initialization_case(Checkpoint::DestinationCreated).await;
}

#[tokio::test]
async fn qi_r1_01_execute_recovers_after_catalog_initialized() {
    initialization_case(Checkpoint::CatalogInitialized).await;
}

#[tokio::test]
async fn qi_r1_01_execute_recovers_after_schema_initialized() {
    initialization_case(Checkpoint::SchemaInitialized).await;
}
