//! Source-only real SQLite/CAS contracts for the Management recovery boundary.
//! The writeback classification and the original Services observer/close belong to Host.
use super::{fixture::*, *};
use crate::store::{binding_projection, entities::binding};
use sea_orm::{
    ActiveModelTrait, ConnectionTrait, EntityTrait, IntoActiveModel,
    sea_query::{Alias, Expr, ExprTrait, Query, Table},
};
use weft_core::files::{FileError, RecoveryState};
use weft_ingest::jobs::JobStore;
use weft_storage::items::*;

async fn busy(f: &Fixture) {
    let files = f.files.clone();
    tokio::task::spawn_blocking(move || {
        assert!(matches!(files.acquire_use(), Err(FileError::Busy)));
    })
    .await
    .unwrap();
}

async fn free(f: &Fixture) {
    let files = f.files.clone();
    tokio::task::spawn_blocking(move || drop(files.acquire_use().unwrap()))
        .await
        .unwrap();
}

async fn names(f: &Fixture, blob: bool, table: bool) {
    let b = f.blob.clone();
    let t = f.table.clone();
    tokio::task::spawn_blocking(move || {
        for (name, present) in [(b, blob), (t, table)] {
            match std::fs::symlink_metadata(name) {
                Ok(value) => {
                    assert!(present);
                    assert!(value.is_file());
                }
                Err(error) => {
                    assert!(!present);
                    assert_eq!(error.kind(), std::io::ErrorKind::NotFound);
                }
            }
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn complete_reopen_keeps_prepared_bytes_and_all_error_history() {
    let f = Fixture::new(RecoveryState::Complete).await.reopen().await;
    let before = f.local().await;
    assert_eq!(before.status, LocalFileStatus::Ready);
    let tx = f.begin().await;
    busy(&f).await;
    let result = tx
        .recover_and_settle(CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(result.key, f.placement.intent.key);
    assert_eq!(result.outcome, RecoveryOutcome::Complete);
    f.unchanged().await;
    assert_eq!(f.local().await, before);
    names(&f, true, true).await;
    let blob = f.blob.clone();
    tokio::task::spawn_blocking(move || assert_eq!(std::fs::read(blob).unwrap(), CONTENT))
        .await
        .unwrap();
    free(&f).await;
    f.close().await;
}

#[tokio::test]
async fn both_partial_states_commit_only_missing_and_repeat_after_strict_reopen() {
    for initial in [RecoveryState::BlobMissing, RecoveryState::BothMissing] {
        let f = Fixture::new(initial).await.reopen().await;
        assert_eq!(f.local().await.status, LocalFileStatus::Ready);
        let tx = f.begin().await;
        busy(&f).await;
        let result = tx
            .recover_and_settle(CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(result.outcome, RecoveryOutcome::Partial);
        f.unchanged().await;
        let local = f.local().await;
        assert_eq!(local.status, LocalFileStatus::Missing);
        assert_eq!(local.verified_bytes, 0);
        assert!(!local.selected);
        names(&f, false, false).await;
        free(&f).await;
        let f = f.reopen().await;
        assert_eq!(
            f.begin()
                .await
                .recover_and_settle(CancellationToken::new())
                .await
                .unwrap()
                .outcome,
            RecoveryOutcome::Partial
        );
        f.unchanged().await;
        assert_eq!(f.local().await, local);
        f.close().await;
    }
}

#[tokio::test]
async fn cancellation_never_reports_success_but_current_missing_is_not_ready() {
    let f = Fixture::new(RecoveryState::BlobMissing).await;
    let tx = f.begin().await;
    let stop = CancellationToken::new();
    stop.cancel();
    assert!(matches!(
        tx.recover_and_settle(stop).await,
        Err(Error::Ingest(_))
    ));
    f.unchanged().await;
    assert_eq!(f.local().await.status, LocalFileStatus::Missing);
    names(&f, false, true).await;
    free(&f).await;
    f.close().await;
}

#[tokio::test]
async fn stale_exact_record_is_rejected_before_partial_finish() {
    let f = Fixture::new(RecoveryState::BlobMissing).await;
    let mut changed = f.placement.clone();
    let ReleaseState::Prepared(record) = &mut changed.release else {
        unreachable!()
    };
    record.refuse(Refusal::Storage);
    let result = f
        .management
        .begin_prepared_recovery(f.platform.clone(), &changed, f.gate().await)
        .await;
    assert!(matches!(result, Err(Error::Conflict)));
    names(&f, false, true).await;
    f.unchanged().await;
    assert_eq!(f.local().await.status, LocalFileStatus::Ready);
    free(&f).await;
    f.close().await;
}

#[tokio::test]
async fn selected_other_hash_reference_and_compacted_ingest_refuse_without_emptying() {
    for case in 0..3 {
        let f = Fixture::new(RecoveryState::BlobMissing).await;
        let file = &f.placement.artifact().unwrap().output;
        let files = f.files.clone();
        let file_use = tokio::task::spawn_blocking(move || files.acquire_use().unwrap())
            .await
            .unwrap();
        match case {
            0 => {
                f.platform
                    .item_set_file_choice(file.space(), &file.item_id, Some("source"), true)
                    .await
                    .unwrap();
            }
            1 => {
                let space = ItemSpaceKey {
                    app_id: "other-app".into(),
                    workspace_id: "other-space".into(),
                };
                f.platform
                    .item_mutate(
                        &space,
                        &uuid::Uuid::now_v7().to_string(),
                        None,
                        &[ItemMutation::Create {
                            temp_id: "other".into(),
                            kind: ItemContentKind::File,
                            types: Vec::new(),
                            title: "other reference".into(),
                            properties: Default::default(),
                            file: Some(file.file.clone()),
                        }],
                    )
                    .await
                    .unwrap();
            }
            2 => {
                JobStore::new(&f.platform)
                    .compact_completed(&file.publication.key)
                    .await
                    .unwrap();
            }
            _ => unreachable!(),
        }
        drop(file_use);
        let result = f
            .management
            .begin_prepared_recovery(f.platform.clone(), &f.placement, f.gate().await)
            .await;
        let reason = match case {
            0 => "release file is locally selected",
            1 => "release hash has another reference",
            2 => "placement requires retained detailed ingest publication",
            _ => unreachable!(),
        };
        assert!(matches!(result, Err(Error::Evidence(actual)) if actual == reason));
        names(&f, false, true).await;
        f.unchanged().await;
        assert_eq!(f.local().await.status, LocalFileStatus::Ready);
        free(&f).await;
        f.close().await;
    }
}

#[tokio::test]
async fn a_materialized_mount_file_blocks_release_until_its_rows_are_pruned() {
    use weft_mount_catalog::{
        CatalogStore, DerivedBinding, DerivedDirectory, DerivedEntry, DerivedFuture,
        DerivedInputVersion, DerivedMount, DerivedNamespace, DerivedPage, DerivedPlan,
        DerivedTarget, MountConfig, OccurrenceId,
    };
    struct SingleFile(DerivedEntry);
    impl DerivedNamespace for SingleFile {
        fn prepare<'a>(
            &'a self,
            plan: &'a DerivedPlan,
            _: &'a DerivedInputVersion,
        ) -> DerivedFuture<'a, DerivedPlan> {
            Box::pin(async { Ok(plan.clone()) })
        }
        fn page<'a>(
            &'a self,
            _: &'a DerivedBinding,
            _: &'a DerivedDirectory,
            _: &'a str,
            _: u32,
        ) -> DerivedFuture<'a, DerivedPage> {
            Box::pin(async {
                Ok(DerivedPage {
                    entries: vec![self.0.clone()],
                    through: String::new(),
                    has_more: false,
                })
            })
        }
    }
    let f = Fixture::new(RecoveryState::BlobMissing).await;
    let output = &f.placement.artifact().unwrap().output;
    let root = f
        .platform
        .item_mutate(
            output.space(),
            &uuid::Uuid::now_v7().to_string(),
            None,
            &[ItemMutation::Create {
                temp_id: "root".into(),
                kind: ItemContentKind::Metadata,
                types: vec![DIRECTORY_TYPE.into()],
                title: "root".into(),
                properties: Default::default(),
                file: None,
            }],
        )
        .await
        .unwrap();
    let catalog = CatalogStore::initialize(&f.platform)
        .await
        .unwrap()
        .with_derived_namespace(Some(std::sync::Arc::new(SingleFile(DerivedEntry {
            identity: vec![1],
            name: "published.bin".into(),
            target: DerivedTarget::File {
                canonical_item_id: output.item_id.clone(),
                file: output.file.clone(),
            },
            mtime_ns: None,
        }))));
    let mount = uuid::Uuid::now_v7().to_string();
    catalog
        .create_mount(&MountConfig {
            mount_id: mount.clone(),
            space: output.space().clone(),
            root_item_id: root.created_items["root"].clone(),
            max_realized_entries: 32,
        })
        .await
        .unwrap();
    let request = DerivedMount {
        boundary_id: uuid::Uuid::now_v7().to_string(),
        parent: OccurrenceId::ROOT,
        name: "saved".into(),
        plan: DerivedPlan {
            format: 1,
            bytes: vec![1],
            digest: "ab".repeat(32),
            root: DerivedDirectory { key: vec![1] },
        },
    };
    let candidate = catalog.begin_derived(&mount, &request).await.unwrap();
    let next = catalog
        .complete_derived(&mount, &candidate.binding, &request.plan)
        .await
        .unwrap();
    drop(catalog);
    let f = f.reopen().await;
    let result = f
        .management
        .begin_prepared_recovery(f.platform.clone(), &f.placement, f.gate().await)
        .await;
    assert!(matches!(
        result,
        Err(Error::Evidence("release has a local retention obligation"))
    ));
    names(&f, false, true).await;
    f.unchanged().await;

    let catalog = CatalogStore::open(&f.platform).await.unwrap();
    assert!(catalog.discard_derived_candidate(&next).await.unwrap());
    let recovered = f
        .begin()
        .await
        .recover_and_settle(CancellationToken::new())
        .await
        .unwrap();
    assert_eq!(recovered.outcome, RecoveryOutcome::Partial);
    names(&f, false, false).await;
    f.close().await;
}

#[tokio::test]
async fn same_name_replacement_under_held_gate_is_not_unlinked_or_marked_missing() {
    let f = Fixture::new(RecoveryState::BlobMissing).await;
    let tx = f.begin().await;
    let table = f.table.clone();
    let changed = table.clone();
    tokio::task::spawn_blocking(move || {
        // Deliberately simulate a noncooperating writer, retaining the old inode.
        std::fs::rename(&table, table.with_extension("old")).unwrap();
        std::fs::write(&table, b"later-copy").unwrap();
    })
    .await
    .unwrap();
    assert!(
        tx.recover_and_settle(CancellationToken::new())
            .await
            .is_err()
    );
    tokio::task::spawn_blocking(move || assert_eq!(std::fs::read(changed).unwrap(), b"later-copy"))
        .await
        .unwrap();
    f.unchanged().await;
    assert_eq!(f.local().await.status, LocalFileStatus::Ready);
    free(&f).await;
    f.close().await;
}

#[tokio::test]
async fn file_primary_and_real_sql_failure_are_both_retained_after_rollback() {
    let f = Fixture::new(RecoveryState::BlobMissing).await;
    let tx = f.begin().await;
    tx.connection()
        .execute(Table::drop().table(Alias::new("weft_item_local_file")))
        .await
        .unwrap();
    let stop = CancellationToken::new();
    stop.cancel();
    let error = tx.recover_and_settle(stop).await.unwrap_err();
    let Error::Cleanup { cause, cleanup } = error else {
        panic!("both typed failures required")
    };
    assert!(matches!(&*cause, Error::Ingest(_)));
    assert!(matches!(&*cleanup, Error::Job(_)));
    names(&f, false, true).await;
    assert_eq!(f.local().await.status, LocalFileStatus::Ready);
    f.unchanged().await;
    free(&f).await;
    f.close().await;
}

#[tokio::test]
async fn released_replay_is_excluded_and_cannot_touch_a_present_copy() {
    let f = Fixture::new(RecoveryState::Complete).await;
    let files = f.files.clone();
    let file_use = tokio::task::spawn_blocking(move || files.acquire_use().unwrap())
        .await
        .unwrap();
    let tx = f.management.begin().await.unwrap();
    ManagementStore::lock(&tx).await.unwrap();
    let row = binding::Entity::find_by_id(f.placement.intent.key.job.command_id.clone())
        .one(&tx)
        .await
        .unwrap()
        .unwrap();
    let mut bound = binding_projection::decode(&row).unwrap();
    let placement = bound.placement.as_mut().unwrap();
    let ReleaseState::Prepared(record) = &placement.release else {
        unreachable!()
    };
    let mut released = record.clone();
    released.last_refusal = None;
    placement.release = ReleaseState::Released(released);
    let mut row = row.into_active_model();
    binding_projection::set(&mut row, &bound).unwrap();
    row.update(&tx).await.unwrap();
    store::finish(tx, Ok(())).await.unwrap();
    assert!(
        f.management
            .prepared_releases(128, &file_use)
            .await
            .unwrap()
            .is_empty()
    );
    drop(file_use);
    names(&f, true, true).await;
    assert_eq!(f.local().await.status, LocalFileStatus::Ready);
    f.close().await;
}

#[tokio::test]
async fn changed_epoch_rejects_old_prepared_receipts_without_partial_finish() {
    let f = Fixture::new(RecoveryState::BlobMissing).await;
    let file = &f.placement.artifact().unwrap().output;
    let files = f.files.clone();
    let file_use = tokio::task::spawn_blocking(move || files.acquire_use().unwrap())
        .await
        .unwrap();
    let tx = f.management.begin().await.unwrap();
    tx.execute(
        Query::update()
            .table(Alias::new("weft_item_space"))
            .value(Alias::new("epoch"), uuid::Uuid::now_v7().to_string())
            .and_where(Expr::col(Alias::new("app_id")).eq(&file.space().app_id))
            .and_where(Expr::col(Alias::new("workspace_id")).eq(&file.space().workspace_id)),
    )
    .await
    .unwrap();
    store::finish(tx, Ok(())).await.unwrap();
    drop(file_use);
    assert!(matches!(
        f.management
            .begin_prepared_recovery(f.platform.clone(), &f.placement, f.gate().await,)
            .await,
        Err(Error::Conflict)
    ));
    f.unchanged().await;
    names(&f, false, true).await;
    assert_eq!(f.local().await.status, LocalFileStatus::Ready);
    free(&f).await;
    f.close().await;
}

#[tokio::test]
async fn replaced_item_content_cannot_be_corrected_using_the_old_prepared_object() {
    let f = Fixture::new(RecoveryState::BlobMissing).await;
    let file = &f.placement.artifact().unwrap().output;
    let files = f.files.clone();
    let input = f.root.path().join("replacement");
    let (replacement, file_use) = tokio::task::spawn_blocking(move || {
        let file_use = files.acquire_use().unwrap();
        std::fs::write(&input, b"new current Item bytes").unwrap();
        (files.import_file(input).unwrap(), file_use)
    })
    .await
    .unwrap();
    f.platform
        .item_mutate(
            file.space(),
            &uuid::Uuid::now_v7().to_string(),
            None,
            &[ItemMutation::SetFile {
                item: ItemRef::Id(file.item_id.clone()),
                file: ItemFile {
                    hash: replacement.hash,
                    size: replacement.size,
                    media_type: file.file.media_type.clone(),
                },
            }],
        )
        .await
        .unwrap();
    drop(file_use);
    let before = f.local().await;
    assert!(
        f.management
            .begin_prepared_recovery(f.platform.clone(), &f.placement, f.gate().await,)
            .await
            .is_err()
    );
    f.unchanged().await;
    assert_eq!(f.local().await, before);
    names(&f, false, true).await;
    free(&f).await;
    f.close().await;
}

#[tokio::test]
async fn complete_reopen_retains_selected_and_shared_obligations_without_changing_history() {
    for selected in [false, true] {
        let f = Fixture::new(RecoveryState::Complete).await;
        let file = f.placement.artifact().unwrap().output.clone();
        let files = f.files.clone();
        let file_use = tokio::task::spawn_blocking(move || files.acquire_use().unwrap())
            .await
            .unwrap();
        let other = if selected {
            f.platform
                .item_set_file_choice(file.space(), &file.item_id, Some("source"), true)
                .await
                .unwrap();
            None
        } else {
            let space = ItemSpaceKey {
                app_id: "other-app".into(),
                workspace_id: "complete-reopen".into(),
            };
            let created = f
                .platform
                .item_mutate(
                    &space,
                    &uuid::Uuid::now_v7().to_string(),
                    None,
                    &[ItemMutation::Create {
                        temp_id: "shared".into(),
                        kind: ItemContentKind::File,
                        types: Vec::new(),
                        title: "retained shared reference".into(),
                        properties: Default::default(),
                        file: Some(file.file.clone()),
                    }],
                )
                .await
                .unwrap();
            Some((space, created.created_items["shared"].clone()))
        };
        drop(file_use);
        let before = f.local().await;
        assert_eq!(before.status, LocalFileStatus::Ready);
        assert_eq!(before.selected, selected);
        let f = f.reopen().await;
        let tx = f.begin().await;
        busy(&f).await;
        let recovered = tx
            .recover_and_settle(CancellationToken::new())
            .await
            .unwrap();
        assert_eq!(recovered.outcome, RecoveryOutcome::Complete);
        assert_eq!(recovered.key, f.placement.intent.key);
        f.unchanged().await;
        assert_eq!(f.local().await, before);
        let item = f
            .platform
            .item_get(file.space(), &file.item_id)
            .await
            .unwrap()
            .unwrap();
        assert!(item.summary.alive);
        assert_eq!(item.summary.file, Some(file.file.clone()));
        if let Some((space, item_id)) = other {
            let item = f
                .platform
                .item_get(&space, &item_id)
                .await
                .unwrap()
                .unwrap();
            assert!(item.summary.alive);
            assert_eq!(item.summary.file, Some(file.file.clone()));
        }
        names(&f, true, true).await;
        let blob = f.blob.clone();
        tokio::task::spawn_blocking(move || assert_eq!(std::fs::read(blob).unwrap(), CONTENT))
            .await
            .unwrap();
        free(&f).await;
        f.close().await;
    }
}

#[tokio::test]
async fn complete_retention_still_requires_exact_row_proof_epoch_and_real_sql() {
    for case in 0..5 {
        let f = Fixture::new(RecoveryState::Complete).await;
        let file = f.placement.artifact().unwrap().output.clone();
        let mut expected = f.placement.clone();
        let files = f.files.clone();
        let file_use = tokio::task::spawn_blocking(move || files.acquire_use().unwrap())
            .await
            .unwrap();
        match case {
            0 => {
                let ReleaseState::Prepared(record) = &mut expected.release else {
                    unreachable!()
                };
                record.refuse(Refusal::Storage);
            }
            1 => {
                let ReleaseState::Prepared(record) = &mut expected.release else {
                    unreachable!()
                };
                record.receipts.clear();
            }
            2 => {
                JobStore::new(&f.platform)
                    .compact_completed(&file.publication.key)
                    .await
                    .unwrap();
            }
            3 => {
                let tx = f.management.begin().await.unwrap();
                ManagementStore::lock(&tx).await.unwrap();
                tx.execute(
                    Query::update()
                        .table(Alias::new("weft_item_space"))
                        .value(Alias::new("epoch"), uuid::Uuid::now_v7().to_string())
                        .and_where(Expr::col(Alias::new("app_id")).eq(&file.space().app_id))
                        .and_where(
                            Expr::col(Alias::new("workspace_id")).eq(&file.space().workspace_id),
                        ),
                )
                .await
                .unwrap();
                store::finish(tx, Ok(())).await.unwrap();
            }
            4 => {
                let tx = f.management.begin().await.unwrap();
                ManagementStore::lock(&tx).await.unwrap();
                tx.execute(Table::drop().table(Alias::new("weft_ingest_target")))
                    .await
                    .unwrap();
                store::finish(tx, Ok(())).await.unwrap();
            }
            _ => unreachable!(),
        }
        drop(file_use);
        let result = f
            .management
            .begin_prepared_recovery(f.platform.clone(), &expected, f.gate().await)
            .await;
        match case {
            0 | 3 => assert!(matches!(result, Err(Error::Conflict))),
            1 => assert!(matches!(result, Err(Error::Schema))),
            2 => assert!(matches!(
                result,
                Err(Error::Evidence(
                    "placement requires retained detailed ingest publication"
                ))
            )),
            4 => assert!(matches!(
                result,
                Err(Error::Job(weft_ingest::jobs::JobError::Database(_)))
            )),
            _ => unreachable!(),
        }
        f.unchanged().await;
        names(&f, true, true).await;
        assert_eq!(f.local().await.status, LocalFileStatus::Ready);
        free(&f).await;
        f.close().await;
    }
}
