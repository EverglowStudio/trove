#![cfg(target_os = "macos")]
//! Source-only product contracts, for the central composed root6/jobs3/M5 build.
mod internal_release_support;
#[allow(dead_code)]
mod placement_support;
#[allow(dead_code)]
mod retention_support;

use internal_release_support::{Fixture, Tail};
use placement_support::{CONTENT, WAIT, config, id};
use std::sync::{Arc, atomic::Ordering};
use tokio_util::sync::CancellationToken;
use trove_host::{TroveHost, execution_placement::replication::RetentionTarget};
use trove_management::{
    Error,
    placement::{PlacementKey, ReleaseState},
};
use weft_core::{
    files::{FileError, FileStore, Manifest},
    items::{GetItem, LocalFileStatus},
    managed_files::ManagedFileError,
};
use weft_storage::{
    jobs::JobKey,
    sea_orm::{
        ConnectionTrait,
        sea_query::{Alias, ColumnDef, Query, Table},
    },
};

#[test]
#[ignore = "SDK fixture child process, invoked only by the real Host"]
fn placement_fixture() {
    placement_support::serve();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn internal_initialize_and_open_release_after_fresh_ensure_with_absent_or_present_writeback()
{
    for (reopen, journal) in [(false, false), (true, false), (false, true), (true, true)] {
        let f = Fixture::new(false, reopen, None).await;
        let files = f.e.host.files();
        let platform = files.platform();
        if journal {
            let file_use = files.files().acquire_use().await.unwrap();
            // Dormant test layout only; no writeback runtime or additional owner.
            weft_writeback::create_schema(platform.connection())
                .await
                .unwrap();
            drop(file_use);
        }
        assert_eq!(
            weft_writeback::schema_state(platform.connection())
                .await
                .unwrap(),
            if journal {
                weft_writeback::SchemaState::Present
            } else {
                weft_writeback::SchemaState::Absent
            }
        );
        let retained = tokio::time::timeout(
            WAIT,
            f.receiver.ensure(
                f.request.clone(),
                CancellationToken::new(),
                CancellationToken::new(),
            ),
        )
        .await
        .unwrap()
        .unwrap();
        retained.current_receipt().unwrap();
        let counts = (f.e.count("resolve"), f.e.count("read"), f.e.count("finish"));
        let control = f.control();
        let execution = control.release(&f.request.artifact.key).await.unwrap();
        tokio::time::timeout(WAIT, execution.wait())
            .await
            .unwrap()
            .unwrap();
        let snapshot = control.snapshot(&f.request.artifact.key).await.unwrap();
        let ReleaseState::Released(record) = &snapshot.release else {
            panic!("fresh internal release must durably settle Released");
        };
        assert!(record.first_error.is_none());
        assert!(record.last_refusal.is_none());
        let current = f.receiver.get_retention(&f.request.key()).await.unwrap();
        assert!(current.revision > retained.revision);
        assert_eq!(
            record.receipts,
            vec![current.current_receipt().unwrap().clone()]
        );
        assert_eq!(f.route.ensures.load(Ordering::SeqCst), 1);
        assert_eq!(f.route.gets.load(Ordering::SeqCst), 0);
        assert_eq!(
            counts,
            (f.e.count("resolve"), f.e.count("read"), f.e.count("finish"))
        );
        let output = &f.request.artifact.output;
        let local = files
            .owner()
            .item_file_state(output.space().clone(), output.item_id.clone())
            .await
            .unwrap();
        assert_eq!(local.status, LocalFileStatus::Missing);
        assert_eq!(local.verified_bytes, 0);
        assert!(!local.selected);
        assert_eq!(
            files
                .owner()
                .item_get_file_meta(GetItem {
                    space: output.space().clone(),
                    item_id: output.item_id.clone(),
                })
                .await
                .unwrap(),
            output.file
        );
        for kind in ["objects", "manifests"] {
            let path = files
                .cas_root()
                .join(kind)
                .join(&output.file.hash[..2])
                .join(&output.file.hash[2..4])
                .join(&output.file.hash);
            assert_eq!(
                std::fs::symlink_metadata(path).unwrap_err().kind(),
                std::io::ErrorKind::NotFound
            );
        }
        f.retained_bytes().await;
        // A later complete copy is not a historical receipt's deletion permit.
        let source = f.e.root.path().join("later-copy");
        std::fs::write(&source, CONTENT).unwrap();
        let manifest = files.files().import_file(&source).await.unwrap();
        assert_eq!(manifest.hash, output.file.hash);
        let replay = control.release(&f.request.artifact.key).await.unwrap();
        tokio::time::timeout(WAIT, replay.wait())
            .await
            .unwrap()
            .unwrap();
        f.local_bytes().await;
        assert_eq!(f.route.ensures.load(Ordering::SeqCst), 1);
        assert_eq!(
            control.snapshot(&f.request.artifact.key).await.unwrap(),
            snapshot
        );
        f.close(false).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn absent_writeback_does_not_bypass_local_retention_or_live_file_use() {
    let f = Fixture::new(true, false, None).await;
    let control = f.control();
    let execution = control.release(&f.request.artifact.key).await.unwrap();
    let failure = tokio::time::timeout(WAIT, execution.wait())
        .await
        .unwrap()
        .unwrap_err();
    assert!(matches!(
        failure.cause,
        Error::Evidence("release has a local retention obligation")
    ));
    assert_eq!(f.route.ensures.load(Ordering::SeqCst), 0);
    assert_eq!(
        control
            .snapshot(&f.request.artifact.key)
            .await
            .unwrap()
            .release,
        ReleaseState::Pending
    );
    f.local_bytes().await;
    f.close(true).await;

    let f = Fixture::new(false, false, None).await;
    let held = f.e.host.files().files().acquire_use().await.unwrap();
    let control = f.control();
    let execution = control.release(&f.request.artifact.key).await.unwrap();
    let failure = tokio::time::timeout(WAIT, execution.wait())
        .await
        .unwrap()
        .unwrap_err();
    assert!(matches!(
        failure.cause,
        Error::Ingest(weft_ingest::Error::Cas(ref error))
            if matches!(error.as_ref(), ManagedFileError::File(FileError::Busy))
    ));
    let ReleaseState::Prepared(record) = control
        .snapshot(&f.request.artifact.key)
        .await
        .unwrap()
        .release
    else {
        panic!("Busy must preserve exact Prepared");
    };
    assert_eq!(
        record.first_error,
        Some(trove_management::placement::release::Refusal::Busy)
    );
    assert_eq!(f.route.ensures.load(Ordering::SeqCst), 1);
    assert_eq!(f.route.gets.load(Ordering::SeqCst), 0);
    f.local_bytes().await;
    drop(held);
    f.close(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn invalid_writeback_layout_and_sql_failure_keep_typed_causes_and_local_bytes() {
    for malformed_tables in [false, true] {
        let f = Fixture::new(false, false, None).await;
        let files = f.e.host.files();
        let platform = files.platform();
        let file_use = files.files().acquire_use().await.unwrap();
        for name in if malformed_tables {
            &[
                "weft_writeback_root",
                "weft_writeback_session",
                "weft_writeback_operation",
            ][..]
        } else {
            &["weft_writeback_root"][..]
        } {
            platform
                .connection()
                .execute(
                    Table::create()
                        .table(Alias::new(*name))
                        .col(ColumnDef::new(Alias::new("id")).integer()),
                )
                .await
                .unwrap();
        }
        drop(file_use);
        let control = f.control();
        let execution = control.release(&f.request.artifact.key).await.unwrap();
        let failure = tokio::time::timeout(WAIT, execution.wait())
            .await
            .unwrap()
            .unwrap_err();
        let Error::Io(error) = &failure.cause else {
            panic!(
                "expected the original typed writeback error, got {:?}",
                failure.cause
            );
        };
        let cause = error
            .get_ref()
            .unwrap()
            .downcast_ref::<weft_writeback::Error>()
            .unwrap();
        if malformed_tables {
            assert!(matches!(cause, weft_writeback::Error::Sql(_)));
        } else {
            assert!(matches!(cause, weft_writeback::Error::Schema));
        }
        assert!(matches!(
            control
                .snapshot(&f.request.artifact.key)
                .await
                .unwrap()
                .release,
            ReleaseState::Prepared(_)
        ));
        assert_eq!(f.route.ensures.load(Ordering::SeqCst), 1);
        assert_eq!(f.route.gets.load(Ordering::SeqCst), 0);
        f.local_bytes().await;
        f.close(true).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn present_writeback_still_decodes_an_indexed_unknown_recovery_payload() {
    let f = Fixture::new(false, false, None).await;
    let files = f.e.host.files();
    let platform = files.platform();
    let file_use = files.files().acquire_use().await.unwrap();
    weft_writeback::create_schema(platform.connection())
        .await
        .unwrap();
    let output = &f.request.artifact.output;
    // A real indexed corrupt row is a refusal fixture, never a receipt or
    // permission. The structural validator deliberately does not decode it.
    platform
        .connection()
        .execute(
            Query::insert()
                .into_table(Alias::new("weft_writeback_session"))
                .columns(
                    [
                        "root_id",
                        "session_id",
                        "app_id",
                        "workspace_id",
                        "canonical_item_id",
                        "snapshot",
                        "recovery_source_hash",
                        "recovery_source_size",
                        "charged_bytes",
                    ]
                    .map(Alias::new),
                )
                .values_panic([
                    id().into(),
                    id().into(),
                    output.space().app_id.clone().into(),
                    output.space().workspace_id.clone().into(),
                    output.item_id.clone().into(),
                    b"{".to_vec().into(),
                    output.file.hash.clone().into(),
                    i64::try_from(output.file.size).unwrap().into(),
                    0_i64.into(),
                ]),
        )
        .await
        .unwrap();
    drop(file_use);
    assert_eq!(
        weft_writeback::schema_state(platform.connection())
            .await
            .unwrap(),
        weft_writeback::SchemaState::Present
    );
    let control = f.control();
    let execution = control.release(&f.request.artifact.key).await.unwrap();
    let failure = tokio::time::timeout(WAIT, execution.wait())
        .await
        .unwrap()
        .unwrap_err();
    let Error::Io(error) = failure.cause else {
        panic!("Present must invoke the original typed obligation reader");
    };
    assert!(matches!(
        error
            .get_ref()
            .unwrap()
            .downcast_ref::<weft_writeback::Error>()
            .unwrap(),
        weft_writeback::Error::Schema
    ));
    assert!(matches!(
        control
            .snapshot(&f.request.artifact.key)
            .await
            .unwrap()
            .release,
        ReleaseState::Prepared(_)
    ));
    assert_eq!(f.route.ensures.load(Ordering::SeqCst), 1);
    assert_eq!(f.route.gets.load(Ordering::SeqCst), 0);
    f.local_bytes().await;
    f.close(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropping_release_observer_does_not_cancel_original_owned_work() {
    let tail = Arc::new(Tail::default());
    let f = Fixture::new(false, false, Some(tail.clone())).await;
    let control = f.control();
    let execution = control.release(&f.request.artifact.key).await.unwrap();
    tokio::time::timeout(WAIT, tail.entered.cancelled())
        .await
        .unwrap();
    drop(execution);
    assert!(!tail.cancel.lock().unwrap().as_ref().unwrap().is_cancelled());
    tail.release.cancel();
    tokio::time::timeout(
        WAIT,
        f.e.host
            .management()
            .wait(&f.request.artifact.key.job.command_id),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(tail.finished.is_cancelled());
    assert!(matches!(
        control
            .snapshot(&f.request.artifact.key)
            .await
            .unwrap()
            .release,
        ReleaseState::Released(_)
    ));
    f.retained_bytes().await;
    f.close(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn close_joins_original_adapter_tail_preserves_primary_and_releases_file_use() {
    let tail = Arc::new(Tail::default());
    let f = Fixture::new(false, false, Some(tail.clone())).await;
    let control = f.control();
    let execution = control.release(&f.request.artifact.key).await.unwrap();
    tokio::time::timeout(WAIT, tail.entered.cancelled())
        .await
        .unwrap();
    drop(execution);
    let host = f.e.host.clone();
    let close = tokio::spawn(async move { host.close().await });
    tokio::time::timeout(WAIT, tail.shutdown_seen.cancelled())
        .await
        .unwrap();
    assert!(!close.is_finished());
    assert!(matches!(
        f.e.host.execution_placement(),
        Err(trove_host::Error::Invalid("host closing"))
    ));
    tail.release.cancel();
    let error = tokio::time::timeout(WAIT, close)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert!(matches!(
        error,
        trove_host::Error::Execution(ref failure) if matches!(&failure.cause, Error::Closed)
    ));
    let failure =
        f.e.host
            .management()
            .wait(&f.request.artifact.key.job.command_id)
            .await
            .unwrap_err();
    assert!(matches!(failure.cause, Error::Closed));
    assert!(tail.finished.is_cancelled());
    assert!(control.release(&f.request.artifact.key).await.is_err());
    let cas = f.e.host.files().cas_root().to_owned();
    let output = &f.request.artifact.output;
    let manifest = Manifest {
        hash: output.file.hash.clone(),
        size: output.file.size,
    };
    // Actual EX acquisition after the original close proves no task FileUse was
    // stranded. Merely holding and dropping this guard never removes bytes.
    tokio::task::spawn_blocking(move || {
        let store = FileStore::open(cas).unwrap();
        let gate = store.try_release_exact(&manifest).unwrap();
        assert_eq!(gate.manifest(), &manifest);
        drop(gate);
        assert_eq!(
            std::fs::read(store.ready_path(&manifest.hash).unwrap()).unwrap(),
            CONTENT
        );
    })
    .await
    .unwrap();
    f.close(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn explicit_external_initialize_and_open_refuse_even_at_the_internal_spelling() {
    for internal_spelling in [false, true] {
        let root = tempfile::tempdir_in("/tmp").unwrap();
        let library = root.path().join("library");
        let cas = if internal_spelling {
            library.join("cas")
        } else {
            root.path().join("external-cas")
        };
        let mut host = TroveHost::initialize_with_cas(config(&library), cas.clone())
            .await
            .unwrap();
        let source = root.path().join("input");
        std::fs::write(&source, CONTENT).unwrap();
        let manifest = host.files().files().import_file(&source).await.unwrap();
        for reopen in [false, true] {
            if reopen {
                host.close().await.unwrap();
                host = TroveHost::open_with_cas(config(&library), cas.clone())
                    .await
                    .unwrap();
            }
            let key = PlacementKey {
                execution_node_id: host.files().owner().identity().into(),
                job: JobKey {
                    namespace: "trove".into(),
                    command_id: id(),
                },
            };
            let control = host.execution_placement().unwrap();
            assert!(matches!(
                control.release(&key).await,
                Err(Error::Evidence("release coverage is unproven"))
            ));
            assert!(matches!(control.snapshot(&key).await, Err(Error::NotFound)));
            assert_eq!(
                std::fs::read(
                    host.files()
                        .files()
                        .ready_path(&manifest.hash)
                        .await
                        .unwrap()
                )
                .unwrap(),
                CONTENT
            );
        }
        host.close().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shared_reference_refusal_reopens_complete_prepared_and_still_refuses_fresh_release() {
    use weft_core::items::{ApplyItems, ItemContentKind, ItemMutation, ItemSpaceKey};

    let mut f = Fixture::new(false, false, None).await;
    let key = f.request.artifact.key.clone();
    let output = f.request.artifact.output.clone();
    let shared_space = ItemSpaceKey {
        app_id: "other-app".into(),
        workspace_id: "complete-reopen".into(),
    };
    let file_use = f.e.host.files().files().acquire_use().await.unwrap();
    let created =
        f.e.host
            .files()
            .owner()
            .item_apply(ApplyItems {
                space: shared_space.clone(),
                command_id: id(),
                expected_version: None,
                mutations: vec![ItemMutation::Create {
                    temp_id: "shared".into(),
                    kind: ItemContentKind::File,
                    types: Vec::new(),
                    title: "retained shared reference".into(),
                    properties: Default::default(),
                    file: Some(output.file.clone()),
                }],
            })
            .await
            .unwrap();
    let shared_item = created.created_items["shared"].clone();
    drop(file_use);
    let provider_counts = (f.e.count("resolve"), f.e.count("read"), f.e.count("finish"));
    let control = f.control();
    let execution = control.release(&key).await.unwrap();
    let failure = tokio::time::timeout(WAIT, execution.wait())
        .await
        .unwrap()
        .unwrap_err();
    assert!(matches!(
        failure.cause,
        Error::Evidence("release hash has another reference")
    ));
    let prepared = control.snapshot(&key).await.unwrap();
    let ReleaseState::Prepared(record) = &prepared.release else {
        panic!("ordinary SharedReference refusal must keep Prepared");
    };
    let retained_revision = record.receipts[0].retained_revision;
    assert_eq!(f.route.ensures.load(Ordering::SeqCst), 1);
    assert_eq!(f.route.gets.load(Ordering::SeqCst), 0);
    f.local_bytes().await;
    f.retained_bytes().await;
    drop(execution);
    drop(control);

    // Drain the old listener before closing its original product owner. Close
    // retains the exact release failure while still joining all resources.
    f.lan.close().await;
    let closed = tokio::time::timeout(WAIT, f.e.host.close())
        .await
        .unwrap()
        .unwrap_err();
    let trove_host::Error::Execution(failure) = closed else {
        panic!("normal close must retain the original typed release failure");
    };
    assert!(matches!(
        failure.cause,
        Error::Evidence("release hash has another reference")
    ));
    f.e.host = tokio::time::timeout(WAIT, TroveHost::open(config(&f.e.root.path().join("host"))))
        .await
        .unwrap()
        .unwrap();
    // Restart the same fixture transport for the later fresh Ensure. Its
    // pairing update joins the old peer; startup itself performs no Ensure.
    f.lan = retention_support::Lan::start(&f.e.host, false).await;
    f.lan
        .pair(&f.target.files().owner(), retention_support::TOKEN)
        .await;
    let control = f.control();
    assert_eq!(control.snapshot(&key).await.unwrap(), prepared);
    assert_eq!(f.route.ensures.load(Ordering::SeqCst), 1);
    assert_eq!(f.route.gets.load(Ordering::SeqCst), 0);
    f.local_bytes().await;
    let local =
        f.e.host
            .files()
            .owner()
            .item_file_state(output.space().clone(), output.item_id.clone())
            .await
            .unwrap();
    assert_eq!(local.status, LocalFileStatus::Ready);
    assert_eq!(local.verified_bytes, output.file.size);
    assert!(!local.selected);
    for (space, item_id) in [
        (output.space().clone(), output.item_id.clone()),
        (shared_space, shared_item),
    ] {
        let item =
            f.e.host
                .files()
                .owner()
                .item_get(GetItem { space, item_id })
                .await
                .unwrap();
        assert!(item.summary.alive);
        assert_eq!(item.summary.file, Some(output.file.clone()));
    }
    let execution = control.release(&key).await.unwrap();
    let failure = tokio::time::timeout(WAIT, execution.wait())
        .await
        .unwrap()
        .unwrap_err();
    assert!(matches!(
        failure.cause,
        Error::Evidence("release hash has another reference")
    ));
    let ReleaseState::Prepared(record) = control.snapshot(&key).await.unwrap().release else {
        panic!("reopen never grants permission to release the shared object");
    };
    assert!(record.receipts[0].retained_revision > retained_revision);
    assert_eq!(f.route.ensures.load(Ordering::SeqCst), 2);
    assert_eq!(f.route.gets.load(Ordering::SeqCst), 0);
    assert_eq!(
        provider_counts,
        (f.e.count("resolve"), f.e.count("read"), f.e.count("finish"))
    );
    f.local_bytes().await;
    f.retained_bytes().await;
    drop(execution);
    drop(control);
    f.close(true).await;
}
