#![cfg(not(target_arch = "wasm32"))]

use futures::{StreamExt, future::BoxFuture};
use std::{
    collections::BTreeSet,
    fs,
    io::{Read, Write},
    path::Path,
    sync::Arc,
    time::Duration,
};
use tempfile::TempDir;
use tokio::sync::Notify;
use trove_core::library::{
    IMPORT_BATCH_NODES, ImportError, ImportPhase, ImportReport, ItemKind, ItemMutation, ItemRef,
    Library,
};
use weft_core::{
    ConnectError, ErrorCode,
    client::Client,
    files::{FileRemote, FileResult, FileStore, Manifest, ManifestPage},
    items::{
        ApplyItems, EditItemBody, ItemBodyAvailability, ItemBodyKey, ItemSpaceKey, LocalFileStatus,
    },
    service::Owner,
};

const DEADLINE: Duration = Duration::from_secs(10);

async fn local(dir: &TempDir) -> (Arc<Owner>, Library) {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let root = dir.path().join("cas");
    let store = tokio::task::spawn_blocking(move || FileStore::open(root))
        .await
        .unwrap()
        .unwrap();
    owner.attach_files(store).unwrap();
    let library = Library::local(owner.clone(), "library-space");
    (owner, library)
}

fn create(temp: &str, kind: ItemKind, title: &str) -> ItemMutation {
    ItemMutation::Create {
        temp_id: temp.into(),
        kind,
        title: title.into(),
        properties: Default::default(),
        file: None,
    }
}

fn imported(report: &ImportReport, path: &str) -> String {
    report
        .batches
        .iter()
        .flat_map(|batch| &batch.items)
        .find(|item| item.relative_path == Path::new(path))
        .expect("imported relative path")
        .item_id
        .clone()
}

#[tokio::test]
async fn fixed_namespace_metadata_watch_and_workspace_isolation() {
    let owner = Owner::open("sqlite::memory:").await.unwrap();
    let client = Client::direct(owner.clone());
    let library = Library::new(client.clone(), "one");
    let other = Library::new(client.clone(), "two");
    assert_eq!(library.space().app_id, "trove");
    let mut watch = library.watch();
    assert_eq!(
        tokio::time::timeout(DEADLINE, watch.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .item_count,
        0
    );
    let created = library
        .apply(
            "same-command".into(),
            None,
            vec![
                create("root", ItemKind::Folder, "Root"),
                create("doc", ItemKind::Document, "Notes"),
                ItemMutation::Link {
                    order: weft_core::items::ItemOrderTarget::End,
                    temp_id: "edge".into(),
                    parent: ItemRef::Temp("root".into()),
                    child: ItemRef::Temp("doc".into()),
                    name: "Notes".into(),
                    properties: Default::default(),
                },
            ],
        )
        .await
        .unwrap();
    let root = created.created_items["root"].clone();
    let document = created.created_items["doc"].clone();
    assert_eq!(
        library
            .get(document.clone())
            .await
            .unwrap()
            .body_ref
            .as_ref(),
        Some(&document)
    );
    let body_key = ItemBodyKey {
        space: library.space(),
        item_id: document.clone(),
    };
    let body = client.item_body_get(body_key.clone()).await.unwrap();
    assert_eq!(body.state.availability, ItemBodyAvailability::Ready);
    assert_eq!(body.text.as_deref(), Some(""));
    let edited_body = client
        .item_body_edit(EditItemBody {
            key: body_key.clone(),
            command_id: "body".into(),
            expected_version: Some(body.state.applied_version.clone()),
            text: "document body 🦀".into(),
        })
        .await
        .unwrap();
    assert_ne!(
        edited_body.snapshot.state.applied_version,
        body.state.applied_version
    );
    assert_eq!(
        library.state().await.unwrap().applied_version,
        created.state.applied_version
    );
    let children = library
        .children(Some(root.clone()), String::new(), 1)
        .await
        .unwrap();
    assert_eq!(children.entries[0].item.id, document);
    assert_eq!(children.entries[0].edge.as_ref().unwrap().name, "Notes");
    let parents = library
        .parents(document.clone(), String::new(), 1)
        .await
        .unwrap();
    assert_eq!(parents.entries[0].item.id, root);
    assert_eq!(parents.entries[0].edge.as_ref().unwrap().name, "Notes");
    tokio::time::timeout(DEADLINE, async {
        loop {
            let state = watch.next().await.unwrap().unwrap();
            if state.item_count == 2 {
                assert_eq!(state.edge_count, 1);
                break;
            }
        }
    })
    .await
    .unwrap();

    other
        .apply(
            "same-command".into(),
            None,
            vec![create("doc", ItemKind::Document, "Other workspace")],
        )
        .await
        .unwrap();
    owner
        .item_apply(ApplyItems {
            space: ItemSpaceKey {
                app_id: "aster".into(),
                workspace_id: "one".into(),
            },
            command_id: "same-command".into(),
            expected_version: None,
            mutations: vec![create("doc", ItemKind::Document, "Other application")],
        })
        .await
        .unwrap();
    assert_eq!(library.state().await.unwrap().item_count, 2);
    assert_eq!(other.state().await.unwrap().item_count, 1);
    let stale = created.state.applied_version;
    library
        .apply(
            "title".into(),
            Some(stale.clone()),
            vec![ItemMutation::SetTitle {
                item: ItemRef::Id(document.clone()),
                title: "Updated title".into(),
            }],
        )
        .await
        .unwrap();
    let error = library
        .apply(
            "stale".into(),
            Some(stale),
            vec![ItemMutation::SetTitle {
                item: ItemRef::Id(document.clone()),
                title: "stale draft".into(),
            }],
        )
        .await
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::Aborted);
    assert_eq!(
        library.get(document).await.unwrap().summary.title,
        "Updated title"
    );
    assert_eq!(
        client.item_body_get(body_key).await.unwrap(),
        edited_body.snapshot
    );
    assert!(
        matches!(library.import_directory("unused", None), Err(error) if error.code == ErrorCode::FailedPrecondition)
    );
    drop(watch);
    client.close().await;
    owner.close().await.unwrap();
}

#[tokio::test]
async fn imports_hierarchy_empty_folders_and_verified_files_then_adds_a_second_parent() {
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("photos");
    fs::create_dir_all(source.join("sub/empty")).unwrap();
    fs::create_dir(source.join("other-empty")).unwrap();
    fs::write(source.join("a.bin"), b"shared immutable bytes").unwrap();
    fs::write(source.join("sub/b.bin"), b"shared immutable bytes").unwrap();
    let (owner, library) = local(&dir).await;
    let report = library
        .import_directory(&source, None)
        .unwrap()
        .wait()
        .await;
    assert_eq!(report.phase, ImportPhase::Complete, "{report:?}");
    assert!(report.error.is_none());
    assert_eq!(report.committed_items, 6);
    assert_eq!(report.ready_files, 2);
    assert_eq!(report.batches.len(), 2);
    assert!(
        report
            .batches
            .iter()
            .all(|batch| batch.receipt.durable && batch.receipt.applied)
    );
    let root = report.root_id.clone().unwrap();
    assert_eq!(root, imported(&report, ""));
    assert_eq!(
        library.get(root.clone()).await.unwrap().summary.title,
        "photos"
    );
    let children = library
        .children(Some(root.clone()), String::new(), 128)
        .await
        .unwrap();
    for entry in &children.entries {
        assert_eq!(entry.edge.as_ref().unwrap().name, entry.item.title);
    }
    let first_edge = children.entries[0].edge.as_ref().unwrap().clone();
    let last_edge = children
        .entries
        .last()
        .unwrap()
        .edge
        .as_ref()
        .unwrap()
        .clone();
    library
        .apply(
            "reorder-imported".into(),
            None,
            vec![ItemMutation::ReorderEdge {
                edge_id: last_edge.id.clone(),
                order: trove_core::library::ItemOrderTarget::Start,
            }],
        )
        .await
        .unwrap();
    let ordered_first = library
        .children(Some(root.clone()), String::new(), 1)
        .await
        .unwrap();
    assert_eq!(
        ordered_first.entries[0].edge.as_ref().unwrap().id,
        last_edge.id
    );
    let ordered_second = library
        .children(Some(root.clone()), ordered_first.through, 1)
        .await
        .unwrap();
    assert_eq!(
        ordered_second.entries[0].edge.as_ref().unwrap().id,
        first_edge.id
    );
    assert_eq!(
        ordered_second.entries[0].edge.as_ref().unwrap().position,
        first_edge.position
    );
    assert_eq!(
        children
            .entries
            .iter()
            .map(|entry| entry.item.title.as_str())
            .collect::<BTreeSet<_>>(),
        BTreeSet::from(["a.bin", "other-empty", "sub"])
    );
    let sub = imported(&report, "sub");
    assert_eq!(
        library
            .children(Some(sub), String::new(), 128)
            .await
            .unwrap()
            .entries
            .len(),
        2
    );
    for path in ["sub/empty", "other-empty"] {
        let item = imported(&report, path);
        assert_eq!(
            library.get(item.clone()).await.unwrap().summary.kind,
            ItemKind::Folder
        );
        assert!(
            library
                .children(Some(item), String::new(), 128)
                .await
                .unwrap()
                .entries
                .is_empty()
        );
    }
    let first = imported(&report, "a.bin");
    let second = imported(&report, "sub/b.bin");
    assert_ne!(first, second);
    let file = library
        .get(first.clone())
        .await
        .unwrap()
        .summary
        .file
        .unwrap();
    assert_eq!(
        library
            .get(second.clone())
            .await
            .unwrap()
            .summary
            .file
            .unwrap(),
        file
    );
    for id in [first.clone(), second] {
        let key = library.space();
        let local_id = id.clone();
        // Read the persisted fact without marking it; this assertion must detect a missing importer hook.
        let state = owner
            .storage(move |store| {
                Box::pin(async move {
                    store
                        .item_local_file(&key, &local_id)
                        .await
                        .map_err(|error| ConnectError::internal(error.to_string()))
                })
            })
            .await
            .unwrap()
            .unwrap();
        assert_eq!(state.status, LocalFileStatus::Ready);
        assert!(!state.selected);
        assert!(state.source_pairing_id.is_none());
        assert_eq!(state.hash, file.hash);
        assert_eq!(state.verified_bytes, file.size);
    }
    let ready = owner.files().unwrap().ready_path(&file.hash).await.unwrap();
    assert_eq!(fs::read(ready).unwrap(), b"shared immutable bytes");
    assert!(
        report
            .batches
            .iter()
            .flat_map(|batch| &batch.items)
            .filter(|item| item.kind == ItemKind::File)
            .all(|item| item.local_ready)
    );

    let linked = library
        .apply(
            "another-parent".into(),
            None,
            vec![
                create("folder", ItemKind::Folder, "Favorites"),
                ItemMutation::Link {
                    order: weft_core::items::ItemOrderTarget::End,
                    temp_id: "edge".into(),
                    parent: ItemRef::Temp("folder".into()),
                    child: ItemRef::Id(first.clone()),
                    name: "a.bin".into(),
                    properties: Default::default(),
                },
            ],
        )
        .await
        .unwrap();
    let extra = linked.created_items["folder"].clone();
    let parents = library
        .parents(first.clone(), String::new(), 128)
        .await
        .unwrap();
    assert_eq!(
        parents
            .entries
            .iter()
            .map(|entry| entry.item.id.clone())
            .collect::<BTreeSet<_>>(),
        BTreeSet::from([root, extra.clone()])
    );
    assert_eq!(
        library
            .children(Some(extra), String::new(), 128)
            .await
            .unwrap()
            .entries[0]
            .item
            .id,
        first
    );
    assert!(source.join("a.bin").exists());
    owner.close().await.unwrap();
}

#[tokio::test]
async fn bounded_batches_preserve_root_attachment_and_paginate_all_children() {
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("many");
    fs::create_dir(&source).unwrap();
    for index in 0..130 {
        fs::create_dir(source.join(format!("folder-{index:03}"))).unwrap();
    }
    let (owner, library) = local(&dir).await;
    let created = library
        .apply(
            "container".into(),
            None,
            vec![create("parent", ItemKind::Folder, "Container")],
        )
        .await
        .unwrap();
    let parent = created.created_items["parent"].clone();
    let report = library
        .import_directory(&source, Some(parent.clone()))
        .unwrap()
        .wait()
        .await;
    assert_eq!(report.phase, ImportPhase::Complete, "{report:?}");
    assert_eq!(report.committed_items, 131);
    assert_eq!(
        report
            .batches
            .iter()
            .map(|batch| batch.items.len())
            .collect::<Vec<_>>(),
        vec![1, 64, 64, 2]
    );
    assert!(
        report
            .batches
            .iter()
            .all(|batch| batch.items.len() <= IMPORT_BATCH_NODES)
    );
    let root = report.root_id.unwrap();
    assert_eq!(
        library
            .parents(root.clone(), String::new(), 128)
            .await
            .unwrap()
            .entries[0]
            .item
            .id,
        parent
    );
    let mut cursor = String::new();
    let mut ids = BTreeSet::new();
    loop {
        let page = library
            .children(Some(root.clone()), cursor, 17)
            .await
            .unwrap();
        for entry in &page.entries {
            assert!(ids.insert(entry.item.id.clone()));
        }
        if !page.has_more {
            break;
        }
        cursor = page.through;
    }
    assert_eq!(ids.len(), 130);
    owner.close().await.unwrap();
}

struct PausedRemote {
    entered: Notify,
}

impl FileRemote for PausedRemote {
    fn manifest<'a>(&'a self, _: &'a str) -> BoxFuture<'a, FileResult<Manifest>> {
        Box::pin(async move {
            self.entered.notify_one();
            futures::future::pending().await
        })
    }
    fn manifest_page<'a>(&'a self, _: &'a str, _: u64) -> BoxFuture<'a, FileResult<ManifestPage>> {
        Box::pin(async { panic!("paused manifest must never request a page") })
    }
    fn chunk<'a>(&'a self, _: &'a str, _: u64) -> BoxFuture<'a, FileResult<Vec<u8>>> {
        Box::pin(async { panic!("paused manifest must never request chunks") })
    }
}

#[tokio::test]
async fn explicit_cancel_reports_committed_root_and_does_not_commit_pending_file_batch() {
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("cancelled");
    fs::create_dir(&source).unwrap();
    fs::write(source.join("file"), b"still belongs to the user").unwrap();
    let (owner, library) = local(&dir).await;
    let remote = Arc::new(PausedRemote {
        entered: Notify::new(),
    });
    let blocker = owner
        .files()
        .unwrap()
        .download(remote.clone(), &"a".repeat(64))
        .await
        .unwrap();
    tokio::time::timeout(DEADLINE, remote.entered.notified())
        .await
        .unwrap();
    let import = library.import_directory(&source, None).unwrap();
    let token = import.cancellation_token();
    let mut states = import.states();
    let root = tokio::time::timeout(DEADLINE, async {
        loop {
            let state = states.next().await.unwrap();
            if let Some(id) = state.root_id {
                assert_eq!(state.committed_items, 1);
                break id;
            }
        }
    })
    .await
    .unwrap();
    // The DB actor remains usable while a separate file worker is waiting on the remote.
    assert_eq!(library.state().await.unwrap().item_count, 1);
    token.cancel();
    blocker.cancel();
    assert!(blocker.wait().await.is_err());
    let report = tokio::time::timeout(DEADLINE, import.wait()).await.unwrap();
    assert_eq!(report.phase, ImportPhase::Cancelled, "{report:?}");
    assert!(matches!(report.error, Some(ImportError::Cancelled)));
    assert_eq!(report.root_id.as_deref(), Some(root.as_str()));
    assert_eq!(report.batches.len(), 1);
    assert_eq!(report.committed_items, 1);
    assert_eq!(report.ready_files, 0);
    assert!(
        library
            .children(Some(root), String::new(), 128)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    assert_eq!(
        fs::read(source.join("file")).unwrap(),
        b"still belongs to the user"
    );
    owner.close().await.unwrap();
}

async fn failed_after_root(source: &Path, expected: impl FnOnce(&ImportError)) {
    let dir = tempfile::tempdir().unwrap();
    let (owner, library) = local(&dir).await;
    let report = library.import_directory(source, None).unwrap().wait().await;
    assert_eq!(report.phase, ImportPhase::Failed, "{report:?}");
    expected(report.error.as_ref().expect("typed failure"));
    assert_eq!(report.batches.len(), 1);
    assert_eq!(report.committed_items, 1);
    assert_eq!(report.ready_files, 0);
    let root = report.root_id.unwrap();
    assert_eq!(library.state().await.unwrap().item_count, 1);
    assert!(
        library
            .children(Some(root), String::new(), 128)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    owner.close().await.unwrap();
}

#[tokio::test]
async fn imports_real_large_file_and_preserves_source_with_verified_local_fact() {
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("large-folder");
    fs::create_dir(&source).unwrap();
    let path = source.join("large.bin");
    let size = 32 * 1024 * 1024 + 13;
    let buffer = vec![173u8; 256 * 1024];
    let mut input = fs::File::create(&path).unwrap();
    let mut remaining = size;
    while remaining > 0 {
        let length = remaining.min(buffer.len());
        input.write_all(&buffer[..length]).unwrap();
        remaining -= length;
    }
    input.sync_all().unwrap();
    drop(input);
    let (owner, library) = local(&dir).await;
    let report = library
        .import_directory(&source, None)
        .unwrap()
        .wait()
        .await;
    assert_eq!(report.phase, ImportPhase::Complete, "{report:?}");
    assert_eq!(report.committed_items, 2);
    assert_eq!(report.ready_files, 1);
    let id = imported(&report, "large.bin");
    let file = library.get(id.clone()).await.unwrap().summary.file.unwrap();
    assert_eq!(file.size, size as u64);
    let key = library.space();
    let state = owner
        .storage(move |store| {
            Box::pin(async move {
                store
                    .item_local_file(&key, &id)
                    .await
                    .map_err(|error| ConnectError::internal(error.to_string()))
            })
        })
        .await
        .unwrap()
        .unwrap();
    assert_eq!(state.status, LocalFileStatus::Ready);
    assert_eq!(state.verified_bytes, size as u64);
    assert!(!state.selected);
    let ready = owner.files().unwrap().ready_path(&file.hash).await.unwrap();
    for checked in [path, ready] {
        assert_eq!(fs::metadata(&checked).unwrap().len(), size as u64);
        let mut file = fs::File::open(checked).unwrap();
        let mut actual = vec![0; buffer.len()];
        let mut remaining = size;
        while remaining > 0 {
            let length = remaining.min(actual.len());
            file.read_exact(&mut actual[..length]).unwrap();
            assert_eq!(&actual[..length], &buffer[..length]);
            remaining -= length;
        }
    }
    owner.close().await.unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn symlink_fails_explicitly_with_partial_report() {
    use std::os::unix::fs::symlink;

    let dir = tempfile::tempdir().unwrap();
    let linked = dir.path().join("links");
    fs::create_dir(&linked).unwrap();
    symlink(&linked, linked.join("cycle")).unwrap();
    failed_after_root(&linked, |error| {
        assert!(matches!(error, ImportError::UnsupportedEntry { .. }))
    })
    .await;
    assert!(
        fs::symlink_metadata(linked.join("cycle"))
            .unwrap()
            .file_type()
            .is_symlink()
    );
}

// APFS rejects invalid UTF-8 filename bytes before the importer can inspect them.
// Keep the real filesystem/partial-report fixture on Linux; scan::title also has
// filesystem-independent coverage for invalid filename bytes on every Unix target.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn non_utf8_name_fails_explicitly_with_partial_report() {
    use std::{ffi::OsString, os::unix::ffi::OsStringExt};

    let dir = tempfile::tempdir().unwrap();
    let names = dir.path().join("names");
    fs::create_dir(&names).unwrap();
    let path = names.join(OsString::from_vec(vec![b'n', 0xff]));
    fs::write(&path, b"original").unwrap();
    failed_after_root(&names, |error| {
        assert!(matches!(error, ImportError::NonUtf8Name { path: rejected } if rejected == &path))
    })
    .await;
    assert_eq!(fs::read(&path).unwrap(), b"original");
}

#[tokio::test]
async fn invalid_source_and_failed_metadata_commit_do_not_claim_a_root() {
    let dir = tempfile::tempdir().unwrap();
    let (owner, library) = local(&dir).await;
    let report = library
        .import_directory(dir.path().join("missing"), None)
        .unwrap()
        .wait()
        .await;
    assert_eq!(report.phase, ImportPhase::Failed);
    assert!(matches!(report.error, Some(ImportError::Io { .. })));
    assert!(report.root_id.is_none());
    assert!(report.batches.is_empty());
    let source = dir.path().join("valid-empty");
    fs::create_dir(&source).unwrap();
    let report = library
        .import_directory(&source, Some("invalid-parent-id".into()))
        .unwrap()
        .wait()
        .await;
    assert_eq!(report.phase, ImportPhase::Failed);
    assert!(matches!(report.error, Some(ImportError::Metadata(_))));
    assert!(report.root_id.is_none());
    assert_eq!(report.committed_items, 0);
    assert!(report.batches.is_empty());
    assert_eq!(library.state().await.unwrap().item_count, 0);
    owner.close().await.unwrap();
}

#[tokio::test]
async fn owned_progress_stream_survives_a_dropped_import_handle() {
    let dir = tempfile::tempdir().unwrap();
    let source = dir.path().join("empty");
    fs::create_dir(&source).unwrap();
    let (owner, library) = local(&dir).await;
    let import = library.import_directory(&source, None).unwrap();
    let mut states = import.states();
    drop(import);
    let terminal = tokio::time::timeout(DEADLINE, async {
        loop {
            let state = states.next().await.unwrap();
            if state.phase != ImportPhase::Running {
                break state;
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(terminal.phase, ImportPhase::Complete);
    assert_eq!(terminal.committed_items, 1);
    assert_eq!(terminal.committed_batches, 1);
    assert_eq!(
        library
            .get(terminal.root_id.unwrap())
            .await
            .unwrap()
            .summary
            .kind,
        ItemKind::Folder
    );
    assert!(states.next().await.is_none());
    owner.close().await.unwrap();
}
