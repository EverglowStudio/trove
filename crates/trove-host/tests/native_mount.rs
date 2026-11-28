//! Central opt-in only: requires the real production FSKit extension to be
//! signed, installed and enabled. No mocked command, PID or callback is used.
#![cfg(target_os = "macos")]

use std::{
    io::{Read, Seek, SeekFrom, Write},
    os::unix::fs::MetadataExt,
    path::Path,
    time::Duration,
};
use trove_host::{Config, TroveHost};
use weft_storage::items::{ItemContentKind, ItemMutation, ItemSpaceKey};

fn library(root: &Path) -> Config {
    Config {
        files: weft_file_host::Config {
            data_root: root.into(),
            log_filter: "info".into(),
            ingest: weft_ingest::Config {
                provider_capacity: Default::default(),
                lease_ms: 3000,
                call_timeout: Duration::from_secs(30),
                max_staging_bytes: 32 * 1024 * 1024,
            },
        },
        routes: None,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue only: production signed and enabled WeftFSKit plus explicit OS mount authorization"]
async fn actual_fskit_mount_write_old_fd_close_and_strict_reopen() {
    eprintln!("[P18-E] setup.tempdir.begin");
    let temp = tempfile::tempdir().unwrap();
    eprintln!("[P18-E] setup.tempdir.end");
    eprintln!("[P18-E] setup.canonicalize.begin");
    let temp_root = std::fs::canonicalize(temp.path()).unwrap();
    eprintln!("[P18-E] setup.canonicalize.end");
    let root = temp_root.join("library");
    let path = temp_root.join("mounted files");
    eprintln!("[P18-E] setup.create_mount_directory.begin");
    std::fs::create_dir(&path).unwrap();
    eprintln!("[P18-E] setup.create_mount_directory.end");
    eprintln!("[P18-E] setup.initialize_host.begin");
    let host = TroveHost::initialize(library(&root)).await.unwrap();
    eprintln!("[P18-E] setup.initialize_host.end");
    let space = ItemSpaceKey {
        app_id: "trove".into(),
        workspace_id: "native-mount".into(),
    };
    eprintln!("[P18-E] setup.create_root_item.begin");
    let created = host
        .files()
        .platform()
        .item_mutate(
            &space,
            &uuid::Uuid::now_v7().to_string(),
            None,
            &[ItemMutation::Create {
                temp_id: "root".into(),
                kind: ItemContentKind::Metadata,
                types: vec![weft_core::items::DIRECTORY_TYPE.into()],
                title: "Native files".into(),
                properties: Default::default(),
                file: None,
            }],
        )
        .await
        .unwrap();
    eprintln!("[P18-E] setup.create_root_item.end");
    let options = trove_host::mount::Config {
        workspace_id: space.workspace_id,
        root_item_id: created.created_items["root"].clone(),
        mount_id: uuid::Uuid::now_v7().to_string(),
        path: path.clone(),
        volume_name: "Trove P18 contract".into(),
        uid: nix::unistd::geteuid().as_raw(),
        gid: nix::unistd::getegid().as_raw(),
        max_realized_entries: 10_000,
        cache: Default::default(),
        writeback: trove_host::mount::WritebackLimits {
            max_dirty_bytes: 32 * 1024 * 1024,
            max_sessions: 128,
            max_operations_per_session: 4096,
        },
        remote: None,
    };
    eprintln!("[P18-E] first.initialize_mount.begin");
    let opened = host.initialize_mount(options.clone()).await;
    eprintln!("[P18-E] first.initialize_mount.end");
    if opened.is_err() {
        eprintln!("[P18-E] first.failed_start_close.begin");
        let cleanup = host.close().await;
        eprintln!("[P18-E] first.failed_start_close.result: {cleanup:?}");
        panic!("real mount failed: {opened:?}; cleanup: {cleanup:?}");
    }
    let mounted = opened.unwrap();
    let identity_matches =
        mounted.path == path && mounted.info.session.mount_id == options.mount_id;
    let first_session = mounted.info.session.session_id;
    let files = path.clone();
    eprintln!("[P18-E] first.operations.begin");
    let operations = tokio::task::spawn_blocking(move || -> std::io::Result<()> {
        eprintln!("[P18-E] first.statfs.begin");
        assert_eq!(
            nix::sys::statfs::statfs(&files)
                .unwrap()
                .filesystem_type_name(),
            "weftfs"
        );
        eprintln!("[P18-E] first.statfs.end");
        eprintln!("[P18-E] first.create_folder.begin");
        std::fs::create_dir(files.join("folder"))?;
        eprintln!("[P18-E] first.create_folder.end");
        let source = files.join("folder/source.txt");
        let renamed = files.join("folder/renamed.txt");
        eprintln!("[P18-E] first.create_source.begin");
        let mut writer = std::fs::File::create(&source)?;
        eprintln!("[P18-E] first.create_source.end");
        eprintln!("[P18-E] first.write_source.begin");
        writer.write_all(b"old descriptor bytes")?;
        eprintln!("[P18-E] first.write_source.end");
        eprintln!("[P18-E] first.sync_source.begin");
        writer.sync_all()?;
        eprintln!("[P18-E] first.sync_source.end");
        eprintln!("[P18-E] first.drop_writer.begin");
        drop(writer);
        eprintln!("[P18-E] first.drop_writer.end");
        eprintln!("[P18-E] first.open_old.begin");
        let mut old = std::fs::File::open(&source)?;
        eprintln!("[P18-E] first.open_old.end");
        eprintln!("[P18-E] first.old_metadata.begin");
        let inode = old.metadata()?.ino();
        eprintln!("[P18-E] first.old_metadata.end");
        eprintln!("[P18-E] first.rename_source.begin");
        std::fs::rename(&source, &renamed)?;
        eprintln!("[P18-E] first.rename_source.end");
        eprintln!("[P18-E] first.renamed_metadata.begin");
        assert_eq!(std::fs::metadata(&renamed)?.ino(), inode);
        eprintln!("[P18-E] first.renamed_metadata.end");
        eprintln!("[P18-E] first.remove_renamed.begin");
        std::fs::remove_file(&renamed)?;
        eprintln!("[P18-E] first.remove_renamed.end");
        eprintln!("[P18-E] first.seek_old.begin");
        old.seek(SeekFrom::Start(0))?;
        eprintln!("[P18-E] first.seek_old.end");
        let mut bytes = Vec::new();
        eprintln!("[P18-E] first.read_old.begin");
        old.read_to_end(&mut bytes)?;
        eprintln!("[P18-E] first.read_old.end");
        assert_eq!(bytes, b"old descriptor bytes");
        eprintln!("[P18-E] first.drop_old.begin");
        drop(old);
        eprintln!("[P18-E] first.drop_old.end");
        eprintln!("[P18-E] first.create_saved.begin");
        let mut saved = std::fs::File::create(files.join("saved.txt"))?;
        eprintln!("[P18-E] first.create_saved.end");
        eprintln!("[P18-E] first.write_saved.begin");
        saved.write_all(b"durable Trove mounted bytes")?;
        eprintln!("[P18-E] first.write_saved.end");
        eprintln!("[P18-E] first.sync_saved.begin");
        saved.sync_all()?;
        eprintln!("[P18-E] first.sync_saved.end");
        Ok(())
    })
    .await;
    eprintln!("[P18-E] first.operations.result: {operations:?}");
    // Poll close once to start its owned task, then abandon this observer.
    eprintln!("[P18-E] first.close_observer.begin");
    let mut observer = Box::pin(host.close());
    let _ = futures::poll!(&mut observer);
    drop(observer);
    eprintln!("[P18-E] first.close_observer.end");
    eprintln!("[P18-E] first.close.begin");
    let closed = host.close().await;
    eprintln!("[P18-E] first.close.result: {closed:?}");
    eprintln!("[P18-E] first.repeated_close.begin");
    let repeated = host.close().await;
    eprintln!("[P18-E] first.repeated_close.result: {repeated:?}");
    // Always finish owned cleanup before reporting a mounted-I/O assertion.
    assert!(identity_matches);
    operations.unwrap().unwrap();
    closed.unwrap();
    repeated.unwrap();
    eprintln!("[P18-E] first.closed_statfs.begin");
    assert_ne!(
        nix::sys::statfs::statfs(&path)
            .unwrap()
            .filesystem_type_name(),
        "weftfs"
    );
    eprintln!("[P18-E] first.closed_statfs.end");
    eprintln!("[P18-E] first.closed_read_dir.begin");
    assert!(std::fs::read_dir(&path).unwrap().next().is_none());
    eprintln!("[P18-E] first.closed_read_dir.end");
    eprintln!("[P18-E] reopen.open_host.begin");
    let reopened = TroveHost::open(library(&root)).await.unwrap();
    eprintln!("[P18-E] reopen.open_host.end");
    eprintln!("[P18-E] reopen.open_mount.begin");
    let opened = reopened.open_mount(options).await;
    eprintln!("[P18-E] reopen.open_mount.end");
    if opened.is_err() {
        eprintln!("[P18-E] reopen.failed_start_close.begin");
        let cleanup = reopened.close().await;
        eprintln!("[P18-E] reopen.failed_start_close.result: {cleanup:?}");
        panic!("real remount failed: {opened:?}; cleanup: {cleanup:?}");
    }
    let mounted = opened.unwrap();
    let new_session = mounted.info.session.session_id != first_session;
    let files = path.clone();
    eprintln!("[P18-E] reopen.operations.begin");
    let operations = tokio::task::spawn_blocking(move || {
        eprintln!("[P18-E] reopen.read_saved.begin");
        assert_eq!(
            std::fs::read(files.join("saved.txt")).unwrap(),
            b"durable Trove mounted bytes"
        );
        eprintln!("[P18-E] reopen.read_saved.end");
        eprintln!("[P18-E] reopen.folder_is_dir.begin");
        assert!(files.join("folder").is_dir());
        eprintln!("[P18-E] reopen.folder_is_dir.end");
        eprintln!("[P18-E] reopen.renamed_exists.begin");
        assert!(!files.join("folder/renamed.txt").exists());
        eprintln!("[P18-E] reopen.renamed_exists.end");
    })
    .await;
    eprintln!("[P18-E] reopen.operations.result: {operations:?}");
    eprintln!("[P18-E] reopen.close.begin");
    let closed = reopened.close().await;
    eprintln!("[P18-E] reopen.close.result: {closed:?}");
    eprintln!("[P18-E] reopen.repeated_close.begin");
    let repeated = reopened.close().await;
    eprintln!("[P18-E] reopen.repeated_close.result: {repeated:?}");
    assert!(new_session);
    operations.unwrap();
    closed.unwrap();
    repeated.unwrap();
    eprintln!("[P18-E] reopen.closed_statfs.begin");
    assert_ne!(
        nix::sys::statfs::statfs(&path)
            .unwrap()
            .filesystem_type_name(),
        "weftfs"
    );
    eprintln!("[P18-E] reopen.closed_statfs.end");
}
