//! Real CAS/readback contracts; no provider, raw-path readback or duplicate read loop.
use super::*;
use std::io::{Seek, SeekFrom};
use weft_core::{
    files::{CHUNK_SIZE, FileError, FileStore, Manifest},
    items::{ItemMutation, ItemRef},
    managed_files::ManagedFiles,
};

fn file_ref(manifest: &Manifest) -> ItemFile {
    ItemFile {
        hash: manifest.hash.clone(),
        size: manifest.size,
        media_type: "application/octet-stream".into(),
    }
}

fn content(size: usize) -> Vec<u8> {
    (0..size)
        .map(|at| ((at * 17 + at / 251) % 256) as u8)
        .collect()
}

#[tokio::test]
async fn complete_readback_retains_use_until_join_and_accepts_empty_and_chunk_eof() {
    for size in [0, CHUNK_SIZE, 2 * CHUNK_SIZE + 31] {
        let temporary = tempfile::tempdir().unwrap();
        let root = temporary.path().join("cas");
        let input = temporary.path().join("input");
        let bytes = content(size);
        let expected_sha256 = hex(&Sha256::digest(&bytes));
        fs::write(&input, &bytes).unwrap();
        let store = FileStore::open(&root).unwrap();
        let files = ManagedFiles::new(store);
        let manifest = files.import_file(&input).await.unwrap();
        let mut reader = files.open_reader(&manifest.hash).await.unwrap();
        let independent = FileStore::open(&root).unwrap();
        let expected = file_ref(&manifest);
        let hash = expected_sha256.clone();
        let worker = tokio::task::spawn_blocking(move || {
            assert!(matches!(
                independent.try_release_exact(reader.manifest()),
                Err(FileError::Busy)
            ));
            let result = hash_readback(&mut reader, &expected, &hash);
            // The actual production scan must leave its borrowed reader protected,
            // including at EOF, until the caller finishes its metadata fence.
            assert!(matches!(
                independent.try_release_exact(reader.manifest()),
                Err(FileError::Busy)
            ));
            drop(reader);
            result
        });
        let result = worker.await.unwrap();
        // No deletion: acquiring exclusivity proves the worker released actual use.
        let release = files.try_release_exact(&manifest).await.unwrap();
        drop(release);
        files.close().await.unwrap();
        assert_eq!(result, Ok(expected_sha256));
    }
}

#[tokio::test]
async fn corrupt_later_chunk_fails_and_join_releases_use_before_close() {
    let temporary = tempfile::tempdir().unwrap();
    let root = temporary.path().join("cas");
    let input = temporary.path().join("input");
    let bytes = content(2 * CHUNK_SIZE + 31);
    let sha256 = hex(&Sha256::digest(&bytes));
    fs::write(&input, &bytes).unwrap();
    let store = FileStore::open(&root).unwrap();
    let files = ManagedFiles::new(store.clone());
    let manifest = files.import_file(&input).await.unwrap();
    fs::write(&input, b"intact use-lock probe").unwrap();
    let probe = files.import_file(&input).await.unwrap();
    let mut reader = files.open_reader(&manifest.hash).await.unwrap();
    let expected = file_ref(&manifest);
    let worker = tokio::task::spawn_blocking(move || {
        // Only the isolated fixture is corrupted. Production reads never open a raw path.
        let path = store.ready_path(&manifest.hash).unwrap();
        let mut corrupt = fs::OpenOptions::new().write(true).open(path).unwrap();
        corrupt
            .seek(SeekFrom::Start(CHUNK_SIZE as u64 + 7))
            .unwrap();
        corrupt.write_all(&[bytes[CHUNK_SIZE + 7] ^ 1]).unwrap();
        drop(corrupt);
        let result = hash_readback(&mut reader, &expected, &sha256);
        drop(reader);
        result
    });
    let result = worker.await.unwrap();
    // Probe an intact object: release_exact also verifies content, so probing
    // the corrupt object would confuse integrity failure with unreleased use.
    let release = files.try_release_exact(&probe).await.unwrap();
    drop(release);
    files.close().await.unwrap();
    assert_eq!(result, Err(Failure("cas_readback")));
}

#[test]
fn readback_rejects_a_different_fixed_revision_size_and_full_source_digest() {
    let temporary = tempfile::tempdir().unwrap();
    let input = temporary.path().join("input");
    fs::write(&input, b"fixed readback content").unwrap();
    let store = FileStore::open(temporary.path().join("cas")).unwrap();
    let manifest = store.import_file(&input).unwrap();
    let expected = file_ref(&manifest);
    let hash = hex(&Sha256::digest(b"fixed readback content"));
    let mut reader = store.open_reader(&manifest.hash).unwrap();
    let mut changed = expected.clone();
    changed.size += 1;
    assert_eq!(
        hash_readback(&mut reader, &changed, &hash),
        Err(Failure("cas_readback_range"))
    );
    changed = expected.clone();
    changed.hash = blake3::hash(b"another revision").to_hex().to_string();
    assert_eq!(
        hash_readback(&mut reader, &changed, &hash),
        Err(Failure("cas_readback_range"))
    );
    assert_eq!(
        hash_readback(
            &mut reader,
            &expected,
            &hex(&Sha256::digest(b"wrong source"))
        ),
        Err(Failure("cas_readback_hash"))
    );
    drop(reader);
    drop(store.try_release_exact(&manifest).unwrap());
}

#[tokio::test]
async fn readback_checks_real_item_ready_and_releases_use_before_host_close() {
    let temporary = tempfile::tempdir().unwrap();
    let input = temporary.path().join("input");
    let bytes = content(CHUNK_SIZE + 31);
    let sha256 = hex(&Sha256::digest(&bytes));
    fs::write(&input, &bytes).unwrap();
    let host = weft_file_host::FileHost::initialize(
        super::super::target::config(&temporary.path().join("library")).files,
    )
    .await
    .unwrap();
    let library = Library::local(host.owner(), "readback-contract");
    library.state().await.unwrap();
    let manifest = host.files().import_file(&input).await.unwrap();
    let created = library
        .apply(
            "readback-create".into(),
            None,
            vec![ItemMutation::Create {
                temp_id: "file".into(),
                kind: ItemContentKind::File,
                types: Vec::new(),
                title: "readback".into(),
                properties: Default::default(),
                file: Some(file_ref(&manifest)),
            }],
        )
        .await
        .unwrap();
    let id = created.created_items["file"].clone();
    let item = library.get(id.clone()).await.unwrap();
    assert_eq!(
        readback(&host, &library, &item, &sha256).await,
        Err(Failure("cas_readback_not_ready"))
    );
    host.owner()
        .item_mark_local_ready(library.space(), id.clone())
        .await
        .unwrap();
    let result = readback(&host, &library, &item, &sha256).await;
    drop(host.files().try_release_exact(&manifest).await.unwrap());
    assert_eq!(result, Ok(sha256.clone()));
    assert_eq!(
        readback(
            &host,
            &library,
            &item,
            &hex(&Sha256::digest(b"wrong source"))
        )
        .await,
        Err(Failure("cas_readback_hash"))
    );
    drop(host.files().try_release_exact(&manifest).await.unwrap());
    library
        .apply(
            "readback-rename".into(),
            None,
            vec![ItemMutation::SetTitle {
                item: ItemRef::Id(id),
                title: "changed".into(),
            }],
        )
        .await
        .unwrap();
    assert_eq!(
        readback(&host, &library, &item, &sha256).await,
        Err(Failure("cas_file_metadata_changed"))
    );
    drop(library);
    host.close().await.unwrap();
}
