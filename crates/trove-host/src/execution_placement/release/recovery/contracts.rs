//! Source-only pre-Owner entry contracts: no Owner, provider or second pool.
use super::*;

#[tokio::test]
async fn empty_prepared_set_uses_original_store_and_cas_without_starting_an_owner() {
    let root = tempfile::tempdir().unwrap();
    let platform = Arc::new(
        Store::open(&format!(
            "sqlite:{}",
            root.path().join("store.db").display()
        ))
        .await
        .unwrap(),
    );
    let management = ManagementStore::open(&platform).await.unwrap();
    let path = root.path().join("cas");
    let files = tokio::task::spawn_blocking(move || FileStore::open(path).unwrap())
        .await
        .unwrap();
    let result = recover_prepared(platform.clone(), &management, files.clone())
        .await
        .unwrap();
    assert!(result.is_empty());
    tokio::task::spawn_blocking(move || drop(files.acquire_use().unwrap()))
        .await
        .unwrap();
    drop(management);
    Arc::try_unwrap(platform)
        .ok()
        .unwrap()
        .close()
        .await
        .unwrap();
}

#[tokio::test]
async fn shared_enumeration_does_not_bypass_an_existing_cas_exclusive_gate() {
    let root = tempfile::tempdir().unwrap();
    let platform = Arc::new(
        Store::open(&format!(
            "sqlite:{}",
            root.path().join("store.db").display()
        ))
        .await
        .unwrap(),
    );
    let management = ManagementStore::open(&platform).await.unwrap();
    let path = root.path().join("cas");
    let (files, gate) = tokio::task::spawn_blocking(move || {
        let files = FileStore::open(path).unwrap();
        let source = tempfile::NamedTempFile::new().unwrap();
        let manifest = files.import_file(source.path()).unwrap();
        let gate = files
            .try_recover_exact(&manifest, &weft_core::CancellationToken::new())
            .unwrap();
        (files, gate)
    })
    .await
    .unwrap();
    let error = recover_prepared(platform.clone(), &management, files.clone())
        .await
        .unwrap_err();
    assert!(
        matches!(error, Error::Ingest(weft_ingest::Error::Cas(error))
        if matches!(&*error, ManagedFileError::File(FileError::Busy)))
    );
    drop(gate);
    assert!(
        recover_prepared(platform.clone(), &management, files)
            .await
            .unwrap()
            .is_empty()
    );
    drop(management);
    Arc::try_unwrap(platform)
        .ok()
        .unwrap()
        .close()
        .await
        .unwrap();
}
