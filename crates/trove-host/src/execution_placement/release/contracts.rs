use super::*;

#[test]
fn external_database_and_consumer_coverage_has_no_activation_bypass() {
    assert!(matches!(
        require_coverage(CasOrigin::External),
        Err(Error::Evidence("release coverage is unproven"))
    ));
}

#[cfg(not(target_os = "macos"))]
#[test]
fn internal_origin_does_not_enable_an_unsupported_platform_role() {
    assert!(matches!(
        require_coverage(CasOrigin::Internal),
        Err(Error::Evidence("release coverage is unproven"))
    ));
}

/// Real CAS and original ManagedFiles queue; no runtime invocation is performed
/// by this source packet. No database or product success is inferred here.
#[tokio::test]
async fn queued_exclusive_handoff_waits_for_own_admission_guard_to_close() {
    use weft_core::files::FileStore;
    let root = tempfile::tempdir().unwrap();
    let path = root.path().to_owned();
    let (store, manifest) = tokio::task::spawn_blocking(move || {
        let store = FileStore::open(path.join("cas")).unwrap();
        let source = path.join("source");
        std::fs::write(&source, b"exact-release-queue-contract").unwrap();
        let manifest = store.import_file(source).unwrap();
        (store, manifest)
    })
    .await
    .unwrap();
    let files = ManagedFiles::new(store.clone());
    let file_use = files.acquire_use().await.unwrap();
    assert!(matches!(
        files.try_release_exact(&manifest).await,
        Err(ManagedFileError::File(FileError::Busy))
    ));
    drop(file_use);
    let guard = files.try_release_exact(&manifest).await.unwrap();
    assert_eq!(guard.manifest(), &manifest);
    assert!(matches!(
        files.acquire_use().await,
        Err(ManagedFileError::File(FileError::Busy))
    ));
    drop(guard);
    let path = files.ready_path(&manifest.hash).await.unwrap();
    tokio::task::spawn_blocking(move || {
        assert_eq!(
            std::fs::read(path).unwrap(),
            b"exact-release-queue-contract"
        );
    })
    .await
    .unwrap();
    files.close().await.unwrap();
}
