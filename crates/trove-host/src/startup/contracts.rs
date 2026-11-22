//! Direct temporary SQLite/CAS admission contracts. Invalid projection fixtures
//! are stored rows, never synthetic publications or release permissions.
use super::*;
use crate::{Config, TroveHost};
use std::{fs::OpenOptions, path::Path, time::Duration};
use weft_storage::sea_orm::sea_query::Order;

const WAIT: Duration = Duration::from_secs(30);

fn config(root: &Path) -> Config {
    Config {
        files: weft_file_host::Config {
            data_root: root.to_owned(),
            log_filter: "info".into(),
            ingest: weft_ingest::Config {
                lease_ms: 3_000,
                call_timeout: WAIT,
                max_staging_bytes: 32 * 1024 * 1024,
            },
        },
        routes: None,
    }
}

fn database_url(root: &Path) -> String {
    let url = url::Url::from_file_path(root.join("library.sqlite")).unwrap();
    format!("sqlite://{}?mode=rw", url.path())
}

async fn schema_version(platform: &Store) -> i32 {
    let query = Query::select()
        .column(Alias::new("schema_version"))
        .from(Alias::new("trove_management_metadata"))
        .and_where(Expr::col(Alias::new("id")).eq(1))
        .to_owned();
    platform
        .connection()
        .query_one(&query)
        .await
        .unwrap()
        .unwrap()
        .try_get("", "schema_version")
        .unwrap()
}

#[tokio::test]
async fn all_four_product_entrypoints_require_the_same_current_management_layout() {
    tokio::time::timeout(WAIT, async {
        for external in [false, true] {
            let temporary = tempfile::tempdir().unwrap();
            let root = temporary.path().join("library");
            let cas = temporary.path().join("selected-cas");
            let host = if external {
                TroveHost::initialize_with_cas(config(&root), cas.clone()).await
            } else {
                TroveHost::initialize(config(&root)).await
            }
            .unwrap();
            assert_eq!(schema_version(&host.files().platform()).await, 8);
            let identity = host.files().owner().identity().to_owned();
            host.close().await.unwrap();
            let reopened = if external {
                TroveHost::open_with_cas(config(&root), cas.clone()).await
            } else {
                TroveHost::open(config(&root)).await
            }
            .unwrap();
            assert_eq!(reopened.files().owner().identity(), identity);
            assert_eq!(schema_version(&reopened.files().platform()).await, 8);
            if external {
                assert_eq!(reopened.files().cas_root(), cas);
                assert!(!root.join("cas").exists());
            }
            reopened.close().await.unwrap();
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn existing_without_management_is_not_initialized_by_product_open() {
    tokio::time::timeout(WAIT, async {
        let temporary = tempfile::tempdir().unwrap();
        let root = temporary.path().join("library");
        let generic = weft_file_host::FileHost::initialize(config(&root).files)
            .await
            .unwrap();
        generic.close().await.unwrap();
        let error = TroveHost::open(config(&root))
            .await
            .err()
            .expect("missing product schema");
        let crate::Error::Files(weft_file_host::Error::Core(core)) = error else {
            panic!("original startup Core error expected");
        };
        assert!(matches!(
            core.source_arc()
                .unwrap()
                .downcast_ref::<trove_management::Error>(),
            Some(trove_management::Error::Schema)
        ));
        let platform = Store::open_existing(&database_url(&root)).await.unwrap();
        assert!(matches!(
            existing_management(&platform).await,
            Err(trove_management::Error::Schema)
        ));
        platform.connection().close_by_ref().await.unwrap();
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn unsupported_management_versions_are_rejected_and_never_repaired() {
    tokio::time::timeout(WAIT, async {
        for unsupported_version in [4, 5, 6, 7, 9] {
            let temporary = tempfile::tempdir().unwrap();
            let root = temporary.path().join("library");
            let host = TroveHost::initialize(config(&root)).await.unwrap();
            assert_eq!(schema_version(&host.files().platform()).await, 8);
            let update = Query::update()
                .table(Alias::new("trove_management_metadata"))
                .value(Alias::new("schema_version"), unsupported_version)
                .to_owned();
            host.files()
                .platform()
                .connection()
                .execute(&update)
                .await
                .unwrap();
            host.close().await.unwrap();
            let error = TroveHost::open(config(&root))
                .await
                .err()
                .expect("unsupported management layout must reject");
            let crate::Error::Files(weft_file_host::Error::Core(core)) = error else {
                panic!("original startup Core error expected");
            };
            assert!(matches!(
                core.source_arc()
                    .unwrap()
                    .downcast_ref::<trove_management::Error>(),
                Some(trove_management::Error::Schema)
            ));
            let platform = Store::open_existing(&database_url(&root)).await.unwrap();
            assert_eq!(schema_version(&platform).await, unsupported_version);
            platform.connection().close_by_ref().await.unwrap();
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn actual_cas_exclusion_rejects_before_fresh_product_schema_and_keeps_typed_cause() {
    tokio::time::timeout(WAIT, async {
        let temporary = tempfile::tempdir().unwrap();
        let root = temporary.path().join("library");
        let generic = weft_file_host::FileHost::initialize(config(&root).files)
            .await
            .unwrap();
        generic.close().await.unwrap();
        let platform = Arc::new(Store::open_existing(&database_url(&root)).await.unwrap());
        let cas = root.join("cas");
        let (files, gate) = tokio::task::spawn_blocking(move || {
            let files = FileStore::open(cas).unwrap();
            let source = tempfile::NamedTempFile::new().unwrap();
            std::fs::write(source.path(), b"startup exclusion fixture").unwrap();
            let manifest = files.import_file(source.path()).unwrap();
            let gate = files.try_release_exact(&manifest).unwrap();
            (files, gate)
        })
        .await
        .unwrap();
        let error = check(platform.clone(), files.clone(), true)
            .await
            .unwrap_err();
        assert!(matches!(
            error
                .source_arc()
                .unwrap()
                .downcast_ref::<weft_core::files::FileError>(),
            Some(weft_core::files::FileError::Busy)
        ));
        assert!(matches!(
            existing_management(&platform).await,
            Err(trove_management::Error::Schema)
        ));
        drop(gate);
        check(platform.clone(), files, true).await.unwrap();
        assert_eq!(schema_version(&platform).await, 8);
        platform.connection().close_by_ref().await.unwrap();
    })
    .await
    .unwrap();
}

async fn seed_invalid_prepared(platform: &Store, count: u32) {
    for _ in 0..count {
        let insert = Query::insert()
            .into_table(Alias::new("trove_management_binding"))
            .columns(
                [
                    "command_id",
                    "digest",
                    "source_id",
                    "payload",
                    "release_phase",
                ]
                .map(Alias::new),
            )
            .values_panic([
                uuid::Uuid::now_v7().to_string().into(),
                "a".repeat(64).into(),
                uuid::Uuid::now_v7().to_string().into(),
                b"{invalid prepared fixture".to_vec().into(),
                "prepared".into(),
            ])
            .to_owned();
        platform.connection().execute(&insert).await.unwrap();
    }
}

async fn prepared_rows(platform: &Store) -> Vec<(String, Vec<u8>, String)> {
    let query = Query::select()
        .columns(["command_id", "payload", "release_phase"].map(Alias::new))
        .from(Alias::new("trove_management_binding"))
        .order_by(Alias::new("command_id"), Order::Asc)
        .to_owned();
    platform
        .connection()
        .query_all(&query)
        .await
        .unwrap()
        .into_iter()
        .map(|row| {
            (
                row.try_get("", "command_id").unwrap(),
                row.try_get("", "payload").unwrap(),
                row.try_get("", "release_phase").unwrap(),
            )
        })
        .collect()
}

#[tokio::test]
async fn malformed_or_over_capacity_prepared_rows_refuse_startup_without_partial_success() {
    tokio::time::timeout(WAIT, async {
        for external in [false, true] {
            for count in [1, 129] {
                let temporary = tempfile::tempdir().unwrap();
                let root = temporary.path().join("library");
                let cas = temporary.path().join("selected-cas");
                let host = if external {
                    TroveHost::initialize_with_cas(config(&root), cas.clone()).await
                } else {
                    TroveHost::initialize(config(&root)).await
                }
                .unwrap();
                host.close().await.unwrap();
                let platform = Store::open_existing(&database_url(&root)).await.unwrap();
                seed_invalid_prepared(&platform, count).await;
                let before = prepared_rows(&platform).await;
                platform.connection().close_by_ref().await.unwrap();
                let result = if external {
                    TroveHost::open_with_cas(config(&root), cas).await
                } else {
                    TroveHost::open(config(&root)).await
                };
                let error = result.err().expect("invalid Prepared cannot start Owner");
                let crate::Error::Files(weft_file_host::Error::Core(core)) = error else {
                    panic!("original startup Core error expected");
                };
                let source = core.source_arc().unwrap();
                match (count, source.downcast_ref::<trove_management::Error>()) {
                    (1, Some(trove_management::Error::Schema))
                    | (129, Some(trove_management::Error::Capacity)) => {}
                    _ => panic!("bounded Prepared decoder must preserve its typed error"),
                }
                assert!(!core.to_string().contains("invalid prepared fixture"));
                let lock = OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(root.join("host.lock"))
                    .unwrap();
                lock.try_lock().unwrap();
                let platform = Store::open_existing(&database_url(&root)).await.unwrap();
                assert_eq!(prepared_rows(&platform).await, before);
                platform.connection().close_by_ref().await.unwrap();
            }
        }
    })
    .await
    .unwrap();
}

#[test]
fn management_bridge_preserves_primary_and_cleanup_without_exposing_bodies() {
    let cause = Arc::new(trove_management::Error::Schema);
    let cleanup = Arc::new(trove_management::Error::Io(Arc::new(
        std::io::Error::other("private cleanup body"),
    )));
    let error = management(trove_management::Error::Cleanup {
        cause: cause.clone(),
        cleanup: cleanup.clone(),
    });
    let source = error.source_arc().unwrap();
    let Some(trove_management::Error::Cleanup {
        cause: actual_cause,
        cleanup: actual_cleanup,
    }) = source.downcast_ref::<trove_management::Error>()
    else {
        panic!("both typed causes required");
    };
    assert!(Arc::ptr_eq(&cause, actual_cause));
    assert!(Arc::ptr_eq(&cleanup, actual_cleanup));
    assert!(!error.to_string().contains("private cleanup body"));
}
