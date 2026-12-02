#![cfg(unix)]
//! Run this contract in its own test process. An unrelated concurrent fork can
//! keep the exclusive open file description alive between fork and exec.

use std::{sync::Arc, time::Duration};
use trove_host::startup::check;
use weft_core::files::{FileError, FileStore};
use weft_storage::{
    Store,
    sea_orm::{
        ConnectionTrait,
        sea_query::{Alias, Expr, ExprTrait, Query},
    },
};

const WAIT: Duration = Duration::from_secs(30);

#[tokio::test]
async fn actual_cas_exclusion_rejects_before_fresh_product_schema_and_keeps_typed_cause() {
    tokio::time::timeout(WAIT, async {
        let temporary = tempfile::tempdir().unwrap();
        let root = temporary.path().join("library");
        let generic = weft_file_host::FileHost::initialize(weft_file_host::Config {
            data_root: root.clone(),
            ingest: weft_ingest::Config {
                provider_capacity: Default::default(),
                lease_ms: 3_000,
                call_timeout: WAIT,
                max_staging_bytes: 32 * 1024 * 1024,
            },
            log_filter: "info".into(),
        })
        .await
        .unwrap();
        generic.close().await.unwrap();
        let database = url::Url::from_file_path(root.join("library.sqlite")).unwrap();
        let database_url = format!("sqlite://{}?mode=rw", database.path());
        let platform = Arc::new(Store::open_existing(&database_url).await.unwrap());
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
            error.source_arc().unwrap().downcast_ref::<FileError>(),
            Some(FileError::Busy)
        ));
        const METADATA: &str = "trove_management_metadata";
        let table = Query::select()
            .column(Alias::new("name"))
            .from(Alias::new("sqlite_schema"))
            .and_where(Expr::col(Alias::new("name")).eq(METADATA))
            .to_owned();
        assert!(
            platform
                .connection()
                .query_one(&table)
                .await
                .unwrap()
                .is_none()
        );
        drop(gate);
        check(platform.clone(), files, true).await.unwrap();
        let version = Query::select()
            .column(Alias::new("schema_version"))
            .from(Alias::new(METADATA))
            .and_where(Expr::col(Alias::new("id")).eq(1))
            .to_owned();
        let row = platform
            .connection()
            .query_one(&version)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(row.try_get::<i32>("", "schema_version").unwrap(), 15);
        platform.connection().close_by_ref().await.unwrap();
    })
    .await
    .unwrap();
}
