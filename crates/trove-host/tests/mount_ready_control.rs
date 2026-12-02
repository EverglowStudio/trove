//! Mount catalog transactions can outlast the SQLite pool's acquisition deadline.
#![cfg(target_os = "macos")]
use std::{sync::Arc, time::Duration};
use trove_host::{Config, TroveHost};
use trove_management::api::BrowserWatchAvailability;
use weft_mount_catalog::CatalogStore;

const HELD: Duration = Duration::from_millis(5500);
const READY: Duration = Duration::from_secs(5);

async fn fixture() -> (tempfile::TempDir, Arc<TroveHost>) {
    let temp = tempfile::tempdir_in("/tmp").unwrap();
    let config = Config {
        files: weft_file_host::Config {
            data_root: temp.path().canonicalize().unwrap().join("library"),
            log_filter: "info".into(),
            ingest: weft_ingest::Config {
                provider_capacity: Default::default(),
                lease_ms: 3_000,
                call_timeout: Duration::from_secs(30),
                max_staging_bytes: 1024 * 1024,
            },
        },
        routes: None,
    };
    let host = TroveHost::initialize(config.clone()).await.unwrap();
    host.close().await.unwrap();
    let host = TroveHost::open_for_mount(config, None, None).await.unwrap();
    (temp, host)
}

async fn wait_live(host: &TroveHost) {
    let mut states = host.browser_credential_states().unwrap();
    tokio::time::timeout(READY, async {
        loop {
            states.borrow_and_update();
            if host.management().browser_watch_live_status().availability
                == BrowserWatchAvailability::Live
            {
                break;
            }
            states.changed().await.unwrap();
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn mount_preparation_runs_before_listener_admission() {
    let (_temp, host) = fixture().await;
    let catalog = CatalogStore::initialize(&host.files().platform())
        .await
        .unwrap();
    let tx = catalog.begin().await.unwrap();
    assert!(
        tokio::time::timeout(HELD, host.wait_file_services_failure())
            .await
            .is_err()
    );
    assert!(host.browser_credential_states().is_err());
    assert!(!host.files().root().join("management.sock").exists());
    assert!(!host.files().root().join("platform.sock").exists());
    tx.commit().await.unwrap();
    host.listen().unwrap();
    wait_live(&host).await;
    host.close().await.unwrap();
}

#[tokio::test]
async fn live_observer_resumes_after_a_long_catalog_transaction() {
    let (_temp, host) = fixture().await;
    let catalog = CatalogStore::initialize(&host.files().platform())
        .await
        .unwrap();
    host.listen().unwrap();
    wait_live(&host).await;
    let mut states = host.browser_credential_states().unwrap();
    let tx = catalog.begin().await.unwrap();
    states.borrow_and_update();
    host.files().owner().notify_storage_changed().await.unwrap();
    assert!(
        tokio::time::timeout(HELD, host.wait_stopped())
            .await
            .is_err()
    );
    assert!(!states.has_changed().unwrap());
    tx.rollback().await.unwrap();
    tokio::time::timeout(READY, states.changed())
        .await
        .unwrap()
        .unwrap();
    assert!(!states.borrow().closed);
    assert!(states.borrow().failure.is_none());
    host.close().await.unwrap();
}

#[tokio::test]
async fn close_drains_a_busy_observer_and_the_held_catalog_transaction() {
    let (_temp, host) = fixture().await;
    let catalog = CatalogStore::initialize(&host.files().platform())
        .await
        .unwrap();
    let tx = catalog.begin().await.unwrap();
    host.listen().unwrap();
    assert!(
        tokio::time::timeout(HELD, host.wait_stopped())
            .await
            .is_err()
    );
    let close = host.close();
    tokio::pin!(close);
    assert!(
        tokio::time::timeout(Duration::from_millis(100), &mut close)
            .await
            .is_err()
    );
    tx.rollback().await.unwrap();
    tokio::time::timeout(READY, close).await.unwrap().unwrap();
}

#[tokio::test]
async fn a_broken_management_table_stops_the_listener_and_survives_close() {
    use trove_host::Error;
    use trove_management::browser_credentials::AutomaticError;
    use weft_storage::sea_orm::{
        ConnectionTrait,
        sea_query::{Alias, Table},
    };

    let (_temp, host) = fixture().await;
    host.files()
        .platform()
        .connection()
        .execute(Table::drop().table(Alias::new("trove_management_browser_watch")))
        .await
        .unwrap();
    host.listen().unwrap();
    let stopped = tokio::time::timeout(READY, host.wait_stopped())
        .await
        .unwrap()
        .unwrap_err();
    let Error::Automatic(AutomaticError::Management(trove_management::Error::Database(db))) =
        &stopped
    else {
        panic!("expected the management database failure");
    };
    assert_eq!(db.category(), weft_storage::DatabaseCategory::Query);
    assert!(stopped.to_string().contains("management.database/query"));
    assert_eq!(
        host.close().await.unwrap_err().to_string(),
        stopped.to_string()
    );
}
