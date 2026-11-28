use super::WAIT;
use std::{path::Path, sync::Arc};
use trove_management::{Management, ManagementStore};
use weft_core::{files::FileStore, service::Owner};
use weft_storage::Store;

pub struct Nodes {
    pub db: Arc<Store>,
    pub nas: Arc<Owner>,
    pub ingest: Arc<weft_ingest::IngestRuntime>,
    pub plugins: Arc<weft_plugin_host::Host>,
    pub logging: Arc<weft_host_logging::Logging>,
    pub manager: Arc<Management>,
    pub mac: Arc<trove_host::TroveHost>,
}

impl Nodes {
    pub async fn open(path: &Path) -> Self {
        let url = std::env::var("TROVE_TEST_DATABASE_URL").unwrap();
        assert!(url.starts_with("postgres://") || url.starts_with("postgresql://"));
        Store::migrate(&url).await.unwrap();
        let db = Arc::new(Store::open_existing(&url).await.unwrap());
        let nas = Owner::open_existing(&url).await.unwrap();
        nas.attach_files(FileStore::open(path.join("nas-cas")).unwrap())
            .unwrap();
        let mut ms = ManagementStore::open(&db).await.unwrap();
        ms.attach_owner(&nas);
        let ingest_cfg = weft_ingest::Config {
            provider_capacity: Default::default(),
            lease_ms: 30_000,
            call_timeout: WAIT,
            max_staging_bytes: 8 * 1024 * 1024,
        };
        let ingest = Arc::new(
            weft_ingest::IngestRuntime::open(
                db.clone(),
                nas.files().unwrap(),
                path.join("staging"),
                ingest_cfg.clone(),
            )
            .await
            .unwrap(),
        );
        let plugins = Arc::new(weft_plugin_host::Host::new());
        let logging =
            Arc::new(weft_host_logging::Logging::open(path.join("logs"), "info").unwrap());
        let manager = Management::new(
            ms,
            db.clone(),
            ingest.clone(),
            plugins.clone(),
            None,
            logging.clone(),
        );
        let mac = trove_host::TroveHost::initialize(trove_host::Config {
            files: weft_file_host::Config {
                data_root: path.join("mac"),
                log_filter: "info".into(),
                ingest: ingest_cfg,
            },
            routes: None,
        })
        .await
        .unwrap();
        Self {
            db,
            nas,
            ingest,
            plugins,
            logging,
            manager,
            mac,
        }
    }
}
