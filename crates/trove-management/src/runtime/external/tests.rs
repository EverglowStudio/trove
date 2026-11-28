//! The real Management owner drains an admitted database write after its observer drops.
use super::*;
use weft_core::{files::FileStore, managed_files::ManagedFiles};

#[tokio::test]
async fn close_drains_admitted_cancel_before_the_platform_pool_can_close() {
    let root = tempfile::tempdir().unwrap();
    let platform = Arc::new(
        Store::open(&format!(
            "sqlite:{}",
            root.path().join("owner.db").display()
        ))
        .await
        .unwrap(),
    );
    let store = ManagementStore::open(&platform).await.unwrap();
    let input = crate::external::tests::selected(&store).await;
    let files = Arc::new(ManagedFiles::new(
        FileStore::open(root.path().join("cas")).unwrap(),
    ));
    let ingest = Arc::new(
        IngestRuntime::open(
            platform.clone(),
            files.clone(),
            root.path().join("staging"),
            weft_ingest::Config {
                provider_capacity: Default::default(),
                lease_ms: 3000,
                call_timeout: Duration::from_secs(15),
                max_staging_bytes: 4 * 1024 * 1024,
            },
        )
        .await
        .unwrap(),
    );
    let host = Arc::new(Host::new());
    let logging = Arc::new(Logging::open(root.path().join("logs"), "info").unwrap());
    let management = Management::new(
        store.clone(),
        platform.clone(),
        ingest.clone(),
        host.clone(),
        None,
        logging.clone(),
    );
    let tx = store.begin().await.unwrap();
    ManagementStore::lock(&tx).await.unwrap();
    let command = CancelOperation {
        command_id: Uuid::now_v7(),
        operation_id: input.operation.id,
        expected_revision: 1,
    };
    let done = management
        .external_admit(
            command.command_id,
            Some(command.operation_id),
            digest(&command).unwrap(),
            Command::Cancel(command, Vec::new()),
        )
        .unwrap();
    drop(done);
    {
        let closing = management.close();
        tokio::pin!(closing);
        assert!(futures::poll!(&mut closing).is_pending());
        store::finish(tx, Ok(())).await.unwrap();
        tokio::time::timeout(Duration::from_secs(10), &mut closing)
            .await
            .unwrap()
            .unwrap();
    }
    let row = store.get_operation(input.operation.id).await.unwrap();
    assert_eq!(row.state, wire::ExternalState::Withdrawn);
    assert!(row.cancel_requested && row.locally_drained);
    assert!(management.get_operation(input.operation.id).await.is_err());
    host.close().await.unwrap();
    files.close().await.unwrap();
    logging.close().await.unwrap();
    drop(management);
    drop(store);
    drop(ingest);
    Arc::try_unwrap(platform)
        .ok()
        .unwrap()
        .close()
        .await
        .unwrap();
}
