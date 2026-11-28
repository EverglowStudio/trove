#![cfg(all(unix, feature = "nas"))]
//! Separate isolated PG transaction/real receive contract; never a SQL-injected Retained.
#[allow(dead_code)]
mod placement_support;
#[allow(dead_code)]
mod retention_support;
use placement_support::{Harness, WAIT};
use retention_support::{Lan, TOKEN, content, wait_metadata};
use std::sync::Arc;
use trove_host::execution_placement::replication::{RetentionAccess, RetentionReceiver};
use trove_management::{
    Management, ManagementStore,
    placement::{Processing, retention::*},
};
use weft_core::{files::FileStore, service::Owner};
use weft_storage::Store;

#[test]
#[ignore = "SDK fixture child process, invoked only by the real Host"]
fn placement_fixture() {
    placement_support::serve();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue only; fresh isolated TROVE_TEST_DATABASE_URL required"]
async fn isolated_pg_receive_commits_real_bytes_and_serializes_same_intent_across_pools() {
    let url = std::env::var("TROVE_TEST_DATABASE_URL")
        .expect("explicit fresh isolated PostgreSQL database required");
    assert!(url.starts_with("postgres:") || url.starts_with("postgresql:"));
    Store::migrate(&url).await.unwrap();
    let root = tempfile::tempdir_in("/tmp").unwrap();
    let platform = Arc::new(Store::open_existing(&url).await.unwrap());
    let owner = Owner::open_existing(&url).await.unwrap();
    assert_eq!(owner.identity(), platform.identity().await.unwrap());
    let cas = root.path().join("cas");
    let store = tokio::task::spawn_blocking(move || FileStore::open(cas))
        .await
        .unwrap()
        .unwrap();
    owner.attach_files(store).unwrap();
    let files = owner.files().unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    let ingest = Arc::new(
        weft_ingest::IngestRuntime::open(
            platform.clone(),
            files.clone(),
            root.path().join("staging"),
            weft_ingest::Config {
                provider_capacity: Default::default(),
                lease_ms: 3000,
                call_timeout: WAIT,
                max_staging_bytes: 16 * 1024 * 1024,
            },
        )
        .await
        .unwrap(),
    );
    let plugins = Arc::new(weft_plugin_host::Host::new());
    let logging =
        Arc::new(weft_host_logging::Logging::open(root.path().join("logs"), "warn").unwrap());
    let management = Management::new(
        store,
        platform.clone(),
        ingest,
        plugins.clone(),
        None,
        logging.clone(),
    );

    let e = Harness::open(&content()).await;
    let mut intent = e.intent("pg-fixed", Processing::Original).await;
    intent.save_node_ids = vec![owner.identity().into()];
    let control = e.host.execution_placement().unwrap();
    control.submit(intent.clone()).await.unwrap();
    control
        .run(&intent.key, placement_support::start(&intent.key))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    let artifact = control
        .snapshot(&intent.key)
        .await
        .unwrap()
        .artifact()
        .unwrap()
        .clone();
    let request = RetentionRequest {
        space_epoch: e
            .host
            .files()
            .owner()
            .item_state(artifact.output.space().clone())
            .await
            .unwrap()
            .epoch,
        artifact,
        save_node_ids: intent.save_node_ids,
        target_node_id: owner.identity().into(),
    };
    let lan = Lan::start(&e.host, false).await;
    lan.pair(&owner, TOKEN).await;
    wait_metadata(&owner, &request).await;
    let access = RetentionAccess {
        execution_node_id: e.host.files().owner().identity().into(),
        space: request.artifact.output.space().clone(),
        reverse_pairing_id: Some("execution".into()),
    };
    let receiver =
        RetentionReceiver::new(management.clone(), owner.clone(), access.clone()).unwrap();
    let retained = receiver
        .start(request.clone())
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    retained.current_receipt().unwrap();
    assert_eq!(
        std::fs::read(
            files
                .ready_path(&request.artifact.output.file.hash)
                .await
                .unwrap()
        )
        .unwrap(),
        content()
    );
    let other_platform = Store::open_existing(&url).await.unwrap();
    let other = ManagementStore::open(&other_platform).await.unwrap();
    let (a, b) = tokio::join!(
        management.store.ensure_retention_intent(request.clone()),
        other.ensure_retention_intent(request.clone())
    );
    assert_eq!(a.unwrap(), retained);
    assert_eq!(b.unwrap(), retained);
    assert!(
        other
            .ensure_retention_intent(retention_support::changed(request.clone()))
            .await
            .is_err()
    );
    assert_eq!(other.retention(&request.key()).await.unwrap(), retained);
    drop(other);
    other_platform.close().await.unwrap();
    let next = receiver
        .start(request.clone())
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert!(next.revision > retained.revision);
    assert_eq!(next.request, retained.request);
    management.close().await.unwrap();
    drop(receiver);
    drop(management);
    plugins.close().await.unwrap();
    owner.close().await.unwrap();
    Arc::try_unwrap(platform)
        .ok()
        .expect("platform users drained")
        .close()
        .await
        .unwrap();
    logging.close().await.unwrap();

    // Strict reopen on the same PG data is history only, then actual source read
    // remains accessible; no synthetic SQL Ready or Retained was inserted.
    let reopened = Store::open_existing(&url).await.unwrap();
    let history = ManagementStore::open(&reopened).await.unwrap();
    assert_eq!(history.retention(&request.key()).await.unwrap(), next);
    drop(history);
    reopened.close().await.unwrap();
    assert_eq!(e.count("read"), 1);
    lan.close().await;
    e.host.close().await.unwrap();
}
