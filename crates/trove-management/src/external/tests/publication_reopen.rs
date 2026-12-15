use super::*;
use crate::Error;
use entities::{command, operation};
use weft_core::files::FileStore;
use weft_ingest::jobs::{JobStore, SkipCounts, publish_job_target};
use weft_storage::items::ItemFile;

#[tokio::test]
async fn owner_reopens_publication_without_skip_counts() {
    let root = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", root.path().join("owner.db").display());
    reopen_publication(&url).await;
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires explicitly provisioned isolated TROVE_TEST_DATABASE_URL"]
async fn postgres_owner_reopens_publication_without_skip_counts() {
    let url = std::env::var("TROVE_TEST_DATABASE_URL").unwrap();
    assert!(url.starts_with("postgres:") || url.starts_with("postgresql:"));
    Store::migrate(&url).await.unwrap();
    reopen_publication(&url).await;
}

async fn reopen_publication(url: &str) {
    let platform = Store::open(url).await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    let (publish, _) = Box::pin(ready_publication(&store)).await;
    let digest = wire::digest_bytes(b"publish original");
    let mut plan = store
        .external_publication_plan(&publish, digest, None)
        .await
        .unwrap();
    let key = &plan.request.key;
    let jobs = JobStore::new(&platform);
    jobs.submit(plan.request.clone()).await.unwrap();
    let claim = jobs
        .claim(key, &store.node_id, "worker", 60_000)
        .await
        .unwrap();
    let target = jobs
        .record_root(&claim, plan.request.expected_root.clone().unwrap())
        .await
        .unwrap()
        .key;
    jobs.pin_publication(&claim, &target).await.unwrap();
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("media");
    std::fs::write(&path, b"data").unwrap();
    let cas = FileStore::open(root.path().join("cas")).unwrap();
    let manifest = cas.import_file(path).unwrap();
    let file = ItemFile {
        hash: manifest.hash,
        size: manifest.size,
        media_type: "application/octet-stream".into(),
    };
    let stage = format!("{}.part", id());
    jobs.start_staging(&claim, &target, &stage).await.unwrap();
    jobs.progress(&claim, &target, &stage, file.size)
        .await
        .unwrap();
    jobs.prepare(&claim, &target, Some(file.clone()))
        .await
        .unwrap();
    jobs.sealed(&claim, &target, &file.hash, file.size)
        .await
        .unwrap();
    publish_job_target(&platform, &claim, &target)
        .await
        .unwrap();
    jobs.complete(&claim).await.unwrap();
    plan.job = Some(jobs.query(key).await.unwrap());
    plan.proof = Some(jobs.target(key, &target).await.unwrap());
    store
        .external_publication_saved(publish.operation_id, &plan, false)
        .await
        .unwrap();
    plan.completed = Some(jobs.compact_completed(key).await.unwrap());
    let saved = store
        .external_publication_saved(publish.operation_id, &plan, true)
        .await
        .unwrap();

    let op = operation::Entity::find_by_id(publish.operation_id.to_string())
        .one(&store.connection)
        .await
        .unwrap()
        .unwrap();
    let cmd = command::Entity::find_by_id(publish.command_id.to_string())
        .one(&store.connection)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(op.publication, cmd.publication);
    let publication: serde_json::Value = decode(op.publication.as_deref().unwrap()).unwrap();
    let mut result: serde_json::Value =
        serde_json::from_slice(cmd.result.as_deref().unwrap()).unwrap();
    assert_eq!(result["publication"], publication);
    for job in [&publication["job"]["value"], &publication["completed"]] {
        assert_eq!(job["confirmed_skips"], 0);
        assert!(job.get("skip_counts").is_none());
    }
    drop((jobs, store));
    platform.close().await.unwrap();

    let platform = Store::open_existing(url).await.unwrap();
    let store = ManagementStore::open(&platform).await.unwrap();
    assert_eq!(store.recover_dispatches_on_owner_start().await.unwrap(), 0);
    check_offline(&store.connection).await.unwrap();
    assert_eq!(
        store
            .get_operation(publish.operation_id)
            .await
            .unwrap()
            .publication,
        Some(plan.clone())
    );
    assert_eq!(
        store
            .external_publication_plan(&publish, digest, None)
            .await
            .unwrap(),
        plan
    );
    assert_eq!(
        store.external_command(publish.command_id).await.unwrap(),
        saved
    );

    result["publication"]["completed"]["skip_counts"] =
        serde_json::to_value(SkipCounts::unknown(1)).unwrap();
    let mut update = cmd.into_active_model();
    update.result = Set(Some(serde_json::to_vec(&result).unwrap()));
    command::Entity::update(update)
        .exec(&store.connection)
        .await
        .unwrap();
    assert!(matches!(
        store.recover_dispatches_on_owner_start().await,
        Err(Error::Schema)
    ));
    drop(store);
    platform.close().await.unwrap();
}
