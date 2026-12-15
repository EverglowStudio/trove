//! Resume actual committed compaction batches through the product's offline gates.
use super::*;
use weft_ingest::jobs::{
    CompletedJobReceipt, JobClaim, JobError, PublicationReceipt, SourceTarget,
};
use weft_storage::{
    items::ItemSpaceKey,
    sea_orm::sea_query::{ExprTrait, Table},
};

fn directory(id: &str, version: &str) -> SourceTarget {
    SourceTarget {
        public_metadata: Vec::new(),
        id: id.into(),
        name: id.into(),
        version: version.into(),
        size: None,
        directory: true,
    }
}

async fn publish_directory(
    store: &Store,
    jobs: &JobStore,
    claim: &JobClaim,
    key: &str,
) -> PublicationReceipt {
    jobs.pin_publication(claim, key).await.unwrap();
    jobs.prepare(claim, key, None).await.unwrap();
    weft_ingest::jobs::publish_job_target(store, claim, key)
        .await
        .unwrap()
}

async fn completed(
    store: &Store,
    request: &SubmitJob,
    version: &str,
    children: u32,
) -> (JobSnapshot, PublicationReceipt) {
    let jobs = JobStore::new(store);
    jobs.submit(request.clone()).await.unwrap();
    let claim = jobs
        .claim(
            &request.key,
            &request.target_node,
            "publication-fixture",
            60_000,
        )
        .await
        .unwrap();
    let target = jobs
        .record_root(&claim, directory(&request.source, version))
        .await
        .unwrap();
    let receipt = publish_directory(store, &jobs, &claim, &target.key).await;
    let children: Vec<_> = (0..children)
        .map(|index| directory(&format!("child-{index:03}"), version))
        .collect();
    jobs.record_page(
        &claim,
        &target.key,
        &[],
        weft_ingest::jobs::DiscoveryPage {
            targets: &children,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    for (index, child) in children.iter().enumerate() {
        let parent = publish_directory(store, &jobs, &claim, &child.key()).await;
        if index == 1 {
            // The first parent lives on the target. Only this second parent
            // creates an ingest placement that compaction deletes before targets.
            jobs.record_page(
                &claim,
                &child.key(),
                &[],
                weft_ingest::jobs::DiscoveryPage {
                    targets: &children[..1],
                    ..Default::default()
                },
            )
            .await
            .unwrap();
            let alias = weft_ingest::jobs::publish_job_placement(
                store,
                &claim,
                &parent.object.item_id,
                &children[0].key(),
            )
            .await
            .unwrap()
            .unwrap();
            assert!(alias.created);
            assert_eq!(alias.parent_item_id, parent.object.item_id);
        } else {
            jobs.record_page(&claim, &child.key(), &[], Default::default())
                .await
                .unwrap();
        }
    }
    (jobs.complete(&claim).await.unwrap(), receipt)
}

async fn row_count(store: &Store, table: &str) -> i64 {
    store
        .connection()
        .query_one(
            Query::select()
                .expr_as(Expr::val(1).count(), Alias::new("n"))
                .from(Alias::new(table)),
        )
        .await
        .unwrap()
        .unwrap()
        .try_get("", "n")
        .unwrap()
}

async fn quota(store: &Store) -> i32 {
    store
        .connection()
        .query_one(
            Query::select()
                .column(Alias::new("accepted"))
                .from(Alias::new("weft_ingest_quota")),
        )
        .await
        .unwrap()
        .unwrap()
        .try_get("", "accepted")
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn interrupted_compacting_recovers_original_receipt_then_check_and_run() {
    let fixture = Fixture::external();
    fixture.populated().await;
    let writer = File::open(fixture.instance.join("writer.lock")).unwrap();
    writer.try_lock().unwrap();
    let sources = fixture.source_guards();
    let host = File::open(fixture.data.join("library/host.lock")).unwrap();
    host.try_lock().unwrap();
    let store = super::store(&fixture).await;
    let request = SubmitJob {
        incremental: None,
        key: JobKey {
            namespace: "p22-compaction".into(),
            command_id: uuid::Uuid::now_v7().to_string(),
        },
        publication_scope: "p22-compaction".into(),
        target_node: store.identity().await.unwrap(),
        plugin_id: "unstarted-provider".into(),
        artifact: "fixture-no-process".into(),
        space: ItemSpaceKey {
            app_id: "trove".into(),
            workspace_id: "library".into(),
        },
        parent_item_id: None,
        source: "root".into(),
        expected_root: None,
        name: "root".into(),
        max_file_bytes: 1024,
    };
    let (original, proof) = completed(&store, &request, "v1", 128).await;
    assert_eq!(original.state, JobState::Completed);
    assert_eq!((original.targets, original.placements), (129, 1));
    let mut later = request.clone();
    later.key.command_id = uuid::Uuid::now_v7().to_string();
    let (retained, latest) = completed(&store, &later, "v2", 0).await;
    assert_eq!(latest.object.item_id, proof.object.item_id);
    assert_eq!(latest.object.revision, proof.object.revision + 1);
    let jobs = JobStore::new(&store);
    let root_key = original.root_target.as_ref().unwrap();
    assert_eq!(
        jobs.target(&request.key, root_key)
            .await
            .unwrap()
            .publication,
        Some(proof.clone())
    );
    let receipt = CompletedJobReceipt {
        candidate_checkpoint: original.candidate_checkpoint.clone(),
        confirmed_skips: original.confirmed_skips,
        skip_counts: original.skip_counts.clone(),
        key: request.key.clone(),
        request_digest: original.request_digest.clone(),
        root: proof.object.reference.clone(),
        root_item_id: proof.object.item_id.clone(),
        root_object_revision: proof.object.revision,
        targets: original.targets,
        placements: original.placements,
        published_files: original.published_files,
        published_bytes: original.published_bytes,
    };
    assert_eq!(quota(&store).await, 2);
    assert_eq!(row_count(&store, "weft_ingest_target").await, 130);
    assert_eq!(row_count(&store, "weft_ingest_placement").await, 1);
    let item_state = store.item_state(&request.space).await.unwrap();

    // The first real compact transaction commits its marker and placement
    // deletions. Its next target query fails; no header or proof is fabricated.
    store
        .connection()
        .execute(
            &Table::rename()
                .table(
                    Alias::new("weft_ingest_target"),
                    Alias::new("p22_interrupted_target"),
                )
                .to_owned(),
        )
        .await
        .unwrap();
    let interrupted = jobs.compact_completed(&request.key).await;
    store
        .connection()
        .execute(
            &Table::rename()
                .table(
                    Alias::new("p22_interrupted_target"),
                    Alias::new("weft_ingest_target"),
                )
                .to_owned(),
        )
        .await
        .unwrap();
    assert!(matches!(interrupted, Err(JobError::Database(_))));
    assert_eq!(
        jobs.query(&request.key).await.unwrap(),
        JobRecord::Compacting(receipt.clone())
    );
    assert_eq!(row_count(&store, "weft_ingest_placement").await, 0);
    assert_eq!(row_count(&store, "weft_ingest_target").await, 130);
    assert_eq!(quota(&store).await, 2);
    assert_eq!(
        jobs.target(&request.key, root_key)
            .await
            .unwrap()
            .publication,
        Some(proof.clone())
    );
    Store::check_offline(store.connection()).await.unwrap();
    assert!(
        trove_management::ManagementStore::check_offline(store.connection())
            .await
            .is_err()
    );
    trove_management::ManagementStore::check_recoverable(store.connection())
        .await
        .unwrap();
    drop(jobs);
    store.close().await.unwrap();
    drop((writer, sources, host));

    // The same real process helper rejects ordinary Check and Run without
    // writes, then checks the exact Recover response and a separate strict Check.
    process(&fixture, "pending");
    generation_case(&fixture, "readonly");
    generation_case(&fixture, "restart");

    let store = super::store(&fixture).await;
    let jobs = JobStore::new(&store);
    assert_eq!(
        jobs.query(&request.key).await.unwrap(),
        JobRecord::Compacted(receipt)
    );
    assert_eq!(
        jobs.query(&later.key).await.unwrap(),
        JobRecord::Full(Box::new(retained))
    );
    assert_eq!(
        jobs.list(&request.key.namespace, "", 128)
            .await
            .unwrap()
            .len(),
        2
    );
    assert_eq!(quota(&store).await, 1);
    assert_eq!(row_count(&store, "weft_ingest_target").await, 1);
    assert_eq!(row_count(&store, "weft_ingest_placement").await, 0);
    assert_eq!(row_count(&store, "weft_publication_object").await, 129);
    assert_eq!(row_count(&store, "weft_publication_placement").await, 129);
    assert_eq!(
        jobs.publication_object(&proof.object.reference)
            .await
            .unwrap(),
        Some(latest.object)
    );
    assert_eq!(store.item_state(&request.space).await.unwrap(), item_state);
    trove_management::ManagementStore::check_offline(store.connection())
        .await
        .unwrap();
    drop(jobs);
    store.close().await.unwrap();
}
