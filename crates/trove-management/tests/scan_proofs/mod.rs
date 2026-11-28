//! Real SQL/weft-ingest results enter the same proof validator used before head CAS.
use super::{check_saved, proof};
use crate::Error;
use uuid::Uuid;
use weft_ingest::jobs::{
    CompletedJobReceipt, JobKey, JobRecord, JobState, JobStore, PublicationEffect, SourceTarget,
    SubmitJob, TargetSnapshot,
};
use weft_storage::{
    Store,
    items::{ItemContentKind, ItemFile, ItemMutation, ItemSpaceKey},
    sea_orm::{
        ConnectionTrait,
        sea_query::{Alias, Expr, ExprTrait, Query},
    },
};

async fn request(store: &Store, file: Option<&ItemFile>) -> SubmitJob {
    let space = ItemSpaceKey {
        app_id: "trove".into(),
        workspace_id: Uuid::now_v7().to_string(),
    };
    let parent = store
        .item_mutate(
            &space,
            &Uuid::now_v7().to_string(),
            None,
            &[ItemMutation::Create {
                temp_id: "parent".into(),
                kind: ItemContentKind::Metadata,
                types: vec![weft_core::items::DIRECTORY_TYPE.into()],
                title: "Parent".into(),
                properties: Default::default(),
                file: None,
            }],
        )
        .await
        .unwrap();
    SubmitJob {
        incremental: None,
        key: JobKey {
            namespace: "trove".into(),
            command_id: Uuid::now_v7().to_string(),
        },
        publication_scope: Uuid::now_v7().to_string(),
        target_node: store.identity().await.unwrap(),
        plugin_id: "scan-contract".into(),
        artifact: "v1".into(),
        space,
        parent_item_id: Some(parent.created_items["parent"].clone()),
        source: "canonical-object".into(),
        expected_root: Some(SourceTarget {
            public_metadata: Vec::new(),
            id: "canonical-object".into(),
            name: "stable-name".into(),
            version: "source-v1".into(),
            size: file.map(|f| f.size),
            directory: file.is_none(),
        }),
        name: "stable-name".into(),
        max_file_bytes: 4096,
    }
}

async fn completed_target(
    store: &Store,
    request: &SubmitJob,
    file: Option<&ItemFile>,
) -> (CompletedJobReceipt, TargetSnapshot) {
    let jobs = JobStore::new(store);
    jobs.submit(request.clone()).await.unwrap();
    let claim = jobs
        .claim(&request.key, &request.target_node, "worker", 60_000)
        .await
        .unwrap();
    let target = jobs
        .record_root(&claim, request.expected_root.clone().unwrap())
        .await
        .unwrap();
    jobs.pin_publication(&claim, &target.key).await.unwrap();
    if let Some(file) = file {
        let stage = format!("{}.part", Uuid::now_v7());
        jobs.start_staging(&claim, &target.key, &stage)
            .await
            .unwrap();
        jobs.progress(&claim, &target.key, &stage, file.size)
            .await
            .unwrap();
    }
    jobs.prepare(&claim, &target.key, file.cloned())
        .await
        .unwrap();
    if let Some(file) = file {
        jobs.sealed(&claim, &target.key, &file.hash, file.size)
            .await
            .unwrap();
    }
    let published = weft_ingest::jobs::publish_job_target(store, &claim, &target.key)
        .await
        .unwrap();
    if file.is_none() {
        jobs.record_page(&claim, &target.key, &[], Default::default())
            .await
            .unwrap();
    }
    let completed = jobs.complete(&claim).await.unwrap();
    assert_eq!(completed.state, JobState::Completed);
    assert_eq!(completed.request, *request);
    assert_eq!(completed.request_digest, request.digest().unwrap());
    assert_eq!(completed.root_target.as_deref(), Some(target.key.as_str()));
    let target = jobs.target(&request.key, &target.key).await.unwrap();
    assert_eq!(target.publication.as_ref(), Some(&published));

    // Read the actual completed result before compaction; no receipt is invented.
    let result = store
        .connection()
        .query_one(
            Query::select()
                .column(Alias::new("result"))
                .from(Alias::new("weft_ingest_job"))
                .and_where(Expr::col(Alias::new("namespace")).eq(&request.key.namespace))
                .and_where(Expr::col(Alias::new("command_id")).eq(&request.key.command_id)),
        )
        .await
        .unwrap()
        .unwrap();
    let bytes: Vec<u8> = result.try_get("", "result").unwrap();
    let terminal: CompletedJobReceipt = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(terminal.key, request.key);
    assert_eq!(terminal.request_digest, request.digest().unwrap());
    assert_eq!(terminal.targets, completed.targets);
    assert_eq!(terminal.root, published.object.reference);
    assert_eq!(terminal.root_item_id, published.object.item_id);
    assert_eq!(terminal.root_object_revision, published.object.revision);
    (terminal, target)
}

async fn version_only_update(file: Option<ItemFile>) {
    let root = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", root.path().join("proof.db").display());
    let store = Store::open(&url).await.unwrap();
    JobStore::ensure_schema(store.connection()).await.unwrap();
    let first = request(&store, file.as_ref()).await;
    let (first_terminal, first_target) = completed_target(&store, &first, file.as_ref()).await;
    let first_publication = first_target.publication.as_ref().unwrap();
    assert_eq!(first_publication.effect, PublicationEffect::Created);
    assert_eq!(first_publication.object.revision, 1);
    assert_eq!(first_publication.object.file, file);
    assert!(first_publication.item_receipt.as_ref().unwrap().durable);
    assert!(first_publication.item_receipt.as_ref().unwrap().applied);
    assert!(first_target.edge_id.is_some());
    let first_proof = proof(&first, &first_terminal, &first_target).unwrap();
    check_saved(&first, &first_proof).unwrap();

    // Created still requires the original durable Item receipt.
    let mut missing_created_receipt = first_target.clone();
    missing_created_receipt
        .publication
        .as_mut()
        .unwrap()
        .item_receipt = None;
    assert!(matches!(
        proof(&first, &first_terminal, &missing_created_receipt),
        Err(Error::Evidence("publication effect has no Item receipt"))
    ));
    let mut invalid_receipt = first_target.clone();
    invalid_receipt
        .publication
        .as_mut()
        .unwrap()
        .item_receipt
        .as_mut()
        .unwrap()
        .durable = false;
    assert!(matches!(
        proof(&first, &first_terminal, &invalid_receipt),
        Err(Error::Evidence("Item receipt is not durable and applied"))
    ));

    let before_state = store.item_state(&first.space).await.unwrap();
    let before_item = store
        .item_get(&first.space, &first_publication.object.item_id)
        .await
        .unwrap();
    let before_children = store
        .item_children(&first.space, first.parent_item_id.as_deref(), "", 128)
        .await
        .unwrap();
    assert_eq!(before_children.entries.len(), 1);
    let mut second = first.clone();
    second.key.command_id = Uuid::now_v7().to_string();
    second.expected_root.as_mut().unwrap().version = "source-v2".into();
    assert_ne!(second.digest().unwrap(), first.digest().unwrap());
    let (second_terminal, second_target) = completed_target(&store, &second, file.as_ref()).await;
    let second_publication = second_target.publication.as_ref().unwrap();
    assert_eq!(second_publication.effect, PublicationEffect::Updated);
    assert!(second_publication.item_receipt.is_none());
    assert_eq!(second_publication.object.revision, 2);
    assert_eq!(second_publication.object.source_version, "source-v2");
    assert_eq!(second_publication.object.file, file);
    assert_eq!(
        second_publication.object.item_id,
        first_publication.object.item_id
    );
    assert_eq!(
        second_publication.object.reference,
        first_publication.object.reference
    );
    assert_eq!(second_target.key, first_target.key);
    assert_eq!(second_target.source.id, first_target.source.id);
    assert_eq!(second_target.parent_item_id, first_target.parent_item_id);
    assert_eq!(second_target.name, first_target.name);
    assert_eq!(second_target.edge_id, first_target.edge_id);
    assert_eq!(store.item_state(&first.space).await.unwrap(), before_state);
    assert_eq!(
        store
            .item_get(&first.space, &first_publication.object.item_id)
            .await
            .unwrap(),
        before_item
    );
    assert_eq!(
        store
            .item_children(&first.space, first.parent_item_id.as_deref(), "", 128)
            .await
            .unwrap(),
        before_children
    );

    // This is the R1 regression: a real Updated result with no Item mutation.
    let second_proof = proof(&second, &second_terminal, &second_target).unwrap();
    assert_eq!(second_proof.target, second_target);
    assert_eq!(second_proof.terminal, second_terminal);
    assert_eq!(second_proof.publication, *second_publication);
    assert_eq!(
        second_proof.projection.effect,
        crate::scan::protocol::PublicationEffect::Updated
    );
    assert!(second_proof.projection.item_receipt.is_none());
    assert_eq!(second_proof.projection.object_revision, 2);
    assert_eq!(second_proof.projection.source_version, "source-v2");
    check_saved(&second, &second_proof).unwrap();

    let mut wrong_request = second.clone();
    wrong_request.name = "other placement".into();
    assert!(proof(&wrong_request, &second_terminal, &second_target).is_err());
    assert!(proof(&first, &second_terminal, &second_target).is_err());
    let mut wrong_target = second_target.clone();
    wrong_target
        .publication
        .as_mut()
        .unwrap()
        .object
        .source_version = "source-v1".into();
    assert!(proof(&second, &second_terminal, &wrong_target).is_err());
    let mut wrong_revision = second_target.clone();
    wrong_revision.publication.as_mut().unwrap().object.revision = 0;
    assert!(proof(&second, &second_terminal, &wrong_revision).is_err());
    let mut wrong_reference = second_target.clone();
    wrong_reference
        .publication
        .as_mut()
        .unwrap()
        .object
        .reference
        .publication_scope = Uuid::now_v7().to_string();
    assert!(proof(&second, &second_terminal, &wrong_reference).is_err());
    if file.is_some() {
        let mut wrong_file = second_target.clone();
        wrong_file.publication.as_mut().unwrap().object.file = None;
        assert!(proof(&second, &second_terminal, &wrong_file).is_err());
    }

    let jobs = JobStore::new(&store);
    assert_eq!(
        jobs.target(&first.key, &first_target.key).await.unwrap(),
        first_target
    );
    assert_eq!(
        jobs.compact_completed(&first.key).await.unwrap(),
        first_terminal
    );
    assert_eq!(
        jobs.compact_completed(&second.key).await.unwrap(),
        second_terminal
    );
    check_saved(&first, &first_proof).unwrap();
    check_saved(&second, &second_proof).unwrap();
    assert_eq!(store.item_state(&first.space).await.unwrap(), before_state);
    drop(jobs);
    store.close().await.unwrap();

    let store = Store::open_existing(&url).await.unwrap();
    let jobs = JobStore::new(&store);
    assert_eq!(
        jobs.query(&first.key).await.unwrap(),
        JobRecord::Compacted(first_terminal)
    );
    assert_eq!(
        jobs.query(&second.key).await.unwrap(),
        JobRecord::Compacted(second_terminal)
    );
    assert_eq!(
        jobs.publication_object(&second_publication.object.reference)
            .await
            .unwrap(),
        Some(second_publication.object.clone())
    );
    check_saved(&first, &first_proof).unwrap();
    check_saved(&second, &second_proof).unwrap();
    drop(jobs);
    store.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_version_only_file_update_has_no_item_mutation_and_keeps_exact_proof() {
    let bytes = b"unchanged file bytes";
    version_only_update(Some(ItemFile {
        hash: blake3::hash(bytes).to_hex().to_string(),
        size: bytes.len() as u64,
        media_type: "application/octet-stream".into(),
    }))
    .await;
}

#[tokio::test]
async fn sqlite_version_only_folder_update_has_no_item_mutation_and_keeps_exact_proof() {
    version_only_update(None).await;
}
