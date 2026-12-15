use super::*;
use trove_core::library::{
    Library,
    catalog::{ARTIFACT_FILE_RELATION, WORK_ARTIFACT_RELATION},
    views::{DirectoryKey, presets::DATE_TYPE_VIEW},
};
use trove_management::{
    api::{PublicationFile, TrashMember, TrashMemberRequest, TrashOrigin},
    recently_deleted::TrashScope,
};
use weft_core::{
    items::{ItemQuery, ItemQueryScope},
    service::Owner,
};
use weft_ingest::jobs::{FileDelivery, PublicationReceipt, SourceTarget};

async fn trash_original(manager: &Management, owner: &Arc<Owner>, receipt: &PublicationReceipt) {
    let library = Library::local(owner.clone(), SCOPE);
    let parent = async |child: &str, relation: &str| {
        let page = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Parents {
                        child: child.into(),
                        relation: relation.into(),
                    },
                    predicate: Default::default(),
                    order: vec![],
                },
                String::new(),
                2,
            )
            .await
            .unwrap();
        assert_eq!(page.entries.len(), 1);
        page.entries.into_iter().next().unwrap()
    };
    let file = receipt.object.file.as_ref().unwrap();
    let artifact = parent(&receipt.object.item_id, ARTIFACT_FILE_RELATION).await;
    let work = parent(&artifact.item.id, WORK_ARTIFACT_RELATION).await;
    let binding = artifact.edge.unwrap();
    manager
        .delete_member(
            &TrashScope::library_owner(SCOPE).unwrap(),
            TrashMemberRequest {
                workspace_id: SCOPE.into(),
                command_id: uuid::Uuid::now_v7().to_string(),
                member: Some(TrashMember {
                    work_id: work.item.id,
                    artifact_id: artifact.item.id,
                    binding_id: binding.id,
                    file_id: receipt.object.item_id.clone(),
                    file: Some(PublicationFile {
                        hash: file.hash.clone(),
                        size: file.size,
                        media_type: file.media_type.clone(),
                        ..Default::default()
                    })
                    .into(),
                    ..Default::default()
                })
                .into(),
                origin: Some(TrashOrigin {
                    view_version: 1,
                    name: binding.name,
                    parent_json: serde_json::to_vec(&DirectoryKey {
                        library: library.space(),
                        view: DATE_TYPE_VIEW.into(),
                        node: "media".into(),
                        groups: vec![],
                    })
                    .unwrap(),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
}

async fn assign(client: &PullClient, root: &str, targets: &[SourceTarget]) -> Assignment {
    let job = claim(client).await;
    let root = source(&entry(root, 0));
    client
        .record(&job.proof, &PullUpdate::Root(root.clone()))
        .await
        .unwrap();
    assert!(matches!(
        client.next(&job.proof).await.unwrap(),
        PullWork::Directory { .. }
    ));
    client
        .record(
            &job.proof,
            &PullUpdate::Page {
                directory: root.key(),
                cursor: vec![],
                next_cursor: vec![],
                targets: targets.to_vec(),
                checkpoints: vec![],
                confirmed_skips: 0,
                skip_counts: Default::default(),
                candidate_checkpoint: b"end".to_vec(),
            },
        )
        .await
        .unwrap();
    job
}

pub(super) async fn check(
    manager: &Management,
    owner: &Arc<Owner>,
    jobs: &JobStore,
    node: &str,
    client: &PullClient,
    previous: (&Assignment, &FileDelivery, &PublicationReceipt),
    cold: &ItemFile,
) {
    let (first, previous_file, receipt) = previous;
    let member = source(&entry("manual/part.bin", cold.size));
    let sub = ensure(manager, node, "in-flight").await;
    let job = assign(client, "in-flight", std::slice::from_ref(&member)).await;
    let PullWork::File {
        target,
        parent_item_id,
        name,
    } = client.next(&job.proof).await.unwrap()
    else {
        panic!("expected the in-flight target before deletion");
    };
    assert!(
        !client
            .record(&job.proof, &PullUpdate::Resolved(target.clone()))
            .await
            .unwrap()
    );
    let in_flight = job.file_delivery(&target, parent_item_id, name, cold.clone());
    trash_original(manager, owner, receipt).await;
    let cas = owner.files().unwrap();
    assert!(cas.ready_path(&cold.hash).await.is_err());
    assert!(
        client
            .deliver(&job.proof, &in_flight)
            .await
            .unwrap()
            .is_none()
    );
    assert!(cas.ready_path(&cold.hash).await.is_err());
    assert!(matches!(
        client.next(&job.proof).await.unwrap(),
        PullWork::Complete
    ));
    client.complete(&job.proof).await.unwrap();
    compacted(manager, jobs, sub).await;
    assert!(
        client
            .deliver(&job.proof, &in_flight)
            .await
            .unwrap()
            .is_none()
    );
    assert!(cas.ready_path(&cold.hash).await.is_err());

    let old = &previous_file.file;
    let manifest = weft_core::files::Manifest {
        hash: old.hash.clone(),
        size: old.size,
    };
    cas.try_release_exact(&manifest)
        .await
        .unwrap()
        .remove_exact()
        .unwrap();
    assert_eq!(
        client
            .deliver(&first.proof, previous_file)
            .await
            .unwrap()
            .as_ref(),
        Some(receipt)
    );
    assert!(
        cas.ready_path(&old.hash).await.is_err(),
        "replaying the old ACK rehydrated a deleted member"
    );

    let sub = ensure(manager, node, "next-increment").await;
    let sibling = source(&entry("next-increment/new", old.size));
    let job = assign(client, "next-increment", &[member, sibling.clone()]).await;
    let PullWork::File {
        target,
        parent_item_id,
        name,
    } = client.next(&job.proof).await.unwrap()
    else {
        panic!("expected the new sibling");
    };
    assert_eq!(target.id, sibling.id);
    assert!(
        !client
            .record(&job.proof, &PullUpdate::Resolved(target.clone()))
            .await
            .unwrap()
    );
    let published = job.file_delivery(&target, parent_item_id, name, old.clone());
    assert!(
        client
            .deliver(&job.proof, &published)
            .await
            .unwrap()
            .is_some()
    );
    assert!(matches!(
        client.next(&job.proof).await.unwrap(),
        PullWork::Complete
    ));
    client.complete(&job.proof).await.unwrap();
    let key = compacted(manager, jobs, sub).await;
    let JobRecord::Compacted(done) = jobs.query(&key).await.unwrap() else {
        unreachable!()
    };
    assert_eq!((done.confirmed_skips, done.published_files), (1, 1));
    assert_eq!(
        done.candidate_checkpoint.as_deref(),
        Some(b"end".as_slice())
    );
    assert!(cas.ready_path(&old.hash).await.is_ok());
}
