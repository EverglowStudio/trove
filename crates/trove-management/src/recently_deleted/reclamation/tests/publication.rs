use super::*;
use crate::recently_deleted::SUBSCRIBED_MEMBER_EXCLUSION;
use trove_core::library::{
    ItemQuery, ItemQueryScope, Library,
    catalog::projection::{PublicationMetadata, PublishedFile},
};
use weft_ingest::jobs::{
    DiscoveryPage, FileDelivery, IncrementalDiscovery, JobKey, SourceTarget, SubmitJob,
    deliver_with_exclusion, publish_job_target,
};
use weft_storage::items::DIRECTORY_RELATION;

pub(super) async fn exercise(node: &Node, root: &Path, scope: &TrashScope, backend: &str) {
    let jobs = node.management.ingest.jobs();
    let library = Library::local(node.owner.clone(), WORKSPACE);
    library.catalog().initialize().await.unwrap();
    for compact in [false, true] {
        let name = if compact {
            "compacted.jpg"
        } else {
            "history.jpg"
        };
        let path = root.join(name);
        fs::write(&path, name).unwrap();
        let manifest = node
            .owner
            .files()
            .unwrap()
            .import_file(&path)
            .await
            .unwrap();
        let file = ItemFile {
            hash: manifest.hash.clone(),
            size: manifest.size,
            media_type: "image/jpeg".into(),
        };
        let request = SubmitJob {
            key: JobKey {
                namespace: "trove".into(),
                command_id: id(),
            },
            publication_scope: name.into(),
            target_node: node.owner.identity().into(),
            plugin_id: "reclamation-fixture".into(),
            artifact: "v1".into(),
            space: scope.space(),
            parent_item_id: None,
            source: "source-root".into(),
            incremental: Some(IncrementalDiscovery::Initial),
            expected_root: None,
            name: name.into(),
            max_file_bytes: 1024,
        };
        jobs.submit(request.clone()).await.unwrap();
        let claim = jobs
            .claim(&request.key, &request.target_node, "fixture", 60_000)
            .await
            .unwrap()
            .with_target_exclusion(SUBSCRIBED_MEMBER_EXCLUSION);
        let folder = jobs
            .record_root(
                &claim,
                SourceTarget {
                    id: request.source.clone(),
                    name: request.name.clone(),
                    version: "v1".into(),
                    size: None,
                    directory: true,
                    public_metadata: vec![],
                },
            )
            .await
            .unwrap();
        jobs.pin_publication(&claim, &folder.key).await.unwrap();
        jobs.prepare(&claim, &folder.key, None).await.unwrap();
        let folder_receipt = publish_job_target(&node.platform, &claim, &folder.key)
            .await
            .unwrap();
        let source = |name: &str| SourceTarget {
            id: name.into(),
            name: name.into(),
            version: "v1".into(),
            size: Some(file.size),
            directory: false,
            public_metadata: Vec::new(),
        };
        let mut sources = vec![source(name)];
        if compact {
            sources.push(source("history.jpg"));
        }
        let targets = jobs
            .record_page(
                &claim,
                &folder.key,
                &[],
                DiscoveryPage {
                    targets: &sources,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let target = targets
            .iter()
            .find(|target| target.source.name == name)
            .unwrap();
        if compact {
            let excluded = targets
                .iter()
                .find(|target| target.source.name == "history.jpg")
                .unwrap();
            assert!(jobs.exclude_if_needed(&claim, excluded).await.unwrap());
        }
        let proof = claim.lease_proof();
        let delivery = FileDelivery {
            command_id: id(),
            publication_scope: request.publication_scope.clone(),
            target_key: target.key.clone(),
            source_version: target.source.version.clone(),
            parent_item_id: target.parent_item_id.clone(),
            name: name.into(),
            file: file.clone(),
        };
        let published = if compact {
            deliver_with_exclusion(
                &node.platform,
                &proof,
                &delivery,
                Some(SUBSCRIBED_MEMBER_EXCLUSION),
            )
            .await
            .unwrap()
            .unwrap()
        } else {
            let stage = format!("{}.part", id());
            jobs.pin_publication(&claim, &target.key).await.unwrap();
            jobs.start_staging(&claim, &target.key, &stage)
                .await
                .unwrap();
            jobs.progress(&claim, &target.key, &stage, file.size)
                .await
                .unwrap();
            jobs.prepare(&claim, &target.key, Some(file.clone()))
                .await
                .unwrap();
            jobs.sealed(&claim, &target.key, &file.hash, file.size)
                .await
                .unwrap();
            publish_job_target(&node.platform, &claim, &target.key)
                .await
                .unwrap()
        };
        let file_id = published.object.item_id.clone();
        let metadata = PublicationMetadata::from_file(
            &request.plugin_id,
            &target.source.id,
            name,
            &file,
            None,
        );
        node.management
            .store
            .project_subscribed_member(
                &node.platform,
                &library,
                &request.plugin_id,
                PublishedFile {
                    item_id: &file_id,
                    file: Some(&file),
                    first_published_at_ms: published.first_published_at_ms,
                    ..Default::default()
                },
                &metadata,
            )
            .await
            .unwrap();
        jobs.mark_projected(&request.key, &target.key)
            .await
            .unwrap();
        let completed = jobs.complete(&claim).await.unwrap();
        assert_eq!(completed.confirmed_skips, u64::from(compact));
        if compact {
            jobs.compact_completed(&request.key).await.unwrap();
        }

        let source_parent = parent(&library, &file_id, DIRECTORY_RELATION)
            .await
            .unwrap();
        assert_eq!(source_parent.0, folder_receipt.object.item_id);
        let (artifact_id, binding_id) = parent(&library, &file_id, ARTIFACT_FILE_RELATION)
            .await
            .unwrap();
        let (work_id, _) = parent(&library, &artifact_id, WORK_ARTIFACT_RELATION)
            .await
            .unwrap();
        let mut request = TrashMemberRequest {
            workspace_id: WORKSPACE.into(),
            command_id: id(),
            member: Some(TrashMember {
                work_id,
                artifact_id,
                binding_id,
                file_id: file_id.clone(),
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
                name: name.into(),
                parent_json: serde_json::to_vec(&DirectoryKey {
                    library: scope.space(),
                    view: DATE_TYPE_VIEW.into(),
                    node: "fixture".into(),
                    groups: Vec::new(),
                })
                .unwrap(),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        };
        let store = &node.management.store;
        if !compact {
            let deleted = store
                .delete_member(&node.platform, scope, request.clone(), now_ms)
                .await
                .unwrap();
            assert!(
                parent(&library, &file_id, DIRECTORY_RELATION)
                    .await
                    .is_none()
            );
            store
                .restore_member(
                    &node.platform,
                    scope,
                    RestoreMemberRequest {
                        key: deleted.key,
                        command_id: id(),
                        ..Default::default()
                    },
                    now_ms,
                )
                .await
                .unwrap();
            assert_eq!(
                parent(&library, &file_id, DIRECTORY_RELATION).await,
                Some(source_parent)
            );
            request.command_id = id();
        }
        let deletion = node
            .management
            .store
            .delete_member(&node.platform, scope, request, || {
                Ok(now_ms()? - RETENTION_MS)
            })
            .await
            .unwrap();
        assert!(
            parent(&library, &file_id, DIRECTORY_RELATION)
                .await
                .is_none()
        );
        let run_id = node.trigger().await;
        let run = node
            .wait_for(run_id, |run| run.state == RunState::Succeeded)
            .await;
        let receipt = node.receipt(&deletion).await;
        assert_eq!(receipt.state, ReclamationState::Released, "{receipt:?}");
        assert_eq!(run.steps[0].bytes, file.size);
        assert_eq!(receipt.logical_bytes(), file.size);
        assert!(!named(node.cas.root(), "objects", &file.hash).exists());
        assert!(!named(node.cas.root(), "manifests", &file.hash).exists());
        assert_eq!(
            node.owner
                .item_file_state(scope.space(), file_id)
                .await
                .unwrap()
                .status,
            LocalFileStatus::Missing
        );
        assert_eq!(
            jobs.publication_object(&published.object.reference)
                .await
                .unwrap(),
            Some(published.object.clone())
        );
        if compact {
            assert_eq!(
                deliver_with_exclusion(
                    &node.platform,
                    &proof,
                    &delivery,
                    Some(SUBSCRIBED_MEMBER_EXCLUSION)
                )
                .await
                .unwrap(),
                Some(published)
            );
            assert!(!named(node.cas.root(), "objects", &file.hash).exists());
        }
    }
    println!("RECLAMATION_SOURCE backend={backend} full_and_compacted=2");
}

async fn parent(library: &Library, child: &str, relation: &str) -> Option<(String, String)> {
    let page = library
        .query(
            ItemQuery {
                scope: ItemQueryScope::Parents {
                    child: child.into(),
                    relation: relation.into(),
                },
                predicate: Default::default(),
                order: Vec::new(),
            },
            String::new(),
            2,
        )
        .await
        .unwrap();
    match page.entries.as_slice() {
        [] => None,
        [entry] => Some((
            entry.item.id.clone(),
            entry.edge.as_ref().unwrap().id.clone(),
        )),
        _ => panic!("at most one {relation} parent"),
    }
}
