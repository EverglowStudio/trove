use super::*;
use crate::recently_deleted::SUBSCRIBED_MEMBER_EXCLUSION;
use trove_core::library::{
    ItemQuery, ItemQueryScope, Library,
    catalog::projection::{PublicationMetadata, PublishedFile},
};
use weft_ingest::jobs::{
    DiscoveryPage, FileDelivery, IncrementalDiscovery, JobKey, JobState, SourceTarget, SubmitJob,
    deliver_with_exclusion, publish_job_placement, publish_job_target, publish_job_targets,
};
use weft_storage::items::DIRECTORY_RELATION;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn expired_source_positions_sqlite() {
    let root = tempfile::tempdir_in("/tmp").unwrap();
    let url = format!("sqlite:{}", root.path().join("library.sqlite").display());
    exercise(root.path(), &url, "sqlite").await;
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a fresh isolated PostgreSQL database URL file"]
async fn expired_source_positions_postgres() {
    let root = tempfile::tempdir_in("/tmp").unwrap();
    let url_file = std::env::var_os("TROVE_TEST_DATABASE_URL_FILE").unwrap();
    let url = fs::read_to_string(url_file).unwrap();
    exercise(root.path(), url.trim(), "postgres").await;
}

async fn exercise(root: &Path, url: &str, backend: &str) {
    let node = Node::open(root, url, true).await;
    let scope = TrashScope::library_owner(WORKSPACE).unwrap();
    Box::pin(verify_owned_positions(&node, root, &scope, backend)).await;
    node.close().await;
}

async fn verify_owned_positions(node: &Node, root: &Path, scope: &TrashScope, backend: &str) {
    let jobs = node.management.ingest.jobs();
    let library = Library::local(node.owner.clone(), WORKSPACE);
    library.catalog().initialize().await.unwrap();
    for (name, extra, compact, deferred) in [
        ("history.jpg", 1, false, false),
        ("compacted.jpg", 128, true, false),
        ("inflight.jpg", 2, false, true),
    ] {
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
        let bare_claim = jobs
            .claim(&request.key, &request.target_node, "fixture", 60_000)
            .await
            .unwrap();
        let claim = bare_claim
            .clone()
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
        let directories: Vec<_> = (0..extra)
            .map(|index| {
                let name = format!("source-{index:03}");
                SourceTarget {
                    id: name.clone(),
                    name,
                    version: "v1".into(),
                    size: None,
                    directory: true,
                    public_metadata: Vec::new(),
                }
            })
            .collect();
        let discovered = jobs
            .record_page(
                &claim,
                &folder.key,
                &[],
                DiscoveryPage {
                    targets: &directories,
                    next_cursor: b"media",
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        for directory in &discovered {
            jobs.pin_publication(&claim, &directory.key).await.unwrap();
            jobs.prepare(&claim, &directory.key, None).await.unwrap();
        }
        let keys: Vec<_> = discovered.iter().map(|row| row.key.as_str()).collect();
        publish_job_targets(&node.platform, &claim, &keys)
            .await
            .unwrap();
        let targets = jobs
            .record_page(
                &claim,
                &folder.key,
                b"media",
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
        for directory in &discovered {
            jobs.record_page(
                &claim,
                &directory.key,
                &[],
                DiscoveryPage {
                    targets: &[source(name)],
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        }
        if !deferred {
            // The first fixture also exercises an older unmarked secondary
            // alias owned by the same marked publication.
            let placement_claim = if compact { &claim } else { &bare_claim };
            while let Some(row) = jobs.next_placement(&request.key).await.unwrap() {
                assert!(
                    publish_job_placement(
                        &node.platform,
                        placement_claim,
                        &row.parent_item_id,
                        &row.target_key,
                    )
                    .await
                    .unwrap()
                    .is_some()
                );
            }
        }
        let file_id = published.object.item_id.clone();
        let metadata = PublicationMetadata::from_file(
            &request.plugin_id,
            &target.source.id,
            name,
            &file,
            None,
        );
        Box::pin(node.management.store.project_subscribed_member(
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
            "original",
            Some(&published.object.reference),
        ))
        .await
        .unwrap();
        jobs.mark_projected(&request.key, &target.key)
            .await
            .unwrap();
        if !deferred {
            let completed = jobs.complete(&claim).await.unwrap();
            assert_eq!(completed.confirmed_skips, u64::from(compact));
            Box::pin(weft_ingest::jobs::offline::check(
                node.platform.connection(),
                None,
            ))
            .await
            .unwrap();
            if compact {
                jobs.compact_completed(&request.key).await.unwrap();
            }
        }

        let original = parents(&library, &file_id, DIRECTORY_RELATION).await;
        assert_eq!(original.len(), if deferred { 1 } else { extra + 1 });
        assert!(
            original
                .iter()
                .any(|row| row.0 == folder_receipt.object.item_id)
        );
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
        let deleted = store
            .delete_member(&node.platform, scope, request.clone(), now_ms)
            .await
            .unwrap();
        assert!(
            parents(&library, &file_id, DIRECTORY_RELATION)
                .await
                .is_empty()
        );
        if deferred {
            let row = jobs
                .next_placement(&claim.snapshot().request.key)
                .await
                .unwrap()
                .unwrap();
            for _ in 0..2 {
                assert!(
                    publish_job_placement(
                        &node.platform,
                        &claim,
                        &row.parent_item_id,
                        &row.target_key,
                    )
                    .await
                    .unwrap()
                    .is_none()
                );
            }
            Box::pin(node.management.complete_subscription_pull(&proof))
                .await
                .unwrap();
            assert_eq!(
                jobs.query(&claim.snapshot().request.key)
                    .await
                    .unwrap()
                    .state(),
                JobState::Completed
            );
            Box::pin(weft_ingest::jobs::offline::check(
                node.platform.connection(),
                None,
            ))
            .await
            .unwrap();
            assert!(
                parents(&library, &file_id, DIRECTORY_RELATION)
                    .await
                    .is_empty()
            );
        }
        let restoration = RestoreMemberRequest {
            key: deleted.key,
            command_id: id(),
            ..Default::default()
        };
        let restored = store
            .restore_member(&node.platform, scope, restoration.clone(), || {
                Ok(deleted.trashed_at_ms + 1)
            })
            .await
            .unwrap();
        assert_eq!(
            parents(&library, &file_id, DIRECTORY_RELATION).await,
            original
        );
        assert_eq!(
            store
                .restore_member(&node.platform, scope, restoration, now_ms)
                .await
                .unwrap(),
            restored
        );
        assert_eq!(
            fs::read(named(node.cas.root(), "objects", &file.hash)).unwrap(),
            name.as_bytes()
        );
        request.command_id = id();
        let deletion = node
            .management
            .store
            .delete_member(&node.platform, scope, request, || {
                Ok(now_ms()? - RETENTION_MS)
            })
            .await
            .unwrap();
        assert!(
            parents(&library, &file_id, DIRECTORY_RELATION)
                .await
                .is_empty()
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
            Box::pin(super::replica::placements::verify_replica(
                node, root, scope, &path, &deletion, &file, &original,
            ))
            .await;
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
    println!("RECLAMATION_SOURCE backend={backend} owned_positions=2,129,1 deferred_replays=2");
}

async fn parents(library: &Library, child: &str, relation: &str) -> Vec<(String, String)> {
    let mut result = Vec::new();
    let mut cursor = String::new();
    loop {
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
                cursor,
                128,
            )
            .await
            .unwrap();
        result.extend(
            page.entries
                .into_iter()
                .map(|entry| (entry.item.id, entry.edge.unwrap().id)),
        );
        if !page.has_more {
            result.sort_unstable();
            return result;
        }
        cursor = page.through;
    }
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
