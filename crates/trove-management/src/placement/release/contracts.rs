//! Source-only contracts. Synthetic projection rows test classification, never
//! stand in for a publication, fresh network Ensure, or deletion permission.
use super::obligations;
use super::*;
use crate::placement::*;
use weft_ingest::jobs::{
    CompletedJobReceipt, JobFileObligations, JobKey, JobRecord, JobSnapshot, JobState,
    JobTargetFileObligation, JobTargetFileRole, PublicationEffect, PublicationFileObligation,
    PublicationObject, PublicationReceipt, PublicationRef, PublishIntent, SourceTarget, SubmitJob,
    TargetSnapshot,
};
use weft_storage::items::*;

fn id() -> String {
    uuid::Uuid::now_v7().to_string()
}

fn placement() -> PlacementSnapshot {
    let target = SourceTarget {
        public_metadata: Vec::new(),
        id: "fixture-file".into(),
        name: "file.bin".into(),
        version: "v1".into(),
        size: Some(32),
        directory: false,
    };
    let key = PlacementKey {
        execution_node_id: "execution".into(),
        job: JobKey {
            namespace: "trove".into(),
            command_id: id(),
        },
    };
    let intent = PlacementIntent {
        key: key.clone(),
        source_id: id(),
        expected_source_revision: 1,
        artifact: "fixture-v1".into(),
        max_file_bytes: 1024,
        expected_root: target.clone(),
        save_node_ids: vec!["save-a".into(), "save-b".into()],
        processing: Processing::Original,
    }
    .canonical()
    .unwrap();
    let publication = SubmitJob {
        incremental: None,
        key: key.job.clone(),
        publication_scope: "fixture".into(),
        target_node: "execution".into(),
        plugin_id: "fixture".into(),
        artifact: "fixture-v1".into(),
        space: ItemSpaceKey {
            app_id: "trove".into(),
            workspace_id: "fixture".into(),
        },
        parent_item_id: None,
        source: "fixture-file".into(),
        expected_root: Some(target.clone()),
        name: "file.bin".into(),
        max_file_bytes: 1024,
    };
    let file = PublishedFile {
        publication: publication.clone(),
        target_key: target.key(),
        target,
        item_id: id(),
        file: ItemFile {
            hash: blake3::hash(&[7; 32]).to_hex().to_string(),
            size: 32,
            media_type: "application/octet-stream".into(),
        },
        required_applied: vec![ItemPeerVersion {
            peer_id: 1,
            counter: 1,
        }],
    };
    PlacementSnapshot {
        placement_digest: intent.digest().unwrap(),
        p12_digest: publication.digest().unwrap(),
        saves: intent
            .save_node_ids
            .iter()
            .cloned()
            .map(SaveTargetState::pending)
            .collect(),
        processing: ProcessingState::Fixed {
            artifact: Box::new(FixedArtifact {
                key,
                original: file.clone(),
                output: file,
                remux: None,
            }),
        },
        intent,
        release: ReleaseState::Pending,
    }
}

#[test]
fn space_version_publication_and_retention_check_schema_writers() {
    let mut record = records(&placement(), &id()).remove(0);
    let mut file = record.request.artifact.output.clone();
    let receipt = record.retained.as_mut().unwrap();
    let mixed: ItemVersion = (1..=1024)
        .chain([1 << 63])
        .map(|peer_id| ItemPeerVersion {
            peer_id,
            counter: 1,
        })
        .collect();
    file.required_applied = mixed.clone();
    file.validate().unwrap();
    receipt.applied = mixed;
    receipt.validate(&record.request).unwrap();

    for invalid in [
        vec![],
        vec![
            ItemPeerVersion {
                peer_id: 1,
                counter: 1,
            },
            ItemPeerVersion {
                peer_id: 1 << 63,
                counter: 2,
            },
        ],
    ] {
        file.required_applied = invalid.clone();
        receipt.applied = invalid;
        assert!(file.validate().is_err());
        assert!(receipt.validate(&record.request).is_err());
    }
}

fn records(placement: &PlacementSnapshot, epoch: &str) -> Vec<RetentionRecord> {
    let artifact = placement.artifact().unwrap();
    placement
        .intent
        .save_node_ids
        .iter()
        .map(|node| {
            let request = RetentionRequest {
                artifact: artifact.clone(),
                save_node_ids: placement.intent.save_node_ids.clone(),
                target_node_id: node.clone(),
                space_epoch: epoch.into(),
            };
            let digest = request.digest().unwrap();
            let retained = RetentionReceipt {
                key: request.key(),
                request_digest: digest.clone(),
                retained_revision: 2,
                item_id: artifact.output.item_id.clone(),
                file: artifact.output.file.clone(),
                space_epoch: epoch.into(),
                applied: artifact.output.required_applied.clone(),
            };
            RetentionRecord {
                request,
                request_digest: digest,
                revision: 2,
                phase: RetentionPhase::Retained,
                retained: Some(retained),
                first_error: None,
            }
        })
        .collect()
}

#[test]
fn every_current_receipt_is_required_and_journal_does_not_clear_first_failure() {
    let mut placement = placement();
    let epoch = id();
    let good = records(&placement, &epoch);
    let mut old = good.clone();
    old[1].revision += 1;
    old[1].phase = RetentionPhase::Failed;
    old[1].first_error = Some(RetentionFailure::Storage);
    assert!(ReleaseRecord::from_ensures(&placement, epoch.clone(), old).is_err());
    assert!(ReleaseRecord::from_ensures(&placement, epoch.clone(), good[..1].to_vec()).is_err());
    let mut record = ReleaseRecord::from_ensures(&placement, epoch.clone(), good.clone()).unwrap();
    record.refuse(Refusal::Busy);
    placement.release = ReleaseState::Prepared(Box::new(record));
    let next = ReleaseRecord::from_ensures(&placement, epoch, good).unwrap();
    assert_eq!(next.first_error, Some(Refusal::Busy));
    assert_eq!(next.last_refusal, None);
    placement.release = ReleaseState::Released(Box::new(next));
    let encoded = serde_json::to_vec(&placement).unwrap();
    let decoded: PlacementSnapshot = serde_json::from_slice(&encoded).unwrap();
    assert_eq!(decoded, placement);
    validate(&decoded).unwrap();
}

#[test]
fn selected_other_space_and_tombstones_are_not_self_exemptions() {
    let p = placement();
    let file = &p.artifact().unwrap().output;
    let item = Item {
        summary: ItemSummary {
            id: file.item_id.clone(),
            kind: ItemContentKind::File,
            types: Vec::new(),
            title: "fixture".into(),
            file: Some(file.file.clone()),
            alive: true,
        },
        properties: Default::default(),
        body_ref: None,
    };
    let local = LocalFileState {
        item_id: file.item_id.clone(),
        hash: file.file.hash.clone(),
        source_pairing_id: None,
        selected: false,
        status: LocalFileStatus::Ready,
        verified_bytes: 32,
    };
    let set = ItemFileObligations {
        hash: file.file.hash.clone(),
        items: vec![ItemHashReference {
            space: file.space().clone(),
            item: item.clone(),
        }],
        local: vec![LocalHashReference {
            space: file.space().clone(),
            local,
            current: Some(item.clone()),
        }],
    };
    assert_eq!(obligations::check_items(file, &set), Ok(()));
    let mut changed = set.clone();
    changed.local[0].local.selected = true;
    assert_eq!(
        obligations::check_items(file, &changed),
        Err(Refusal::Selected)
    );
    let mut changed = set.clone();
    changed.items[0].space.workspace_id = "other".into();
    assert_eq!(
        obligations::check_items(file, &changed),
        Err(Refusal::SharedReference)
    );
    let mut changed = set.clone();
    let mut tombstone = item;
    tombstone.summary.id = id();
    tombstone.summary.alive = false;
    changed.items.push(ItemHashReference {
        space: file.space().clone(),
        item: tombstone,
    });
    assert_eq!(
        obligations::check_items(file, &changed),
        Err(Refusal::SharedReference)
    );
    let mut changed = set;
    changed.local[0].current = None;
    assert_eq!(
        obligations::check_items(file, &changed),
        Err(Refusal::SharedReference)
    );
}

#[test]
fn only_exact_binding_role_is_exempt_and_capacity_never_truncates() {
    let p = placement();
    let row = PlacementFileObligation {
        key: p.intent.key.clone(),
        placement_digest: p.placement_digest.clone(),
        role: PlacementFileRole::Output,
        file: p.artifact().unwrap().output.clone(),
    };
    assert_eq!(
        obligations::check_bindings(&p, row.role, std::slice::from_ref(&row)),
        Ok(())
    );
    let mut another = row.clone();
    another.key.job.command_id = id();
    assert_eq!(
        obligations::check_bindings(&p, row.role, &[row.clone(), another]),
        Err(Refusal::SharedReference)
    );
    let mut another = row.clone();
    another.file.item_id = id();
    assert_eq!(
        obligations::check_bindings(&p, row.role, &[another]),
        Err(Refusal::SharedReference)
    );
    assert_eq!(
        obligations::check_bindings(&p, row.role, &vec![row.clone(); 129]),
        Err(Refusal::Capacity)
    );
    let mut derived = p;
    let ProcessingState::Fixed { artifact } = &mut derived.processing else {
        unreachable!()
    };
    artifact.original.item_id = id();
    let original = PlacementFileObligation {
        role: PlacementFileRole::Original,
        file: artifact.original.clone(),
        ..row
    };
    assert_eq!(
        obligations::check_bindings(&derived, original.role, &[original]),
        Err(Refusal::SharedReference)
    );
}

#[tokio::test]
async fn original_owned_join_retains_actual_temp_cas_guard_after_observer_drop() {
    use weft_core::files::{FileError, FileStore};
    let root = tempfile::tempdir().unwrap();
    let path = root.path().to_owned();
    let (files, manifest, file_use, logs) = tokio::task::spawn_blocking(move || {
        let files = FileStore::open(path.join("cas")).unwrap();
        let source = path.join("source");
        std::fs::write(&source, b"owned-release-source-contract").unwrap();
        let manifest = files.import_file(source).unwrap();
        let file_use = files.acquire_use().unwrap();
        let logs = weft_host_logging::Logging::open(path.join("logs"), "off").unwrap();
        (files, manifest, file_use, logs)
    })
    .await
    .unwrap();
    let entered = CancellationToken::new();
    let finish = CancellationToken::new();
    let (started, end) = (entered.clone(), finish.clone());
    let retained = crate::runtime::owned(
        async move {
            let _file_use = file_use;
            started.cancel();
            end.cancelled().await;
            Ok(())
        },
        "release_guard_contract",
        &logs,
        Default::default(),
    );
    let observer = retained.clone();
    drop(observer);
    tokio::time::timeout(std::time::Duration::from_secs(30), entered.cancelled())
        .await
        .unwrap();
    let (check, expected) = (files.clone(), manifest.clone());
    tokio::task::spawn_blocking(move || {
        assert!(matches!(
            check.try_release_exact(&expected),
            Err(FileError::Busy)
        ));
    })
    .await
    .unwrap();
    finish.cancel();
    tokio::time::timeout(std::time::Duration::from_secs(30), retained)
        .await
        .unwrap()
        .unwrap();
    tokio::task::spawn_blocking(move || {
        let guard = files.try_release_exact(&manifest).unwrap();
        assert_eq!(guard.manifest(), &manifest);
        drop(guard);
        assert!(files.ready_path(&manifest.hash).is_ok());
    })
    .await
    .unwrap();
    logs.close().await.unwrap();
}

#[test]
fn completed_source_is_not_a_blanket_exemption_for_other_jobs_or_unresolved_work() {
    let p = placement();
    let file = &p.artifact().unwrap().output;
    let object = PublicationObject {
        reference: PublicationRef {
            namespace: file.publication.key.namespace.clone(),
            publication_scope: file.publication.publication_scope.clone(),
            target_key: file.target_key.clone(),
        },
        revision: 1,
        item_id: file.item_id.clone(),
        source_version: file.target.version.clone(),
        kind: ItemContentKind::File,
        file: Some(file.file.clone()),
    };
    let job = JobSnapshot {
        candidate_checkpoint: None,
        confirmed_skips: 0,
        skip_counts: Default::default(),
        request: file.publication.clone(),
        request_digest: file.publication.digest().unwrap(),
        state: JobState::Completed,
        paused_by_user: false,
        attempt: 1,
        worker_id: None,
        lease_until_ms: None,
        revision: 2,
        root_target: Some(file.target_key.clone()),
        targets: 1,
        placements: 0,
        published_files: 1,
        published_bytes: file.file.size,
        failure: None,
    };
    let completed = CompletedJobReceipt {
        candidate_checkpoint: None,
        confirmed_skips: 0,
        skip_counts: Default::default(),
        key: file.publication.key.clone(),
        request_digest: job.request_digest.clone(),
        root: object.reference.clone(),
        root_item_id: file.item_id.clone(),
        root_object_revision: 1,
        targets: 1,
        placements: 0,
        published_files: 1,
        published_bytes: file.file.size,
    };
    let row = JobTargetFileObligation {
        job: JobRecord::Full(Box::new(job.clone())),
        target: TargetSnapshot {
            excluded: false,
            projected: false,
            failure: None,
            checkpoint_before: None,
            key: file.target_key.clone(),
            source: file.target.clone(),
            parent_item_id: None,
            name: file.target.name.clone(),
            cursor: vec![],
            enumerated: true,
            item_id: Some(file.item_id.clone()),
            edge_id: None,
            stage_name: None,
            staged_bytes: 32,
            high_water_bytes: 32,
            intent: Some(PublishIntent {
                reused_from: None,
                file: Some(file.file.clone()),
                digest: "b".repeat(64),
            }),
            sealed: true,
            publication: Some(PublicationReceipt {
                first_published_at_ms: None,
                replaced_at_ms: None,
                object: object.clone(),
                effect: PublicationEffect::Created,
                item_receipt: None,
            }),
        },
        publication_scope: file.publication.publication_scope.clone(),
        target_node: file.publication.target_node.clone(),
        plugin_id: file.publication.plugin_id.clone(),
        space: file.space().clone(),
        role: JobTargetFileRole::CompletedSource,
        completion: Some(completed),
    };
    let set = JobFileObligations {
        hash: file.file.hash.clone(),
        targets: vec![row.clone()],
        unresolved_jobs: vec![],
        publications: vec![PublicationFileObligation {
            object,
            space: file.space().clone(),
            target_node: file.publication.target_node.clone(),
            plugin_id: file.publication.plugin_id.clone(),
        }],
    };
    assert_eq!(obligations::check_jobs(file, &set), Ok(()));
    let mut other = set.clone();
    let mut other_job = job.clone();
    other_job.request.key.command_id = id();
    other.targets[0].job = JobRecord::Full(Box::new(other_job));
    assert_eq!(
        obligations::check_jobs(file, &other),
        Err(Refusal::SharedReference)
    );
    let mut other = set.clone();
    other.targets[0].role = JobTargetFileRole::RetainedWork;
    assert_eq!(
        obligations::check_jobs(file, &other),
        Err(Refusal::RecoveryObligation)
    );
    let mut other = set.clone();
    other.publications[0].object.revision += 1;
    assert_eq!(
        obligations::check_jobs(file, &other),
        Err(Refusal::SharedReference)
    );
    let mut other = set.clone();
    other.unresolved_jobs.push(JobRecord::Full(Box::new(job)));
    assert_eq!(
        obligations::check_jobs(file, &other),
        Err(Refusal::RecoveryObligation)
    );
    let mut other = set;
    other.targets = vec![row; 129];
    assert_eq!(
        obligations::check_jobs(file, &other),
        Err(Refusal::Capacity)
    );
}

/// Actual SQLite reopen and projected lookup. Seeded envelopes are exclusively
/// projection fixtures; they are never passed to a release worker as permission.
#[tokio::test]
async fn prepared_lookup_is_complete_or_capacity_and_survives_actual_reopen() {
    use crate::store::{self, binding_projection, entities::binding};
    use sea_orm::{EntityTrait, Set};
    let root = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", root.path().join("release.db").display());
    let platform = Store::open(&url).await.unwrap();
    let management = ManagementStore::open(&platform).await.unwrap();
    let path = root.path().join("cas");
    let file_use = tokio::task::spawn_blocking(move || {
        weft_core::files::FileStore::open(path)
            .unwrap()
            .acquire_use()
            .unwrap()
    })
    .await
    .unwrap();
    assert!(
        management
            .prepared_releases(128, &file_use)
            .await
            .unwrap()
            .is_empty()
    );
    let mut expected = Vec::new();
    for _ in 0..2 {
        let mut p = placement();
        p.intent.key.execution_node_id = management.node_id.clone();
        let ProcessingState::Fixed { artifact } = &mut p.processing else {
            unreachable!()
        };
        artifact.key = p.intent.key.clone();
        artifact.original.publication.target_node = management.node_id.clone();
        artifact.output.publication.target_node = management.node_id.clone();
        p.placement_digest = p.intent.digest().unwrap();
        p.p12_digest = artifact.original.publication.digest().unwrap();
        let epoch = id();
        p.release = ReleaseState::Prepared(Box::new(
            ReleaseRecord::from_ensures(&p, epoch.clone(), records(&p, &epoch)).unwrap(),
        ));
        let value = store::Binding {
            executor: store::BUILTIN.into(),
            capture_writeback: None,
            capture_replay: None,
            view: None,
            view_frozen: false,
            replaced_by_command_id: None,
            replaces_command_id: None,
            browser_capture: false,
            start_on_submit: false,
            recovery_start: None,
            source_id: p.intent.source_id.clone(),
            source_revision: p.intent.expected_source_revision,
            request: p.artifact().unwrap().original.publication.clone(),
            placement: Some(p.clone()),
        };
        let mut row = binding::ActiveModel {
            command_id: Set(p.intent.key.job.command_id.clone()),
            digest: Set(p.placement_digest.clone()),
            source_id: Set(p.intent.source_id.clone()),
            ..Default::default()
        };
        binding_projection::set(&mut row, &value).unwrap();
        let tx = management.begin().await.unwrap();
        ManagementStore::lock(&tx).await.unwrap();
        binding::Entity::insert(row)
            .exec_without_returning(&tx)
            .await
            .unwrap();
        store::finish(tx, Ok(())).await.unwrap();
        expected.push(p);
    }
    assert!(matches!(
        management.prepared_releases(1, &file_use).await,
        Err(Error::Capacity)
    ));
    assert!(management.prepared_releases(0, &file_use).await.is_err());
    drop(management);
    platform.close().await.unwrap();
    let platform = Store::open_existing(&url).await.unwrap();
    let management = ManagementStore::open(&platform).await.unwrap();
    expected.sort_by(|a, b| {
        a.intent
            .key
            .job
            .command_id
            .cmp(&b.intent.key.job.command_id)
    });
    assert_eq!(
        management.prepared_releases(128, &file_use).await.unwrap(),
        expected
    );
    drop(file_use);
    drop(management);
    platform.close().await.unwrap();
}
