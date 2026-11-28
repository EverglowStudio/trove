//! Real local fixture: original binding, weft-ingest publication and Item SQL APIs.
//! Remote receipts model only an old Prepared journal, never a fresh Ensure.
use super::super::*;
use crate::api::{Mutation, Record, Source, record};
use crate::placement::PlacementSnapshot;
use crate::placement::*;
use std::path::PathBuf;
use weft_core::files::{FileStore, HeldRecoveryGuard, RecoveryState};
use weft_ingest::jobs::*;
use weft_storage::items::*;

pub(super) const CONTENT: &[u8] = b"prepared-reopen-exact-bytes";

pub(super) struct Fixture {
    pub root: tempfile::TempDir,
    pub platform: Arc<Store>,
    pub management: ManagementStore,
    pub files: FileStore,
    pub placement: PlacementSnapshot,
    pub blob: PathBuf,
    pub table: PathBuf,
}

fn id() -> String {
    uuid::Uuid::now_v7().to_string()
}

impl Fixture {
    pub async fn new(state: RecoveryState) -> Self {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().to_owned();
        let (files, manifest, blob, table, file_use) = tokio::task::spawn_blocking(move || {
            let files = FileStore::open(path.join("cas")).unwrap();
            let input = path.join("input");
            std::fs::write(&input, CONTENT).unwrap();
            let manifest = files.import_file(input).unwrap();
            let shard = PathBuf::from(&manifest.hash[..2])
                .join(&manifest.hash[2..4])
                .join(&manifest.hash);
            let blob = path.join("cas/objects").join(&shard);
            let table = path.join("cas/manifests").join(&shard);
            let file_use = files.acquire_use().unwrap();
            (files, manifest, blob, table, file_use)
        })
        .await
        .unwrap();
        let url = format!("sqlite:{}", root.path().join("store.db").display());
        let platform = Arc::new(Store::open(&url).await.unwrap());
        let management = ManagementStore::open(&platform).await.unwrap();
        let node = platform.identity().await.unwrap();
        let source = Source {
            id: id(),
            workspace_id: id(),
            provider: "fixture".into(),
            label: "fixture".into(),
            remote_id: "file".into(),
            entry_name: "fixture.bin".into(),
            execution_node_id: node.clone(),
            enabled: true,
            ..Default::default()
        };
        management
            .mutate(Mutation {
                command_id: id(),
                record: Some(Record {
                    value: Some(record::Value::Source(source.clone().into())),
                    ..Default::default()
                })
                .into(),
                ..Default::default()
            })
            .await
            .unwrap();
        let target = SourceTarget {
            public_metadata: Vec::new(),
            id: source.remote_id.clone(),
            name: source.entry_name.clone(),
            version: "v1".into(),
            size: Some(manifest.size),
            directory: false,
        };
        let intent = PlacementIntent {
            key: PlacementKey {
                execution_node_id: node,
                job: JobKey {
                    namespace: "trove".into(),
                    command_id: id(),
                },
            },
            source_id: source.id,
            expected_source_revision: 1,
            association_id: None,
            artifact: "fixture-v1".into(),
            max_file_bytes: 1024,
            expected_root: target.clone(),
            save_node_ids: vec!["remote-fixture".into()],
            processing: Processing::Original,
        }
        .canonical()
        .unwrap();
        let binding = management
            .bind_file_job(intent.submit(), Some(intent.clone()))
            .await
            .unwrap();
        let request = binding.request;
        let jobs = JobStore::new(&platform);
        jobs.submit(request.clone()).await.unwrap();
        let claim = jobs
            .claim(&request.key, &request.target_node, "fixture", 60_000)
            .await
            .unwrap();
        let target_row = jobs.record_root(&claim, target.clone()).await.unwrap();
        jobs.pin_publication(&claim, &target_row.key).await.unwrap();
        let stage = format!("{}.part", id());
        jobs.start_staging(&claim, &target_row.key, &stage)
            .await
            .unwrap();
        jobs.progress(&claim, &target_row.key, &stage, manifest.size)
            .await
            .unwrap();
        let item_file = ItemFile {
            hash: manifest.hash.clone(),
            size: manifest.size,
            media_type: "application/octet-stream".into(),
        };
        jobs.prepare(&claim, &target_row.key, Some(item_file.clone()))
            .await
            .unwrap();
        jobs.sealed(&claim, &target_row.key, &manifest.hash, manifest.size)
            .await
            .unwrap();
        let published = weft_ingest::jobs::publish_job_target(&platform, &claim, &target_row.key)
            .await
            .unwrap();
        jobs.complete(&claim).await.unwrap();
        drop(jobs);
        let space = platform.item_state(&request.space).await.unwrap();
        let file = PublishedFile {
            publication: request,
            target_key: target_row.key,
            target,
            item_id: published.object.item_id,
            file: item_file,
            required_applied: space.applied_version,
        };
        let ready = management
            .record_processing(
                &intent.key,
                &ProcessingState::Pending,
                ProcessingState::OriginalReady {
                    original: Box::new(file.clone()),
                },
            )
            .await
            .unwrap();
        let fixed = management
            .record_processing(
                &intent.key,
                &ready.processing,
                ProcessingState::Fixed {
                    artifact: Box::new(FixedArtifact {
                        key: intent.key.clone(),
                        original: file.clone(),
                        output: file.clone(),
                        remux: None,
                    }),
                },
            )
            .await
            .unwrap();
        let request = RetentionRequest {
            artifact: fixed.artifact().unwrap().clone(),
            save_node_ids: intent.save_node_ids.clone(),
            target_node_id: intent.save_node_ids[0].clone(),
            space_epoch: space.epoch.clone(),
        };
        let digest = request.digest().unwrap();
        let mut old = ReleaseRecord {
            key: intent.key,
            placement_digest: fixed.placement_digest.clone(),
            p12_digest: fixed.p12_digest.clone(),
            output: file,
            space_epoch: space.epoch,
            receipts: vec![RetentionReceipt {
                key: request.key(),
                request_digest: digest,
                retained_revision: 1,
                item_id: request.artifact.output.item_id.clone(),
                file: request.artifact.output.file.clone(),
                space_epoch: request.space_epoch.clone(),
                applied: request.artifact.output.required_applied.clone(),
            }],
            first_error: None,
            last_refusal: None,
        };
        old.refuse(Refusal::Busy);
        let placement = management
            .prepare_release(&fixed, old, &file_use)
            .await
            .unwrap();
        drop(file_use);
        let missing_blob = blob.clone();
        let missing_table = table.clone();
        tokio::task::spawn_blocking(move || {
            if state != RecoveryState::Complete {
                std::fs::remove_file(missing_blob).unwrap();
            }
            if state == RecoveryState::BothMissing {
                std::fs::remove_file(missing_table).unwrap();
            }
        })
        .await
        .unwrap();
        Self {
            root,
            platform,
            management,
            files,
            placement,
            blob,
            table,
        }
    }

    pub async fn gate(&self) -> HeldRecoveryGuard {
        let files = self.files.clone();
        let manifest = self.placement.artifact().unwrap().output.file.clone();
        tokio::task::spawn_blocking(move || {
            files
                .try_recover_exact(
                    &Manifest {
                        hash: manifest.hash,
                        size: manifest.size,
                    },
                    &weft_core::CancellationToken::new(),
                )
                .unwrap()
        })
        .await
        .unwrap()
    }

    pub async fn begin(&self) -> super::PreparedRecoveryTransaction {
        self.management
            .begin_prepared_recovery(self.platform.clone(), &self.placement, self.gate().await)
            .await
            .unwrap()
    }

    pub async fn local(&self) -> LocalFileState {
        let output = &self.placement.artifact().unwrap().output;
        self.platform
            .item_local_file(output.space(), &output.item_id)
            .await
            .unwrap()
            .unwrap()
    }

    pub async fn unchanged(&self) {
        assert_eq!(
            self.management
                .placement(&self.placement.intent.key)
                .await
                .unwrap(),
            self.placement
        );
    }

    pub async fn reopen(self) -> Self {
        let Self {
            root,
            platform,
            management,
            files,
            placement,
            blob,
            table,
        } = self;
        drop(management);
        Arc::try_unwrap(platform)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();
        let url = format!("sqlite:{}", root.path().join("store.db").display());
        let platform = Arc::new(Store::open_existing(&url).await.unwrap());
        let management = ManagementStore::open(&platform).await.unwrap();
        Self {
            root,
            platform,
            management,
            files,
            placement,
            blob,
            table,
        }
    }

    pub async fn close(self) {
        drop(self.management);
        Arc::try_unwrap(self.platform)
            .ok()
            .unwrap()
            .close()
            .await
            .unwrap();
    }
}
