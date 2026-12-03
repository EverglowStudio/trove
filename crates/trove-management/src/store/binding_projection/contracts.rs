//! Real SQLite metadata contracts. Seeded publication envelopes exercise only
//! projection persistence/decoding; they never stand in for a weft-ingest or CAS proof.
mod pages;

use super::*;
use crate::{
    ManagementStore, api,
    placement::{
        FixedArtifact, PlacementIntent, PreparedRemux, Processing, ProcessingState,
        retention::{
            RetentionFailure, RetentionPhase, RetentionReceipt, RetentionRequest, SaveState,
        },
    },
    store,
};
use sea_orm::{
    ActiveModelTrait, EntityTrait, IntoActiveModel,
    sea_query::{Alias, Expr, ExprTrait, Query},
};
use trove_core::library::remux::{
    ReadyRemux, RemuxRequest, ToolFingerprint, VideoProducer, VideoSourceRequest, VideoToolIdentity,
};
use weft_ingest::jobs::{JobKey, SourceTarget};
use weft_storage::{
    Store,
    items::{ItemFile, ItemPeerVersion},
};

fn id() -> String {
    uuid::Uuid::now_v7().to_string()
}

async fn database() -> (tempfile::TempDir, Store, ManagementStore) {
    let root = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", root.path().join("obligations.db").display());
    let platform = Store::open(&url).await.unwrap();
    let management = ManagementStore::open(&platform).await.unwrap();
    (root, platform, management)
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore = "requires an empty isolated PostgreSQL database"]
async fn postgres_new_placement_wakes_observers_after_binding_and_job_commit() {
    let url = std::env::var("TROVE_TEST_DATABASE_URL").unwrap();
    Store::migrate(&url).await.unwrap();
    let platform = Store::open(&url).await.unwrap();
    let management = ManagementStore::open(&platform).await.unwrap();
    let mut observer = platform.changes().await.unwrap();
    let binding = pending(&management, Processing::Original).await;
    tokio::time::timeout(std::time::Duration::from_secs(3), observer.changed())
        .await
        .unwrap()
        .unwrap();
    let visible = management
        .binding(&binding.request.key.command_id)
        .await
        .unwrap();
    assert_eq!(visible.request, binding.request);
    let durable =
        weft_ingest::jobs::JobStore::query_connection(platform.connection(), &binding.request.key)
            .await
            .unwrap();
    assert_eq!(durable.request_digest(), binding.request.digest().unwrap());
    drop(observer);
    drop(management);
    platform.close().await.unwrap();
}

async fn pending(store: &ManagementStore, processing: Processing) -> Binding {
    pending_at(
        store,
        processing,
        "ffffffff-ffff-4fff-bfff-ffffffffffff",
        "another-space",
        32,
    )
    .await
}

async fn pending_at(
    store: &ManagementStore,
    processing: Processing,
    command_id: &str,
    workspace_id: &str,
    size: u64,
) -> Binding {
    let source_id = id();
    store
        .mutate(api::Mutation {
            command_id: id(),
            record: Some(api::Record {
                value: Some(api::record::Value::Source(
                    api::Source {
                        id: source_id.clone(),
                        workspace_id: workspace_id.into(),
                        provider: "projection-fixture".into(),
                        execution_node_id: store.node_id.clone(),
                        remote_id: "input".into(),
                        label: "projection".into(),
                        entry_name: "input.mp4".into(),
                        enabled: true,
                        ..Default::default()
                    }
                    .into(),
                )),
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .await
        .unwrap();
    let intent = PlacementIntent {
        key: crate::placement::PlacementKey {
            execution_node_id: store.node_id.clone(),
            job: JobKey {
                namespace: "trove".into(),
                command_id: command_id.into(),
            },
        },
        source_id,
        expected_source_revision: 1,
        artifact: "projection-fixture-v1".into(),
        max_file_bytes: 1024,
        expected_root: SourceTarget {
            public_metadata: Vec::new(),
            id: "input".into(),
            name: "input.mp4".into(),
            version: "v1".into(),
            size: Some(size),
            directory: false,
        },
        save_node_ids: vec![store.node_id.clone()],
        processing,
    }
    .canonical()
    .unwrap();
    store
        .bind_file_job(intent.submit(), Some(intent))
        .await
        .unwrap()
}

fn original(value: &Binding) -> PublishedFile {
    let target = value.request.expected_root.clone().unwrap();
    let size = target.size.unwrap();
    PublishedFile {
        publication: value.request.clone(),
        target_key: target.key(),
        target,
        item_id: id(),
        file: ItemFile {
            hash: "a".repeat(64),
            size,
            media_type: "video/mp4".into(),
        },
        required_applied: vec![ItemPeerVersion {
            peer_id: Default::default(),
            counter: 1,
        }],
    }
}

fn original_fixed(value: &Binding) -> FixedArtifact {
    let original = original(value);
    FixedArtifact {
        key: value.placement.as_ref().unwrap().intent.key.clone(),
        output: original.clone(),
        original,
        remux: None,
    }
}

fn remux_states(value: &Binding) -> (PreparedRemux, FixedArtifact) {
    let original = original(value);
    let tool = ToolFingerprint {
        version: "metadata-only-fixture".into(),
        executable_blake3: "b".repeat(64),
        version_output_blake3: "c".repeat(64),
    };
    let producer = VideoProducer {
        artifact: "d".repeat(64),
        tools: VideoToolIdentity {
            ffmpeg: tool.clone(),
            ffprobe: tool,
        },
    };
    let mut output = original.clone();
    output.item_id = id();
    output.publication.key = JobKey {
        namespace: "weft.media-derive".into(),
        command_id: "e".repeat(64),
    };
    output.publication.plugin_id = "weft.media-derive".into();
    output.publication.artifact = producer.artifact.clone();
    let prepared = PreparedRemux {
        original: original.clone(),
        request: RemuxRequest {
            source: VideoSourceRequest {
                workspace_id: original.space().workspace_id.clone(),
                source_item_id: original.item_id.clone(),
                expected: original.file.clone(),
            },
            expected_producer: producer.clone(),
            streams: vec![0],
        },
        publication: output.publication.clone(),
        recipe_key: "f".repeat(64),
    };
    let fixed = FixedArtifact {
        key: value.placement.as_ref().unwrap().intent.key.clone(),
        original,
        remux: Some(ReadyRemux {
            output_item_id: output.item_id.clone(),
            published_file: output.file.clone(),
            recipe_key: prepared.recipe_key.clone(),
            recipe_version: 1,
            producer,
            publication_command_id: output.publication.key.command_id.clone(),
            streams: vec![0],
            reused: false,
        }),
        output,
    };
    (prepared, fixed)
}

async fn seed_state(tx: &DatabaseTransaction, value: &Binding, state: ProcessingState) -> Binding {
    let mut value = value.clone();
    value.placement.as_mut().unwrap().processing = state;
    let row = binding::Entity::find_by_id(value.request.key.command_id.clone())
        .one(tx)
        .await
        .unwrap()
        .unwrap();
    let mut row = row.into_active_model();
    set(&mut row, &value).unwrap();
    row.update(tx).await.unwrap();
    value
}

// An early, fixed UUIDv7 timestamp puts these commands on known keyset pages.
fn ordered_command_id(sequence: u64) -> String {
    format!("00000000-0000-7000-8000-{sequence:012x}")
}

#[tokio::test]
async fn sqlite_borrowed_roles_see_uncommitted_states_and_rollback() {
    let (_root, platform, management) = database().await;
    let pending = pending(&management, Processing::Mp4StreamCopy { streams: vec![0] }).await;
    let (prepared, fixed) = remux_states(&pending);
    let key = &fixed.key;
    let hash = &fixed.output.file.hash;
    assert_ne!(fixed.original.item_id, fixed.output.item_id);
    assert_eq!(fixed.original.file.hash, fixed.output.file.hash);
    let tx = management.begin().await.unwrap();
    ManagementStore::lock(&tx).await.unwrap();
    for (state, has_original, has_output) in [
        (ProcessingState::Pending, false, false),
        (
            ProcessingState::OriginalReady {
                original: Box::new(fixed.original.clone()),
            },
            true,
            false,
        ),
        (
            ProcessingState::RemuxPrepared {
                prepared: Box::new(prepared),
            },
            true,
            false,
        ),
        (
            ProcessingState::Fixed {
                artifact: Box::new(fixed.clone()),
            },
            true,
            true,
        ),
    ] {
        seed_state(&tx, &pending, state.clone()).await;
        assert_eq!(
            management
                .placement_in_transaction(&tx, key)
                .await
                .unwrap()
                .processing,
            state
        );
        for (role, expected, item) in [
            (
                PlacementFileRole::Original,
                has_original,
                &fixed.original.item_id,
            ),
            (PlacementFileRole::Output, has_output, &fixed.output.item_id),
        ] {
            let hits = management
                .placement_file_obligations_in_transaction(&tx, hash, role, 1)
                .await
                .unwrap();
            assert_eq!(hits.len(), usize::from(expected));
            if let Some(hit) = hits.first() {
                assert_eq!(hit.role, role);
                assert_eq!(&hit.file.item_id, item);
                assert_eq!(hit.file.file.size, 32);
            }
        }
    }
    tx.rollback().await.unwrap();
    let tx = management.begin().await.unwrap();
    assert_eq!(
        management
            .placement_in_transaction(&tx, key)
            .await
            .unwrap()
            .processing,
        ProcessingState::Pending
    );
    for role in [PlacementFileRole::Original, PlacementFileRole::Output] {
        assert!(
            management
                .placement_file_obligations_in_transaction(&tx, hash, role, 1)
                .await
                .unwrap()
                .is_empty()
        );
    }
    tx.rollback().await.unwrap();
    drop(management);
    platform.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_corrupt_rows_are_errors_even_on_idempotent_writer_paths() {
    let (_root, platform, management) = database().await;
    let pending = pending(&management, Processing::Original).await;
    let fixed = original_fixed(&pending);
    let state = ProcessingState::Fixed {
        artifact: Box::new(fixed.clone()),
    };
    let tx = management.begin().await.unwrap();
    let value = seed_state(&tx, &pending, state.clone()).await;
    tx.commit().await.unwrap();
    let good = binding::Entity::find_by_id(fixed.key.job.command_id.clone())
        .one(platform.connection())
        .await
        .unwrap()
        .unwrap();
    for case in 0..12 {
        let tx = management.begin().await.unwrap();
        let mut bad = good.clone().into_active_model();
        match case {
            0 => bad.original_hash = Set(None),
            1 => bad.original_size = Set(None),
            2 => bad.output_size = Set(Some(33)),
            3 => bad.output_size = Set(Some(-1)),
            4 => bad.digest = Set("b".repeat(64)),
            5 => bad.source_id = Set(id()),
            6..=11 => {
                let mut json: serde_json::Value = serde_json::from_slice(&good.payload).unwrap();
                match case {
                    6 => json["unknown_field"] = true.into(),
                    7 => json["placement"]["processing"] = "UnknownState".into(),
                    8 => json["placement"]["release"] = "Released".into(),
                    9 => json["request"]["unknown_field"] = true.into(),
                    10 => json["association_id"] = id().into(),
                    _ => json["placement"]["intent"]["association_id"] = id().into(),
                }
                bad.payload = Set(serde_json::to_vec(&json).unwrap());
            }
            _ => unreachable!(),
        }
        bad.update(&tx).await.unwrap();
        assert!(matches!(
            management.placement_in_transaction(&tx, &fixed.key).await,
            Err(Error::Schema)
        ));
        assert!(matches!(
            management
                .placement_file_obligations_in_transaction(
                    &tx,
                    &fixed.output.file.hash,
                    PlacementFileRole::Output,
                    1,
                )
                .await,
            Err(Error::Schema)
        ));
        tx.rollback().await.unwrap();
    }
    let tx = management.begin().await.unwrap();
    let mut bad = good.into_active_model();
    bad.output_size = Set(Some(33));
    bad.update(&tx).await.unwrap();
    tx.commit().await.unwrap();
    let intent = value.placement.unwrap().intent;
    assert!(matches!(
        management
            .bind_file_job(intent.submit(), Some(intent))
            .await,
        Err(Error::Schema)
    ));
    assert!(matches!(
        management
            .record_processing(&fixed.key, &state, state.clone())
            .await,
        Err(Error::Schema)
    ));
    let request = retention_request(&management, &fixed);
    let old = pending.placement.unwrap().saves[0].clone();
    let mut next = old.clone();
    next.state = SaveState::Ensuring;
    next.request_digest = Some(request.digest().unwrap());
    assert!(matches!(
        management.record_save(&request, &old, next).await,
        Err(Error::Schema)
    ));
    drop(management);
    platform.close().await.unwrap();
}

fn retention_request(store: &ManagementStore, fixed: &FixedArtifact) -> RetentionRequest {
    RetentionRequest {
        artifact: fixed.clone(),
        save_node_ids: vec![store.node_id.clone()],
        target_node_id: store.node_id.clone(),
        space_epoch: id(),
    }
}

#[tokio::test]
async fn sqlite_processing_failure_preserves_pending_and_save_preserves_both_roles() {
    let (_root, platform, management) = database().await;
    let pending = pending(&management, Processing::Original).await;
    let fixed = original_fixed(&pending);
    // No detailed weft-ingest publication exists. The real writer must roll back rather
    // than accept the structurally valid test envelope as publication evidence.
    assert!(matches!(
        management
            .record_processing(
                &fixed.key,
                &ProcessingState::Pending,
                ProcessingState::OriginalReady {
                    original: Box::new(fixed.original.clone())
                }
            )
            .await,
        Err(Error::Evidence(
            "placement publication is not one terminal exact file"
        ))
    ));
    assert_eq!(
        management.placement(&fixed.key).await.unwrap().processing,
        ProcessingState::Pending
    );
    let tx = management.begin().await.unwrap();
    let value = seed_state(
        &tx,
        &pending,
        ProcessingState::Fixed {
            artifact: Box::new(fixed.clone()),
        },
    )
    .await;
    tx.commit().await.unwrap();
    let request = retention_request(&management, &fixed);
    let old = value.placement.unwrap().saves[0].clone();
    let mut next = old.clone();
    next.state = SaveState::Ensuring;
    next.request_digest = Some(request.digest().unwrap());
    let saved = management
        .record_save(&request, &old, next.clone())
        .await
        .unwrap();
    assert_eq!(saved.saves[0], next);
    let tx = management.begin().await.unwrap();
    for role in [PlacementFileRole::Original, PlacementFileRole::Output] {
        let hits = management
            .placement_file_obligations_in_transaction(&tx, &fixed.output.file.hash, role, 1)
            .await
            .unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].file, fixed.output);
    }
    assert_eq!(
        management
            .placement_in_transaction(&tx, &fixed.key)
            .await
            .unwrap(),
        saved
    );
    tx.rollback().await.unwrap();
    drop(management);
    platform.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_retention_uses_original_columns_and_every_phase_blocks() {
    let (_root, platform, management) = database().await;
    let pending = pending(&management, Processing::Original).await;
    let fixed = original_fixed(&pending);
    let request = retention_request(&management, &fixed);
    let record = management
        .ensure_retention_intent(request.clone())
        .await
        .unwrap();
    let record = management
        .record_retention(&record, RetentionPhase::Receiving, None)
        .await
        .unwrap();
    let record = management
        .record_retention(&record, RetentionPhase::Verifying, None)
        .await
        .unwrap();
    let key = request.key();
    let storage_key = key.storage_key().unwrap();
    let hash = &fixed.output.file.hash;
    for phase in [
        RetentionPhase::Intent,
        RetentionPhase::Receiving,
        RetentionPhase::Verifying,
        RetentionPhase::Retained,
        RetentionPhase::Failed,
        RetentionPhase::Cancelled,
    ] {
        let mut historical = record.clone();
        historical.phase = phase;
        historical.first_error = match phase {
            RetentionPhase::Failed => Some(RetentionFailure::Storage),
            RetentionPhase::Cancelled => Some(RetentionFailure::Cancelled),
            _ => None,
        };
        if phase == RetentionPhase::Retained {
            historical.retained = Some(RetentionReceipt {
                key: key.clone(),
                request_digest: request.digest().unwrap(),
                retained_revision: historical.revision,
                item_id: fixed.output.item_id.clone(),
                file: fixed.output.file.clone(),
                space_epoch: request.space_epoch.clone(),
                applied: fixed.output.required_applied.clone(),
            });
        }
        historical.validate().unwrap();
        let tx = management.begin().await.unwrap();
        // Historical-row reader fixture, not a forged successful Ensure call.
        tx.execute(
            Query::update()
                .table(Alias::new("trove_management_retention"))
                .value(
                    Alias::new("payload"),
                    serde_json::to_vec(&historical).unwrap(),
                )
                .and_where(Expr::col(Alias::new("key")).eq(&storage_key)),
        )
        .await
        .unwrap();
        assert_eq!(
            management
                .retention_in_transaction(&tx, &key)
                .await
                .unwrap(),
            historical
        );
        assert_eq!(
            management
                .first_retention_in_transaction(&tx, hash)
                .await
                .unwrap(),
            Some(historical)
        );
        tx.execute(
            Query::update()
                .table(Alias::new("trove_management_retention"))
                .value(Alias::new("size"), 33_i64)
                .and_where(Expr::col(Alias::new("key")).eq(&storage_key)),
        )
        .await
        .unwrap();
        assert!(matches!(
            management.retention_in_transaction(&tx, &key).await,
            Err(Error::Schema)
        ));
        assert!(matches!(
            management.first_retention_in_transaction(&tx, hash).await,
            Err(Error::Schema)
        ));
        tx.rollback().await.unwrap();
    }
    assert_eq!(management.retention(&key).await.unwrap(), record);
    assert!(management.retains_hash(hash).await.unwrap());
    drop(management);
    platform.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_complete_hash_query_is_not_limited_to_the_first_binding_page() {
    let (_root, platform, management) = database().await;
    let pending = pending(&management, Processing::Original).await;
    let intent = pending.placement.as_ref().unwrap().intent.clone();
    for n in 1..=129 {
        let mut submit = intent.submit();
        submit.command_id = ordered_command_id(n);
        let (ordinary, _) = management.bind_job(submit.clone()).await.unwrap();
        assert!(ordinary.placement.is_none());
        management.binding(&submit.command_id).await.unwrap();
    }
    assert!(
        !management
            .binding_ids("", 128)
            .await
            .unwrap()
            .contains(&intent.key.job.command_id)
    );
    let fixed = original_fixed(&pending);
    let tx = management.begin().await.unwrap();
    seed_state(
        &tx,
        &pending,
        ProcessingState::Fixed {
            artifact: Box::new(fixed.clone()),
        },
    )
    .await;
    for role in [PlacementFileRole::Original, PlacementFileRole::Output] {
        let hits = management
            .placement_file_obligations_in_transaction(&tx, &fixed.output.file.hash, role, 1)
            .await
            .unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].key, fixed.key);
    }
    assert!(matches!(
        management
            .placement_file_obligations_in_transaction(&tx, "A", PlacementFileRole::Output, 1)
            .await,
        Err(Error::Invalid(_))
    ));
    assert!(matches!(
        management.first_retention_in_transaction(&tx, "A").await,
        Err(Error::Invalid(_))
    ));
    tx.rollback().await.unwrap();
    drop(management);
    platform.close().await.unwrap();
}

#[tokio::test]
async fn sqlite_management_creates_indexes_and_rejects_previous_schema() {
    let (_root, platform, management) = database().await;
    let indexes = platform
        .connection()
        .query_all(
            Query::select()
                .column(Alias::new("name"))
                .from(Alias::new("sqlite_schema"))
                .and_where(Expr::col(Alias::new("type")).eq("index"))
                .and_where(Expr::col(Alias::new("tbl_name")).eq("trove_management_binding")),
        )
        .await
        .unwrap();
    let names: Vec<String> = indexes
        .into_iter()
        .map(|r| r.try_get("", "name").unwrap())
        .collect();
    assert!(names.contains(&"trove_binding_original_hash".to_owned()));
    assert!(names.contains(&"trove_binding_output_hash".to_owned()));
    let tx = management.begin().await.unwrap();
    let state = store::entities::metadata::Entity::find_by_id(1)
        .one(&tx)
        .await
        .unwrap()
        .unwrap();
    let current_version = store::schema::MANAGEMENT_SCHEMA_VERSION;
    let previous_version = current_version - 1;
    assert_eq!(state.schema_version, current_version);
    let mut state = state.into_active_model();
    state.schema_version = Set(previous_version);
    state.update(&tx).await.unwrap();
    tx.commit().await.unwrap();
    assert!(matches!(
        ManagementStore::open(&platform).await,
        Err(Error::Schema)
    ));
    assert_eq!(
        store::entities::metadata::Entity::find_by_id(1)
            .one(platform.connection())
            .await
            .unwrap()
            .unwrap()
            .schema_version,
        previous_version
    );
    drop(management);
    platform.close().await.unwrap();
}
