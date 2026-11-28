use super::*;
use crate::{Error, ManagementStore, api::*, store};
use weft_ingest::jobs::{JobKey, SourceTarget};
use weft_storage::Store;

fn id() -> String {
    uuid::Uuid::now_v7().to_string()
}

fn intent(node: &str, source: &str) -> PlacementIntent {
    PlacementIntent {
        key: PlacementKey {
            execution_node_id: node.into(),
            job: JobKey {
                namespace: "trove".into(),
                command_id: id(),
            },
        },
        source_id: source.into(),
        expected_source_revision: 1,
        association_id: None,
        artifact: "fixture-v1".into(),
        max_file_bytes: 1024,
        expected_root: SourceTarget {
            public_metadata: Vec::new(),
            id: "file".into(),
            name: "file.bin".into(),
            version: "v1".into(),
            size: Some(32),
            directory: false,
        },
        save_node_ids: vec!["nas".into(), "local".into()],
        processing: Processing::Original,
    }
}

async fn source(store: &ManagementStore, node: &str) -> String {
    let source_id = id();
    store
        .mutate(Mutation {
            command_id: id(),
            record: Some(Record {
                value: Some(record::Value::Source(
                    Source {
                        id: source_id.clone(),
                        workspace_id: "p25".into(),
                        provider: "fixture".into(),
                        execution_node_id: node.into(),
                        remote_id: "file".into(),
                        label: "fixture".into(),
                        entry_name: "file.bin".into(),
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
    source_id
}

#[test]
fn finite_actual_nodes_exact_pin_and_existing_remux_limits() {
    let input = intent("execution", &id());
    let canonical = input.clone().canonical().unwrap();
    assert_eq!(canonical.save_node_ids, ["local", "nas"]);
    assert!(
        !canonical
            .save_node_ids
            .contains(&canonical.key.execution_node_id)
    );
    let mut reverse = canonical.clone();
    reverse.save_node_ids.reverse();
    assert_eq!(reverse.digest().unwrap(), canonical.digest().unwrap());
    for nodes in [
        vec![],
        vec!["nas".into(); 2],
        (0..9).map(|i| format!("node{i}")).collect(),
        vec!["not/a/node".into()],
    ] {
        let mut invalid = input.clone();
        invalid.save_node_ids = nodes;
        assert!(invalid.canonical().is_err());
    }
    for pin in [
        SourceTarget {
            directory: true,
            ..input.expected_root.clone()
        },
        SourceTarget {
            size: None,
            ..input.expected_root.clone()
        },
        SourceTarget {
            version: String::new(),
            ..input.expected_root.clone()
        },
        SourceTarget {
            size: Some(1025),
            ..input.expected_root.clone()
        },
    ] {
        let mut invalid = input.clone();
        invalid.expected_root = pin;
        assert!(invalid.canonical().is_err());
    }
    for streams in [vec![], vec![1, 0], vec![0, 0], vec![128], (0..9).collect()] {
        let mut invalid = input.clone();
        invalid.processing = Processing::Mp4StreamCopy { streams };
        assert!(invalid.canonical().is_err());
    }
    let mut remux = input;
    remux.processing = Processing::Mp4StreamCopy {
        streams: vec![0, 1],
    };
    remux.max_file_bytes = 513 * 1024 * 1024;
    remux.expected_root.size = Some(remux.max_file_bytes);
    assert!(remux.canonical().is_err());
}

#[tokio::test]
async fn original_binding_transaction_freezes_pin_and_both_digests_on_reopen() {
    let root = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", root.path().join("placement.db").display());
    let platform = Store::open(&url).await.unwrap();
    let management = ManagementStore::open(&platform).await.unwrap();
    let node = platform.identity().await.unwrap();
    let source = source(&management, &node).await;
    let input = intent(&node, &source).canonical().unwrap();
    let binding = management
        .bind_file_job(input.submit(), Some(input.clone()))
        .await
        .unwrap();
    assert_eq!(
        binding.request.expected_root,
        Some(input.expected_root.clone())
    );
    assert_eq!(binding.request.key, input.key.job);
    let saved = management.placement(&input.key).await.unwrap();
    assert_eq!(saved.placement_digest, input.digest().unwrap());
    assert_eq!(saved.p12_digest, binding.request.digest().unwrap());
    assert_ne!(saved.placement_digest, saved.p12_digest);
    assert!(matches!(saved.processing, ProcessingState::Pending));
    assert!(saved.saves.iter().all(|v| v.state == SaveState::Pending));
    assert_eq!(saved.release, ReleaseState::Pending);
    assert!(matches!(
        management.bind_job(input.submit()).await,
        Err(Error::Conflict)
    ));
    let job = weft_ingest::jobs::JobStore::new(&platform)
        .query(&input.key.job)
        .await
        .unwrap()
        .into_full()
        .unwrap();
    assert_eq!(job.request_digest, saved.p12_digest);
    assert_eq!(
        (job.state, job.attempt, job.published_files),
        (weft_ingest::jobs::JobState::Pending, 0, 0)
    );
    ManagementStore::check_offline(platform.connection())
        .await
        .unwrap();
    drop(management);
    platform.close().await.unwrap();
    let platform = Store::open(&url).await.unwrap();
    let management = ManagementStore::open(&platform).await.unwrap();
    assert_eq!(management.placement(&input.key).await.unwrap(), saved);
    let mut reordered = input.clone();
    reordered.save_node_ids.reverse();
    assert_eq!(
        management
            .bind_file_job(reordered.submit(), Some(reordered))
            .await
            .unwrap()
            .placement,
        Some(saved)
    );
    for changed in [
        PlacementIntent {
            artifact: "fixture-v2".into(),
            ..input.clone()
        },
        PlacementIntent {
            max_file_bytes: 2048,
            ..input.clone()
        },
        PlacementIntent {
            association_id: Some(id()),
            ..input.clone()
        },
        PlacementIntent {
            save_node_ids: vec![node.clone()],
            ..input.clone()
        },
        PlacementIntent {
            expected_source_revision: 2,
            ..input.clone()
        },
        PlacementIntent {
            processing: Processing::Mp4StreamCopy { streams: vec![0] },
            ..input.clone()
        },
        PlacementIntent {
            expected_root: SourceTarget {
                version: "v2".into(),
                ..input.expected_root.clone()
            },
            ..input.clone()
        },
    ] {
        assert!(matches!(
            management
                .bind_file_job(changed.submit(), Some(changed))
                .await,
            Err(Error::Conflict)
        ));
    }
    drop(management);
    platform.close().await.unwrap();
}

#[tokio::test]
async fn rejected_owner_and_revision_leave_no_original_binding() {
    let platform = Store::open("sqlite::memory:").await.unwrap();
    let management = ManagementStore::open(&platform).await.unwrap();
    let node = platform.identity().await.unwrap();
    let source = source(&management, &node).await;
    for changed in [
        intent("another-owner", &source),
        PlacementIntent {
            expected_source_revision: 2,
            ..intent(&node, &source)
        },
    ] {
        assert!(matches!(
            management
                .bind_file_job(changed.submit(), Some(changed.clone()))
                .await,
            Err(Error::Conflict)
        ));
        assert!(matches!(
            management.binding(&changed.key.job.command_id).await,
            Err(Error::NotFound)
        ));
    }
    drop(management);
    platform.close().await.unwrap();
}

#[tokio::test]
async fn separate_pool_competing_placement_payloads_share_original_metadata_lock() {
    let root = tempfile::tempdir().unwrap();
    let url = format!("sqlite:{}", root.path().join("race.db").display());
    let platform = Store::open(&url).await.unwrap();
    let a = ManagementStore::open(&platform).await.unwrap();
    let node = platform.identity().await.unwrap();
    let source = source(&a, &node).await;
    let second = Store::open(&url).await.unwrap();
    let b = ManagementStore::open(&second).await.unwrap();
    let left = intent(&node, &source);
    let mut right = left.clone();
    right.save_node_ids = vec!["third".into()];
    let (l, r) = tokio::join!(
        a.bind_file_job(left.submit(), Some(left.clone())),
        b.bind_file_job(right.submit(), Some(right))
    );
    assert_ne!(l.is_ok(), r.is_ok());
    assert!(matches!(
        l.as_ref().err().or(r.as_ref().err()),
        Some(Error::Conflict)
    ));
    let binding = a.binding(&left.key.job.command_id).await.unwrap();
    assert_eq!(binding.request.expected_root, Some(left.expected_root));
    let bytes = store::encode_binding(&binding).unwrap();
    assert_eq!(
        store::decode_binding(&bytes).unwrap().placement,
        binding.placement
    );
    drop(a);
    drop(b);
    second.close().await.unwrap();
    platform.close().await.unwrap();
}
