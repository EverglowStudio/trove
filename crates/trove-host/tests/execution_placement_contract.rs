#![cfg(all(unix, not(target_os = "ios")))]
//! Direct production-path contracts. This source-only slice does not claim a run.
mod placement_support;
use placement_support::*;
use trove_management::placement::*;
use weft_ingest::{JobRecord, JobState};

#[test]
#[ignore = "actual SDK fixture subprocess entrypoint"]
fn placement_fixture() {
    serve();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn original_one_target_survives_observer_loss_and_strict_reopen_without_provider() {
    let h = Harness::open(CONTENT).await;
    let intent = h.intent("file", Processing::Original).await;
    let placement = h.host.execution_placement().unwrap();
    let submitted = placement.submit(intent.clone()).await.unwrap();
    assert!(matches!(submitted.processing, ProcessingState::Pending));
    assert_eq!(placement.submit(intent.clone()).await.unwrap(), submitted);
    assert!(h.host.management().start(start(&intent.key)).await.is_err());
    let run = placement
        .run(&intent.key, start(&intent.key))
        .await
        .unwrap();
    drop(run);
    let completed =
        tokio::time::timeout(WAIT, h.host.management().wait(&intent.key.job.command_id))
            .await
            .unwrap()
            .unwrap();
    assert_eq!(completed.state, "completed");
    assert_eq!(completed.published_files, 1);
    let fixed = placement.snapshot(&intent.key).await.unwrap();
    let artifact = fixed.artifact().unwrap();
    assert_eq!(artifact.key, intent.key);
    assert_eq!(artifact.output, artifact.original);
    assert_eq!(
        artifact.output.publication.expected_root,
        Some(intent.expected_root.clone())
    );
    assert_eq!(
        artifact.output.file.hash,
        blake3::hash(CONTENT).to_hex().to_string()
    );
    assert_eq!(h.count("read"), 1);
    assert!(h.count("finish") >= 3);
    assert!(fixed.saves.iter().all(|v| v.state == SaveState::Pending));
    assert_eq!(fixed.release, ReleaseState::Pending);
    let stats = std::fs::read(&h.events).unwrap();
    h.host.close().await.unwrap();
    h.host.close().await.unwrap();
    let reopened = trove_host::TroveHost::open(config(&h.root.path().join("host")))
        .await
        .unwrap();
    let placement = reopened.execution_placement().unwrap();
    assert!(reopened.management().plugins().await.plugins.is_empty());
    assert_eq!(placement.submit(intent.clone()).await.unwrap(), fixed);
    placement
        .run(&intent.key, start(&intent.key))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(placement.snapshot(&intent.key).await.unwrap(), fixed);
    assert_eq!(std::fs::read(&h.events).unwrap(), stats);
    let bytes = reopened
        .read_file(
            "p25".into(),
            artifact.output.item_id.clone(),
            0,
            CONTENT.len() as u32,
        )
        .await
        .unwrap();
    assert_eq!(bytes.bytes, CONTENT);
    assert!(bytes.eof);
    reopened.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pinned_provider_version_mismatch_cannot_publish_or_fix_an_artifact() {
    let h = Harness::open(CONTENT).await;
    let mut intent = h.intent("file", Processing::Original).await;
    intent.expected_root.version = "different-version".into();
    let placement = h.host.execution_placement().unwrap();
    placement.submit(intent.clone()).await.unwrap();
    let failed = placement
        .run(&intent.key, start(&intent.key))
        .await
        .unwrap()
        .wait()
        .await;
    assert!(failed.is_err());
    let JobRecord::Full(job) = h
        .host
        .files()
        .ingest()
        .jobs()
        .query(&intent.key.job)
        .await
        .unwrap()
    else {
        panic!("full job required");
    };
    assert_ne!(job.state, JobState::Completed);
    assert_eq!(job.published_files, 0);
    assert_eq!(
        job.request.expected_root,
        Some(intent.expected_root.clone())
    );
    assert_eq!(h.count("read"), 0);
    assert!(
        placement
            .snapshot(&intent.key)
            .await
            .unwrap()
            .artifact()
            .is_none()
    );
    assert!(h.host.close().await.is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelled_download_joins_original_provider_and_releases_route_without_fixed_success() {
    let h = Harness::open(CONTENT).await;
    let intent = h.intent("blocked", Processing::Original).await;
    let placement = h.host.execution_placement().unwrap();
    placement.submit(intent.clone()).await.unwrap();
    let run = placement
        .run(&intent.key, start(&intent.key))
        .await
        .unwrap();
    h.wait_event("read").await;
    let cancelled = tokio::time::timeout(WAIT, placement.cancel(&intent.key))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(cancelled.state, "cancelled");
    assert_eq!(run.wait().await.unwrap(), cancelled);
    assert_eq!(h.count("read_cancelled"), 1);
    assert!(h.count("finish") >= 3);
    let snapshot = placement.snapshot(&intent.key).await.unwrap();
    assert!(matches!(snapshot.processing, ProcessingState::Pending));
    assert_eq!(snapshot.release, ReleaseState::Pending);
    let routes = weft_route::routes(&h.host.files().owner()).unwrap();
    let route_status = routes.status().borrow().clone();
    assert_eq!(route_status.active_leases, 0);
    assert_eq!(route_status.queued_leases, 0);
    // Replaying a terminal cancelled weft-ingest never resurrects a download.
    assert_eq!(
        placement
            .run(&intent.key, start(&intent.key))
            .await
            .unwrap()
            .wait()
            .await
            .unwrap()
            .state,
        "cancelled"
    );
    assert_eq!(h.count("read"), 1);
    h.host.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn changed_source_revision_prevents_new_provider_attempt() {
    let h = Harness::open(CONTENT).await;
    let intent = h.intent("file", Processing::Original).await;
    let placement = h.host.execution_placement().unwrap();
    placement.submit(intent.clone()).await.unwrap();
    let mut source = h
        .host
        .management()
        .store
        .get(trove_management::api::Key {
            kind: "source".into(),
            id: intent.source_id.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    if let Some(trove_management::api::record::Value::Source(value)) = source.value.as_mut() {
        value.label = "changed".into();
    }
    h.host
        .management()
        .store
        .mutate(trove_management::api::Mutation {
            command_id: id(),
            expected_revision: 1,
            record: Some(source).into(),
            ..Default::default()
        })
        .await
        .unwrap();
    let resolves = h.count("resolve");
    assert!(
        placement
            .run(&intent.key, start(&intent.key))
            .await
            .unwrap()
            .wait()
            .await
            .is_err()
    );
    assert_eq!(h.count("resolve"), resolves);
    assert_eq!(h.count("read"), 0);
    assert!(
        placement
            .snapshot(&intent.key)
            .await
            .unwrap()
            .artifact()
            .is_none()
    );
    assert!(h.host.close().await.is_err());
}
