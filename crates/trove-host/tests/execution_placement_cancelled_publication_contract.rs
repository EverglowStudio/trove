#![cfg(all(unix, not(target_os = "ios")))]
//! Real weft-ingest publication before Complete, original cancellation/join, then recovery.
//! The boundary is driven through public weft-ingest APIs, never synthetic SQL states.
#[allow(dead_code)]
mod placement_support;

use placement_support::*;
use std::{io::Write, path::PathBuf};
use trove_host::TroveHost;
use trove_management::{ManagementStore, placement::*};
use weft_ingest::{JobRecord, JobState};
use weft_plugin_host::Attempt;
use weft_plugin_sdk::{ReadRequest, Target};
use weft_storage::{
    items::ItemFile,
    jobs::{JobClaim, TargetSnapshot},
};

#[test]
#[ignore = "actual SDK fixture subprocess entrypoint"]
fn placement_fixture() {
    serve();
}

struct SealedFile {
    claim: JobClaim,
    target: TargetSnapshot,
    file: ItemFile,
    stage: PathBuf,
}

/// Read the actual SDK fixture once and join its stream, durably import those
/// bytes into the same CAS, then use the real claim/prepare/seal APIs. Explicit
/// publication below leaves a deterministic Running window without a production
/// failpoint or a race against the runtime's Complete transaction.
async fn seal_before_publication(h: &Harness, intent: &PlacementIntent) -> SealedFile {
    h.host
        .management()
        .submit_placement(intent.clone())
        .await
        .unwrap();
    let ingest = h.host.files().ingest();
    let jobs = ingest.jobs();
    let claim = jobs
        .claim(
            &intent.key.job,
            &intent.key.execution_node_id,
            "p25-window",
            60_000,
        )
        .await
        .unwrap();
    let target = jobs
        .record_root(&claim, intent.expected_root.clone())
        .await
        .unwrap();
    jobs.pin_publication(&claim, &target.key).await.unwrap();
    let name = format!("{}.part", id());
    jobs.start_staging(&claim, &target.key, &name)
        .await
        .unwrap();
    let pin = &intent.expected_root;
    let attempt = Attempt::new(
        intent.key.job.request_id().unwrap(),
        claim.snapshot().attempt,
    )
    .unwrap();
    let mut stream = h
        .plugin
        .read(
            &attempt,
            ReadRequest {
                target: Some(Target {
                    id: pin.id.clone(),
                    display_name: pin.name.clone(),
                    version: pin.version.clone(),
                    size: pin.size,
                    directory: pin.directory,
                    ..Default::default()
                })
                .into(),
                length: pin.size,
                context: br#"{"route":{"kind":"direct"}}"#.to_vec(),
                ..Default::default()
            },
            WAIT,
        )
        .unwrap();
    let mut bytes = Vec::new();
    let mut complete = false;
    while let Some(frame) = stream.message().await.unwrap() {
        bytes.extend_from_slice(&frame.data);
        assert!(bytes.len() <= CONTENT.len());
        complete |= frame.complete;
    }
    stream.cancel_and_wait().await.unwrap();
    assert!(complete);
    assert_eq!(bytes, CONTENT);
    assert_eq!(h.count("read"), 1);
    let stage = h.host.files().root().join("staging").join(&name);
    let mut raw = std::fs::File::create(&stage).unwrap();
    raw.write_all(&bytes).unwrap();
    raw.sync_all().unwrap();
    drop(raw);
    jobs.progress(&claim, &target.key, &name, bytes.len() as u64)
        .await
        .unwrap();
    let manifest = h.host.files().files().import_file(&stage).await.unwrap();
    let file = ItemFile {
        hash: manifest.hash,
        size: manifest.size,
        media_type: "application/octet-stream".into(),
    };
    jobs.prepare(&claim, &target.key, Some(file.clone()))
        .await
        .unwrap();
    jobs.sealed(&claim, &target.key, &file.hash, file.size)
        .await
        .unwrap();
    SealedFile {
        claim,
        target: jobs.target(&intent.key.job, &target.key).await.unwrap(),
        file,
        stage,
    }
}

async fn publish_before_complete(h: &Harness, intent: &PlacementIntent) -> SealedFile {
    let mut sealed = seal_before_publication(h, intent).await;
    let receipt = h
        .host
        .files()
        .platform()
        .publish_job_target(&sealed.claim, &sealed.target.key)
        .await
        .unwrap();
    let ingest = h.host.files().ingest();
    sealed.target = ingest
        .jobs()
        .target(&intent.key.job, &sealed.target.key)
        .await
        .unwrap();
    assert_eq!(sealed.target.publication.as_ref(), Some(&receipt));
    assert_eq!(receipt.object.file.as_ref(), Some(&sealed.file));
    let job = ingest
        .jobs()
        .query(&intent.key.job)
        .await
        .unwrap()
        .into_full()
        .unwrap();
    assert_eq!(job.state, JobState::Running);
    assert_eq!(job.targets, 1);
    assert_eq!(job.published_files, 1);
    assert_eq!(job.published_bytes, sealed.file.size);
    assert_eq!(
        job.request.expected_root.as_ref(),
        Some(&intent.expected_root)
    );
    assert!(job.request.parent_item_id.is_none());
    sealed
}

async fn cancel_and_join(h: &Harness, intent: &PlacementIntent, sealed: &SealedFile) -> JobRecord {
    let placement = h.host.execution_placement().unwrap();
    let cancelled = tokio::time::timeout(WAIT, placement.cancel(&intent.key))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(cancelled.state, "cancelled");
    assert_eq!(
        h.host
            .management()
            .wait(&intent.key.job.command_id)
            .await
            .unwrap(),
        cancelled
    );
    assert_eq!(placement.cancel(&intent.key).await.unwrap(), cancelled);
    assert!(!sealed.stage.exists()); // Original owned withdrawal joined scratch cleanup.
    assert!(matches!(
        placement.snapshot(&intent.key).await.unwrap().processing,
        ProcessingState::Pending
    ));
    let job = h
        .host
        .files()
        .ingest()
        .jobs()
        .query(&intent.key.job)
        .await
        .unwrap();
    assert_eq!(job.state(), JobState::Cancelled);
    job
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelled_published_original_reopens_and_fixes_same_intent_without_provider() {
    let h = Harness::open(CONTENT).await;
    let intent = h.intent("file", Processing::Original).await;
    let sealed = publish_before_complete(&h, &intent).await;
    let cancelled = cancel_and_join(&h, &intent, &sealed).await;
    let original_result = h
        .host
        .management()
        .wait(&intent.key.job.command_id)
        .await
        .unwrap();
    let events = std::fs::read(&h.events).unwrap();
    h.host.close().await.unwrap();

    let reopened = TroveHost::open(config(&h.root.path().join("host")))
        .await
        .unwrap();
    assert!(reopened.management().plugins().await.plugins.is_empty());
    let placement = reopened.execution_placement().unwrap();
    let pending = placement.submit(intent.clone()).await.unwrap();
    assert!(matches!(pending.processing, ProcessingState::Pending));
    let run = placement
        .run(&intent.key, start(&intent.key))
        .await
        .unwrap();
    let result = tokio::time::timeout(WAIT, run.wait())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(result.state, "cancelled");
    assert_eq!(result.published_files, 1);
    assert_eq!(result, original_result);
    let fixed = placement.snapshot(&intent.key).await.unwrap();
    assert_eq!(fixed.intent, pending.intent);
    assert_eq!(fixed.placement_digest, pending.placement_digest);
    assert_eq!(fixed.p12_digest, pending.p12_digest);
    let artifact = fixed.artifact().unwrap();
    artifact.validate().unwrap();
    assert_eq!(artifact.key, intent.key);
    assert_eq!(artifact.original, artifact.output);
    assert!(artifact.remux.is_none());
    assert_eq!(artifact.original.target, intent.expected_root);
    assert_eq!(artifact.original.target_key, sealed.target.key);
    assert_eq!(
        Some(&artifact.original.item_id),
        sealed.target.item_id.as_ref()
    );
    assert_eq!(artifact.original.file, sealed.file);
    assert_eq!(
        artifact.original.publication,
        sealed.claim.snapshot().request
    );
    assert!(
        fixed
            .saves
            .iter()
            .all(|save| save.state == SaveState::Pending)
    );
    assert_eq!(fixed.release, ReleaseState::Pending);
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
    assert_eq!(
        reopened
            .files()
            .ingest()
            .jobs()
            .query(&intent.key.job)
            .await
            .unwrap(),
        cancelled
    );
    assert_eq!(
        reopened
            .files()
            .ingest()
            .jobs()
            .target(&intent.key.job, &sealed.target.key)
            .await
            .unwrap(),
        sealed.target
    );
    ManagementStore::check_offline(reopened.files().platform().connection())
        .await
        .unwrap();
    assert_eq!(std::fs::read(&h.events).unwrap(), events);
    reopened.close().await.unwrap();

    // Fixed validation must also accept the same full Cancelled publication on
    // the next open, retaining the original proof/fence and cancellation result.
    let reopened = TroveHost::open(config(&h.root.path().join("host")))
        .await
        .unwrap();
    let placement = reopened.execution_placement().unwrap();
    assert_eq!(placement.snapshot(&intent.key).await.unwrap(), fixed);
    assert_eq!(
        placement
            .run(&intent.key, start(&intent.key))
            .await
            .unwrap()
            .wait()
            .await
            .unwrap(),
        result
    );
    assert_eq!(placement.snapshot(&intent.key).await.unwrap(), fixed);
    assert_eq!(
        reopened
            .files()
            .ingest()
            .jobs()
            .query(&intent.key.job)
            .await
            .unwrap(),
        cancelled
    );
    ManagementStore::check_offline(reopened.files().platform().connection())
        .await
        .unwrap();
    assert_eq!(std::fs::read(&h.events).unwrap(), events);
    reopened.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelled_sealed_bytes_without_publication_receipt_never_become_fixed() {
    let h = Harness::open(CONTENT).await;
    let intent = h.intent("file", Processing::Original).await;
    let sealed = seal_before_publication(&h, &intent).await;
    assert!(sealed.target.sealed);
    assert!(sealed.target.publication.is_none());
    assert!(sealed.target.item_id.is_none());
    let cancelled = cancel_and_join(&h, &intent, &sealed).await;
    let events = std::fs::read(&h.events).unwrap();
    h.host.close().await.unwrap();
    let reopened = TroveHost::open(config(&h.root.path().join("host")))
        .await
        .unwrap();
    assert!(reopened.management().plugins().await.plugins.is_empty());
    let placement = reopened.execution_placement().unwrap();
    let result = placement
        .run(&intent.key, start(&intent.key))
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(result.state, "cancelled");
    assert_eq!(result.published_files, 0);
    assert!(matches!(
        placement.snapshot(&intent.key).await.unwrap().processing,
        ProcessingState::Pending
    ));
    reopened
        .files()
        .files()
        .ready_path(&sealed.file.hash)
        .await
        .unwrap();
    assert_eq!(
        reopened
            .files()
            .ingest()
            .jobs()
            .query(&intent.key.job)
            .await
            .unwrap(),
        cancelled
    );
    assert_eq!(std::fs::read(&h.events).unwrap(), events);
    reopened.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelled_published_original_cannot_recover_corrupt_cas() {
    let h = Harness::open(CONTENT).await;
    let intent = h.intent("file", Processing::Original).await;
    let sealed = publish_before_complete(&h, &intent).await;
    let cancelled = cancel_and_join(&h, &intent, &sealed).await;
    let events = std::fs::read(&h.events).unwrap();
    h.host.close().await.unwrap();
    let reopened = TroveHost::open(config(&h.root.path().join("host")))
        .await
        .unwrap();
    let path = reopened
        .files()
        .files()
        .ready_path(&sealed.file.hash)
        .await
        .unwrap();
    let mut corrupt = CONTENT.to_vec();
    corrupt[0] ^= 1;
    std::fs::write(path, corrupt).unwrap();
    let placement = reopened.execution_placement().unwrap();
    assert!(
        placement
            .run(&intent.key, start(&intent.key))
            .await
            .unwrap()
            .wait()
            .await
            .is_err()
    );
    assert!(matches!(
        placement.snapshot(&intent.key).await.unwrap().processing,
        ProcessingState::Pending
    ));
    assert_eq!(
        reopened
            .files()
            .ingest()
            .jobs()
            .query(&intent.key.job)
            .await
            .unwrap(),
        cancelled
    );
    assert_eq!(std::fs::read(&h.events).unwrap(), events);
    assert!(reopened.close().await.is_err());
}
