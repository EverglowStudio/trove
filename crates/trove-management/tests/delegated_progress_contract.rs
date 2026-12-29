#![cfg(unix)]
//! End-to-end contracts for:
//! 1. Delegated Mac execution live progress reporting across all 4 stages
//!    (SourceDownload -> Transfer/write -> Transcode -> Publish), 500 ms zero-speed
//!    stall heartbeats, disconnect detection, spike-free recovery, and clean final settlement.
//! 2. Server-authoritative `Job.can_pause` and `Job.can_resume` capabilities contrasting
//!    non-restartable one-shot captures (including UUID sources) against restartable
//!    subscription and ordinary jobs.

#[allow(dead_code)]
mod support;

use connectrpc::ErrorCode;
use futures::future::BoxFuture;
use std::sync::Arc;
use std::time::Duration;
use support::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use trove_core::library::catalog::{
    ExternalId, SubscriptionConfig, SubscriptionDraft, SubscriptionKind, SubscriptionRoute,
};
use trove_management::{
    ManagementStore,
    api::*,
    placement::{
        PlacementIntent, PlacementKey, PlacementProcessor, PlacementRecovery, PlacementSnapshot,
        Processing,
    },
    rpc,
    subscription_pull::{
        DELEGATED_DISCONNECT_TIMEOUT, DELEGATED_REPORT_INTERVAL, DelegatedProgressReporter,
        PullClaim, PullUpdate, PullWork,
    },
};
use weft_core::items::ItemFile;
use weft_ingest::jobs::{FileDelivery, JobRecord, SourceTarget};
use weft_plugin_sdk::{CancellationToken, Server};

const MIB: u64 = 1024 * 1024;
const WORKSPACE: &str = "delegated-progress-contract";
const MAC_WORKER: &str = "mac-executor-1";

#[test]
#[ignore = "only the fixture subprocess entrypoint, never a standalone acceptance case"]
fn fixture_plugin() {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let listener =
                tokio::net::UnixListener::bind(std::env::var_os("WEFT_PLUGIN_SOCKET").unwrap())
                    .unwrap();
            Server::new(Fixture)
                .unwrap()
                .serve(listener, CancellationToken::new())
                .await
                .unwrap();
        });
}

fn assert_approx(actual: Option<f64>, expected: f64, eps: f64, label: &str) {
    let value = actual.unwrap_or_else(|| panic!("{label}: expected Some({expected}), got None"));
    assert!(
        (value - expected).abs() <= eps,
        "{label}: expected {expected} +/- {eps}, got {value}"
    );
}

fn delegated_subscription_draft(worker_node: &str) -> SubscriptionDraft {
    SubscriptionDraft {
        kind: SubscriptionKind::PublicIdentity,
        title: "Delegated Creator".into(),
        source_provider: "management-fixture".into(),
        external_id: ExternalId {
            namespace: "fixture".into(),
            value: format!("delegated-source-{}", id()),
        },
        config: SubscriptionConfig {
            enabled: true,
            interval_secs: 3600,
            manual_only: false,
            execution_node_id: worker_node.into(),
            parent_item_id: None,
            account_ref: None,
            route_policy: SubscriptionRoute::Direct,
            filters: Default::default(),
            initial_window: None,
        },
    }
}

macro_rules! next_matching {
    ($stream:expr, $pred:expr) => {{
        let pred = $pred;
        loop {
            let frame = $stream
                .message()
                .await
                .expect("watch stream transport must stay open")
                .expect("watch stream must not hit EOF before matching frame")
                .to_owned_message();
            if pred(&frame) {
                break frame;
            }
        }
    }};
}

async fn wait_for_delegated_assignment(h: &Harness, worker_node: &str) -> String {
    tokio::time::timeout(Duration::from_secs(10), async {
        let mut poll = tokio::time::interval(Duration::from_millis(30));
        loop {
            poll.tick().await;
            if let Some(found) = h
                .management
                .store
                .pull_subscription_assignments(worker_node, "", 1)
                .await
                .unwrap()
                .pop()
            {
                return found.request.key.command_id;
            }
        }
    })
    .await
    .expect("NAS scheduler must emit a delegated subscription assignment")
}

async fn submit_delegated_subscription(
    h: &Harness,
    client: &rpc::UnixClient,
) -> (SubscriptionKey, String) {
    let draft = delegated_subscription_draft(MAC_WORKER);
    let entry = client
        .ensure_subscription(EnsureSubscriptionRequest {
            workspace_id: WORKSPACE.into(),
            command_id: id(),
            draft_json: serde_json::to_vec(&draft).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    let key = entry.key.into_option().unwrap();
    h.management.start_scheduler(WORKSPACE);
    let command_id = wait_for_delegated_assignment(h, MAC_WORKER).await;
    (key, command_id)
}

async fn deliver_target(
    h: &Harness,
    claim: &weft_ingest::jobs::JobClaim,
    target: &SourceTarget,
    parent_item_id: Option<String>,
    payload: &[u8],
) {
    let tmp = tempfile::NamedTempFile::new_in(h.root.path()).unwrap();
    tokio::fs::write(tmp.path(), payload).await.unwrap();
    let manifest = h
        .files
        .import_file_cancellable(tmp.path(), weft_core::CancellationToken::new())
        .await
        .unwrap();
    let guard = h.files.acquire_use().await.unwrap();
    let delivery = FileDelivery {
        command_id: id(),
        publication_scope: claim.snapshot().request.publication_scope.clone(),
        target_key: target.key(),
        source_version: target.version.clone(),
        parent_item_id,
        name: target.name.clone(),
        file: ItemFile {
            hash: manifest.hash,
            size: manifest.size,
            media_type: "application/octet-stream".into(),
        },
    };
    h.management
        .publish_subscription_pull(&claim.lease_proof(), &delivery, &guard)
        .await
        .unwrap();
}

#[tokio::test]
async fn delegated_mac_execution_streams_live_four_stage_progress_stall_disconnect_recovery_and_settlement()
 {
    let h = Harness::open().await;
    let nas_node = h.platform.identity().await.unwrap();
    let client = rpc::connect(&h.socket).await.unwrap();
    let (_sub_key, command_id) = submit_delegated_subscription(&h, &client).await;

    // Pause virtual time before claim so ProgressMeter::tokio and the 500 ms delegated
    // monitor task run deterministically without real sleeps or timing races.
    tokio::time::pause();

    let PullClaim::Assigned((_subscription_id, _start, claim)) = h
        .management
        .claim_subscription_pull(MAC_WORKER, WORKSPACE, "", None)
        .await
        .unwrap()
    else {
        panic!("expected delegated assignment to be claimed by {MAC_WORKER}");
    };
    let proof = claim.lease_proof();
    assert_eq!(proof.key.command_id, command_id);
    assert_eq!(proof.attempt, 1);

    // Record durable discovery root + targets so ListJobTargets can merge durable rows with
    // live delegated per-target stage metering.
    let root = SourceTarget {
        id: claim.snapshot().request.source.clone(),
        name: "root".into(),
        version: "1".into(),
        directory: true,
        size: None,
        public_metadata: Vec::new(),
    };
    let dir_key = root.key();
    h.management
        .record_subscription_pull(&proof, PullUpdate::Root(root))
        .await
        .unwrap();
    let _ = h
        .management
        .next_subscription_pull_work(&proof)
        .await
        .unwrap();
    let target_vid = SourceTarget {
        id: "vid-1".into(),
        name: "episode-01.mp4".into(),
        version: "v1".into(),
        directory: false,
        size: None,
        public_metadata: Vec::new(),
    };
    let target_img = SourceTarget {
        id: "img-2".into(),
        name: "cover-01.jpg".into(),
        version: "v1".into(),
        directory: false,
        size: None,
        public_metadata: Vec::new(),
    };
    let vid_key = target_vid.key();
    let img_key = target_img.key();
    h.management
        .record_subscription_pull(
            &proof,
            PullUpdate::Page {
                directory: dir_key,
                cursor: Vec::new(),
                next_cursor: Vec::new(),
                targets: vec![target_vid.clone(), target_img.clone()],
                candidate_checkpoint: b"pull-head-1".to_vec(),
                confirmed_skips: 0,
                skip_counts: Vec::new(),
                checkpoints: Vec::new(),
            },
        )
        .await
        .unwrap();

    // Observer attaches to NAS WatchJobProgress BEFORE any progress samples arrive.
    // Must immediately observe Live (NEVER InactiveUnobserved!), execution_node_id == NAS.
    let job_key = JobKey {
        command_id: command_id.clone(),
        ..Default::default()
    };
    let mut watch = client.watch_job_progress(job_key.clone()).await.unwrap();
    let initial = watch.message().await.unwrap().unwrap().to_owned_message();
    assert_eq!(initial.command_id, command_id);
    assert_eq!(initial.execution_node_id, nas_node);
    assert_eq!(initial.attempt, Some(1));
    assert!(!initial.restored);
    assert_eq!(initial.observation_status, ProgressObservationStatus::Live);
    assert_eq!(initial.state, TaskState::Running);

    let polled = client
        .get_job_progress(job_key.clone())
        .await
        .unwrap()
        .into_owned();
    assert_eq!(polled.observation_status, ProgressObservationStatus::Live);
    assert!(!polled.restored);

    let digest = client
        .get_status_digest(StatusDigestRequest {
            workspace_id: Some(WORKSPACE.into()),
            active: true,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    let active_entry = digest
        .running_jobs
        .iter()
        .find(|e| {
            e.job
                .as_option()
                .is_some_and(|j| j.command_id == command_id)
        })
        .expect("active delegated job must appear in GetStatusDigest.running_jobs");
    assert_eq!(
        active_entry
            .progress
            .as_option()
            .unwrap()
            .observation_status,
        ProgressObservationStatus::Live
    );
    assert!(active_entry.job.as_option().unwrap().can_pause);
    assert!(!active_entry.job.as_option().unwrap().can_resume);

    // Security / lease enforcement on ReportDelegatedProgress Connect RPC:
    // malformed claim token -> InvalidArgument; wrong claim token -> Aborted;
    // wrong execution_node_id -> Aborted.
    let malformed_token_err = client
        .report_delegated_progress(ReportDelegatedProgressRequest {
            workspace_id: Some(WORKSPACE.into()),
            claim_token: "not-a-valid-hex-token".into(),
            report: Some(DelegatedProgressReport {
                command_id: command_id.clone(),
                attempt: 1,
                execution_node_id: MAC_WORKER.into(),
                observation_id: "obs-bad".into(),
                sequence: 1,
                heartbeat_only: true,
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(malformed_token_err.code, ErrorCode::InvalidArgument);

    let bad_token_err = client
        .report_delegated_progress(ReportDelegatedProgressRequest {
            workspace_id: Some(WORKSPACE.into()),
            claim_token: "0".repeat(64),
            report: Some(DelegatedProgressReport {
                command_id: command_id.clone(),
                attempt: 1,
                execution_node_id: MAC_WORKER.into(),
                observation_id: "obs-bad".into(),
                sequence: 1,
                heartbeat_only: true,
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(bad_token_err.code, ErrorCode::Aborted);

    let wrong_worker_err = client
        .report_delegated_progress(ReportDelegatedProgressRequest {
            workspace_id: Some(WORKSPACE.into()),
            claim_token: proof.token.clone(),
            report: Some(DelegatedProgressReport {
                command_id: command_id.clone(),
                attempt: 1,
                execution_node_id: "other-mac".into(),
                observation_id: "obs-wrong".into(),
                sequence: 1,
                heartbeat_only: true,
                ..Default::default()
            })
            .into(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(wrong_worker_err.code, ErrorCode::Aborted);

    let reporter = DelegatedProgressReporter::new(command_id.clone(), 1, MAC_WORKER);
    reporter.set_totals(
        Some(2),
        Some(0),
        Some(true),
        None,
        Some(180 * MIB),
        TaskTotalKind::Exact,
    );

    let report_rpc = |report: DelegatedProgressReport| {
        let client = &client;
        let token = proof.token.clone();
        async move {
            client
                .report_delegated_progress(ReportDelegatedProgressRequest {
                    workspace_id: Some(WORKSPACE.into()),
                    claim_token: token,
                    report: Some(report).into(),
                    ..Default::default()
                })
                .await
                .unwrap()
                .into_owned()
        }
    };

    // -------------------------------------------------------------------------
    // STAGE 1: SourceDownload (Bytes, stage_instance = 1) via ReportDelegatedProgress RPC
    // vid-1: 20 -> 40 / 100 MiB over 5s = 4.0 MiB/s (target ETA 15s)
    // img-2: queued 0 / 80 MiB (job remaining = 140 MiB => job ETA 35s)
    // -------------------------------------------------------------------------
    reporter.set_current_target(Some(vid_key.clone()), Some("episode-01.mp4".into()));
    reporter.observe_target_stage(DelegatedTargetStageObservation {
        target_key: vid_key.clone(),
        target_name: Some("episode-01.mp4".into()),
        phase: TaskPhase::SourceDownload.into(),
        unit: TaskUnit::Bytes.into(),
        stage_state: TaskStageState::Running.into(),
        stage_instance: 1,
        completed: 20 * MIB,
        total: Some(100 * MIB),
        total_kind: TaskTotalKind::Exact.into(),
        waiting_reason: ProgressWaitingReason::None.into(),
        ..Default::default()
    });
    reporter.observe_target_stage(DelegatedTargetStageObservation {
        target_key: img_key.clone(),
        target_name: Some("cover-01.jpg".into()),
        phase: TaskPhase::SourceDownload.into(),
        unit: TaskUnit::Bytes.into(),
        stage_state: TaskStageState::Running.into(),
        stage_instance: 1,
        completed: 0,
        total: Some(80 * MIB),
        total_kind: TaskTotalKind::Exact.into(),
        waiting_reason: ProgressWaitingReason::Queued.into(),
        ..Default::default()
    });
    assert!(report_rpc(reporter.next_report()).await.accepted);

    for sec in 1..=5u64 {
        tokio::time::advance(Duration::from_secs(1)).await;
        reporter.observe_target_stage(DelegatedTargetStageObservation {
            target_key: vid_key.clone(),
            target_name: Some("episode-01.mp4".into()),
            phase: TaskPhase::SourceDownload.into(),
            unit: TaskUnit::Bytes.into(),
            stage_state: TaskStageState::Running.into(),
            stage_instance: 1,
            completed: (20 + 4 * sec) * MIB,
            total: Some(100 * MIB),
            total_kind: TaskTotalKind::Exact.into(),
            waiting_reason: ProgressWaitingReason::None.into(),
            ..Default::default()
        });
        assert!(report_rpc(reporter.next_report()).await.accepted);
    }

    let dl_frame = next_matching!(&mut watch, |f: &JobProgress| {
        f.phase == TaskPhase::SourceDownload
            && f.rate_per_sec.is_some()
            && f.stage_meters
                .iter()
                .any(|m| m.phase == TaskPhase::SourceDownload && m.completed == 40 * MIB)
    });
    assert_eq!(dl_frame.observation_status, ProgressObservationStatus::Live);
    assert!(!dl_frame.observation_stale);
    assert_eq!(dl_frame.waiting_reason, ProgressWaitingReason::None);
    assert_approx(
        dl_frame.rate_per_sec,
        4.0 * MIB as f64,
        1e-3,
        "download job rate",
    );
    assert_eq!(dl_frame.eta_seconds, Some(35)); // (180 - 40) / 4 = 35s
    assert_eq!(dl_frame.eta_basis, "source_download:bytes");
    assert!(dl_frame.source_download.is_set());

    // ListJobTargets enriches durable targets with live delegated per-target rate/ETA/stage_instance.
    let targets_page = client
        .list_job_targets(ListJobTargetsRequest {
            workspace_id: Some(WORKSPACE.into()),
            command_id: command_id.clone(),
            limit: 16,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    let vid_row = targets_page
        .targets
        .iter()
        .find(|t| t.target_key == vid_key)
        .expect("vid-1 in ListJobTargets");
    assert_eq!(vid_row.phase, TaskPhase::SourceDownload);
    assert_eq!(vid_row.stage_instance, 1);
    assert_eq!(vid_row.completed, 40 * MIB);
    assert_approx(vid_row.rate_per_sec, 4.0 * MIB as f64, 1e-3, "vid-1 rate");
    assert_eq!(vid_row.eta_seconds, Some(15)); // (100 - 40) / 4 = 15s
    let img_row = targets_page
        .targets
        .iter()
        .find(|t| t.target_key == img_key)
        .expect("img-2 in ListJobTargets");
    assert_eq!(img_row.waiting_reason, ProgressWaitingReason::Queued);
    assert_eq!(img_row.rate_per_sec, None);

    // -------------------------------------------------------------------------
    // STAGE 2: Transfer / Write (Bytes, stage_instance = 2) via heartbeat_subscription_pull_with_progress
    // Complete SourceDownload (100/100 MiB for vid-1, 80/80 MiB for img-2) and stream
    // Transfer at 10 MiB/s (0 -> 50 / 100 MiB over 5s => 10 MiB/s, ETA 5s).
    // -------------------------------------------------------------------------
    tokio::time::advance(Duration::from_secs(1)).await;
    reporter.observe_target_stage(DelegatedTargetStageObservation {
        target_key: vid_key.clone(),
        target_name: Some("episode-01.mp4".into()),
        phase: TaskPhase::SourceDownload.into(),
        unit: TaskUnit::Bytes.into(),
        stage_state: TaskStageState::Finished.into(),
        stage_instance: 1,
        completed: 100 * MIB,
        total: Some(100 * MIB),
        total_kind: TaskTotalKind::Exact.into(),
        waiting_reason: ProgressWaitingReason::None.into(),
        ..Default::default()
    });
    reporter.observe_target_stage(DelegatedTargetStageObservation {
        target_key: img_key.clone(),
        target_name: Some("cover-01.jpg".into()),
        phase: TaskPhase::SourceDownload.into(),
        unit: TaskUnit::Bytes.into(),
        stage_state: TaskStageState::Finished.into(),
        stage_instance: 1,
        completed: 80 * MIB,
        total: Some(80 * MIB),
        total_kind: TaskTotalKind::Exact.into(),
        waiting_reason: ProgressWaitingReason::None.into(),
        ..Default::default()
    });
    reporter.observe_target_stage(DelegatedTargetStageObservation {
        target_key: vid_key.clone(),
        target_name: Some("episode-01.mp4".into()),
        phase: TaskPhase::Transfer.into(),
        unit: TaskUnit::Bytes.into(),
        stage_state: TaskStageState::Running.into(),
        stage_instance: 2,
        completed: 0,
        total: Some(100 * MIB),
        total_kind: TaskTotalKind::Exact.into(),
        received_bytes: 0,
        received_total: Some(100 * MIB),
        waiting_reason: ProgressWaitingReason::None.into(),
        ..Default::default()
    });
    h.management
        .heartbeat_subscription_pull_with_progress(&proof, Some(reporter.next_report()))
        .await
        .unwrap();

    for sec in 1..=5u64 {
        tokio::time::advance(Duration::from_secs(1)).await;
        let written = sec * 10 * MIB;
        reporter.observe_target_stage(DelegatedTargetStageObservation {
            target_key: vid_key.clone(),
            target_name: Some("episode-01.mp4".into()),
            phase: TaskPhase::Transfer.into(),
            unit: TaskUnit::Bytes.into(),
            stage_state: TaskStageState::Running.into(),
            stage_instance: 2,
            completed: written,
            total: Some(100 * MIB),
            total_kind: TaskTotalKind::Exact.into(),
            received_bytes: written,
            received_total: Some(100 * MIB),
            waiting_reason: ProgressWaitingReason::None.into(),
            ..Default::default()
        });
        h.management
            .heartbeat_subscription_pull_with_progress(&proof, Some(reporter.next_report()))
            .await
            .unwrap();
    }

    let write_frame = next_matching!(&mut watch, |f: &JobProgress| {
        f.phase == TaskPhase::Transfer
            && f.stage_meters
                .iter()
                .any(|m| m.phase == TaskPhase::Transfer && m.completed == 50 * MIB)
    });
    assert_eq!(
        write_frame.observation_status,
        ProgressObservationStatus::Live
    );
    assert!(!write_frame.observation_stale);
    assert_approx(
        write_frame.rate_per_sec,
        10.0 * MIB as f64,
        1e-3,
        "transfer/write rate",
    );
    // Job durable bytes_total is 180 MiB (vid-1 100 MiB + img-2 80 MiB): (180 - 50) / 10 = 13s.
    // Meanwhile vid-1's per-target Transfer ETA is (100 - 50) / 10 = 5s.
    assert_eq!(write_frame.eta_seconds, Some(13));
    assert_eq!(write_frame.eta_basis, "transfer:bytes");
    let write_vid = write_frame
        .active_targets
        .iter()
        .find(|t| t.target_key == vid_key)
        .expect("vid-1 active target during transfer");
    assert_eq!(write_vid.eta_seconds, Some(5));
    // Independent stages tracked without double-counting SourceDownload + Transfer bytes.
    assert!(
        write_frame
            .stage_meters
            .iter()
            .any(|m| m.phase == TaskPhase::SourceDownload && m.completed == 180 * MIB)
    );
    assert!(
        write_frame
            .stage_meters
            .iter()
            .any(|m| m.phase == TaskPhase::Transfer && m.completed == 50 * MIB)
    );

    // -------------------------------------------------------------------------
    // ZERO-SPEED STALL HEARTBEAT (500 ms cadence while connected)
    // Transfer stays at 50 MiB for > 5s while Mac sends 500 ms heartbeat_only reports.
    // Must report Stalled (rate = 0.0, eta = None, observation_stale = false, Live),
    // distinct from Disconnected and distinct from InactiveUnobserved!
    // -------------------------------------------------------------------------
    for _ in 0..12 {
        tokio::time::advance(DELEGATED_REPORT_INTERVAL).await;
        let hb = reporter.next_report();
        assert!(
            hb.heartbeat_only,
            "unchanged reporter must emit heartbeat_only"
        );
        assert!(report_rpc(hb).await.accepted);
    }

    let stalled = next_matching!(&mut watch, |f: &JobProgress| {
        f.waiting_reason == ProgressWaitingReason::Stalled && f.rate_per_sec == Some(0.0)
    });
    assert_eq!(stalled.observation_status, ProgressObservationStatus::Live);
    assert!(
        !stalled.observation_stale,
        "connected stall must NOT be observation_stale"
    );
    assert_eq!(stalled.rate_per_sec, Some(0.0));
    assert_eq!(stalled.eta_seconds, None);

    // Another 500 ms stall heartbeat advances sequence & sampled_at_ms while remaining Stalled.
    tokio::time::advance(DELEGATED_REPORT_INTERVAL).await;
    assert!(report_rpc(reporter.next_report()).await.accepted);
    let stalled_next = next_matching!(&mut watch, |f: &JobProgress| f.sequence > stalled.sequence);
    assert_eq!(stalled_next.waiting_reason, ProgressWaitingReason::Stalled);
    assert_eq!(stalled_next.rate_per_sec, Some(0.0));
    assert!(!stalled_next.observation_stale);
    assert_eq!(
        stalled_next.observation_status,
        ProgressObservationStatus::Live
    );
    assert!(
        stalled_next.sampled_at_ms.unwrap_or(0) > stalled.sampled_at_ms.unwrap_or(0),
        "stall heartbeat must advance sampled_at_ms"
    );

    // -------------------------------------------------------------------------
    // DISCONNECT DETECTION (delegated reporter stops for >= DELEGATED_DISCONNECT_TIMEOUT)
    // Must emit Disconnected + observation_stale = true + rate = None + eta = None,
    // staying Live (NOT Completed, NOT InactiveUnobserved, NOT 100%).
    // -------------------------------------------------------------------------
    let silence_steps =
        (DELEGATED_DISCONNECT_TIMEOUT.as_millis() / DELEGATED_REPORT_INTERVAL.as_millis()) + 1;
    for _ in 0..silence_steps {
        tokio::time::advance(DELEGATED_REPORT_INTERVAL).await;
        tokio::task::yield_now().await;
    }
    let disconnected = next_matching!(&mut watch, |f: &JobProgress| {
        f.waiting_reason == ProgressWaitingReason::Disconnected && f.observation_stale
    });
    assert_eq!(
        disconnected.observation_status,
        ProgressObservationStatus::Live
    );
    assert!(disconnected.observation_stale);
    assert_eq!(disconnected.rate_per_sec, None);
    assert_eq!(disconnected.eta_seconds, None);
    assert_ne!(disconnected.percent, Some(100));

    // -------------------------------------------------------------------------
    // RECOVERY WHEN REPORTER RESUMES (jumped bytes 50 -> 70 MiB during disconnect)
    // First post-recovery report establishes fresh baseline (Estimating, NO speed spike!),
    // then steady +5 MiB/s produces exact 5 MiB/s and ETA = 4s.
    // -------------------------------------------------------------------------
    tokio::time::advance(Duration::from_millis(200)).await;
    reporter.observe_target_stage(DelegatedTargetStageObservation {
        target_key: vid_key.clone(),
        target_name: Some("episode-01.mp4".into()),
        phase: TaskPhase::Transfer.into(),
        unit: TaskUnit::Bytes.into(),
        stage_state: TaskStageState::Running.into(),
        stage_instance: 2,
        completed: 70 * MIB,
        total: Some(100 * MIB),
        total_kind: TaskTotalKind::Exact.into(),
        received_bytes: 70 * MIB,
        received_total: Some(100 * MIB),
        waiting_reason: ProgressWaitingReason::None.into(),
        ..Default::default()
    });
    assert!(report_rpc(reporter.next_report()).await.accepted);
    let recovered_baseline = next_matching!(&mut watch, |f: &JobProgress| {
        !f.observation_stale
            && f.stage_meters
                .iter()
                .any(|m| m.phase == TaskPhase::Transfer && m.completed == 70 * MIB)
    });
    assert_eq!(
        recovered_baseline.observation_status,
        ProgressObservationStatus::Live
    );
    assert!(!recovered_baseline.observation_stale);
    assert_eq!(
        recovered_baseline.waiting_reason,
        ProgressWaitingReason::Estimating
    );
    assert_eq!(
        recovered_baseline.rate_per_sec, None,
        "recovery baseline must NEVER emit a bogus speed spike"
    );
    assert_eq!(recovered_baseline.eta_seconds, None);

    for step in 1..=2u64 {
        tokio::time::advance(Duration::from_secs(1)).await;
        let written = (70 + 5 * step) * MIB;
        reporter.observe_target_stage(DelegatedTargetStageObservation {
            target_key: vid_key.clone(),
            target_name: Some("episode-01.mp4".into()),
            phase: TaskPhase::Transfer.into(),
            unit: TaskUnit::Bytes.into(),
            stage_state: TaskStageState::Running.into(),
            stage_instance: 2,
            completed: written,
            total: Some(100 * MIB),
            total_kind: TaskTotalKind::Exact.into(),
            received_bytes: written,
            received_total: Some(100 * MIB),
            waiting_reason: ProgressWaitingReason::None.into(),
            ..Default::default()
        });
        assert!(report_rpc(reporter.next_report()).await.accepted);
    }
    let recovered_live = next_matching!(&mut watch, |f: &JobProgress| {
        !f.observation_stale
            && f.waiting_reason == ProgressWaitingReason::None
            && f.stage_meters
                .iter()
                .any(|m| m.phase == TaskPhase::Transfer && m.completed == 80 * MIB)
    });
    assert_approx(
        recovered_live.rate_per_sec,
        5.0 * MIB as f64,
        1e-3,
        "post-recovery rate",
    );
    // Job remaining: (180 - 80) / 5 = 20s; vid-1 target remaining: (100 - 80) / 5 = 4s.
    assert_eq!(recovered_live.eta_seconds, Some(20));
    let recovered_vid = recovered_live
        .active_targets
        .iter()
        .find(|t| t.target_key == vid_key)
        .expect("vid-1 active target after recovery");
    assert_eq!(recovered_vid.eta_seconds, Some(4));

    // Finish Transfer stage for both vid-1 (100/100 MiB) and img-2 (80/80 MiB => 180/180 MiB).
    tokio::time::advance(Duration::from_secs(1)).await;
    reporter.observe_target_stage(DelegatedTargetStageObservation {
        target_key: vid_key.clone(),
        target_name: Some("episode-01.mp4".into()),
        phase: TaskPhase::Transfer.into(),
        unit: TaskUnit::Bytes.into(),
        stage_state: TaskStageState::Finished.into(),
        stage_instance: 2,
        completed: 100 * MIB,
        total: Some(100 * MIB),
        total_kind: TaskTotalKind::Exact.into(),
        received_bytes: 100 * MIB,
        received_total: Some(100 * MIB),
        waiting_reason: ProgressWaitingReason::None.into(),
        ..Default::default()
    });
    reporter.observe_target_stage(DelegatedTargetStageObservation {
        target_key: img_key.clone(),
        target_name: Some("cover-01.jpg".into()),
        phase: TaskPhase::Transfer.into(),
        unit: TaskUnit::Bytes.into(),
        stage_state: TaskStageState::Finished.into(),
        stage_instance: 2,
        completed: 80 * MIB,
        total: Some(80 * MIB),
        total_kind: TaskTotalKind::Exact.into(),
        received_bytes: 80 * MIB,
        received_total: Some(80 * MIB),
        waiting_reason: ProgressWaitingReason::None.into(),
        ..Default::default()
    });
    assert!(report_rpc(reporter.next_report()).await.accepted);

    // -------------------------------------------------------------------------
    // STAGE 3: Transcode (MediaMicroseconds, stage_instance = 3)
    // 0 -> 10_000_000 -> 20_000_000 / 60_000_000 us at 10_000_000 us/s => ETA 4s
    // -------------------------------------------------------------------------
    for step in 0..=2u64 {
        if step > 0 {
            tokio::time::advance(Duration::from_secs(1)).await;
        }
        reporter.observe_target_stage(DelegatedTargetStageObservation {
            target_key: vid_key.clone(),
            target_name: Some("episode-01.mp4".into()),
            phase: TaskPhase::Transcode.into(),
            unit: TaskUnit::MediaMicroseconds.into(),
            stage_state: TaskStageState::Running.into(),
            stage_instance: 3,
            completed: step * 10_000_000,
            total: Some(60_000_000),
            total_kind: TaskTotalKind::Exact.into(),
            waiting_reason: ProgressWaitingReason::None.into(),
            ..Default::default()
        });
        assert!(report_rpc(reporter.next_report()).await.accepted);
    }

    let transcode_frame = next_matching!(&mut watch, |f: &JobProgress| {
        f.phase == TaskPhase::Transcode
            && f.stage_meters.iter().any(|m| {
                m.phase == TaskPhase::Transcode
                    && m.unit == TaskUnit::MediaMicroseconds
                    && m.completed == 20_000_000
            })
    });
    assert_eq!(
        transcode_frame.observation_status,
        ProgressObservationStatus::Live
    );
    assert!(!transcode_frame.observation_stale);
    assert_approx(
        transcode_frame.rate_per_sec,
        10_000_000.0,
        1e-2,
        "transcode media_us/s rate",
    );
    assert_eq!(transcode_frame.eta_seconds, Some(4)); // (60 - 20) / 10 = 4s
    assert_eq!(transcode_frame.eta_basis, "transcode:media_us");

    // -------------------------------------------------------------------------
    // STAGE 4: Publish (Items, stage_instance = 4)
    // Must stay <= 99% while publishing (only terminal Succeeded permits 100%).
    // -------------------------------------------------------------------------
    tokio::time::advance(Duration::from_secs(1)).await;
    reporter.observe_target_stage(DelegatedTargetStageObservation {
        target_key: vid_key.clone(),
        target_name: Some("episode-01.mp4".into()),
        phase: TaskPhase::Transcode.into(),
        unit: TaskUnit::MediaMicroseconds.into(),
        stage_state: TaskStageState::Finished.into(),
        stage_instance: 3,
        completed: 60_000_000,
        total: Some(60_000_000),
        total_kind: TaskTotalKind::Exact.into(),
        waiting_reason: ProgressWaitingReason::None.into(),
        ..Default::default()
    });
    reporter.observe_target_stage(DelegatedTargetStageObservation {
        target_key: vid_key.clone(),
        target_name: Some("episode-01.mp4".into()),
        phase: TaskPhase::Publish.into(),
        unit: TaskUnit::Items.into(),
        stage_state: TaskStageState::Running.into(),
        stage_instance: 4,
        completed: 1,
        total: Some(1),
        total_kind: TaskTotalKind::Exact.into(),
        waiting_reason: ProgressWaitingReason::None.into(),
        ..Default::default()
    });
    reporter.observe_target_stage(DelegatedTargetStageObservation {
        target_key: img_key.clone(),
        target_name: Some("cover-01.jpg".into()),
        phase: TaskPhase::Publish.into(),
        unit: TaskUnit::Items.into(),
        stage_state: TaskStageState::Running.into(),
        stage_instance: 4,
        completed: 1,
        total: Some(1),
        total_kind: TaskTotalKind::Exact.into(),
        waiting_reason: ProgressWaitingReason::None.into(),
        ..Default::default()
    });
    assert!(report_rpc(reporter.next_report()).await.accepted);

    let publish_frame = next_matching!(&mut watch, |f: &JobProgress| f.phase == TaskPhase::Publish);
    assert_eq!(
        publish_frame.observation_status,
        ProgressObservationStatus::Live
    );
    assert!(!publish_frame.observation_stale);
    assert!(
        publish_frame.percent.unwrap_or(0) <= 99,
        "pre-terminal Publish must never promote to 100%, got {:?}",
        publish_frame.percent
    );

    // -------------------------------------------------------------------------
    // FINAL SETTLEMENT: deliver both targets + complete_subscription_pull delivers
    // terminal Succeeded with Job receipt and closes WatchJobProgress cleanly.
    // -------------------------------------------------------------------------
    tokio::time::resume();
    let mut delivered = 0usize;
    loop {
        match h
            .management
            .next_subscription_pull_work(&proof)
            .await
            .unwrap()
        {
            PullWork::File {
                target,
                parent_item_id,
                name: _,
            } => {
                h.management
                    .record_subscription_pull(&proof, PullUpdate::Resolved(target.clone()))
                    .await
                    .unwrap();
                deliver_target(&h, &claim, &target, parent_item_id, b"synthetic payload").await;
                delivered += 1;
            }
            PullWork::Complete => break,
            _ => panic!("unexpected delegated work state during settlement"),
        }
    }
    assert_eq!(delivered, 2);
    h.management
        .complete_subscription_pull(&proof)
        .await
        .unwrap();

    let terminal = tokio::time::timeout(Duration::from_secs(5), async {
        next_matching!(&mut watch, |f: &JobProgress| f.state
            == TaskState::Succeeded)
    })
    .await
    .expect("WatchJobProgress must receive terminal Succeeded frame");
    assert_eq!(terminal.phase, TaskPhase::Done);
    assert_eq!(
        terminal.observation_status,
        ProgressObservationStatus::Completed
    );
    assert_eq!(terminal.percent, Some(100));
    assert_eq!(terminal.eta_seconds, Some(0));
    assert!(!terminal.observation_stale);
    match terminal.result {
        Some(job_progress::Result::Job(job)) => {
            assert_eq!(job.command_id, command_id);
            assert_eq!(job.state, "completed");
            assert!(!job.can_pause);
            assert!(!job.can_resume);
        }
        other => panic!("expected terminal Job receipt, got {other:?}"),
    }
    assert!(
        tokio::time::timeout(Duration::from_secs(5), watch.message())
            .await
            .unwrap()
            .unwrap()
            .is_none(),
        "WatchJobProgress must close cleanly after terminal frame"
    );

    let post_poll = client.get_job_progress(job_key).await.unwrap().into_owned();
    assert_eq!(
        post_poll.observation_status,
        ProgressObservationStatus::Completed
    );
    assert_eq!(post_poll.state, TaskState::Succeeded);

    drop(watch);
    drop(client);
    assert_eq!(h.finish().await, None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn server_authoritative_can_pause_and_can_resume_contrasts_uuid_oneshot_capture_and_restartable_jobs()
 {
    let h = Harness::open().await;
    let nas_node = h.platform.identity().await.unwrap();
    let client = rpc::connect(&h.socket).await.unwrap();

    // -------------------------------------------------------------------------
    // 1) Non-restartable one-shot capture with a UUID source_id and a non-browser
    //    provider ("management-fixture"). Server must determine restartability from
    //    real binding state, NEVER from source_id prefix or provider string.
    // -------------------------------------------------------------------------
    let uuid_source = Source {
        id: id(), // UUIDv7 — no "browser:" prefix!
        workspace_id: WORKSPACE.into(),
        provider: "management-fixture".into(),
        execution_node_id: nas_node.clone(),
        remote_id: "file".into(),
        label: "One-shot UUID Capture".into(),
        entry_name: "capture.bin".into(),
        enabled: true,
        ..Default::default()
    };
    h.management
        .store
        .mutate(mutation(uuid_source.clone()))
        .await
        .unwrap();
    let oneshot_cmd = id();
    let submitted_oneshot = h
        .management
        .submit(Submit {
            start: Some(false),
            command_id: oneshot_cmd.clone(),
            source_id: uuid_source.id.clone(),
            artifact: "v1".into(),
            max_file_bytes: 1024 * 1024,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(submitted_oneshot.state, "pending");
    assert!(!submitted_oneshot.can_pause);
    assert!(!submitted_oneshot.can_resume);

    let fetched_oneshot = client
        .get_job(JobKey {
            command_id: oneshot_cmd.clone(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert!(!fetched_oneshot.can_pause);
    assert!(!fetched_oneshot.can_resume);

    let listed = client
        .list_jobs(JobPage {
            workspace_id: Some(WORKSPACE.into()),
            limit: 32,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    let listed_oneshot = listed
        .jobs
        .iter()
        .find(|j| j.command_id == oneshot_cmd)
        .expect("one-shot job in ListJobs");
    assert!(!listed_oneshot.can_pause);
    assert!(!listed_oneshot.can_resume);

    let digest = client
        .get_status_digest(StatusDigestRequest {
            workspace_id: Some(WORKSPACE.into()),
            active: true,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    let digest_oneshot = digest
        .queued_jobs
        .iter()
        .chain(digest.running_jobs.iter())
        .find_map(|e| e.job.as_option().filter(|j| j.command_id == oneshot_cmd))
        .expect("one-shot job in GetStatusDigest");
    assert!(!digest_oneshot.can_pause);
    assert!(!digest_oneshot.can_resume);

    // PauseJob MUST reject cleanly rather than stranding the job in an unresumable paused state.
    let pause_err = client
        .pause_job(JobKey {
            command_id: oneshot_cmd.clone(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(pause_err.code, ErrorCode::FailedPrecondition);

    let still_pending = client
        .get_job(JobKey {
            command_id: oneshot_cmd.clone(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(still_pending.state, "pending");
    assert!(!still_pending.paused_by_user);
    assert!(!still_pending.can_pause);
    assert!(!still_pending.can_resume);

    let resume_err = client
        .resume_job(JobKey {
            command_id: oneshot_cmd.clone(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(resume_err.code, ErrorCode::FailedPrecondition);

    // -------------------------------------------------------------------------
    // 2) Normal restartable subscription job:
    //    pending -> can_pause = true, can_resume = false
    //    paused  -> can_pause = false, can_resume = true
    //    resumed -> can_pause = true, can_resume = false
    //    running (delegated) -> can_pause = true; PauseJob settles live watch to Paused
    //    completed -> can_pause = false, can_resume = false
    // -------------------------------------------------------------------------
    let (_sub_key, sub_cmd) = submit_delegated_subscription(&h, &client).await;

    let sub_pending = client
        .get_job(JobKey {
            command_id: sub_cmd.clone(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(sub_pending.state, "pending");
    assert!(sub_pending.can_pause);
    assert!(!sub_pending.can_resume);

    let digest_sub = client
        .get_status_digest(StatusDigestRequest {
            workspace_id: Some(WORKSPACE.into()),
            active: true,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    let sub_in_digest = digest_sub
        .queued_jobs
        .iter()
        .chain(digest_sub.running_jobs.iter())
        .find_map(|e| e.job.as_option().filter(|j| j.command_id == sub_cmd))
        .expect("subscription job in GetStatusDigest");
    assert!(sub_in_digest.can_pause);
    assert!(!sub_in_digest.can_resume);

    let sub_paused = client
        .pause_job(JobKey {
            command_id: sub_cmd.clone(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(sub_paused.state, "paused");
    assert!(sub_paused.paused_by_user);
    assert!(!sub_paused.can_pause);
    assert!(sub_paused.can_resume);

    let sub_paused_get = client
        .get_job(JobKey {
            command_id: sub_cmd.clone(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert!(!sub_paused_get.can_pause);
    assert!(sub_paused_get.can_resume);

    let sub_resumed = client
        .resume_job(JobKey {
            command_id: sub_cmd.clone(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(sub_resumed.state, "pending");
    assert!(!sub_resumed.paused_by_user);
    assert!(sub_resumed.can_pause);
    assert!(!sub_resumed.can_resume);

    // Claim the delegated subscription run so it enters `running`, attach watch stream,
    // pause while running, verify watch settles to Paused, then resume & complete.
    let PullClaim::Assigned((_, _, claim_1)) = h
        .management
        .claim_subscription_pull(MAC_WORKER, WORKSPACE, "", None)
        .await
        .unwrap()
    else {
        panic!("expected subscription job claim");
    };
    let sub_running = client
        .get_job(JobKey {
            command_id: sub_cmd.clone(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(sub_running.state, "running");
    assert!(sub_running.can_pause);
    assert!(!sub_running.can_resume);

    let mut sub_watch = client
        .watch_job_progress(JobKey {
            command_id: sub_cmd.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    let live = sub_watch
        .message()
        .await
        .unwrap()
        .unwrap()
        .to_owned_message();
    assert_eq!(live.observation_status, ProgressObservationStatus::Live);

    let paused_running = client
        .pause_job(JobKey {
            command_id: sub_cmd.clone(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(paused_running.state, "paused");
    assert!(!paused_running.can_pause);
    assert!(paused_running.can_resume);

    let paused_watch_frame = tokio::time::timeout(Duration::from_secs(5), async {
        next_matching!(&mut sub_watch, |f: &JobProgress| f.state
            == TaskState::Paused)
    })
    .await
    .expect("pausing a running delegated job must settle watch stream to Paused");
    assert_eq!(
        paused_watch_frame.observation_status,
        ProgressObservationStatus::Completed
    );
    drop(claim_1);
    drop(sub_watch);

    let resumed_again = client
        .resume_job(JobKey {
            command_id: sub_cmd.clone(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(resumed_again.state, "pending");
    assert!(resumed_again.can_pause);
    assert!(!resumed_again.can_resume);

    let PullClaim::Assigned((_, _, claim_2)) = h
        .management
        .claim_subscription_pull(MAC_WORKER, WORKSPACE, "", None)
        .await
        .unwrap()
    else {
        panic!("expected resumed subscription job to be claimable again");
    };
    let proof_2 = claim_2.lease_proof();
    let root = SourceTarget {
        id: claim_2.snapshot().request.source.clone(),
        name: "root".into(),
        version: "1".into(),
        directory: true,
        size: None,
        public_metadata: Vec::new(),
    };
    let dir_key = root.key();
    h.management
        .record_subscription_pull(&proof_2, PullUpdate::Root(root))
        .await
        .unwrap();
    let _ = h
        .management
        .next_subscription_pull_work(&proof_2)
        .await
        .unwrap();
    h.management
        .record_subscription_pull(
            &proof_2,
            PullUpdate::Page {
                directory: dir_key,
                cursor: Vec::new(),
                next_cursor: Vec::new(),
                targets: Vec::new(),
                candidate_checkpoint: b"pull-head-done".to_vec(),
                confirmed_skips: 0,
                skip_counts: Vec::new(),
                checkpoints: Vec::new(),
            },
        )
        .await
        .unwrap();
    h.management
        .complete_subscription_pull(&proof_2)
        .await
        .unwrap();
    let completed = client
        .get_job(JobKey {
            command_id: sub_cmd.clone(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(completed.state, "completed");
    assert!(!completed.can_pause);
    assert!(!completed.can_resume);

    // -------------------------------------------------------------------------
    // 3) Ordinary non-subscription job becomes pause/resume-capable once Start
    //    persists restartable selectors (`captured_file = None`).
    // -------------------------------------------------------------------------
    let restartable_source = Source {
        id: id(),
        workspace_id: WORKSPACE.into(),
        provider: "management-fixture".into(),
        execution_node_id: nas_node,
        remote_id: "progress-gated".into(),
        label: "Ordinary Restartable".into(),
        entry_name: "fixture.bin".into(),
        enabled: true,
        ..Default::default()
    };
    h.management
        .store
        .mutate(mutation(restartable_source.clone()))
        .await
        .unwrap();
    let ordinary_cmd = id();
    let ordinary_pending = h
        .management
        .submit(Submit {
            start: Some(false),
            command_id: ordinary_cmd.clone(),
            source_id: restartable_source.id,
            artifact: "v1".into(),
            max_file_bytes: 1024 * 1024,
            ..Default::default()
        })
        .await
        .unwrap();
    // Before Start persists recovery_start, it is not restartable yet.
    assert!(!ordinary_pending.can_pause);
    assert!(!ordinary_pending.can_resume);

    let exec = h.management.start(start(&ordinary_cmd)).await.unwrap();
    // Wait until the fixture plugin enters its first gate so the job is actively running.
    let (mut gate_stream, _) = tokio::time::timeout(Duration::from_secs(5), h.events.accept())
        .await
        .unwrap()
        .unwrap();
    let mut marker = [0u8; 1];
    gate_stream.read_exact(&mut marker).await.unwrap();

    let ordinary_running = client
        .get_job(JobKey {
            command_id: ordinary_cmd.clone(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(ordinary_running.state, "running");
    assert!(ordinary_running.can_pause);
    assert!(!ordinary_running.can_resume);

    // Pause cleanly while the gated plugin execution is still active.
    let ordinary_paused = client
        .pause_job(JobKey {
            command_id: ordinary_cmd.clone(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    let _ = gate_stream.write_all(b"g").await;
    drop(gate_stream);
    let _ = exec.wait().await;
    assert_eq!(ordinary_paused.state, "paused");
    assert!(!ordinary_paused.can_pause);
    assert!(ordinary_paused.can_resume);

    drop(client);
    assert_eq!(h.finish().await, None);
}

#[tokio::test]
async fn delegated_interleaved_heartbeat_only_frames_do_not_reset_rate_windows() {
    let h = Harness::open().await;
    let client = rpc::connect(&h.socket).await.unwrap();
    let (_sub_key, command_id) = submit_delegated_subscription(&h, &client).await;

    tokio::time::pause();

    let PullClaim::Assigned((_, _, claim)) = h
        .management
        .claim_subscription_pull(MAC_WORKER, WORKSPACE, "", None)
        .await
        .unwrap()
    else {
        panic!("expected delegated assignment");
    };
    let proof = claim.lease_proof();
    let root = SourceTarget {
        id: claim.snapshot().request.source.clone(),
        name: "root".into(),
        version: "1".into(),
        directory: true,
        size: None,
        public_metadata: Vec::new(),
    };
    let dir_key = root.key();
    h.management
        .record_subscription_pull(&proof, PullUpdate::Root(root))
        .await
        .unwrap();
    let _ = h
        .management
        .next_subscription_pull_work(&proof)
        .await
        .unwrap();
    let target = SourceTarget {
        id: "vid-steady".into(),
        name: "steady.mp4".into(),
        version: "v1".into(),
        directory: false,
        size: Some(100 * MIB),
        public_metadata: Vec::new(),
    };
    let target_key = target.key();
    h.management
        .record_subscription_pull(
            &proof,
            PullUpdate::Page {
                directory: dir_key,
                cursor: Vec::new(),
                next_cursor: Vec::new(),
                targets: vec![target],
                candidate_checkpoint: b"steady-head".to_vec(),
                confirmed_skips: 0,
                skip_counts: Vec::new(),
                checkpoints: Vec::new(),
            },
        )
        .await
        .unwrap();

    let mut watch = client
        .watch_job_progress(JobKey {
            command_id: command_id.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    let _initial = watch.message().await.unwrap().unwrap();

    let reporter = DelegatedProgressReporter::new(command_id.clone(), 1, MAC_WORKER);
    let send = |report: DelegatedProgressReport| {
        let client = &client;
        let token = proof.token.clone();
        async move {
            client
                .report_delegated_progress(ReportDelegatedProgressRequest {
                    workspace_id: Some(WORKSPACE.into()),
                    claim_token: token,
                    report: Some(report).into(),
                    ..Default::default()
                })
                .await
                .unwrap()
                .into_owned()
        }
    };

    // seq 1: data (0 MiB)
    reporter.observe_target_stage(DelegatedTargetStageObservation {
        target_key: target_key.clone(),
        target_name: Some("steady.mp4".into()),
        phase: TaskPhase::Transfer.into(),
        unit: TaskUnit::Bytes.into(),
        stage_state: TaskStageState::Running.into(),
        stage_instance: 1,
        completed: 0,
        total: Some(100 * MIB),
        total_kind: TaskTotalKind::Exact.into(),
        waiting_reason: ProgressWaitingReason::None.into(),
        received_bytes: 0,
        received_total: Some(100 * MIB),
        ..Default::default()
    });
    let r1 = reporter.next_report();
    assert!(!r1.heartbeat_only);
    assert_eq!(r1.sequence, 1);
    assert!(send(r1).await.accepted);

    // Interleave 500 ms heartbeat_only frames (seq 2, 4, 6, 8) between 1 s data frames (seq 3, 5, 7, 9).
    // Rate must stay steady at 10 MiB/s with ZERO sequence_gap window resets!
    for sec in 1..=4u64 {
        tokio::time::advance(Duration::from_millis(500)).await;
        let hb = reporter.next_report();
        assert!(hb.heartbeat_only, "interleaved tick must be heartbeat_only");
        assert_eq!(hb.sequence, sec * 2);
        assert!(send(hb).await.accepted);

        tokio::time::advance(Duration::from_millis(500)).await;
        let done = sec * 10 * MIB;
        reporter.observe_target_stage(DelegatedTargetStageObservation {
            target_key: target_key.clone(),
            target_name: Some("steady.mp4".into()),
            phase: TaskPhase::Transfer.into(),
            unit: TaskUnit::Bytes.into(),
            stage_state: TaskStageState::Running.into(),
            stage_instance: 1,
            completed: done,
            total: Some(100 * MIB),
            total_kind: TaskTotalKind::Exact.into(),
            waiting_reason: ProgressWaitingReason::None.into(),
            received_bytes: done,
            received_total: Some(100 * MIB),
            ..Default::default()
        });
        let data = reporter.next_report();
        assert!(!data.heartbeat_only);
        assert_eq!(data.sequence, sec * 2 + 1);
        assert!(send(data).await.accepted);

        if sec >= 2 {
            let frame = next_matching!(&mut watch, |f: &JobProgress| {
                f.stage_meters
                    .iter()
                    .any(|m| m.phase == TaskPhase::Transfer && m.completed == done)
            });
            assert_eq!(
                frame.waiting_reason,
                ProgressWaitingReason::None,
                "sec={sec}: heartbeat_only must NEVER trigger sequence_gap / Estimating reset"
            );
            assert_approx(
                frame.rate_per_sec,
                10.0 * MIB as f64,
                1e-3,
                "steady rate across interleaved heartbeats",
            );
            assert_eq!(
                frame.eta_seconds,
                Some(10 - sec),
                "sec={sec}: ETA must remain steady across interleaved heartbeats"
            );
            let active = frame
                .active_targets
                .iter()
                .find(|t| t.target_key == target_key)
                .expect("active target present");
            assert_approx(
                active.rate_per_sec,
                10.0 * MIB as f64,
                1e-3,
                "target steady rate across interleaved heartbeats",
            );
            assert_eq!(active.eta_seconds, Some(10 - sec));
        }
    }

    tokio::time::resume();
    drop(watch);
    drop(client);
    assert_eq!(h.finish().await, None);
}

#[tokio::test]
async fn delegated_unknown_reporter_totals_preserve_durable_exact_totals_and_eta() {
    let h = Harness::open().await;
    let client = rpc::connect(&h.socket).await.unwrap();
    let (_sub_key, command_id) = submit_delegated_subscription(&h, &client).await;

    tokio::time::pause();

    let PullClaim::Assigned((_, _, claim)) = h
        .management
        .claim_subscription_pull(MAC_WORKER, WORKSPACE, "", None)
        .await
        .unwrap()
    else {
        panic!("expected delegated assignment");
    };
    let proof = claim.lease_proof();
    let root = SourceTarget {
        id: claim.snapshot().request.source.clone(),
        name: "root".into(),
        version: "1".into(),
        directory: true,
        size: None,
        public_metadata: Vec::new(),
    };
    let dir_key = root.key();
    h.management
        .record_subscription_pull(&proof, PullUpdate::Root(root))
        .await
        .unwrap();
    let _ = h
        .management
        .next_subscription_pull_work(&proof)
        .await
        .unwrap();
    let active_file = SourceTarget {
        id: "active-a".into(),
        name: "active-a.mp4".into(),
        version: "v1".into(),
        directory: false,
        size: Some(60 * MIB),
        public_metadata: Vec::new(),
    };
    let queued_file = SourceTarget {
        id: "queued-b".into(),
        name: "queued-b.mp4".into(),
        version: "v1".into(),
        directory: false,
        size: Some(40 * MIB),
        public_metadata: Vec::new(),
    };
    let active_key = active_file.key();
    h.management
        .record_subscription_pull(
            &proof,
            PullUpdate::Page {
                directory: dir_key,
                cursor: Vec::new(),
                next_cursor: Vec::new(),
                targets: vec![active_file, queued_file],
                candidate_checkpoint: b"totals-head".to_vec(),
                confirmed_skips: 0,
                skip_counts: Vec::new(),
                checkpoints: Vec::new(),
            },
        )
        .await
        .unwrap();

    let mut watch = client
        .watch_job_progress(JobKey {
            command_id: command_id.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    let _initial = watch.message().await.unwrap().unwrap();

    // Reporter NEVER calls set_totals() (and on step 2 explicitly sends TaskTotalKind::Unknown)
    // while queued-b remains completely unobserved by the reporter.
    let reporter = DelegatedProgressReporter::new(command_id.clone(), 1, MAC_WORKER);
    for sec in 0..=4u64 {
        if sec > 0 {
            tokio::time::advance(Duration::from_secs(1)).await;
        }
        if sec == 2 {
            reporter.set_totals(None, None, None, None, None, TaskTotalKind::Unknown);
        }
        let done = sec * 5 * MIB;
        reporter.observe_target_stage(DelegatedTargetStageObservation {
            target_key: active_key.clone(),
            target_name: Some("active-a.mp4".into()),
            phase: TaskPhase::Transfer.into(),
            unit: TaskUnit::Bytes.into(),
            stage_state: TaskStageState::Running.into(),
            stage_instance: 1,
            completed: done,
            total: Some(60 * MIB),
            total_kind: TaskTotalKind::Exact.into(),
            waiting_reason: ProgressWaitingReason::None.into(),
            received_bytes: done,
            received_total: Some(60 * MIB),
            ..Default::default()
        });
        let resp = client
            .report_delegated_progress(ReportDelegatedProgressRequest {
                workspace_id: Some(WORKSPACE.into()),
                claim_token: proof.token.clone(),
                report: Some(reporter.next_report()).into(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_owned();
        assert!(resp.accepted);
    }

    let frame = next_matching!(&mut watch, |f: &JobProgress| {
        f.stage_meters
            .iter()
            .any(|m| m.phase == TaskPhase::Transfer && m.completed == 20 * MIB)
    });
    assert_eq!(
        frame.total_kind,
        TaskTotalKind::Exact,
        "durable Exact total_kind must never be downgraded to Unknown"
    );
    assert_eq!(frame.bytes_total, Some(100 * MIB));
    assert_eq!(frame.targets_known, 2);
    assert!(frame.targets_final);
    assert_approx(frame.rate_per_sec, 5.0 * MIB as f64, 1e-3, "job rate");
    // Job remaining includes queued unobserved queued-b: (100 - 20) / 5 = 16s.
    assert_eq!(frame.eta_seconds, Some(16));

    tokio::time::resume();
    drop(watch);
    drop(client);
    assert_eq!(h.finish().await, None);
}

#[tokio::test]
async fn delegated_terminal_targets_depart_active_set_and_support_over_128_targets() {
    let h = Harness::open().await;
    let client = rpc::connect(&h.socket).await.unwrap();
    let (_sub_key, command_id) = submit_delegated_subscription(&h, &client).await;

    tokio::time::pause();

    let PullClaim::Assigned((_, _, claim)) = h
        .management
        .claim_subscription_pull(MAC_WORKER, WORKSPACE, "", None)
        .await
        .unwrap()
    else {
        panic!("expected delegated assignment");
    };
    let proof = claim.lease_proof();

    let mut watch = client
        .watch_job_progress(JobKey {
            command_id: command_id.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    let _initial = watch.message().await.unwrap().unwrap();

    let reporter = DelegatedProgressReporter::new(command_id.clone(), 1, MAC_WORKER);
    let send = |report: DelegatedProgressReport| {
        let client = &client;
        let token = proof.token.clone();
        async move {
            client
                .report_delegated_progress(ReportDelegatedProgressRequest {
                    workspace_id: Some(WORKSPACE.into()),
                    claim_token: token,
                    report: Some(report).into(),
                    ..Default::default()
                })
                .await
                .unwrap()
                .into_owned()
        }
    };

    // Process 159 targets (well past the 128-target cap), mixing Succeeded, Failed, and Cancelled.
    for idx in 0..159usize {
        let key = format!("{idx:064x}");
        let name = format!("item-{idx:03}.mp4");
        tokio::time::advance(Duration::from_millis(100)).await;
        reporter.observe_target_stage(DelegatedTargetStageObservation {
            target_key: key.clone(),
            target_name: Some(name.clone()),
            phase: TaskPhase::Transfer.into(),
            unit: TaskUnit::Bytes.into(),
            stage_state: TaskStageState::Running.into(),
            stage_instance: 1,
            completed: 5 * MIB,
            total: Some(10 * MIB),
            total_kind: TaskTotalKind::Exact.into(),
            waiting_reason: ProgressWaitingReason::None.into(),
            received_bytes: 5 * MIB,
            received_total: Some(10 * MIB),
            target_status: TaskState::Running.into(),
            ..Default::default()
        });
        assert!(send(reporter.next_report()).await.accepted);

        tokio::time::advance(Duration::from_millis(100)).await;
        if idx % 5 == 0 {
            reporter.finish_target(&key, TaskState::Failed);
        } else if idx % 7 == 0 {
            reporter.finish_target(&key, TaskState::Cancelled);
        } else {
            reporter.observe_target_stage(DelegatedTargetStageObservation {
                target_key: key,
                target_name: Some(name),
                phase: TaskPhase::Publish.into(),
                unit: TaskUnit::Items.into(),
                stage_state: TaskStageState::Finished.into(),
                stage_instance: 1,
                completed: 1,
                total: Some(1),
                total_kind: TaskTotalKind::Exact.into(),
                waiting_reason: ProgressWaitingReason::None.into(),
                target_status: TaskState::Succeeded.into(),
                ..Default::default()
            });
        }
        assert!(send(reporter.next_report()).await.accepted);
    }

    // Target #159 (slot > 128!) must still report live progress, rate, and ETA while all 159
    // prior completed/failed/cancelled targets have departed `active_targets`.
    let target_159 = format!("{:064x}", 159usize);
    for step in 0..=3u64 {
        tokio::time::advance(Duration::from_secs(1)).await;
        let done = step * 2 * MIB;
        reporter.observe_target_stage(DelegatedTargetStageObservation {
            target_key: target_159.clone(),
            target_name: Some("item-159.mp4".into()),
            phase: TaskPhase::Transfer.into(),
            unit: TaskUnit::Bytes.into(),
            stage_state: TaskStageState::Running.into(),
            stage_instance: 1,
            completed: done,
            total: Some(10 * MIB),
            total_kind: TaskTotalKind::Exact.into(),
            waiting_reason: ProgressWaitingReason::None.into(),
            received_bytes: done,
            received_total: Some(10 * MIB),
            target_status: TaskState::Running.into(),
            ..Default::default()
        });
        assert!(send(reporter.next_report()).await.accepted);
    }

    let frame = next_matching!(&mut watch, |f: &JobProgress| {
        f.active_targets
            .iter()
            .any(|t| t.target_key == target_159 && t.stage.completed == 6 * MIB)
    });
    assert_eq!(
        frame.active_targets.len(),
        1,
        "completed/failed/cancelled targets must depart active_targets cleanly; got {}",
        frame.active_targets.len()
    );
    let active_159 = &frame.active_targets[0];
    assert_eq!(active_159.target_key, target_159);
    assert_eq!(active_159.stage.completed, 6 * MIB);
    assert_approx(
        active_159.rate_per_sec,
        2.0 * MIB as f64,
        1e-3,
        "target #159 live rate",
    );
    assert_eq!(active_159.eta_seconds, Some(2)); // (10 - 6) / 2 = 2s

    tokio::time::resume();
    drop(watch);
    drop(client);
    assert_eq!(h.finish().await, None);
}

#[tokio::test]
async fn delegated_invalid_heartbeat_does_not_renew_lease_and_stale_report_cannot_resurrect_paused_watch()
 {
    let h = Harness::open().await;
    let client = rpc::connect(&h.socket).await.unwrap();
    let (_sub_key, command_id) = submit_delegated_subscription(&h, &client).await;

    let PullClaim::Assigned((_, _, claim)) = h
        .management
        .claim_subscription_pull(MAC_WORKER, WORKSPACE, "", None)
        .await
        .unwrap()
    else {
        panic!("expected delegated assignment");
    };
    let proof = claim.lease_proof();

    let lease_expiry = |record: JobRecord| match record {
        JobRecord::Full(s) => s.lease_until_ms.expect("active lease_until_ms"),
        other => panic!("expected Full job record, got {other:?}"),
    };
    let initial_expiry = lease_expiry(h.ingest.jobs().query(&proof.key).await.unwrap());
    tokio::time::sleep(Duration::from_millis(30)).await;

    // 1) Invalid report (wrong worker_node_id) on heartbeat_subscription_pull_with_progress
    //    must reject BEFORE renewing the lease in SQLite!
    let wrong_worker_report = DelegatedProgressReport {
        command_id: command_id.clone(),
        attempt: proof.attempt,
        execution_node_id: "spoofed-mac".into(),
        observation_id: "obs-bad".into(),
        sequence: 1,
        heartbeat_only: true,
        ..Default::default()
    };
    assert!(
        h.management
            .heartbeat_subscription_pull_with_progress(&proof, Some(wrong_worker_report))
            .await
            .is_err()
    );
    let after_bad_worker = lease_expiry(h.ingest.jobs().query(&proof.key).await.unwrap());
    assert_eq!(
        after_bad_worker, initial_expiry,
        "invalid progress report must NEVER extend lease expiration"
    );

    // 2) Pause the running delegated job -> watch settles to Paused.
    //    Stale reports from the paused attempt must fail AND never resurrect the watch.
    let mut watch = client
        .watch_job_progress(JobKey {
            command_id: command_id.clone(),
            ..Default::default()
        })
        .await
        .unwrap();
    let live = watch.message().await.unwrap().unwrap().to_owned_message();
    assert_eq!(live.observation_status, ProgressObservationStatus::Live);

    let paused = client
        .pause_job(JobKey {
            command_id: command_id.clone(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(paused.state, "paused");

    let settled = tokio::time::timeout(Duration::from_secs(5), async {
        next_matching!(&mut watch, |f: &JobProgress| f.state == TaskState::Paused)
    })
    .await
    .expect("pause must settle watch");
    assert_eq!(
        settled.observation_status,
        ProgressObservationStatus::Completed
    );

    let stale_report = DelegatedProgressReport {
        command_id: command_id.clone(),
        attempt: proof.attempt,
        execution_node_id: MAC_WORKER.into(),
        observation_id: "obs-stale".into(),
        sequence: 2,
        heartbeat_only: true,
        ..Default::default()
    };
    let stale_rpc_err = client
        .report_delegated_progress(ReportDelegatedProgressRequest {
            workspace_id: Some(WORKSPACE.into()),
            claim_token: proof.token.clone(),
            report: Some(stale_report.clone()).into(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(stale_rpc_err.code, ErrorCode::Aborted);
    assert!(
        h.management
            .heartbeat_subscription_pull_with_progress(&proof, Some(stale_report))
            .await
            .is_err()
    );

    let post_pause = client
        .get_job_progress(JobKey {
            command_id: command_id.clone(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(post_pause.state, TaskState::Paused);
    assert_eq!(
        post_pause.observation_status,
        ProgressObservationStatus::Completed
    );

    drop(watch);
    drop(client);
    assert_eq!(h.finish().await, None);
}

#[tokio::test]
async fn management_close_drains_active_delegated_watch_without_hanging() {
    let h = Harness::open().await;
    let client = rpc::connect(&h.socket).await.unwrap();
    let (_sub_key, command_id) = submit_delegated_subscription(&h, &client).await;

    let PullClaim::Assigned((_, _, _claim)) = h
        .management
        .claim_subscription_pull(MAC_WORKER, WORKSPACE, "", None)
        .await
        .unwrap()
    else {
        panic!("expected delegated assignment");
    };

    // Keep an extra Arc<Management> alive across close() to verify watchers do NOT hang
    // waiting for Management to be dropped!
    let keep_alive = Arc::clone(&h.management);
    let mut watch = h.management.watch_progress(&command_id).await.unwrap();
    let live = watch.message().await.expect("initial live delegated frame");
    assert_eq!(live.observation_status, ProgressObservationStatus::Live);

    // Run close() while keep_alive still holds Arc<Management>.
    h.transport_stop.cancel();
    h.server.await.unwrap().unwrap();
    let close_res = keep_alive.close().await;
    assert!(
        close_res.is_ok(),
        "close must succeed cleanly: {close_res:?}"
    );

    // Active watcher must promptly terminate (terminal shutdown frame -> EOF), NEVER hang.
    let mut frames = 0usize;
    tokio::time::timeout(Duration::from_secs(2), async {
        while let Some(frame) = watch.message().await {
            frames += 1;
            if frame.state == TaskState::Failed {
                break;
            }
        }
        assert!(watch.message().await.is_none());
    })
    .await
    .expect("Management::close must drain active delegated watchers without hanging");
    assert!(frames >= 1);

    drop(client);
    drop(keep_alive);
}

struct NoopPlacementProcessor;

impl PlacementProcessor for NoopPlacementProcessor {
    fn process(
        &self,
        _store: ManagementStore,
        _placement: PlacementSnapshot,
        _cancel: CancellationToken,
        _shutdown: CancellationToken,
    ) -> BoxFuture<'static, trove_management::Result<()>> {
        Box::pin(async { Ok(()) })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn server_authoritative_capabilities_cover_placement_recovery_disabled_subscriptions_and_digest_parity()
 {
    let h = Harness::open().await;
    h.initialize_catalog(WORKSPACE).await;
    let nas_node = h.platform.identity().await.unwrap();
    let client = rpc::connect(&h.socket).await.unwrap();

    // 1) Placement recovery callback IS registered (`Some`), returning `Some` for `Original`
    //    and `None` for `Mp4StreamCopy` (modeling a host lacking remux capability).
    let files = Arc::clone(&h.files);
    let recovery: PlacementRecovery = Arc::new(move |snapshot: &PlacementSnapshot| match snapshot
        .intent
        .processing
    {
        Processing::Original => Some((
            Arc::new(NoopPlacementProcessor) as Arc<dyn PlacementProcessor>,
            Arc::clone(&files),
        )),
        Processing::Mp4StreamCopy { .. } => None,
    });
    h.management.set_placement_recovery(recovery).await.unwrap();

    let source_a = Source {
        id: id(),
        workspace_id: WORKSPACE.into(),
        provider: "management-fixture".into(),
        execution_node_id: nas_node.clone(),
        remote_id: "progress-gated".into(),
        label: "Placement Source".into(),
        entry_name: "fixture.bin".into(),
        enabled: true,
        ..Default::default()
    };
    let rev_a = h
        .management
        .store
        .mutate(mutation(source_a.clone()))
        .await
        .unwrap()
        .record
        .revision;

    let expected_root = SourceTarget {
        id: "progress-gated".into(),
        name: "fixture.bin".into(),
        version: "v1".into(),
        directory: false,
        size: Some(CONTENT.len() as u64),
        public_metadata: Vec::new(),
    };

    let remux_cmd = id();
    let remux_key = PlacementKey {
        execution_node_id: nas_node.clone(),
        job: weft_ingest::JobKey {
            namespace: "trove".into(),
            command_id: remux_cmd.clone(),
        },
    };
    h.management
        .submit_placement(PlacementIntent {
            key: remux_key.clone(),
            source_id: source_a.id.clone(),
            expected_source_revision: rev_a,
            artifact: "v1".into(),
            max_file_bytes: 1024 * 1024,
            expected_root: expected_root.clone(),
            save_node_ids: vec![nas_node.clone()],
            processing: Processing::Mp4StreamCopy {
                streams: vec![0, 1],
            },
        })
        .await
        .unwrap();

    let orig_cmd = id();
    let orig_key = PlacementKey {
        execution_node_id: nas_node.clone(),
        job: weft_ingest::JobKey {
            namespace: "trove".into(),
            command_id: orig_cmd.clone(),
        },
    };
    h.management
        .submit_placement(PlacementIntent {
            key: orig_key.clone(),
            source_id: source_a.id.clone(),
            expected_source_revision: rev_a,
            artifact: "v1".into(),
            max_file_bytes: 1024 * 1024,
            expected_root,
            save_node_ids: vec![nas_node.clone()],
            processing: Processing::Original,
        })
        .await
        .unwrap();

    let guard_a = h.files.acquire_use().await.unwrap();
    let exec_remux = h
        .management
        .start_placement(
            &remux_key,
            start(&remux_cmd),
            (Arc::new(NoopPlacementProcessor), guard_a),
        )
        .await
        .unwrap();
    let (mut gate_a, _) = tokio::time::timeout(Duration::from_secs(5), h.events.accept())
        .await
        .unwrap()
        .unwrap();
    let mut marker = [0u8; 1];
    gate_a.read_exact(&mut marker).await.unwrap();

    let guard_b = h.files.acquire_use().await.unwrap();
    let exec_orig = h
        .management
        .start_placement(
            &orig_key,
            start(&orig_cmd),
            (Arc::new(NoopPlacementProcessor), guard_b),
        )
        .await
        .unwrap();
    let (mut gate_b, _) = tokio::time::timeout(Duration::from_secs(5), h.events.accept())
        .await
        .unwrap()
        .unwrap();
    gate_b.read_exact(&mut marker).await.unwrap();

    // 2) Subscription head run: enabled -> can_pause = true; disabled -> can_pause = false.
    let (sub_key, sub_cmd) = submit_delegated_subscription(&h, &client).await;

    let assert_job_parity = |cmd: &str, expected_pause: bool, expected_resume: bool| {
        let client = &client;
        let cmd = cmd.to_owned();
        async move {
            let get = client
                .get_job(JobKey {
                    command_id: cmd.clone(),
                    ..Default::default()
                })
                .await
                .unwrap()
                .into_owned();
            assert_eq!(get.can_pause, expected_pause, "GetJob can_pause for {cmd}");
            assert_eq!(
                get.can_resume, expected_resume,
                "GetJob can_resume for {cmd}"
            );

            let list = client
                .list_jobs(JobPage {
                    workspace_id: Some(WORKSPACE.into()),
                    limit: 32,
                    ..Default::default()
                })
                .await
                .unwrap()
                .into_owned();
            let listed = list
                .jobs
                .iter()
                .find(|j| j.command_id == cmd)
                .expect("job in ListJobs");
            assert_eq!(listed.can_pause, get.can_pause, "ListJobs parity for {cmd}");
            assert_eq!(
                listed.can_resume, get.can_resume,
                "ListJobs parity for {cmd}"
            );

            if matches!(get.state.as_str(), "pending" | "running") {
                let digest = client
                    .get_status_digest(StatusDigestRequest {
                        workspace_id: Some(WORKSPACE.into()),
                        active: true,
                        ..Default::default()
                    })
                    .await
                    .unwrap()
                    .into_owned();
                let in_digest = digest
                    .running_jobs
                    .iter()
                    .chain(digest.queued_jobs.iter())
                    .find_map(|e| e.job.as_option().filter(|j| j.command_id == cmd))
                    .expect("active job in GetStatusDigest");
                assert_eq!(
                    in_digest.can_pause, get.can_pause,
                    "GetStatusDigest can_pause parity for {cmd}"
                );
                assert_eq!(
                    in_digest.can_resume, get.can_resume,
                    "GetStatusDigest can_resume parity for {cmd}"
                );
            }
        }
    };

    // Unrecoverable remux placement: can_pause = false, can_resume = false across ALL RPCs,
    // and PauseJob rejects with FailedPrecondition!
    assert_job_parity(&remux_cmd, false, false).await;
    let remux_pause_err = client
        .pause_job(JobKey {
            command_id: remux_cmd.clone(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(remux_pause_err.code, ErrorCode::FailedPrecondition);

    // Recoverable original placement: can_pause = true across ALL RPCs, PauseJob succeeds!
    assert_job_parity(&orig_cmd, true, false).await;
    let orig_paused = client
        .pause_job(JobKey {
            command_id: orig_cmd.clone(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    let _ = gate_b.write_all(b"g").await;
    drop(gate_b);
    let _ = exec_orig.wait().await;
    assert_eq!(orig_paused.state, "paused");
    assert!(!orig_paused.can_pause);
    assert!(orig_paused.can_resume);
    assert_job_parity(&orig_cmd, false, true).await;

    // Enabled subscription head run: can_pause = true across GetJob/ListJobs/GetStatusDigest.
    assert_job_parity(&sub_cmd, true, false).await;

    // Disable subscription -> head run cannot resume, so can_pause becomes false everywhere
    // and PauseJob rejects fail-closed!
    client
        .set_subscription_enabled(SetSubscriptionEnabledRequest {
            command_id: id(),
            key: Some(sub_key.clone()).into(),
            enabled: false,
            clear_credential_pause: false,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_job_parity(&sub_cmd, false, false).await;
    let disabled_pause_err = client
        .pause_job(JobKey {
            command_id: sub_cmd.clone(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(disabled_pause_err.code, ErrorCode::FailedPrecondition);

    // Re-enable -> pause -> disable while paused -> can_resume flips false matching ResumeJob!
    client
        .set_subscription_enabled(SetSubscriptionEnabledRequest {
            command_id: id(),
            key: Some(sub_key.clone()).into(),
            enabled: true,
            clear_credential_pause: false,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_job_parity(&sub_cmd, true, false).await;
    let paused_sub = client
        .pause_job(JobKey {
            command_id: sub_cmd.clone(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_owned();
    assert_eq!(paused_sub.state, "paused");
    assert!(paused_sub.can_resume);
    assert_job_parity(&sub_cmd, false, true).await;

    client
        .set_subscription_enabled(SetSubscriptionEnabledRequest {
            command_id: id(),
            key: Some(sub_key).into(),
            enabled: false,
            clear_credential_pause: false,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_job_parity(&sub_cmd, false, false).await;
    let disabled_resume_err = client
        .resume_job(JobKey {
            command_id: sub_cmd.clone(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(disabled_resume_err.code, ErrorCode::FailedPrecondition);

    // Release the remux placement gate so Harness shuts down cleanly.
    let _ = client
        .cancel_job(JobKey {
            command_id: remux_cmd,
            ..Default::default()
        })
        .await;
    let _ = gate_a.write_all(b"g").await;
    drop(gate_a);
    let _ = exec_remux.wait().await;

    drop(client);
    assert_eq!(h.finish().await, None);
}
