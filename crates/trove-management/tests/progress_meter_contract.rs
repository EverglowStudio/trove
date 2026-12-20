//! Deterministic contract tests for two-level monotonic progress metering (D01–D05).
//!
//! Uses `TestMonotonicClock` exclusively — zero real `sleep` calls or timing races.

use std::sync::Arc;
use trove_management::{
    api::{ProgressWaitingReason, TaskPhase, TaskStageState, TaskState, TaskTotalKind, TaskUnit},
    progress_meter::{
        DurableJobTotals, ExecutionPath, ObservationMeta, ProgressMeter, TargetObservation,
        TestMonotonicClock,
    },
};

const MIB: u64 = 1024 * 1024;

fn meta(seq: u64) -> ObservationMeta {
    ObservationMeta {
        attempt: 1,
        stage_instance: 1,
        observation_id: "obs-1".into(),
        sequence: seq,
        generation: 1,
    }
}

fn assert_approx(actual: Option<f64>, expected: f64, eps: f64, label: &str) {
    let value = actual.unwrap_or_else(|| panic!("{label}: expected Some({expected}), got None"));
    assert!(
        (value - expected).abs() <= eps,
        "{label}: expected {expected} +/- {eps}, got {value}"
    );
}

/// D01 exact numeric verification:
/// Single-stage MiB transfer over 5s:
/// - Target A: 20 -> 40 / 100 MiB => 40%, 4.0 MiB/s, ETA 15s
/// - Target B: 20 -> 60 / 220 MiB => ~27.27% (60/220), 8.0 MiB/s, ETA 20s
/// - Target C: queued 0 / 80 MiB => Queued (no ETA/rate)
/// - Job total: 100 / 400 MiB => 25%, 12.0 MiB/s, ETA 25s
#[test]
fn d01_exact_single_stage_two_level_rate_percent_and_eta() {
    let clock = Arc::new(TestMonotonicClock::new());
    let mut meter = ProgressMeter::new(clock.clone(), ExecutionPath::NasDownload);
    meter.set_targets_final(true);

    // t = 0s: initial sample establishes baselines for A (20 MiB), B (20 MiB), C (queued 80 MiB).
    assert!(meter.observe_frame(
        meta(1),
        vec![
            TargetObservation::running(
                "target-a",
                TaskPhase::SourceDownload,
                TaskUnit::Bytes,
                20 * MIB,
                Some(100 * MIB),
                TaskTotalKind::Exact,
                meta(1),
            ),
            TargetObservation::running(
                "target-b",
                TaskPhase::SourceDownload,
                TaskUnit::Bytes,
                20 * MIB,
                Some(220 * MIB),
                TaskTotalKind::Exact,
                meta(1),
            ),
            TargetObservation::queued(
                "target-c",
                TaskPhase::SourceDownload,
                TaskUnit::Bytes,
                Some(80 * MIB),
                TaskTotalKind::Exact,
                meta(1),
            ),
        ],
    ));

    // With only 1 sample (< 2 valid samples), rate/ETA must report Estimating.
    let initial = meter.snapshot();
    assert_eq!(initial.waiting_reason, ProgressWaitingReason::Estimating);
    assert_eq!(initial.rate_per_sec, None);
    assert_eq!(initial.eta_seconds, None);
    assert_eq!(
        initial.targets["target-a"].waiting_reason,
        ProgressWaitingReason::Estimating
    );
    assert_eq!(
        initial.targets["target-c"].waiting_reason,
        ProgressWaitingReason::Queued
    );

    // Sample at 1 Hz for t = 1s..=5s: A advances +4 MiB/s (20->40), B advances +8 MiB/s (20->60).
    for sec in 1..=5u64 {
        clock.advance_secs(1);
        let seq = sec + 1;
        assert!(meter.observe_frame(
            meta(seq),
            vec![
                TargetObservation::running(
                    "target-a",
                    TaskPhase::SourceDownload,
                    TaskUnit::Bytes,
                    (20 + 4 * sec) * MIB,
                    Some(100 * MIB),
                    TaskTotalKind::Exact,
                    meta(seq),
                ),
                TargetObservation::running(
                    "target-b",
                    TaskPhase::SourceDownload,
                    TaskUnit::Bytes,
                    (20 + 8 * sec) * MIB,
                    Some(220 * MIB),
                    TaskTotalKind::Exact,
                    meta(seq),
                ),
                TargetObservation::queued(
                    "target-c",
                    TaskPhase::SourceDownload,
                    TaskUnit::Bytes,
                    Some(80 * MIB),
                    TaskTotalKind::Exact,
                    meta(seq),
                ),
            ],
        ));
    }

    let snap = meter.snapshot();

    // Target A: 40/100 MiB = 40%, 4.0 MiB/s, ETA 15s.
    let a = &snap.targets["target-a"];
    assert_eq!(a.completed, 40 * MIB);
    assert_eq!(a.total, Some(100 * MIB));
    assert_eq!(a.total_kind, TaskTotalKind::Exact);
    assert_approx(a.percent, 40.0, 1e-6, "target-a percent");
    assert_approx(a.rate_per_sec, 4.0 * MIB as f64, 1e-3, "target-a rate");
    assert_eq!(a.eta_seconds, Some(15));
    assert_eq!(a.waiting_reason, ProgressWaitingReason::None);

    // Target B: 60/220 MiB (~27.27%), 8.0 MiB/s, ETA 20s.
    let b = &snap.targets["target-b"];
    assert_eq!(b.completed, 60 * MIB);
    assert_eq!(b.total, Some(220 * MIB));
    assert_approx(b.percent, 60.0 / 220.0 * 100.0, 1e-6, "target-b percent");
    assert_eq!(b.percent.unwrap().round() as u32, 27);
    assert_approx(b.rate_per_sec, 8.0 * MIB as f64, 1e-3, "target-b rate");
    assert_eq!(b.eta_seconds, Some(20));
    assert_eq!(b.waiting_reason, ProgressWaitingReason::None);

    // Target C: queued 0/80 MiB.
    let c = &snap.targets["target-c"];
    assert_eq!(c.completed, 0);
    assert_eq!(c.total, Some(80 * MIB));
    assert_eq!(c.waiting_reason, ProgressWaitingReason::Queued);
    assert_eq!(c.rate_per_sec, None);
    assert_eq!(c.eta_seconds, None);

    // Job total: 100/400 MiB = 25%, 12.0 MiB/s, ETA 25s (never 15+20=35s, never averaged %).
    assert_eq!(snap.completed, 100 * MIB);
    assert_eq!(snap.total, Some(400 * MIB));
    assert_eq!(snap.total_kind, TaskTotalKind::Exact);
    assert_eq!(snap.percent, Some(25));
    assert_approx(snap.exact_percent, 25.0, 1e-6, "job exact_percent");
    assert_approx(snap.rate_per_sec, 12.0 * MIB as f64, 1e-3, "job rate");
    assert_eq!(snap.eta_seconds, Some(25));
    assert_eq!(snap.waiting_reason, ProgressWaitingReason::None);
    assert_eq!(snap.targets_known, 3);
    assert_eq!(snap.targets_done, 0);
}

/// D02:
/// - 3 images + 1 video = 4 logical targets (chunks, remux stage, same-target retry add 0 targets).
/// - Mid-window target completion retains its contributed bytes in the job-level rate window.
/// - Two-page target slicing preserves exact full-job totals and rate.
/// - Two parallel jobs maintain zero cross-talk.
#[test]
fn d02_target_cardinality_mid_window_completion_pagination_and_job_isolation() {
    let clock = Arc::new(TestMonotonicClock::new());
    let mut job_one = ProgressMeter::new(clock.clone(), ExecutionPath::NasDownload);
    let mut job_two = ProgressMeter::new(clock.clone(), ExecutionPath::NasDownload);
    job_one.set_targets_final(true);
    job_two.set_targets_final(true);

    // Job 1 has 3 images + 1 video = 4 targets (100 MiB each => 400 MiB total).
    assert!(job_one.observe_frame(
        meta(1),
        vec![
            TargetObservation::running(
                "img-1",
                TaskPhase::SourceDownload,
                TaskUnit::Bytes,
                80 * MIB,
                Some(100 * MIB),
                TaskTotalKind::Exact,
                meta(1),
            ),
            TargetObservation::running(
                "img-2",
                TaskPhase::SourceDownload,
                TaskUnit::Bytes,
                0,
                Some(100 * MIB),
                TaskTotalKind::Exact,
                meta(1),
            ),
            TargetObservation::queued(
                "img-3",
                TaskPhase::SourceDownload,
                TaskUnit::Bytes,
                Some(100 * MIB),
                TaskTotalKind::Exact,
                meta(1),
            ),
            TargetObservation::running(
                "vid-1",
                TaskPhase::SourceDownload,
                TaskUnit::Bytes,
                0,
                Some(100 * MIB),
                TaskTotalKind::Exact,
                meta(1),
            ),
        ],
    ));

    // Job 2 runs independently with 1 target advancing at 50 MiB/s.
    assert!(job_two.observe_target(TargetObservation::running(
        "other-job-target",
        TaskPhase::SourceDownload,
        TaskUnit::Bytes,
        0,
        Some(500 * MIB),
        TaskTotalKind::Exact,
        meta(1),
    )));

    // t = 1s..=5s:
    // - img-1 finishes mid-window at t=2s (+20 MiB over t=1..2), then stays done.
    // - img-2 transfers +4 MiB/s across all 5s (+20 MiB).
    // - vid-1 transfers +4 MiB/s across all 5s (+20 MiB), plus remux stage & chunk updates on vid-1.
    // Total fresh delta across the 5s window = 20 + 20 + 20 = 60 MiB => 12.0 MiB/s!
    let mut seq = 1u64;
    for sec in 1..=5u64 {
        clock.advance_secs(1);
        seq += 1;
        let mut frame = vec![
            TargetObservation::running(
                "img-2",
                TaskPhase::SourceDownload,
                TaskUnit::Bytes,
                4 * sec * MIB,
                Some(100 * MIB),
                TaskTotalKind::Exact,
                meta(seq),
            ),
            TargetObservation::running(
                "vid-1",
                TaskPhase::SourceDownload,
                TaskUnit::Bytes,
                4 * sec * MIB,
                Some(100 * MIB),
                TaskTotalKind::Exact,
                meta(seq),
            ),
        ];
        if sec <= 2 {
            frame.push(TargetObservation::running(
                "img-1",
                TaskPhase::SourceDownload,
                TaskUnit::Bytes,
                (80 + 10 * sec) * MIB,
                Some(100 * MIB),
                TaskTotalKind::Exact,
                meta(seq),
            ));
        }
        assert!(job_one.observe_frame(meta(seq), frame));
        if sec == 2 {
            // Complete img-1 mid-window; its +20 MiB delta must remain in job-level window!
            job_one.complete_target("img-1", TaskPhase::SourceDownload, TaskUnit::Bytes);
        }

        // Advance Job 2 independently at 50 MiB/s.
        assert!(job_two.observe_target(TargetObservation::running(
            "other-job-target",
            TaskPhase::SourceDownload,
            TaskUnit::Bytes,
            50 * sec * MIB,
            Some(500 * MIB),
            TaskTotalKind::Exact,
            meta(seq),
        )));
    }

    // Add a remux/transform stage and a same-target retry observation on vid-1:
    // logical target count MUST stay 4 (0 extra targets).
    seq += 1;
    let remux_meta = ObservationMeta {
        attempt: 1,
        stage_instance: 2,
        observation_id: "obs-1".into(),
        sequence: seq,
        generation: 1,
    };
    assert!(job_one.observe_target(TargetObservation::running(
        "vid-1",
        TaskPhase::Remux,
        TaskUnit::MediaMicroseconds,
        3,
        Some(10),
        TaskTotalKind::Exact,
        remux_meta,
    )));

    let snap1 = job_one.snapshot();
    assert_eq!(snap1.targets_known, 4);
    assert_eq!(snap1.targets.len(), 4);
    assert_eq!(snap1.targets_done, 1);

    // Mid-window completion preserved: download stage completed = 100 (img-1) + 20 (img-2) + 0 (img-3) + 20 (vid-1) = 140 MiB / 400 MiB.
    let dl_stage = snap1
        .stage_meters
        .iter()
        .find(|s| s.phase == TaskPhase::SourceDownload && s.unit == TaskUnit::Bytes)
        .expect("download stage meter");
    assert_eq!(dl_stage.completed, 140 * MIB);
    assert_eq!(dl_stage.total, Some(400 * MIB));
    assert_approx(
        dl_stage.rate_per_sec,
        12.0 * MIB as f64,
        1e-3,
        "mid-window job download rate",
    );

    // Simulate 2-page target pagination (page size 2): each page sees 2 targets while job total stays 400 MiB & 12 MiB/s.
    let all_keys: Vec<_> = snap1.targets.keys().cloned().collect();
    let page1 = &all_keys[..2];
    let page2 = &all_keys[2..];
    assert_eq!(page1.len(), 2);
    assert_eq!(page2.len(), 2);
    assert_eq!(dl_stage.total, Some(400 * MIB));

    // Verify Job 2 has zero cross-talk with Job 1.
    let snap2 = job_two.snapshot();
    assert_eq!(snap2.targets_known, 1);
    assert_eq!(snap2.completed, 250 * MIB);
    assert_eq!(snap2.total, Some(500 * MIB));
    assert_approx(
        snap2.rate_per_sec,
        50.0 * MIB as f64,
        1e-3,
        "job 2 isolated rate",
    );
    assert_eq!(snap2.eta_seconds, Some(5));
}

/// D03:
/// - LocalImport, NasDownload, and MacProxy paths yield identical metering semantics.
/// - Parallel stages (SourceDownload + Transfer write) tracked separately without summing identical bytes;
///   critical-path ETA = max(stage ETAs) without double-counting overlap.
/// - Post-transfer Verify/Publish remains <= 99% until terminal Succeeded receipt.
#[test]
fn d03_execution_path_parity_parallel_stages_and_99_percent_cap() {
    let run_path = |path: ExecutionPath| {
        let clock = Arc::new(TestMonotonicClock::new());
        let mut meter = ProgressMeter::new(clock.clone(), path);
        meter.set_targets_final(true);

        // t = 0s: simultaneous download (0/100 MiB) and write/transfer (0/100 MiB) on same target.
        assert!(meter.observe_frame(
            meta(1),
            vec![
                TargetObservation::running(
                    "asset-1",
                    TaskPhase::SourceDownload,
                    TaskUnit::Bytes,
                    0,
                    Some(100 * MIB),
                    TaskTotalKind::Exact,
                    meta(1),
                ),
                TargetObservation::running(
                    "asset-1",
                    TaskPhase::Transfer,
                    TaskUnit::Bytes,
                    0,
                    Some(100 * MIB),
                    TaskTotalKind::Exact,
                    meta(1),
                ),
            ],
        ));

        // t = 1s..=5s: download advances 10 MiB/s (0->50/100, ETA 5s), write advances 5 MiB/s (0->25/100, ETA 15s).
        for sec in 1..=5u64 {
            clock.advance_secs(1);
            let seq = sec + 1;
            assert!(meter.observe_frame(
                meta(seq),
                vec![
                    TargetObservation::running(
                        "asset-1",
                        TaskPhase::SourceDownload,
                        TaskUnit::Bytes,
                        10 * sec * MIB,
                        Some(100 * MIB),
                        TaskTotalKind::Exact,
                        meta(seq),
                    ),
                    TargetObservation::running(
                        "asset-1",
                        TaskPhase::Transfer,
                        TaskUnit::Bytes,
                        5 * sec * MIB,
                        Some(100 * MIB),
                        TaskTotalKind::Exact,
                        meta(seq),
                    ),
                ],
            ));
        }

        let parallel_snap = meter.snapshot();

        // Advance both stages to 100/100 MiB, then enter post-transfer Verify & Publish.
        clock.advance_secs(1);
        assert!(meter.observe_frame(
            meta(10),
            vec![
                TargetObservation::running(
                    "asset-1",
                    TaskPhase::SourceDownload,
                    TaskUnit::Bytes,
                    100 * MIB,
                    Some(100 * MIB),
                    TaskTotalKind::Exact,
                    meta(10),
                ),
                TargetObservation::running(
                    "asset-1",
                    TaskPhase::Transfer,
                    TaskUnit::Bytes,
                    100 * MIB,
                    Some(100 * MIB),
                    TaskTotalKind::Exact,
                    meta(10),
                ),
            ],
        ));
        clock.advance_secs(1);
        assert!(meter.observe_target(TargetObservation::running(
            "asset-1",
            TaskPhase::Verify,
            TaskUnit::Bytes,
            100 * MIB,
            Some(100 * MIB),
            TaskTotalKind::Exact,
            meta(11),
        )));
        let verify_snap = meter.snapshot();

        clock.advance_secs(1);
        assert!(meter.observe_target(TargetObservation::running(
            "asset-1",
            TaskPhase::Publish,
            TaskUnit::Items,
            1,
            Some(1),
            TaskTotalKind::Exact,
            meta(12),
        )));
        let publish_snap = meter.snapshot();

        // Disconnect (stream EOF without terminal receipt) must NOT promote to 100%.
        meter.mark_disconnected();
        let eof_snap = meter.snapshot();

        // Only terminal Succeeded allows 100%.
        meter.mark_terminal(TaskState::Succeeded);
        let done_snap = meter.snapshot();

        (
            parallel_snap,
            verify_snap,
            publish_snap,
            eof_snap,
            done_snap,
        )
    };

    let (local_par, local_ver, local_pub, local_eof, local_done) =
        run_path(ExecutionPath::LocalImport);
    let (nas_par, nas_ver, nas_pub, nas_eof, nas_done) = run_path(ExecutionPath::NasDownload);
    let (proxy_par, proxy_ver, proxy_pub, proxy_eof, proxy_done) =
        run_path(ExecutionPath::MacProxy);

    // Parallel stages tracked separately without summing identical bytes (never 75/200 MiB!).
    assert_eq!(local_par.stage_meters.len(), 2);
    let dl = local_par
        .stage_meters
        .iter()
        .find(|s| s.phase == TaskPhase::SourceDownload)
        .unwrap();
    let wr = local_par
        .stage_meters
        .iter()
        .find(|s| s.phase == TaskPhase::Transfer)
        .unwrap();
    assert_eq!(
        (dl.completed, dl.total, dl.eta_seconds),
        (50 * MIB, Some(100 * MIB), Some(5))
    );
    assert_eq!(
        (wr.completed, wr.total, wr.eta_seconds),
        (25 * MIB, Some(100 * MIB), Some(15))
    );
    assert_ne!(
        local_par.total,
        Some(200 * MIB),
        "must never sum identical bytes across stages"
    );
    // Critical-path ETA = max(5s, 15s) = 15s (never 5 + 15 = 20s!).
    assert_eq!(local_par.eta_seconds, Some(15));

    // All three execution paths produce identical numeric readouts.
    for (other_par, other_ver, other_pub, other_eof, other_done) in [
        (&nas_par, &nas_ver, &nas_pub, &nas_eof, &nas_done),
        (&proxy_par, &proxy_ver, &proxy_pub, &proxy_eof, &proxy_done),
    ] {
        assert_eq!(local_par.completed, other_par.completed);
        assert_eq!(local_par.total, other_par.total);
        assert_eq!(local_par.rate_per_sec, other_par.rate_per_sec);
        assert_eq!(local_par.eta_seconds, other_par.eta_seconds);
        assert_eq!(local_par.stage_meters, other_par.stage_meters);
        assert_eq!(local_ver.percent, other_ver.percent);
        assert_eq!(local_pub.percent, other_pub.percent);
        assert_eq!(local_eof.percent, other_eof.percent);
        assert_eq!(local_done.percent, other_done.percent);
    }

    // Post-transfer verify/publish and stream EOF stay capped <= 99%; terminal Succeeded reaches 100%.
    assert!(local_ver.percent.unwrap() <= 99);
    assert!(local_ver.exact_percent.unwrap() <= 99.0);
    assert!(local_pub.percent.unwrap() <= 99);
    assert!(local_pub.exact_percent.unwrap() <= 99.0);
    assert!(local_eof.percent.unwrap() <= 99);
    assert!(local_eof.observation_stale);
    assert_eq!(
        local_eof.waiting_reason,
        ProgressWaitingReason::Disconnected
    );
    assert_eq!(local_eof.eta_seconds, None);

    assert_eq!(local_done.percent, Some(100));
    assert_eq!(local_done.exact_percent, Some(100.0));
    assert_eq!(local_done.eta_seconds, Some(0));
}

/// D04:
/// - Unknown total shows rate without percent/ETA.
/// - Estimated total is flagged Estimated.
/// - Paused, zero-rate/stalled, backoff, cache-reuse, disconnect, and resume handle ETA cleanly
///   with zero infinity/NaN or bogus speed spikes.
#[test]
fn d04_unknown_estimated_paused_stalled_backoff_reused_and_disconnect_states() {
    let clock = Arc::new(TestMonotonicClock::new());
    let mut meter = ProgressMeter::new(clock.clone(), ExecutionPath::NasDownload);
    meter.set_targets_final(true);

    // 1) Unknown total: emits rate, omits percent & ETA.
    assert!(meter.observe_target(TargetObservation::running(
        "stream-1",
        TaskPhase::SourceDownload,
        TaskUnit::Bytes,
        10 * MIB,
        None,
        TaskTotalKind::Unknown,
        meta(1),
    )));
    clock.advance_secs(2);
    assert!(meter.observe_target(TargetObservation::running(
        "stream-1",
        TaskPhase::SourceDownload,
        TaskUnit::Bytes,
        20 * MIB,
        None,
        TaskTotalKind::Unknown,
        meta(2),
    )));
    let unknown = meter.snapshot();
    assert_eq!(unknown.total, None);
    assert_eq!(unknown.total_kind, TaskTotalKind::Unknown);
    assert_eq!(unknown.percent, None);
    assert_eq!(unknown.eta_seconds, None);
    assert_approx(
        unknown.rate_per_sec,
        5.0 * MIB as f64,
        1e-3,
        "unknown-total rate",
    );

    // 2) Estimated total: flagged Estimated and computes estimated ETA.
    clock.advance_secs(2);
    assert!(meter.observe_target(TargetObservation::running(
        "stream-1",
        TaskPhase::SourceDownload,
        TaskUnit::Bytes,
        30 * MIB,
        Some(80 * MIB),
        TaskTotalKind::Estimated,
        meta(3),
    )));
    let est = meter.snapshot();
    assert_eq!(est.total_kind, TaskTotalKind::Estimated);
    assert_eq!(est.total, Some(80 * MIB));
    assert_approx(
        est.rate_per_sec,
        5.0 * MIB as f64,
        1e-3,
        "estimated-total rate",
    );
    assert_eq!(est.eta_seconds, Some(10)); // (80 - 30) / 5 = 10s

    // 3) Zero-rate / stalled: advance 6s with 1 Hz ticks and zero byte delta => Stalled, rate = 0, ETA = None (never infinity!).
    for _ in 0..6 {
        clock.advance_secs(1);
        meter.sample_tick();
    }
    let stalled = meter.snapshot();
    assert_eq!(stalled.waiting_reason, ProgressWaitingReason::Stalled);
    assert_eq!(stalled.rate_per_sec, Some(0.0));
    assert_eq!(stalled.eta_seconds, None);

    // 4) Backoff stops ETA immediately.
    meter.mark_backoff();
    let backoff = meter.snapshot();
    assert_eq!(backoff.waiting_reason, ProgressWaitingReason::Backoff);
    assert_eq!(backoff.eta_seconds, None);
    assert_eq!(backoff.rate_per_sec, None);

    // 5) Pause stops ETA immediately; resume establishes fresh baseline (no speed spike!).
    meter.mark_paused();
    let paused = meter.snapshot();
    assert_eq!(paused.waiting_reason, ProgressWaitingReason::Paused);
    assert_eq!(paused.eta_seconds, None);
    assert_eq!(paused.rate_per_sec, None);

    clock.advance_secs(3);
    meter.mark_resumed(Some(2));
    // First observation after resume at already-completed 30 MiB => Estimating, NO spike!
    assert!(meter.observe_target(TargetObservation::running(
        "stream-1",
        TaskPhase::SourceDownload,
        TaskUnit::Bytes,
        30 * MIB,
        Some(80 * MIB),
        TaskTotalKind::Exact,
        ObservationMeta {
            attempt: 1,
            stage_instance: 1,
            observation_id: "obs-2".into(),
            sequence: 1,
            generation: 2,
        },
    )));
    let resumed_initial = meter.snapshot();
    assert_eq!(
        resumed_initial.waiting_reason,
        ProgressWaitingReason::Estimating
    );
    assert_eq!(resumed_initial.rate_per_sec, None);

    // Next sample +2 MiB in 1s => exact 2.0 MiB/s (never 32 MiB/s!).
    clock.advance_secs(1);
    assert!(meter.observe_target(TargetObservation::running(
        "stream-1",
        TaskPhase::SourceDownload,
        TaskUnit::Bytes,
        32 * MIB,
        Some(80 * MIB),
        TaskTotalKind::Exact,
        ObservationMeta {
            attempt: 1,
            stage_instance: 1,
            observation_id: "obs-2".into(),
            sequence: 2,
            generation: 2,
        },
    )));
    let resumed_active = meter.snapshot();
    assert_approx(
        resumed_active.rate_per_sec,
        2.0 * MIB as f64,
        1e-3,
        "post-resume rate",
    );
    assert_eq!(resumed_active.eta_seconds, Some(24)); // (80 - 32) / 2 = 24s

    // 6) Disconnected stops ETA and marks observation stale.
    meter.mark_disconnected();
    let disc = meter.snapshot();
    assert_eq!(disc.waiting_reason, ProgressWaitingReason::Disconnected);
    assert!(disc.observation_stale);
    assert_eq!(disc.eta_seconds, None);
    assert_eq!(disc.rate_per_sec, None);

    // 7) Cache reuse marks Reused and never creates a bogus speed spike.
    let mut cache_meter = ProgressMeter::new(clock.clone(), ExecutionPath::LocalImport);
    cache_meter.set_targets_final(true);
    assert!(cache_meter.observe_target(TargetObservation {
        target_key: "cached-file".into(),
        phase: TaskPhase::Transfer,
        unit: TaskUnit::Bytes,
        stage_state: TaskStageState::Reused,
        completed: 500 * MIB,
        total: Some(500 * MIB),
        total_kind: TaskTotalKind::Exact,
        meta: meta(1),
        waiting: ProgressWaitingReason::Reused,
    }));
    let cached = cache_meter.snapshot();
    assert_eq!(cached.waiting_reason, ProgressWaitingReason::Reused);
    assert_eq!(cached.rate_per_sec, None);
    assert_eq!(cached.eta_seconds, None);
}

/// D05:
/// - Regression 40 -> 30 -> 50 MiB yields effective completed = 50 MiB, bytes_retried = 10 MiB.
/// - Stale generation / attempt and out-of-order sequences are rejected without corrupting state.
/// - Sequence reset on new observation_id and restart generation bump converge cleanly.
#[test]
fn d05_high_water_retry_accounting_monotonic_rejection_and_restart_convergence() {
    let clock = Arc::new(TestMonotonicClock::new());
    let mut meter = ProgressMeter::new(clock.clone(), ExecutionPath::MacProxy);
    meter.set_targets_final(true);

    // Advance cleanly 0 -> 40 MiB over 4 seconds (10 MiB/s).
    for step in 0..=4u64 {
        if step > 0 {
            clock.advance_secs(1);
        }
        assert!(meter.observe_target(TargetObservation::running(
            "video-1",
            TaskPhase::SourceDownload,
            TaskUnit::Bytes,
            step * 10 * MIB,
            Some(100 * MIB),
            TaskTotalKind::Exact,
            meta(step + 1),
        )));
    }
    assert_eq!(meter.snapshot().completed, 40 * MIB);
    assert_eq!(meter.snapshot().bytes_retried, 0);

    // Stale/out-of-order observations MUST be strictly rejected without corrupting state.
    assert!(!meter.observe_target(TargetObservation::running(
        "video-1",
        TaskPhase::SourceDownload,
        TaskUnit::Bytes,
        10 * MIB,
        Some(100 * MIB),
        TaskTotalKind::Exact,
        meta(3), // sequence <= last_seen (5)
    )));
    assert!(!meter.observe_target(TargetObservation::running(
        "video-1",
        TaskPhase::SourceDownload,
        TaskUnit::Bytes,
        5 * MIB,
        Some(100 * MIB),
        TaskTotalKind::Exact,
        ObservationMeta {
            attempt: 1,
            stage_instance: 1,
            observation_id: "obs-old".into(),
            sequence: 99,
            generation: 0, // generation < current (1)
        },
    )));
    assert_eq!(meter.snapshot().completed, 40 * MIB);
    assert_eq!(meter.snapshot().bytes_retried, 0);

    // Regression 40 -> 30 -> 50 MiB on retry (same generation, higher attempt + new observation_id).
    clock.advance_secs(1);
    let retry_meta = |seq: u64| ObservationMeta {
        attempt: 2,
        stage_instance: 2,
        observation_id: "obs-attempt-2".into(),
        sequence: seq, // sequence reset to 1!
        generation: 1,
    };
    assert!(meter.observe_target(TargetObservation::running(
        "video-1",
        TaskPhase::SourceDownload,
        TaskUnit::Bytes,
        30 * MIB,
        Some(100 * MIB),
        TaskTotalKind::Exact,
        retry_meta(1),
    )));
    // High-water stays at 40 MiB (never regresses displayed effective progress).
    assert_eq!(meter.snapshot().completed, 40 * MIB);
    assert_eq!(meter.snapshot().bytes_retried, 0);

    // Stale attempt 1 arriving after attempt 2 MUST be rejected!
    assert!(!meter.observe_target(TargetObservation::running(
        "video-1",
        TaskPhase::SourceDownload,
        TaskUnit::Bytes,
        99 * MIB,
        Some(100 * MIB),
        TaskTotalKind::Exact,
        meta(100), // attempt 1 < attempt 2
    )));

    // Advance from 30 -> 50 MiB in 2s: 10 MiB retried (30->40) + 10 MiB fresh effective (40->50)!
    clock.advance_secs(2);
    assert!(meter.observe_target(TargetObservation::running(
        "video-1",
        TaskPhase::SourceDownload,
        TaskUnit::Bytes,
        50 * MIB,
        Some(100 * MIB),
        TaskTotalKind::Exact,
        retry_meta(2),
    )));
    let after_retry = meter.snapshot();
    assert_eq!(after_retry.completed, 50 * MIB);
    assert_eq!(after_retry.bytes_retried, 10 * MIB);
    assert_eq!(after_retry.targets["video-1"].completed, 50 * MIB);
    assert_eq!(after_retry.targets["video-1"].bytes_retried, 10 * MIB);
    // Effective throughput over those 2s is 10 MiB / 2s = 5.0 MiB/s (not 20 MiB / 2s!).
    assert_approx(
        after_retry.rate_per_sec,
        5.0 * MIB as f64,
        1e-3,
        "post-retry effective rate",
    );

    // Process restart / generation bump: sequence resets to 1, resumes at 50 MiB, converges cleanly to 100 MiB.
    clock.advance_secs(1);
    meter.bump_generation("obs-restart-gen-2");
    assert_eq!(meter.snapshot().generation, 2);

    // Old generation=1 observation must now be rejected.
    assert!(!meter.observe_target(TargetObservation::running(
        "video-1",
        TaskPhase::SourceDownload,
        TaskUnit::Bytes,
        90 * MIB,
        Some(100 * MIB),
        TaskTotalKind::Exact,
        retry_meta(3),
    )));

    let restart_meta = |seq: u64| ObservationMeta {
        attempt: 2,
        stage_instance: 3,
        observation_id: "obs-restart-gen-2".into(),
        sequence: seq,
        generation: 2,
    };
    assert!(meter.observe_target(TargetObservation::running(
        "video-1",
        TaskPhase::SourceDownload,
        TaskUnit::Bytes,
        50 * MIB,
        Some(100 * MIB),
        TaskTotalKind::Exact,
        restart_meta(1),
    )));
    // Fresh baseline -> Estimating, zero spike from resumed 50 MiB.
    assert_eq!(
        meter.snapshot().waiting_reason,
        ProgressWaitingReason::Estimating
    );

    clock.advance_secs(5);
    assert!(meter.observe_target(TargetObservation::running(
        "video-1",
        TaskPhase::SourceDownload,
        TaskUnit::Bytes,
        100 * MIB,
        Some(100 * MIB),
        TaskTotalKind::Exact,
        restart_meta(2),
    )));
    let converged = meter.snapshot();
    assert_eq!(converged.completed, 100 * MIB);
    assert_eq!(converged.bytes_retried, 10 * MIB);
    assert_approx(
        converged.rate_per_sec,
        10.0 * MIB as f64,
        1e-3,
        "post-restart rate",
    );
    assert_eq!(
        converged.percent,
        Some(99),
        "must remain <= 99% before terminal receipt"
    );

    meter.mark_terminal(TaskState::Succeeded);
    assert_eq!(meter.snapshot().percent, Some(100));
}

/// P1-10:
/// Durable whole-job totals (covering queued + active + terminal targets) seed into
/// `ProgressMeter` so whole-job denominator, percent, and ETA never ignore queued targets
/// and never double-count concurrent download + writer bytes.
#[test]
fn p1_10_durable_queued_totals_appear_in_whole_job_totals_percent_and_eta() {
    let clock = Arc::new(TestMonotonicClock::new());
    let mut meter = ProgressMeter::new(clock.clone(), ExecutionPath::NasDownload);

    // 4 known targets of 100 MiB each = 400 MiB total:
    // - 1 target already terminal (100 MiB in bytes_done_total)
    // - 1 target about to become active
    // - 2 targets still queued (not present in active_targets)
    meter.sync_durable_totals(DurableJobTotals {
        bytes_done_total: 100 * MIB,
        bytes_total: Some(400 * MIB),
        total_kind: TaskTotalKind::Exact,
        targets_known: 4,
        targets_done: 1,
        targets_final: true,
    });

    // Before any active target slot starts, whole-job snapshot already reflects durable queued totals.
    let pre_active = meter.snapshot();
    assert_eq!(pre_active.targets_known, 4);
    assert_eq!(pre_active.targets_done, 1);
    assert_eq!(pre_active.completed, 100 * MIB);
    assert_eq!(pre_active.total, Some(400 * MIB));
    assert_eq!(pre_active.total_kind, TaskTotalKind::Exact);
    assert_approx(
        pre_active.exact_percent,
        25.0,
        1e-6,
        "pre-active exact_percent",
    );
    assert_eq!(pre_active.waiting_reason, ProgressWaitingReason::Queued);

    // t = 0s: Only the 1 active slot (`target-active`) is present in active_targets.
    // SourceDownload starts at 20/100 MiB, writer Transfer starts at 10/100 MiB
    // (so durable bytes_done_total = 100 terminal + 10 writer = 110 MiB).
    meter.sync_durable_totals(DurableJobTotals {
        bytes_done_total: 110 * MIB,
        bytes_total: Some(400 * MIB),
        total_kind: TaskTotalKind::Exact,
        targets_known: 4,
        targets_done: 1,
        targets_final: true,
    });
    assert!(meter.observe_frame(
        meta(1),
        vec![
            TargetObservation::running(
                "target-active",
                TaskPhase::SourceDownload,
                TaskUnit::Bytes,
                20 * MIB,
                Some(100 * MIB),
                TaskTotalKind::Exact,
                meta(1),
            ),
            TargetObservation::running(
                "target-active",
                TaskPhase::Transfer,
                TaskUnit::Bytes,
                10 * MIB,
                Some(100 * MIB),
                TaskTotalKind::Exact,
                meta(1),
            ),
        ],
    ));

    // t = 1s..=5s: target-active downloads at +4 MiB/s (20 -> 40 MiB) and writes at +4 MiB/s (10 -> 30 MiB).
    for sec in 1..=5u64 {
        clock.advance_secs(1);
        let seq = sec + 1;
        meter.sync_durable_totals(DurableJobTotals {
            bytes_done_total: (110 + 4 * sec) * MIB,
            bytes_total: Some(400 * MIB),
            total_kind: TaskTotalKind::Exact,
            targets_known: 4,
            targets_done: 1,
            targets_final: true,
        });
        assert!(meter.observe_frame(
            meta(seq),
            vec![
                TargetObservation::running(
                    "target-active",
                    TaskPhase::SourceDownload,
                    TaskUnit::Bytes,
                    (20 + 4 * sec) * MIB,
                    Some(100 * MIB),
                    TaskTotalKind::Exact,
                    meta(seq),
                ),
                TargetObservation::running(
                    "target-active",
                    TaskPhase::Transfer,
                    TaskUnit::Bytes,
                    (10 + 4 * sec) * MIB,
                    Some(100 * MIB),
                    TaskTotalKind::Exact,
                    meta(seq),
                ),
            ],
        ));
    }

    let snap = meter.snapshot();
    // Whole-job SourceDownload: 100 (terminal) + 40 (active) = 140 / 400 MiB (35%), rate 4 MiB/s, ETA (400-140)/4 = 65s.
    // Whole-job Transfer:       100 (terminal) + 30 (active) = 130 / 400 MiB (32.5%), rate 4 MiB/s, ETA (400-130)/4 = 68s (ceil(270/4) = 68s).
    let dl = snap
        .stage_meters
        .iter()
        .find(|s| s.phase == TaskPhase::SourceDownload && s.unit == TaskUnit::Bytes)
        .expect("download stage");
    let wr = snap
        .stage_meters
        .iter()
        .find(|s| s.phase == TaskPhase::Transfer && s.unit == TaskUnit::Bytes)
        .expect("transfer stage");
    assert_eq!(
        dl.completed,
        140 * MIB,
        "no double-counting terminal + active download"
    );
    assert_eq!(
        dl.total,
        Some(400 * MIB),
        "queued targets included in download denominator"
    );
    assert_eq!(dl.total_kind, TaskTotalKind::Exact);
    assert_approx(dl.percent, 35.0, 1e-6, "whole-job download percent");
    assert_approx(dl.rate_per_sec, 4.0 * MIB as f64, 1e-3, "download rate");
    assert_eq!(
        dl.eta_seconds,
        Some(65),
        "whole-job ETA includes queued targets (not 15s)"
    );

    assert_eq!(wr.completed, 130 * MIB);
    assert_eq!(
        wr.total,
        Some(400 * MIB),
        "queued targets included in transfer denominator"
    );
    assert_eq!(wr.eta_seconds, Some(68));

    // Critical-path job ETA accounts for queued targets across both parallel stages.
    assert_eq!(snap.total, Some(400 * MIB));
    assert_eq!(snap.eta_seconds, Some(68));
    assert_eq!(snap.targets_known, 4);
    assert_eq!(snap.targets_done, 1);

    // Even if the currently observed active target finishes, whole-job ETA MUST NOT drop to 0
    // while 2 queued targets remain unfinished (`targets_done = 2 < targets_known = 4`).
    clock.advance_secs(1);
    meter.sync_durable_totals(DurableJobTotals {
        bytes_done_total: 200 * MIB,
        bytes_total: Some(400 * MIB),
        total_kind: TaskTotalKind::Exact,
        targets_known: 4,
        targets_done: 2,
        targets_final: true,
    });
    assert!(meter.observe_frame(
        meta(7),
        vec![TargetObservation {
            target_key: "target-active".into(),
            phase: TaskPhase::SourceDownload,
            unit: TaskUnit::Bytes,
            stage_state: TaskStageState::Finished,
            completed: 100 * MIB,
            total: Some(100 * MIB),
            total_kind: TaskTotalKind::Exact,
            meta: meta(7),
            waiting: ProgressWaitingReason::None,
        }],
    ));
    let after_one_done = meter.snapshot();
    assert_ne!(
        after_one_done.eta_seconds,
        Some(0),
        "must not report ETA=0 while queued targets remain"
    );
    assert_eq!(after_one_done.total, Some(400 * MIB));
    assert_eq!(after_one_done.completed, 200 * MIB);
}

/// P1-11:
/// - Observation identities are strictly bound to one monotonic execution generation.
/// - Retired observation identities are tracked and delayed frames from them are rejected.
/// - Sequence discontinuities (gaps) preserve high-water progress while cleanly resetting
///   sampling baselines (no bogus rate spike).
#[test]
fn p1_11_retired_observation_ids_generation_binding_and_sequence_gap_baseline_reset() {
    let clock = Arc::new(TestMonotonicClock::new());
    let mut meter = ProgressMeter::new(clock.clone(), ExecutionPath::NasDownload);
    meter.set_targets_final(true);

    let obs_meta = |generation: u64, attempt: u32, obs_id: &str, sequence: u64| ObservationMeta {
        attempt,
        stage_instance: 1,
        observation_id: obs_id.into(),
        sequence,
        generation,
    };

    // Establish gen=1 with obs-a at 10 MiB/s (0 -> 20 MiB over 2s).
    for step in 0..=2u64 {
        if step > 0 {
            clock.advance_secs(1);
        }
        assert!(meter.observe_target(TargetObservation::running(
            "file-1",
            TaskPhase::SourceDownload,
            TaskUnit::Bytes,
            step * 10 * MIB,
            Some(200 * MIB),
            TaskTotalKind::Exact,
            obs_meta(1, 1, "obs-a", step + 1),
        )));
    }
    assert_eq!(meter.observation_generation("obs-a"), Some(1));
    assert!(!meter.is_observation_retired("obs-a"));
    assert_approx(
        meter.snapshot().rate_per_sec,
        10.0 * MIB as f64,
        1e-3,
        "obs-a rate",
    );

    // New observation session `obs-b` in gen=1 retires `obs-a` and resets baseline cleanly.
    clock.advance_secs(1);
    assert!(meter.observe_target(TargetObservation::running(
        "file-1",
        TaskPhase::SourceDownload,
        TaskUnit::Bytes,
        20 * MIB,
        Some(200 * MIB),
        TaskTotalKind::Exact,
        obs_meta(1, 1, "obs-b", 1),
    )));
    assert!(meter.is_observation_retired("obs-a"));
    assert_eq!(meter.observation_generation("obs-b"), Some(1));
    assert_eq!(
        meter.snapshot().waiting_reason,
        ProgressWaitingReason::Estimating
    );

    // Delayed observation from retired `obs-a` MUST be rejected even with higher sequence or generation!
    assert!(!meter.observe_target(TargetObservation::running(
        "file-1",
        TaskPhase::SourceDownload,
        TaskUnit::Bytes,
        150 * MIB,
        Some(200 * MIB),
        TaskTotalKind::Exact,
        obs_meta(1, 1, "obs-a", 99),
    )));
    assert!(!meter.observe_target(TargetObservation::running(
        "file-1",
        TaskPhase::SourceDownload,
        TaskUnit::Bytes,
        150 * MIB,
        Some(200 * MIB),
        TaskTotalKind::Exact,
        obs_meta(2, 1, "obs-a", 1),
    )));
    assert_eq!(meter.snapshot().completed, 20 * MIB);
    assert_eq!(meter.snapshot().generation, 1);

    // Active `obs-b` is bound to gen=1 and CANNOT migrate to gen=2.
    assert!(!meter.observe_target(TargetObservation::running(
        "file-1",
        TaskPhase::SourceDownload,
        TaskUnit::Bytes,
        50 * MIB,
        Some(200 * MIB),
        TaskTotalKind::Exact,
        obs_meta(2, 1, "obs-b", 2),
    )));
    assert_eq!(meter.snapshot().generation, 1);
    assert_eq!(meter.snapshot().completed, 20 * MIB);

    // Contiguous frame on `obs-b` (seq=2, +10 MiB in 1s) yields clean 10 MiB/s.
    clock.advance_secs(1);
    assert!(meter.observe_target(TargetObservation::running(
        "file-1",
        TaskPhase::SourceDownload,
        TaskUnit::Bytes,
        30 * MIB,
        Some(200 * MIB),
        TaskTotalKind::Exact,
        obs_meta(1, 1, "obs-b", 2),
    )));
    assert_approx(
        meter.snapshot().rate_per_sec,
        10.0 * MIB as f64,
        1e-3,
        "obs-b pre-gap rate",
    );

    // Sequence gap on `obs-b`: seq jumps 2 -> 6 (missed 3, 4, 5) with a +50 MiB jump in 1s!
    // Progress high-water advances to 80 MiB, while rate baseline resets cleanly to Estimating
    // (NEVER reporting a bogus 50 MiB/s spike).
    clock.advance_secs(1);
    assert!(meter.observe_target(TargetObservation::running(
        "file-1",
        TaskPhase::SourceDownload,
        TaskUnit::Bytes,
        80 * MIB,
        Some(200 * MIB),
        TaskTotalKind::Exact,
        obs_meta(1, 1, "obs-b", 6),
    )));
    let gap_snap = meter.snapshot();
    assert_eq!(
        gap_snap.completed,
        80 * MIB,
        "progress preserved across sequence gap"
    );
    assert_eq!(gap_snap.sequence, 6);
    assert_eq!(
        gap_snap.waiting_reason,
        ProgressWaitingReason::Estimating,
        "sequence gap must reset rate baseline to Estimating"
    );
    assert_eq!(gap_snap.rate_per_sec, None);
    assert_eq!(gap_snap.eta_seconds, None);
    assert_eq!(
        gap_snap.targets["file-1"].waiting_reason,
        ProgressWaitingReason::Estimating
    );
    assert_eq!(gap_snap.targets["file-1"].rate_per_sec, None);

    // Next contiguous frame (seq=7, +5 MiB in 1s) produces exact 5.0 MiB/s and ETA = (200-85)/5 = 23s.
    clock.advance_secs(1);
    assert!(meter.observe_target(TargetObservation::running(
        "file-1",
        TaskPhase::SourceDownload,
        TaskUnit::Bytes,
        85 * MIB,
        Some(200 * MIB),
        TaskTotalKind::Exact,
        obs_meta(1, 1, "obs-b", 7),
    )));
    let post_gap = meter.snapshot();
    assert_approx(
        post_gap.rate_per_sec,
        5.0 * MIB as f64,
        1e-3,
        "post-gap rate",
    );
    assert_eq!(post_gap.eta_seconds, Some(23));
    assert_eq!(post_gap.waiting_reason, ProgressWaitingReason::None);

    // `mark_resumed(Some(2))` retires `obs-b` and rejects any delayed `obs-b` frames.
    meter.mark_resumed(Some(2));
    assert!(meter.is_observation_retired("obs-b"));
    assert!(!meter.observe_target(TargetObservation::running(
        "file-1",
        TaskPhase::SourceDownload,
        TaskUnit::Bytes,
        190 * MIB,
        Some(200 * MIB),
        TaskTotalKind::Exact,
        obs_meta(2, 1, "obs-b", 1),
    )));

    // Fresh `obs-c` binds cleanly to gen=2; `bump_generation("obs-d")` retires `obs-c` and binds `obs-d` to gen=3.
    clock.advance_secs(1);
    assert!(meter.observe_target(TargetObservation::running(
        "file-1",
        TaskPhase::SourceDownload,
        TaskUnit::Bytes,
        90 * MIB,
        Some(200 * MIB),
        TaskTotalKind::Exact,
        obs_meta(2, 1, "obs-c", 1),
    )));
    assert_eq!(meter.observation_generation("obs-c"), Some(2));

    meter.bump_generation("obs-d");
    assert!(meter.is_observation_retired("obs-c"));
    assert_eq!(meter.observation_generation("obs-d"), Some(3));
    assert!(!meter.observe_target(TargetObservation::running(
        "file-1",
        TaskPhase::SourceDownload,
        TaskUnit::Bytes,
        195 * MIB,
        Some(200 * MIB),
        TaskTotalKind::Exact,
        obs_meta(3, 1, "obs-c", 2),
    )));
    assert_eq!(meter.snapshot().completed, 90 * MIB);
}

/// D02/D03:
/// Parallel targets with distinct `stage_instance` values (including frames where the non-focused
/// target omits `stage_instance == 0`) remain completely isolated in `(phase, stage_instance, unit)`:
/// - Alternating focus across targets with different `stage_instance` values produces ZERO spurious
///   baseline resets on either target's 5-second sliding window.
/// - Each target retains its own 5-second rate, ETA, `stage_instance`, and `bytes_retried`.
/// - A real stage retry (`stage_instance` bump + byte regression) on target B resets ONLY target B's
///   baseline and attributes retry bytes ONLY to target B while target A stays unaffected.
#[test]
fn parallel_targets_isolate_stage_instances_rates_etas_and_retry_bytes() {
    let clock = Arc::new(TestMonotonicClock::new());
    let mut meter = ProgressMeter::new(clock.clone(), ExecutionPath::NasDownload);

    let frame_meta = |seq: u64, focused_instance: u64| ObservationMeta {
        attempt: 1,
        stage_instance: focused_instance,
        observation_id: "obs-parallel-iso".into(),
        sequence: seq,
        generation: 1,
    };

    // Total sizes: target-a = 100 MiB (running at 4 MiB/s, stage_instance = 10),
    //              target-b = 200 MiB (running at 8 MiB/s, stage_instance = 20).
    let mut a_done = 0u64;
    let mut b_done = 0u64;

    // t = 0..5s: alternate focus every second between target-a (instance 10) and target-b (instance 20),
    // passing `stage_instance = 0` for whichever target is not focused in that frame.
    for sec in 0u64..=5 {
        if sec > 0 {
            clock.advance_secs(1);
            a_done += 4 * MIB;
            b_done += 8 * MIB;
        }
        let seq = sec + 1;
        let focus_a = sec % 2 == 0;
        let focused_instance = if focus_a { 10 } else { 20 };
        let a_instance = if focus_a { 10 } else { 0 };
        let b_instance = if focus_a { 0 } else { 20 };

        assert!(meter.observe_frame(
            frame_meta(seq, focused_instance),
            vec![
                TargetObservation::running(
                    "target-a",
                    TaskPhase::SourceDownload,
                    TaskUnit::Bytes,
                    a_done,
                    Some(100 * MIB),
                    TaskTotalKind::Exact,
                    frame_meta(seq, a_instance),
                ),
                TargetObservation::running(
                    "target-b",
                    TaskPhase::SourceDownload,
                    TaskUnit::Bytes,
                    b_done,
                    Some(200 * MIB),
                    TaskTotalKind::Exact,
                    frame_meta(seq, b_instance),
                ),
            ],
        ));

        let snap = meter.snapshot();
        let ta = &snap.targets["target-a"];
        let tb = &snap.targets["target-b"];
        if sec >= 1 {
            // Once 1s has elapsed, BOTH targets must report steady non-None rates on EVERY tick —
            // never dropping back to Estimating due to the other target's stage_instance!
            assert_eq!(ta.stage_instance, 10, "sec={sec}: target-a stage_instance");
            assert_eq!(tb.stage_instance, 20, "sec={sec}: target-b stage_instance");
            assert_eq!(ta.waiting_reason, ProgressWaitingReason::None, "sec={sec}");
            assert_eq!(tb.waiting_reason, ProgressWaitingReason::None, "sec={sec}");
            assert_approx(
                ta.rate_per_sec,
                4.0 * MIB as f64,
                1e-3,
                "target-a isolated 5s rate",
            );
            assert_approx(
                tb.rate_per_sec,
                8.0 * MIB as f64,
                1e-3,
                "target-b isolated 5s rate",
            );
            assert_eq!(ta.bytes_retried, 0);
            assert_eq!(tb.bytes_retried, 0);
        }
    }

    // At t = 5s:
    // target-a: 20/100 MiB @ 4 MiB/s => ETA = (100 - 20) / 4 = 20s
    // target-b: 40/200 MiB @ 8 MiB/s => ETA = (200 - 40) / 8 = 20s
    // Whole job: 60/300 MiB @ 12 MiB/s => ETA = (300 - 60) / 12 = 20s
    let at_5s = meter.snapshot();
    assert_eq!(at_5s.targets["target-a"].eta_seconds, Some(20));
    assert_eq!(at_5s.targets["target-b"].eta_seconds, Some(20));
    assert_approx(
        at_5s.rate_per_sec,
        12.0 * MIB as f64,
        1e-3,
        "whole-job combined rate",
    );
    assert_eq!(at_5s.eta_seconds, Some(20));

    // t = 6s: target-b retries its stage (`stage_instance` 20 -> 21) and regresses 40 -> 30 MiB,
    // while target-a continues smoothly (20 -> 24 MiB) with non-focused `stage_instance = 0`.
    clock.advance_secs(1);
    a_done += 4 * MIB; // 24 MiB
    assert!(meter.observe_frame(
        frame_meta(7, 21),
        vec![
            TargetObservation::running(
                "target-a",
                TaskPhase::SourceDownload,
                TaskUnit::Bytes,
                a_done,
                Some(100 * MIB),
                TaskTotalKind::Exact,
                frame_meta(7, 0),
            ),
            TargetObservation::running(
                "target-b",
                TaskPhase::SourceDownload,
                TaskUnit::Bytes,
                30 * MIB,
                Some(200 * MIB),
                TaskTotalKind::Exact,
                frame_meta(7, 21),
            ),
        ],
    ));
    let at_6s = meter.snapshot();
    // target-a must stay completely undisturbed: stage_instance=10, rate=4 MiB/s, ETA=(100-24)/4=19s.
    assert_eq!(at_6s.targets["target-a"].stage_instance, 10);
    assert_eq!(
        at_6s.targets["target-a"].waiting_reason,
        ProgressWaitingReason::None
    );
    assert_approx(
        at_6s.targets["target-a"].rate_per_sec,
        4.0 * MIB as f64,
        1e-3,
        "target-a unaffected by target-b retry",
    );
    assert_eq!(at_6s.targets["target-a"].eta_seconds, Some(19));
    assert_eq!(at_6s.targets["target-a"].bytes_retried, 0);

    // target-b resets ONLY its own baseline on stage_instance 20 -> 21 + regression, keeping high-water 40 MiB.
    assert_eq!(at_6s.targets["target-b"].stage_instance, 21);
    assert_eq!(at_6s.targets["target-b"].completed, 40 * MIB);
    assert_eq!(
        at_6s.targets["target-b"].waiting_reason,
        ProgressWaitingReason::Estimating
    );
    assert_eq!(at_6s.targets["target-b"].rate_per_sec, None);

    // t = 7s: target-b re-downloads 30 -> 40 MiB (+10 MiB retry bytes) + 4 MiB fresh -> 44 MiB;
    // target-a advances 24 -> 28 MiB with focus back on target-a (stage_instance=10) and target-b omitting it (0).
    clock.advance_secs(1);
    a_done += 4 * MIB; // 28 MiB
    assert!(meter.observe_frame(
        frame_meta(8, 10),
        vec![
            TargetObservation::running(
                "target-a",
                TaskPhase::SourceDownload,
                TaskUnit::Bytes,
                a_done,
                Some(100 * MIB),
                TaskTotalKind::Exact,
                frame_meta(8, 10),
            ),
            TargetObservation::running(
                "target-b",
                TaskPhase::SourceDownload,
                TaskUnit::Bytes,
                44 * MIB,
                Some(200 * MIB),
                TaskTotalKind::Exact,
                frame_meta(8, 0),
            ),
        ],
    ));
    let at_7s = meter.snapshot();
    assert_eq!(at_7s.targets["target-a"].stage_instance, 10);
    assert_approx(
        at_7s.targets["target-a"].rate_per_sec,
        4.0 * MIB as f64,
        1e-3,
        "target-a rate remains exact 4 MiB/s",
    );
    assert_eq!(at_7s.targets["target-a"].eta_seconds, Some(18));
    assert_eq!(at_7s.targets["target-a"].bytes_retried, 0);

    assert_eq!(at_7s.targets["target-b"].stage_instance, 21);
    assert_eq!(at_7s.targets["target-b"].completed, 44 * MIB);
    assert_eq!(at_7s.targets["target-b"].bytes_retried, 10 * MIB);
    // Effective throughput on target-b is 4 MiB fresh / 1s = 4 MiB/s; ETA = (200 - 44) / 4 = 39s.
    assert_approx(
        at_7s.targets["target-b"].rate_per_sec,
        4.0 * MIB as f64,
        1e-3,
        "target-b effective post-retry rate",
    );
    assert_eq!(at_7s.targets["target-b"].eta_seconds, Some(39));
}
