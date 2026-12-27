//! Same synthetic projected snapshot on each side. No feature, network or native
//! renderer in the timing region. Uses a thread-local frame-level allocation counter
//! (`crate::test_alloc::measure_alloc`) rather than process RSS.
use super::*;
use crate::{UniFfiTag, test_alloc};
use std::{env, time::Instant};
use uniffi::{Lift, Lower};

fn dataset(layout: Layout, n: usize) -> Value {
    let pending = json!([{
        "instance_id": SESSION,
        "session_id": SESSION,
        "generation": "1",
        "task_id": LARGE.to_string(),
        "work": {"kind": "observe"}
    }]);
    match layout {
        Layout::Activity => json!({"node_id":"node","workspace_id":"books",
            "jobs":(0..n).map(job).collect::<Vec<_>>(),"pending_work":pending}),
        Layout::View => json!({
            "rows":(0..n/3).map(row).collect::<Vec<_>>(),
            "column_navigator":{"columns":[
                column(0,(n/3..2*n/3).map(row).collect()),
                column(1,(2*n/3..n).map(row).collect()),
                column(2,vec![]),
            ]},"pending_work":pending}),
        _ => unreachable!(),
    }
}

fn input(layout: Layout, n: usize) -> [Value; 4] {
    let initial = dataset(layout, n);
    let mut edit = initial.clone();
    let mut reversed;
    let mut resumed;
    match layout {
        Layout::View => {
            edit["column_navigator"]["columns"][0]["rows"][0]["title"] = json!("updated");
            reversed = edit.clone();
            reversed["rows"].as_array_mut().unwrap().reverse();
            for col in reversed["column_navigator"]["columns"]
                .as_array_mut()
                .unwrap()
            {
                col["rows"].as_array_mut().unwrap().reverse();
            }
            resumed = reversed.clone();
            resumed["rows"][0]["title"] = json!("resumed");
        }
        Layout::Activity => {
            edit["jobs"][n / 2]["name"] = json!("updated");
            reversed = edit.clone();
            reversed["jobs"].as_array_mut().unwrap().reverse();
            resumed = reversed.clone();
            resumed["jobs"][0]["name"] = json!("resumed");
        }
        _ => unreachable!(),
    }
    resumed["pending_work"][0]["task_id"] = json!(u64::MAX.to_string());
    [initial, edit, reversed, resumed]
}

fn lower<T: Lower<UniFfiTag>>(value: T, buf: &mut Vec<u8>) {
    <T as Lower<UniFfiTag>>::write(value, buf);
}
fn lift<T: Lift<UniFfiTag>>(buf: &mut &[u8]) -> T {
    <T as Lift<UniFfiTag>>::try_read(buf).unwrap()
}

enum Delivery {
    // The e229ec87 record fields, in UniFFI declaration order.
    Full(u64, u64, String),
    Rows(UiRowFrame),
}

fn sample(layout: Layout, values: &[Value; 4], i: usize, new: bool) -> [u128; 9] {
    let rev = i as u64;
    let prior = if new && i != 0 {
        Some(Frame::new(envelope(&values[i - 1], rev - 1, 1), layout, SESSION, None).unwrap())
    } else {
        None
    };
    let prior_full = (!new && i != 0).then(|| envelope(&values[i - 1], rev - 1, 1));
    // For the final publication the slow reader saw revision 1, missing 2.
    let cursor = match i {
        0 => None,
        3 => Some(1),
        _ => Some(rev - 1),
    };
    let mut display = cursor.map_or(Value::Null, |r| values[r as usize].clone());
    let start = Instant::now();
    let full = envelope(&values[i], rev, 1);
    let json_bytes = full.json.len();
    let encoded = Instant::now();
    let mut current = None;
    let mut full_for_watch = None;
    if new {
        current = Some(Frame::new(full, layout, SESSION, prior.as_deref()).unwrap());
    } else {
        // The old session retained a copy for watch subscribers.
        full_for_watch = Some(full);
    }
    let built = Instant::now();
    let item = if let Some(frame) = &current {
        Delivery::Rows(frame.read(SESSION, cursor))
    } else {
        let snapshot = full_for_watch.as_ref().unwrap();
        Delivery::Full(
            snapshot.revision,
            snapshot.generation,
            snapshot.json.clone(),
        )
    };
    let delivered = Instant::now();
    let mut wire = Vec::new();
    match item {
        Delivery::Full(revision, generation, text) => {
            lower(revision, &mut wire);
            lower(generation, &mut wire);
            lower(text, &mut wire);
        }
        Delivery::Rows(frame) => lower(frame, &mut wire),
    }
    let sent = Instant::now();
    let mut reader = wire.as_slice();
    let frame = if new {
        let value = lift::<UiRowFrame>(&mut reader);
        assert_eq!(
            value.base,
            match i {
                1 | 2 => cursor,
                _ => None,
            }
        );
        assert_eq!(value.snapshot.revision, rev);
        assert_eq!(value.session_id, SESSION);
        Delivery::Rows(value)
    } else {
        Delivery::Full(lift(&mut reader), lift(&mut reader), lift(&mut reader))
    };
    assert!(reader.is_empty());
    let lifted = Instant::now();
    let result = match frame {
        Delivery::Full(r, g, text) => {
            assert_eq!((r, g), (rev, 1));
            serde_json::from_str::<Value>(&text).unwrap()
        }
        Delivery::Rows(frame) => merge(&mut display, frame),
    };
    // Include disposal of the previous display on both sides.
    drop(display);
    let finished = Instant::now();
    assert_eq!(result, values[i]);
    std::hint::black_box((&current, &full_for_watch, &prior, &prior_full));
    [
        (encoded - start).as_nanos(),
        (built - encoded).as_nanos(),
        (delivered - built).as_nanos(),
        (sent - delivered).as_nanos(),
        (lifted - sent).as_nanos(),
        (finished - lifted).as_nanos(),
        (finished - start).as_nanos(),
        wire.len() as u128,
        json_bytes as u128,
    ]
}

// ============================================================================
// R1 Typed Zero-Double-Parse Frame-Level Cost & Allocation Harness
// ============================================================================

#[derive(Clone, Copy, Debug)]
enum CostMode {
    PreEvolution,
    Stage2Raw,
    R1Typed,
}

#[derive(Clone, Copy, Debug, Default)]
struct FrameMeasurement {
    producer_ns: u128,
    total_ns: u128,
    producer_alloc_bytes: usize,
    producer_peak_bytes: usize,
    total_alloc_bytes: usize,
    total_peak_bytes: usize,
    wire_bytes: usize,
}

fn typed_view_inputs(n: usize) -> [ViewSnapshot; 4] {
    let a = n / 3;
    let b = (2 * n) / 3;
    let root: Vec<ViewRow> = (0..a)
        .map(|id| sample_view_row(id, &format!("page \"{id}\"")))
        .collect();
    let col0: Vec<ViewRow> = (a..b)
        .map(|id| sample_view_row(id, &format!("page \"{id}\"")))
        .collect();
    let col1: Vec<ViewRow> = (b..n)
        .map(|id| sample_view_row(id, &format!("page \"{id}\"")))
        .collect();
    let initial = sample_view_snapshot(root, vec![col0, col1, Vec::new()], 1);

    let mut edit = initial.clone();
    edit.column_navigator.as_mut().unwrap().columns[0].rows[0].title = "updated".into();

    let mut reversed = edit.clone();
    reversed.rows.reverse();
    for col in &mut reversed.column_navigator.as_mut().unwrap().columns {
        col.rows.reverse();
    }

    let mut resumed = reversed.clone();
    resumed.rows[0].title = "resumed".into();
    [initial, edit, reversed, resumed]
}

fn typed_activity_inputs(n: usize) -> [ActivitySnapshot; 4] {
    let jobs: Vec<JobRowState> = (0..n)
        .map(|id| sample_job_row(id, &format!("batch {id}")))
        .collect();
    let initial = ActivitySnapshot {
        node_id: "node".into(),
        workspace_id: "books".into(),
        can_control_jobs: true,
        jobs,
        next_cursor: None,
        has_more: false,
        status_filter: None,
        provider_filter: None,
        origin_filter: None,
        badge: JobsBadge::default(),
        active_observation_counts: Default::default(),
        focused_run_command_id: None,
        view_this_batch: None,
        loading: false,
        last_error: None,
        closed: false,
    };
    let mut edit = initial.clone();
    edit.jobs[n / 2].name = "updated".into();
    let mut reversed = edit.clone();
    reversed.jobs.reverse();
    let mut resumed = reversed.clone();
    resumed.jobs[0].name = "resumed".into();
    [initial, edit, reversed, resumed]
}

fn measure_view_case(
    snapshots: &[ViewSnapshot; 4],
    expected_values: &[Value; 4],
    case: usize,
    mode: CostMode,
) -> FrameMeasurement {
    let rev = case as u64;
    let meta = FrameMeta {
        sequence: LARGE + rev,
        revision: rev,
        view_revision: rev,
        pending_revision: 0,
        event_cursor: LARGE,
        generation: 1,
    };
    let cursor = match case {
        0 => None,
        3 => Some(1),
        _ => Some(rev - 1),
    };

    let prior_stage2 = (matches!(mode, CostMode::Stage2Raw) && case != 0).then(|| {
        let env = UiSnapshotEnvelope {
            instance_id: SESSION.into(),
            revision: rev - 1,
            generation: 1,
            sequence: LARGE + rev - 1,
            view_revision: rev - 1,
            pending_revision: 0,
            event_cursor: LARGE,
            decision_json: None,
            json: serde_json::to_string(&snapshots[case - 1]).unwrap(),
        };
        Frame::new(env, Layout::View, SESSION, None).unwrap()
    });
    let prior_r1 = (matches!(mode, CostMode::R1Typed) && case != 0).then(|| {
        let pmeta = FrameMeta {
            sequence: LARGE + rev - 1,
            revision: rev - 1,
            view_revision: rev - 1,
            pending_revision: 0,
            event_cursor: LARGE,
            generation: 1,
        };
        Frame::from_typed_view(pmeta, &snapshots[case - 1], SESSION, None).unwrap()
    });
    let mut display = cursor.map_or(Value::Null, |r| expected_values[r as usize].clone());
    // Measure the ACTUAL production borrowed `&ViewSnapshot` path (zero hidden pre-cloning, P1-17)!
    let input_view: &ViewSnapshot = &snapshots[case];

    let (result, total_stats) = test_alloc::measure_alloc(|| {
        let t0 = Instant::now();
        let ((delivery, current_r1, current_s2, full_watch), prod_stats) =
            test_alloc::measure_alloc(|| match mode {
                CostMode::PreEvolution => {
                    let env = UiSnapshotEnvelope {
                        instance_id: SESSION.into(),
                        revision: rev,
                        generation: 1,
                        sequence: LARGE + rev,
                        view_revision: rev,
                        pending_revision: 0,
                        event_cursor: LARGE,
                        decision_json: None,
                        json: serde_json::to_string(input_view).unwrap(),
                    };
                    let d = Delivery::Full(env.revision, env.generation, env.json.clone());
                    (d, None, None, Some(env))
                }
                CostMode::Stage2Raw => {
                    let env = UiSnapshotEnvelope {
                        instance_id: SESSION.into(),
                        revision: rev,
                        generation: 1,
                        sequence: LARGE + rev,
                        view_revision: rev,
                        pending_revision: 0,
                        event_cursor: LARGE,
                        decision_json: None,
                        json: serde_json::to_string(input_view).unwrap(),
                    };
                    let frame =
                        Frame::new(env, Layout::View, SESSION, prior_stage2.as_deref()).unwrap();
                    let d = Delivery::Rows(frame.read(SESSION, cursor));
                    (d, None, Some(frame), None)
                }
                CostMode::R1Typed => {
                    let frame =
                        Frame::from_typed_view(meta, input_view, SESSION, prior_r1.as_deref())
                            .unwrap();
                    let d = Delivery::Rows(frame.read(SESSION, cursor));
                    (d, Some(frame), None, None)
                }
            });
        let producer_ns = t0.elapsed().as_nanos();

        let mut wire = Vec::new();
        match delivery {
            Delivery::Full(revision, generation, text) => {
                lower(revision, &mut wire);
                lower(generation, &mut wire);
                lower(text, &mut wire);
            }
            Delivery::Rows(frame) => lower(frame, &mut wire),
        }
        let wire_bytes = wire.len();
        let mut reader = wire.as_slice();
        let lifted = match mode {
            CostMode::PreEvolution => {
                Delivery::Full(lift(&mut reader), lift(&mut reader), lift(&mut reader))
            }
            CostMode::Stage2Raw | CostMode::R1Typed => {
                let value = lift::<UiRowFrame>(&mut reader);
                assert_eq!(
                    value.base,
                    match case {
                        1 | 2 => cursor,
                        _ => None,
                    }
                );
                assert_eq!(value.snapshot.revision, rev);
                Delivery::Rows(value)
            }
        };
        assert!(reader.is_empty());
        let merged = match lifted {
            Delivery::Full(r, g, text) => {
                assert_eq!((r, g), (rev, 1));
                serde_json::from_str::<Value>(&text).unwrap()
            }
            Delivery::Rows(frame) => merge(&mut display, frame),
        };
        drop(display);
        let total_ns = t0.elapsed().as_nanos();
        std::hint::black_box((&current_r1, &current_s2, &full_watch));
        (merged, producer_ns, total_ns, prod_stats, wire_bytes)
    });

    // Note: nested `measure_alloc` reset counters inside the inner block, so measure total
    // cleanly in a second pass without nesting!
    let _ = total_stats;
    assert_eq!(result.0, expected_values[case]);

    // Second clean pass for exact non-nested total frame allocation on borrowed `&ViewSnapshot`!
    let mut display2 = cursor.map_or(Value::Null, |r| expected_values[r as usize].clone());
    let input_view2: &ViewSnapshot = &snapshots[case];
    let ((wire_bytes, total_ns), full_alloc) = test_alloc::measure_alloc(|| {
        let t0 = Instant::now();
        let (delivery, keep_r1, keep_s2, keep_full) = match mode {
            CostMode::PreEvolution => {
                let env = UiSnapshotEnvelope {
                    instance_id: SESSION.into(),
                    revision: rev,
                    generation: 1,
                    sequence: LARGE + rev,
                    view_revision: rev,
                    pending_revision: 0,
                    event_cursor: LARGE,
                    decision_json: None,
                    json: serde_json::to_string(input_view2).unwrap(),
                };
                let d = Delivery::Full(env.revision, env.generation, env.json.clone());
                (d, None, None, Some(env))
            }
            CostMode::Stage2Raw => {
                let env = UiSnapshotEnvelope {
                    instance_id: SESSION.into(),
                    revision: rev,
                    generation: 1,
                    sequence: LARGE + rev,
                    view_revision: rev,
                    pending_revision: 0,
                    event_cursor: LARGE,
                    decision_json: None,
                    json: serde_json::to_string(input_view2).unwrap(),
                };
                let frame =
                    Frame::new(env, Layout::View, SESSION, prior_stage2.as_deref()).unwrap();
                let d = Delivery::Rows(frame.read(SESSION, cursor));
                (d, None, Some(frame), None)
            }
            CostMode::R1Typed => {
                let frame = Frame::from_typed_view(meta, input_view2, SESSION, prior_r1.as_deref())
                    .unwrap();
                let d = Delivery::Rows(frame.read(SESSION, cursor));
                (d, Some(frame), None, None)
            }
        };
        let mut wire = Vec::new();
        match delivery {
            Delivery::Full(revision, generation, text) => {
                lower(revision, &mut wire);
                lower(generation, &mut wire);
                lower(text, &mut wire);
            }
            Delivery::Rows(frame) => lower(frame, &mut wire),
        }
        let wire_bytes = wire.len();
        let mut reader = wire.as_slice();
        let lifted = match mode {
            CostMode::PreEvolution => {
                Delivery::Full(lift(&mut reader), lift(&mut reader), lift(&mut reader))
            }
            CostMode::Stage2Raw | CostMode::R1Typed => Delivery::Rows(lift(&mut reader)),
        };
        let merged = match lifted {
            Delivery::Full(_, _, text) => serde_json::from_str::<Value>(&text).unwrap(),
            Delivery::Rows(frame) => merge(&mut display2, frame),
        };
        drop(display2);
        let total_ns = t0.elapsed().as_nanos();
        std::hint::black_box((&merged, &keep_r1, &keep_s2, &keep_full));
        (wire_bytes, total_ns)
    });

    FrameMeasurement {
        producer_ns: result.1,
        total_ns,
        producer_alloc_bytes: result.3.alloc_bytes,
        producer_peak_bytes: result.3.peak_live_bytes,
        total_alloc_bytes: full_alloc.alloc_bytes,
        total_peak_bytes: full_alloc.peak_live_bytes,
        wire_bytes,
    }
}

#[test]
fn r1_typed_projection_beats_baselines_and_keeps_single_row_kb() {
    let n = 1_500;
    let snapshots = typed_view_inputs(n);
    let expected: [Value; 4] =
        std::array::from_fn(|i| serde_json::to_value(&snapshots[i]).unwrap());

    // Initial frame: R1 typed beats Stage 2 double-parse AND pre-evolution on frame allocations.
    let pre_init = measure_view_case(&snapshots, &expected, 0, CostMode::PreEvolution);
    let s2_init = measure_view_case(&snapshots, &expected, 0, CostMode::Stage2Raw);
    let r1_init = measure_view_case(&snapshots, &expected, 0, CostMode::R1Typed);
    assert!(
        r1_init.producer_alloc_bytes < s2_init.producer_alloc_bytes,
        "R1 producer alloc ({}) must beat Stage 2 ({})",
        r1_init.producer_alloc_bytes,
        s2_init.producer_alloc_bytes
    );
    assert!(
        r1_init.producer_alloc_bytes < pre_init.producer_alloc_bytes,
        "R1 producer alloc ({}) must beat pre-evolution ({})",
        r1_init.producer_alloc_bytes,
        pre_init.producer_alloc_bytes
    );

    // Single-row update: R1 stays strictly KB-level (producer + wire + merge)!
    let s2_single = measure_view_case(&snapshots, &expected, 1, CostMode::Stage2Raw);
    let r1_single = measure_view_case(&snapshots, &expected, 1, CostMode::R1Typed);
    assert!(
        r1_single.producer_alloc_bytes < 64 * 1024,
        "R1 single-row producer alloc must stay KB-level, got {} B",
        r1_single.producer_alloc_bytes
    );
    assert!(
        r1_single.total_alloc_bytes < 128 * 1024,
        "R1 single-row total alloc must stay KB-level, got {} B",
        r1_single.total_alloc_bytes
    );
    assert!(
        r1_single.wire_bytes < 8 * 1024,
        "R1 single-row wire payload must stay KB-level, got {} B",
        r1_single.wire_bytes
    );
    assert!(
        r1_single.producer_alloc_bytes * 10 < s2_single.producer_alloc_bytes,
        "R1 single-row alloc ({}) must be >10x smaller than Stage 2 ({})",
        r1_single.producer_alloc_bytes,
        s2_single.producer_alloc_bytes
    );

    // Reverse and slow-reader reset both succeed identically.
    let _ = measure_view_case(&snapshots, &expected, 2, CostMode::R1Typed);
    let _ = measure_view_case(&snapshots, &expected, 3, CostMode::R1Typed);

    // Activity typed path also verifies cleanly.
    let act = typed_activity_inputs(300);
    let meta0 = FrameMeta {
        sequence: 1,
        revision: 0,
        view_revision: 0,
        pending_revision: 0,
        event_cursor: 0,
        generation: 0,
    };
    let f0 = Frame::from_typed_activity(meta0, &act[0], &[], SESSION, None).unwrap();
    let meta1 = FrameMeta {
        revision: 1,
        ..meta0
    };
    let next_act = &act[1];
    let (patch_wire, single_stats) = test_alloc::measure_alloc(|| {
        let f1 = Frame::from_typed_activity(meta1, next_act, &[], SESSION, Some(&f0)).unwrap();
        let frame = f1.read(SESSION, Some(0));
        let mut wire = Vec::new();
        lower(frame, &mut wire);
        wire.len()
    });
    assert!(
        patch_wire < 4 * 1024,
        "activity single-row wire={patch_wire}"
    );
    assert!(
        single_stats.alloc_bytes < 32 * 1024,
        "activity single-row alloc={}",
        single_stats.alloc_bytes
    );
}

#[test]
#[ignore = "10k frame-level cost benchmark"]
fn r1_10k_frame_cost_benchmark() {
    let n: usize = env::var("ROW_SIZE")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(10_000);
    let samples: usize = env::var("ROW_SAMPLES")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(5);
    let warmup: usize = env::var("ROW_WARMUP")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(2);
    let snapshots = typed_view_inputs(n);
    let expected: [Value; 4] =
        std::array::from_fn(|i| serde_json::to_value(&snapshots[i]).unwrap());

    for (mode, label) in [
        (CostMode::PreEvolution, "pre_evolution"),
        (CostMode::Stage2Raw, "stage2_raw"),
        (CostMode::R1Typed, "r1_typed"),
    ] {
        for (case, case_name) in ["initial", "single", "reverse", "reset"]
            .into_iter()
            .enumerate()
        {
            let mut prod_ns_list = Vec::with_capacity(samples);
            let mut total_ns_list = Vec::with_capacity(samples);
            let mut last = FrameMeasurement::default();
            for iter in 0..warmup + samples {
                let m = measure_view_case(&snapshots, &expected, case, mode);
                if iter >= warmup {
                    prod_ns_list.push(m.producer_ns);
                    total_ns_list.push(m.total_ns);
                    last = m;
                }
            }
            prod_ns_list.sort_unstable();
            total_ns_list.sort_unstable();
            let med_prod_ms = prod_ns_list[samples / 2] as f64 / 1_000_000.0;
            let med_total_ms = total_ns_list[samples / 2] as f64 / 1_000_000.0;
            println!(
                "R1_BENCH rows={n} mode={label:<14} case={case_name:<8} prod_ms={med_prod_ms:.3} total_ms={med_total_ms:.3} prod_alloc_kb={:.1} prod_peak_kb={:.1} total_alloc_kb={:.1} total_peak_kb={:.1} wire_bytes={}",
                last.producer_alloc_bytes as f64 / 1024.0,
                last.producer_peak_bytes as f64 / 1024.0,
                last.total_alloc_bytes as f64 / 1024.0,
                last.total_peak_bytes as f64 / 1024.0,
                last.wire_bytes,
            );
        }
    }
}

#[test]
#[ignore = "paired release measurement only"]
fn paired_row_cost() {
    let new = match env::var("ROW_SIDE").unwrap().as_str() {
        "new" => true,
        "old" => false,
        _ => panic!(),
    };
    let layout = match env::var("ROW_LAYOUT").unwrap().as_str() {
        "view" => Layout::View,
        "activity" => Layout::Activity,
        _ => panic!(),
    };
    let rows = env::var("ROW_SIZE").unwrap().parse().unwrap();
    let count: usize = env::var("ROW_SAMPLES").unwrap().parse().unwrap();
    let warmup: usize = env::var("ROW_WARMUP").unwrap().parse().unwrap();
    let values = input(layout, rows);
    for i in 0..warmup + count {
        for (case, name) in ["initial", "single", "reverse", "reset"]
            .into_iter()
            .enumerate()
        {
            let [
                json,
                build,
                read,
                lower,
                lift,
                merge,
                total,
                bytes,
                json_bytes,
            ] = sample(layout, &values, case, new);
            if i >= warmup {
                println!(
                    "ROW_COST {name} json_ns={json} build_ns={build} read_ns={read} lower_ns={lower} lift_ns={lift} merge_ns={merge} total_ns={total} wire_bytes={bytes} full_json_bytes={json_bytes}"
                );
            }
        }
    }
}
