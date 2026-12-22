//! Same synthetic projected JSON on each side. No feature, network or native
//! renderer in the timing region. Run one side per process for isolated RSS.
use super::*;
use crate::UniFfiTag;
use std::{env, time::Instant};
use uniffi::{Lift, Lower};

fn dataset(layout: Layout, n: usize) -> Value {
    let pending =
        json!([{"session_id":SESSION,"generation":1,"task_id":LARGE,"work":{"kind":"observe"}}]);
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
    resumed["pending_work"][0]["task_id"] = json!(u64::MAX);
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
