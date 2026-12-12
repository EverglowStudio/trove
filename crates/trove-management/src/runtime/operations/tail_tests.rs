use super::*;
use std::{cell::Cell, fs::File, io::Write};

#[tokio::test]
async fn bounded_tail_drains_the_deadline_append_and_finishes_despite_new_noise() {
    const UNTIL: i64 = 100;
    let root = tempfile::tempdir().unwrap();
    let platform = Store::open(&format!(
        "sqlite:{}",
        root.path().join("state.db").display()
    ))
    .await
    .unwrap();
    let dir = root.path();
    let active = dir.join(weft_host_logging::ACTIVE_FILE);
    let log = File::create(&active).unwrap();
    let stop = CancellationToken::new();
    let tail = Tail {
        index: Default::default(),
        dir: dir.into(),
        filter: HostLogFilter {
            level: Some(LogLevel::Warn.into()),
            until_ms: Some(UNTIL),
            ..Default::default()
        },
        position: logs::tail_start(dir, None).unwrap(),
        buffered: VecDeque::new(),
        next_read: NextRead::Now,
        store: ManagementStore::open(&platform).await.unwrap(),
        plugins: Default::default(),
        diagnostics: Default::default(),
        _request: stop.clone().drop_guard(),
        stop,
    };
    let append = |mut file: &File, ms: i64, level: &str, sequence: u64| {
        writeln!(
            file,
            "{}",
            serde_json::json!({
                "timestamp_ms": ms, "level": level, "target": "trove::management",
                "fields": {"received_bytes": sequence}
            })
        )
        .unwrap();
    };
    append(&log, UNTIL - 1, "WARN", 0);
    append(&log, UNTIL - 1, "WARN", 1);
    let (first, mut tail) = tail.next(|| UNTIL).await.unwrap().unwrap();
    assert_eq!(first.received_bytes, Some(0));

    // The first snapshot reached EOF, but its second entry is still buffered.
    // Append within the same inclusive millisecond, across a rotation gap.
    append(&log, UNTIL, "WARN", 2);
    std::fs::rename(&active, dir.join("host.2.jsonl")).unwrap();
    let active = File::create(&active).unwrap();
    for seq in 3..66 {
        append(&active, UNTIL, "WARN", seq);
    }
    // The 64 new matches fill two batches. Even the last, nonmatching scan advances the cursor.
    let polls = Cell::new(0);
    let after_deadline = || {
        polls.set(polls.get() + 1);
        assert!(polls.get() <= 8, "tail kept polling past the final EOF");
        append(&active, UNTIL + 1, "INFO", 1000);
        UNTIL + 1
    };
    for seq in 1..66 {
        let (entry, next) = tail
            .next(after_deadline)
            .await
            .unwrap()
            .expect("missing in-window entry");
        assert_eq!(entry.received_bytes, Some(seq));
        tail = next;
    }
    assert!(tail.next(after_deadline).await.unwrap().is_none());
    platform.close().await.unwrap();
}
