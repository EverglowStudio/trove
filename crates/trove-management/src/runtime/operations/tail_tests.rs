use super::*;
use std::{cell::Cell, fs::File, io::Write};

#[tokio::test]
async fn rolling_logs_follow_only_the_bound_writer_across_rotation_and_slot_changes() {
    use futures::StreamExt;
    use weft_core::{files::FileStore, managed_files::ManagedFiles};

    let root = tempfile::tempdir().unwrap();
    let logs = root.path().join("logs");
    let cas = root.path().join("cas");
    let url = format!("sqlite:{}", root.path().join("state.db").display());
    let platform = Arc::new(Store::open(&url).await.unwrap());
    let store = ManagementStore::open(&platform).await.unwrap();
    let files = Arc::new(ManagedFiles::new(FileStore::open(&cas).unwrap()));
    let job = uuid::Uuid::now_v7().to_string();
    let filter = HostLogFilter {
        job_id: Some(job.clone()),
        ..Default::default()
    };
    assert!(ManagementStore::rolling_log_prefix("blue.1").is_err());
    let mut previous: Vec<(&str, String)> = Vec::new();
    for (slot, prefix) in [
        (None, "host"),
        (Some("blue"), "host-blue"),
        (Some("green"), "host-green"),
        (Some("primary"), "host-primary"),
    ] {
        let mut store = store.clone();
        store.attach_host_operations_with_volumes(logs.clone(), cas.clone(), None, None);
        let writer = match slot {
            None => Logging::open(&logs, "info").unwrap(),
            Some(slot) => {
                let configured = ManagementStore::rolling_log_prefix(slot).unwrap();
                assert_eq!(configured, prefix);
                store.bind_rolling_logs(slot).unwrap();
                Logging::open_named(&logs, "info", &format!("{configured}.lock"), configured)
                    .unwrap()
            }
        };
        let writer = Arc::new(writer);
        let host = Arc::new(Host::new());
        let ingest = IngestRuntime::open_standby(
            platform.clone(),
            files.clone(),
            root.path().join("staging"),
            weft_ingest::Config {
                provider_capacity: host.capacity(),
                lease_ms: 30_000,
                call_timeout: Duration::from_secs(15),
                max_staging_bytes: 1024 * 1024,
            },
            None,
            None,
        )
        .await
        .unwrap();
        let management = Management::new_standby(
            store,
            platform.clone(),
            Arc::new(ingest),
            host.clone(),
            None,
            writer.clone(),
            None,
            None,
        );
        let mut stream = Box::pin(
            management
                .tail_logs(TailLogsRequest::default())
                .await
                .unwrap(),
        );
        tracing::dispatcher::with_default(&writer.dispatch(), || {
            tracing::info!(target: "trove::management", job_id = %job, received_bytes = 42_u64);
        });
        writer.close().await.unwrap();
        std::fs::rename(
            logs.join(format!("{prefix}.jsonl")),
            logs.join(format!("{prefix}.2.jsonl")),
        )
        .unwrap();
        let next = Logging::open_named(&logs, "info", &format!("{prefix}.lock"), prefix).unwrap();
        tracing::dispatcher::with_default(&next.dispatch(), || {
            tracing::error!(target: "trove::management", job_id = %job, error_code = 16,
                provider_id = "unregistered", detail = "synthetic-private-detail");
        });
        next.close().await.unwrap();

        let newest = management
            .query_logs(QueryLogsRequest {
                tail: true,
                limit: 1,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(newest.entries.len(), 1);
        let failure = &newest.entries[0];
        assert_eq!(failure.host_run_id, Some(next.run_id().to_string()));
        assert_eq!(
            failure.error_code,
            Some(TaskErrorCode::Unauthenticated.into())
        );
        assert!(failure.provider_id.is_none());
        assert!(
            !serde_json::to_string(failure)
                .unwrap()
                .contains("synthetic-private-detail")
        );

        let request = |after: String| QueryLogsRequest {
            filter: Some(filter.clone()).into(),
            after,
            limit: 1,
            ..Default::default()
        };
        let first = management.query_logs(request(String::new())).await.unwrap();
        assert!(first.indexed_bytes.unwrap() > 0);
        assert_eq!(first.entries.len(), 1);
        assert_eq!(
            first.entries[0].host_run_id,
            Some(writer.run_id().to_string())
        );
        assert_eq!(first.entries[0].received_bytes, Some(42));
        assert_eq!(first.next, first.entries[0].cursor);
        let last = management
            .query_logs(request(first.next.clone()))
            .await
            .unwrap();
        assert_eq!(last.entries, newest.entries);
        assert_eq!(last.indexed_bytes, Some(0));
        assert!(last.next.is_empty());
        let cached = management
            .query_logs(QueryLogsRequest {
                tail: true,
                filter: Some(filter.clone()).into(),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(cached.indexed_bytes, Some(0));
        assert_eq!(cached.entries, [first.entries[0].clone(), failure.clone()]);
        for expected in [&first.entries[0], failure] {
            let actual = tokio::time::timeout(Duration::from_secs(5), stream.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            assert_eq!(&actual, expected);
        }
        drop(stream);
        // The same job has records in both slots. An extra name for the old
        // writer's inode must not expose its records, even to an uncursored read.
        if let Some((prior, _)) = previous.last() {
            std::fs::hard_link(
                logs.join(format!("{prior}.2.jsonl")),
                logs.join(format!("{prefix}.4.jsonl")),
            )
            .unwrap();
            let page = management.query_logs(request(String::new())).await.unwrap();
            assert_eq!(page.entries, first.entries);
            assert_eq!(page.next, first.next);
            let end = management.query_logs(request(page.next)).await.unwrap();
            assert_eq!(end.entries, last.entries);
            assert!(end.next.is_empty());
            for tail_filter in [None, Some(filter.clone())] {
                let tail = management
                    .query_logs(QueryLogsRequest {
                        tail: true,
                        filter: tail_filter.into(),
                        ..Default::default()
                    })
                    .await
                    .unwrap();
                assert_eq!(tail.entries, cached.entries);
            }
        }
        for (_, cursor) in &previous {
            assert!(matches!(
                management.query_logs(request(cursor.clone())).await,
                Err(Error::LogCursorExpired)
            ));
            assert!(matches!(
                management
                    .tail_logs(TailLogsRequest {
                        after: cursor.clone(),
                        ..Default::default()
                    })
                    .await,
                Err(Error::LogCursorExpired)
            ));
        }
        previous.push((prefix, first.next));
        management.close().await.unwrap();
        host.close().await.unwrap();
    }
    files.close().await.unwrap();
    Arc::try_unwrap(platform)
        .ok()
        .unwrap()
        .close()
        .await
        .unwrap();
}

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
    let index = LogIndex::default();
    let tail = Tail {
        position: logs::tail_start(&index, dir, None).unwrap(),
        index,
        dir: dir.into(),
        filter: HostLogFilter {
            level: Some(LogLevel::Warn.into()),
            until_ms: Some(UNTIL),
            ..Default::default()
        },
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
