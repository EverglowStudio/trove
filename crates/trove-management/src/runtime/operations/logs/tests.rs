use super::*;
use std::{fs, io::Write, time::Instant};
use tokio_util::sync::CancellationToken;

const JOB: &str = "01934567-1234-7abc-8000-000000000001";
const OTHER: &str = "01934567-1234-7abc-8000-000000000002";

fn line(job: &str, ms: i64) -> String {
    format!(
        "{{\"timestamp_ms\":{ms},\"level\":\"INFO\",\"target\":\"trove::management\",\"fields\":{{\"job_id\":\"{job}\",\"phase\":5,\"target_key\":\"{}\"}}}}\n",
        "a".repeat(64)
    )
}

fn filter() -> HostLogFilter {
    HostLogFilter {
        job_id: Some(JOB.to_owned()),
        since_ms: Some(100),
        ..Default::default()
    }
}

#[test]
fn uuid_and_digest_filters_keep_distinct_commands_in_append_order() {
    let root = tempfile::tempdir().unwrap();
    let digest = crate::store::job_key(JOB).unwrap().request_id().unwrap();
    let event = |id: &str, event: &str| {
        format!(
            "{}\n",
            serde_json::json!({
                "timestamp_ms":102, "level":"INFO", "target":"weft.ingest",
                "fields":{"job_id":id,"event":event,"attempt":3,"stage_state":1,"duration_ms":21}
            })
        )
    };
    let logs = [
        line(JOB, 100),
        event(JOB, "ignored"),
        event(&"b".repeat(64), "ingest.stage"),
        event(&digest, "ingest.stage"),
        event(OTHER, "ingest.stage"),
        event(JOB, "ingest.stage"),
        event(&JOB.to_uppercase(), "ingest.stage"),
        line(JOB, 104),
    ]
    .concat();
    fs::write(root.path().join(ACTIVE_FILE), &logs).unwrap();
    let index = LogIndex::default();
    for bytes in [logs.len() as u64, 0] {
        let batch = index
            .read(
                root.path(),
                &filter(),
                None,
                8,
                &CancellationToken::new(),
                &Default::default(),
            )
            .unwrap();
        assert_eq!(batch.indexed_bytes, bytes);
        assert_eq!(
            batch
                .entries
                .iter()
                .map(|v| v.timestamp_ms)
                .collect::<Vec<_>>(),
            [100, 102, 104]
        );
        let stage = &batch.entries[1];
        assert_eq!(stage.job_id.as_deref(), Some(JOB));
        assert_eq!(stage.attempt, Some(3));
        assert!(stage.ingest_request_id.is_none());
        let digest_filter = HostLogFilter {
            job_id: Some(digest.clone()),
            ..filter()
        };
        record::validate(&digest_filter).unwrap();
        let digest_page = index
            .read_tail(
                root.path(),
                &digest_filter,
                8,
                &CancellationToken::new(),
                &Default::default(),
            )
            .unwrap();
        assert_eq!(digest_page.len(), 1);
        assert_eq!(
            digest_page[0].ingest_request_id.as_deref(),
            Some(digest.as_str())
        );
        assert!(digest_page[0].job_id.is_none());
        let after = Cursor::parse(&batch.entries[0].cursor).unwrap();
        let resumed = index
            .read(
                root.path(),
                &filter(),
                after.as_ref(),
                8,
                &CancellationToken::new(),
                &Default::default(),
            )
            .unwrap();
        assert_eq!(resumed.entries, batch.entries[1..]);
    }
}

#[tokio::test]
async fn logger_preserves_distinct_stage_and_host_runs_for_cold_and_cached_queries() {
    use crate::api::{TaskPhase, TaskStageState};
    use uuid::Uuid;
    let root = tempfile::tempdir().unwrap();
    let logger = weft_host_logging::Logging::open(root.path(), "off,weft.ingest=info").unwrap();
    let run = Uuid::now_v7();
    let next_run = Uuid::now_v7();
    let stage = Uuid::now_v7();
    let target = "a".repeat(64);
    let failure = Some(weft_ingest::FailureKind::SourceChanged);
    tracing::dispatcher::with_default(&logger.dispatch(), || {
        let emit = |run, sequence: u64, state: TaskStageState, failed: bool| {
            tracing::info!(target: "weft.ingest",
                event="ingest.stage", job_id=%JOB, run_id=%run, sequence, stage_id=%stage,
                attempt=Some(2_u64), target_key=Some(target.as_str()),
                phase=TaskPhase::SourceDownload as i32, operation="provider",
                stage_state=state as i32, duration_ms=6_u64, received_bytes=17_u64,
                source_download_bytes=failed.then_some(23_u64), failed, interrupted=false,
                skipped=false, unobserved=false,
                failure_kind=failure.as_ref().filter(|_|failed).map(tracing::field::debug),
                detail="excluded text"
            );
        };
        emit(run, 1, TaskStageState::Running, false);
        emit(run, 3, TaskStageState::Unspecified, true);
        emit(run, 2, TaskStageState::Running, false);
        emit(run, 3, TaskStageState::Unspecified, true);
        emit(next_run, 1, TaskStageState::Running, false);
    });
    logger.close().await.unwrap();
    let index = LogIndex::default();
    let stop = CancellationToken::new();
    let diagnostics = Default::default();
    let batch = index
        .read(root.path(), &filter(), None, 16, &stop, &diagnostics)
        .unwrap();
    let entries = batch.entries;
    assert_eq!(entries.len(), 5);
    let tail = index
        .read_tail(root.path(), &filter(), 16, &stop, &diagnostics)
        .unwrap();
    assert_eq!(entries, tail);
    for (i, event) in entries.iter().enumerate() {
        assert_eq!(event.host_run_id, Some(logger.run_id().to_string()));
        assert_eq!(event.host_sequence, Some(i as u64 + 1));
        assert!(event.monotonic_us.is_some());
        assert_eq!(event.stage_id, Some(stage.to_string()));
        assert_eq!(event.job_id.as_deref(), Some(JOB));
        assert_eq!(event.operation.as_deref(), Some("provider"));
        assert_eq!(event.target_key.as_ref(), Some(&target));
        assert_eq!(event.attempt, Some(2));
        assert_eq!(event.redacted_fields, Some(1));
        assert_eq!(event.overwritten_files, Some(0));
        assert_eq!(
            (event.dropped, event.oversized, event.io_errors),
            (Some(0), Some(0), Some(0))
        );
    }
    assert_eq!(entries[0].run_id, Some(run.to_string()));
    assert_eq!(entries[0].stage_state.as_deref(), Some("active"));
    assert_eq!(entries[1].sequence, Some(3));
    assert_eq!(entries[1].stage_state.as_deref(), Some("failed"));
    assert_eq!(entries[1].failure_kind.as_deref(), Some("SourceChanged"));
    assert_eq!(entries[1].source_download_bytes, Some(23));
    assert_eq!(entries[1].sequence_gap, Some(1));
    assert_eq!(entries[1].sequence_state.as_deref(), Some("gap"));
    assert_eq!(entries[2].sequence_state.as_deref(), Some("out_of_order"));
    assert_eq!(entries[3].sequence_state.as_deref(), Some("duplicate"));
    assert_eq!(entries[4].run_id, Some(next_run.to_string()));
    assert!(entries[4].sequence_state.is_none());
    assert!(
        !serde_json::to_string(&entries)
            .unwrap()
            .contains("excluded text")
    );
}

#[test]
fn sparse_job_since_crosses_unordered_segments() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    let noise = line(OTHER, 101).repeat(5000);
    let old = line(JOB, 99).repeat(5000);
    fs::write(dir.join("host.4.jsonl"), &old).unwrap();
    fs::write(
        dir.join("host.3.jsonl"),
        format!("{noise}{}{noise}", line(JOB, 103)),
    )
    .unwrap();
    fs::write(dir.join("host.2.jsonl"), &noise).unwrap();
    fs::write(dir.join("host.1.jsonl"), &old).unwrap();
    let mut active = File::create(dir.join(ACTIVE_FILE)).unwrap();
    active.write_all(line(JOB, 100).as_bytes()).unwrap();

    let stop = CancellationToken::new();
    let index = LogIndex::default();
    for trial in 0..2 {
        let now = Instant::now();
        let result = index
            .read(dir, &filter(), None, 3, &stop, &Default::default())
            .unwrap();
        eprintln!("sparse job + since trial {trial}: {:?}", now.elapsed());
        assert!(result.at_end);
        assert_eq!(
            result
                .entries
                .iter()
                .map(|e| e.timestamp_ms)
                .collect::<Vec<_>>(),
            [103, 100]
        );
    }
}

#[test]
fn index_preserves_append_rotation_restart_and_cursor_boundaries() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    let active = dir.join(ACTIVE_FILE);
    let mut file = File::create(&active).unwrap();
    let query = filter();
    let stop = CancellationToken::new();
    let diagnostics = Default::default();
    let index = LogIndex::default();
    let read = |cache: &LogIndex, after: Option<&Cursor>, n: usize| {
        cache.read(dir, &query, after, n, &stop, &diagnostics)
    };
    file.write_all(line(JOB, 100).as_bytes()).unwrap();
    let partial = line(JOB, 101).replace(JOB, &format!("\\u0030{}", &JOB[1..]));
    file.write_all(&partial.as_bytes()[..15]).unwrap();
    let first = read(&index, None, 2).unwrap();
    assert_eq!(first.entries.len(), 1);
    let cursor = Cursor::parse(&first.entries[0].cursor).unwrap().unwrap();
    assert_eq!(cursor.offset, first.position.offset);
    file.write_all(&partial.as_bytes()[15..]).unwrap();
    file.write_all(line(OTHER, 103).as_bytes()).unwrap();
    file.write_all(line(JOB, 99).as_bytes()).unwrap();
    let second = read(&index, Some(&cursor), 2).unwrap();
    assert_eq!(second.entries[0].timestamp_ms, 101);
    assert_eq!(second.position.offset, file.metadata().unwrap().len());

    let history = dir.join("host.2.jsonl");
    fs::rename(&active, &history).unwrap();
    fs::write(&active, line(JOB, 102)).unwrap();
    for cache in [&index, &LogIndex::default()] {
        let page = read(cache, Some(&cursor), 1).unwrap();
        assert_eq!(page.entries[0], second.entries[0]);
        let next = read(cache, Some(&page.position), 1).unwrap();
        assert_eq!(next.entries[0].timestamp_ms, 102);
        let all = read(cache, None, 4).unwrap();
        assert_eq!(all.entries.len(), 3);
        assert_eq!(
            cache
                .read_tail(dir, &query, 2, &stop, &diagnostics)
                .unwrap(),
            all.entries[1..]
        );
        let mut invalid = cursor.clone();
        invalid.offset -= 1;
        assert!(matches!(
            read(cache, Some(&invalid), 1),
            Err(Error::Invalid(_))
        ));
    }
    fs::remove_file(history).unwrap();
    assert!(matches!(
        read(&index, Some(&cursor), 1),
        Err(Error::LogCursorExpired)
    ));
    stop.cancel();
    assert!(matches!(read(&index, None, 1), Err(Error::Closed)));
}

#[test]
fn indexed_reads_never_advance_over_a_corrupt_record() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    fs::write(
        dir.join(ACTIVE_FILE),
        format!("{}not json\n{}", line(OTHER, 100), line(JOB, 101)),
    )
    .unwrap();
    let index = LogIndex::default();
    for _ in 0..2 {
        assert!(matches!(
            index.read(
                dir,
                &filter(),
                None,
                1,
                &CancellationToken::new(),
                &Default::default()
            ),
            Err(Error::LogCorrupt)
        ));
    }
}
