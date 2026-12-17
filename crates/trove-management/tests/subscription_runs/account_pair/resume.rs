//! Local automatic history must keep the same command beyond the single file retry.
use super::*;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Scenario {
    Resume,
    PartialBlock,
    ThirdFailure,
    RetryAfter,
    SourceChanged,
    CorruptBlock,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn automatic_history_resumes_verified_blocks_after_two_unavailable_reads() {
    contract(Scenario::Resume).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn automatic_history_stops_when_the_retry_only_advances_the_high_water() {
    contract(Scenario::PartialBlock).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn automatic_history_stops_after_a_third_failure_even_with_new_blocks() {
    contract(Scenario::ThirdFailure).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn automatic_history_honors_retry_after_on_the_second_read() {
    contract(Scenario::RetryAfter).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn automatic_history_rejects_a_changed_version_before_the_third_read() {
    contract(Scenario::SourceChanged).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn automatic_history_does_not_resume_past_a_corrupt_retry_block() {
    contract(Scenario::CorruptBlock).await;
}

async fn contract(scenario: Scenario) {
    let clock = Arc::new(AtomicI64::new(START));
    let read = clock.clone();
    let h = Harness::database_with_clock(
        None,
        None,
        JobBudget::new(2).unwrap(),
        None,
        Some(Arc::new(move || read.load(Ordering::SeqCst))),
    )
    .await;
    let result = AssertUnwindSafe(resume_history(&h, &clock, scenario))
        .catch_unwind()
        .await;
    let error = h.finish_with_gate_drain(result.is_err()).await;
    match result {
        Ok(expected) => assert_eq!(error, expected),
        Err(panic) => std::panic::resume_unwind(panic),
    }
}

async fn resume_history(h: &Harness, clock: &AtomicI64, scenario: Scenario) -> Option<String> {
    let (account, _) = fixture_account(h, "ready").await;
    let key = subscribe(h, &account, RESUME_ARCHIVE, 3600).await;
    let mut scans = h.management.start_history_scheduler_for_test(SPACE);
    let initial = settled(h, &key, ARCHIVE_HEAD).await;
    for offset in [10_000, 20_000, 30_000] {
        let now = START + offset;
        clock.store(now, Ordering::SeqCst);
        h.management.wake_subscription_scheduler();
        timeout(LIMIT, async {
            while scans.recv().await.unwrap().0 != now {}
        })
        .await
        .expect("history scan did not finish");
        if state(h, &key).await.active_command_id.is_some() {
            break;
        }
    }

    let mut next_read = accept_tagged_gate(h).await;
    let pending = state(h, &key).await;
    let command = pending.active_command_id.as_ref().expect("history command");
    let job_key = weft_ingest::JobKey {
        namespace: "trove".into(),
        command_id: command.clone(),
    };
    let request = job_key.request_id().unwrap();
    assert_eq!(pending.backfills.len(), 1);
    assert_eq!(pending.backfills[0].history.batches, 0);
    let last_start = match scenario {
        Scenario::Resume | Scenario::ThirdFailure => 2 * READ_PREFIX,
        _ => READ_PREFIX,
    };
    for start in [0, READ_PREFIX, 2 * READ_PREFIX] {
        let (tag, socket) = next_read;
        let read = Gate(Some(socket));
        let (request_id, version, offset): (String, String, u64) =
            serde_json::from_str(&tag).unwrap();
        assert_eq!(request_id, request);
        assert_eq!(version, "v1");
        assert_eq!(offset, start as u64);
        let current = state(h, &key).await;
        assert_eq!(current.active_command_id.as_ref(), Some(command));
        assert_eq!(current.backfills, pending.backfills);
        assert_eq!(current.checkpoint, ARCHIVE_HEAD);
        assert_eq!(h.management.job(command).await.unwrap().published_files, 0);
        read.release().await;

        let (fault, progress) = writer_gate(h, command, start, scenario).await;
        if start < last_start {
            fault.reply(b'!').await;
            next_read = accept_tagged_gate(h).await;
            continue;
        }
        match scenario {
            Scenario::Resume => fault.release().await,
            Scenario::PartialBlock | Scenario::ThirdFailure => fault.reply(b'!').await,
            Scenario::RetryAfter => fault.reply(b't').await,
            Scenario::SourceChanged => {
                fault.reply(b'v').await;
                // Require a fresh Describe that actually returns v2 before checking for no Read.
                gate(h, b'v').await.release().await;
            }
            Scenario::CorruptBlock => {
                let target = progress
                    .target_key
                    .as_deref()
                    .expect("active writer target");
                corrupt_first_new_block(h, &job_key, target).await;
                fault.reply(b'!').await;
            }
        }
        break;
    }

    let finished = tokio::select! {
        biased;
        _ = h.events.accept() => panic!("unexpected additional provider Read"),
        finished = settled(h, &key, ARCHIVE_HEAD) => finished,
    };
    assert_eq!(finished.next_check_at_ms, initial.next_check_at_ms);
    assert_eq!(finished.retry_keys, initial.retry_keys);
    assert_eq!(finished.backfills.len(), 1);
    let window = &finished.backfills[0];
    assert_eq!(window.window_id, pending.backfills[0].window_id);
    assert_eq!(window.after, pending.backfills[0].after);
    assert!(!window.completed);
    let history = h
        .management
        .list_subscription_runs(SubscriptionHistoryRequest {
            key: Some(key).into(),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(history.runs.len(), 2);
    let run = history
        .runs
        .iter()
        .find(|r| &r.command_id == command)
        .unwrap();
    assert_eq!(run.window_id.as_ref(), Some(&window.window_id));
    assert!(run.finished_at_ms.is_some());
    assert_eq!(run.previous_checkpoint, ARCHIVE_HEAD);
    assert_eq!(run.committed_checkpoint, ARCHIVE_HEAD);
    let job = h.management.job(command).await.unwrap();
    if scenario != Scenario::Resume {
        assert_eq!(window.through, pending.backfills[0].through);
        assert_eq!(window.history.batches, 0);
        assert_eq!(window.history.scanned, 0);
        assert_eq!(window.history.published, 0);
        assert_eq!(window.history.failures, 1);
        assert!(window.history.next_at_ms > window.history.last_finished_at_ms);
        assert_eq!(run.state, "failed");
        if scenario == Scenario::SourceChanged {
            assert_eq!(job.failure.kind, PublicationFailureKind::SourceChanged);
        } else {
            assert_eq!(
                run.error.and_then(|e| e.as_known()),
                Some(TaskErrorCode::Unavailable)
            );
        }
        if scenario == Scenario::RetryAfter {
            assert_eq!(
                window.history.next_at_ms,
                window.history.last_finished_at_ms + 900_000
            );
            assert!(
                run.diagnostic_label
                    .as_deref()
                    .unwrap()
                    .ends_with("/retry_after_900")
            );
        }
        assert_eq!((run.published, run.failed), (0, 1));
        assert_eq!(job.state, "failed");
        assert_eq!((job.published_files, job.published_bytes), (0, 0));
        outputs(h, &[]).await;
        let hash = blake3::hash(&body(RESUME_FILE)).to_hex();
        assert!(h.files.ready_path(hash.as_str()).await.is_err());
        return Some(job.error_id.expect("retained provider failure"));
    }
    assert_eq!(window.history.batches, 1);
    assert_eq!(window.history.scanned, 1);
    assert_eq!(window.history.published, 1);
    assert_eq!(window.history.failures, 0);
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&window.through).unwrap(),
        serde_json::json!({"cursor":CURSOR,"since":null})
    );
    assert_eq!(run.state, "completed");
    assert_eq!((run.published, run.failed), (1, 0));
    assert_eq!(job.state, "completed");
    assert_eq!(job.published_files, 1);
    assert_eq!(job.published_bytes, body(RESUME_FILE).len() as u64);
    outputs(h, &[RESUME_FILE]).await;
    None
}

async fn writer_gate(
    h: &Harness,
    command: &str,
    start: usize,
    scenario: Scenario,
) -> (Gate, JobProgress) {
    // A 64 KiB tail raises the high water by 32 KiB but verifies no new block.
    let partial = start == READ_PREFIX && scenario == Scenario::PartialBlock;
    if start == READ_PREFIX && !partial {
        gate(h, b'p').await.release().await;
    }
    let (marker, delivered) = if partial {
        (b'p', 2 * CHUNK)
    } else {
        (b'w', READ_PREFIX + CHUNK)
    };
    let fault = gate(h, marker).await;
    let mut events = h.management.watch_progress(command).await.unwrap();
    let high_water = (start + delivered) as u64;
    let receipt = timeout(LIMIT, async {
        loop {
            let progress = events.message().await.expect("transfer ended before fault");
            if progress.bytes_done_total == high_water {
                return progress;
            }
        }
    })
    .await
    .expect("writer did not receive the partial block");
    (fault, receipt)
}

async fn corrupt_first_new_block(h: &Harness, job: &weft_ingest::JobKey, key: &str) {
    use std::{fs::OpenOptions, os::unix::fs::FileExt};
    use weft_core::files::CHUNK_SIZE;

    let target = h.ingest.jobs().target(job, key).await.unwrap();
    assert_eq!(target.source.id, RESUME_FILE);
    assert_eq!(target.source.version, "v1");
    let path = h
        .root
        .path()
        .join("staging")
        .join(target.stage_name.unwrap());
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .unwrap();
    let expected = body(RESUME_FILE);
    let valid_prefix = || {
        let mut staged = vec![0; 2 * READ_PREFIX];
        file.read_exact_at(&mut staged, 0).unwrap();
        staged
            .chunks_exact(CHUNK_SIZE)
            .zip(expected.chunks_exact(CHUNK_SIZE))
            .take_while(|(actual, original)| actual == original)
            .count()
            * CHUNK_SIZE
    };
    assert_eq!(valid_prefix(), 2 * READ_PREFIX);
    // Change the first byte beyond the previous high water, in the retry's first full block.
    let at = READ_PREFIX + CHUNK;
    file.write_all_at(&[expected[at] ^ 1], at as u64).unwrap();
    file.sync_data().unwrap();
    assert_eq!(valid_prefix(), READ_PREFIX);
}
