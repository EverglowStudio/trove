//! Local automatic history must keep the same command beyond the single file retry.
use super::*;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Scenario {
    Resume,
    PartialBlock,
    ThirdFailure,
    RetryAfter,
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
    let request = weft_ingest::JobKey {
        namespace: "trove".into(),
        command_id: command.clone(),
    }
    .request_id()
    .unwrap();
    assert_eq!(pending.backfills.len(), 1);
    assert_eq!(pending.backfills[0].history.batches, 0);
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
        timeout(LIMIT, async {
            loop {
                let progress = events.message().await.expect("transfer ended before fault");
                if progress.bytes_done_total == high_water {
                    return;
                }
            }
        })
        .await
        .expect("writer did not receive the partial block");
        if start == 2 * READ_PREFIX {
            if scenario == Scenario::Resume {
                fault.release().await;
            } else {
                fault.reply(b'!').await;
            }
            break;
        }
        if start == READ_PREFIX && scenario == Scenario::RetryAfter {
            fault.reply(b't').await;
            break;
        }
        fault.reply(b'!').await;
        if partial {
            break;
        }
        next_read = accept_tagged_gate(h).await;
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
        assert_eq!(
            run.error.and_then(|e| e.as_known()),
            Some(TaskErrorCode::Unavailable)
        );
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
