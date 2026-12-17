//! Same-account subscriptions within and across provider processes.
mod generation;
mod resume;

use super::*;
use crate::support::pair_stream::*;
use std::{
    panic::AssertUnwindSafe,
    sync::{
        Arc,
        atomic::{AtomicI64, Ordering},
    },
};
use tokio::{net::UnixStream, time::timeout};
use trove_core::library::Library;
use weft_core::items::{GetItem, ItemQuery, ItemQueryScope};

const START: i64 = 1_800_000_000_000;
const LIMIT: Duration = Duration::from_secs(5);

async fn subscribe(h: &Harness, account: &str, root: &str, interval: u32) -> SubscriptionKey {
    let mut draft = draft(&h.platform.identity().await.unwrap());
    draft.external_id.value = root.into();
    draft.title = root.into();
    draft.config.enabled = true;
    draft.config.interval_secs = interval;
    draft.config.account_ref = Some(account.into());
    h.management
        .ensure_subscription(EnsureSubscriptionRequest {
            workspace_id: SPACE.into(),
            command_id: id(),
            draft_json: serde_json::to_vec(&draft).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap()
        .key
        .into_option()
        .unwrap()
}

async fn state(h: &Harness, key: &SubscriptionKey) -> SubscriptionRuntimeState {
    h.management
        .get_subscription(key.clone())
        .await
        .unwrap()
        .runtime
        .into_option()
        .unwrap()
}

async fn settled(h: &Harness, key: &SubscriptionKey, head: &[u8]) -> SubscriptionRuntimeState {
    timeout(LIMIT, async {
        loop {
            let current = state(h, key).await;
            if current.active_command_id.is_none() && current.checkpoint == head {
                return current;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("subscription did not settle the expected head")
}

struct Gate(Option<UnixStream>);

impl Gate {
    async fn release(self) {
        self.reply(b'r').await;
    }

    async fn reply(mut self, byte: u8) {
        self.0.take().unwrap().write_u8(byte).await.unwrap();
    }
}

impl Drop for Gate {
    fn drop(&mut self) {
        // On assertion failure, release the held call before draining later gates.
        if let Some(socket) = &self.0 {
            let _ = socket.try_write(b"r");
        }
    }
}

async fn gate(h: &Harness, expected: u8) -> Gate {
    timeout(LIMIT, async {
        let (mut socket, _) = h.events.accept().await.unwrap();
        assert_eq!(socket.read_u8().await.unwrap(), expected);
        socket.writable().await.unwrap();
        Gate(Some(socket))
    })
    .await
    .unwrap_or_else(|_| {
        if expected == b'd' {
            panic!("same-account incremental discovery never started");
        }
        if expected == b'a' {
            panic!("same-account history transfer never started");
        }
        panic!("provider gate {} timed out", char::from(expected))
    })
}

async fn received(h: &Harness, command: &str, chunks: usize) -> JobProgress {
    let mut events = h.management.watch_progress(command).await.unwrap();
    timeout(LIMIT, async {
        loop {
            let progress = events.message().await.expect("transfer ended before gate");
            if progress.received_bytes == (chunks * CHUNK) as u64 {
                assert_eq!(progress.state, TaskState::Running);
                assert!(progress.target_key.is_some());
                return progress;
            }
        }
    })
    .await
    .expect("host did not receive the gated provider bytes")
}

async fn outputs(h: &Harness, expected: &[&str]) {
    let library = Library::local(h.route_owner.clone(), SPACE);
    let catalog = library.catalog();
    let works = catalog
        .works(
            ItemQuery {
                scope: ItemQueryScope::All,
                predicate: Default::default(),
                order: vec![],
            },
            String::new(),
            3,
        )
        .await
        .unwrap();
    assert_eq!(works.entries.len(), expected.len());
    for &id in expected {
        let work = works.entries.iter().find(|w| w.item.title == id).unwrap();
        let files = catalog.files_for_work(&work.item.id).await.unwrap();
        assert_eq!(files.len(), 1);
        let file = h
            .route_owner
            .item_get_file_meta(GetItem {
                space: library.space(),
                item_id: files[0].summary.id.clone(),
            })
            .await
            .unwrap();
        let path = h.files.ready_path(&file.hash).await.unwrap();
        let actual = tokio::fs::read(path).await.unwrap();
        assert_eq!(file.hash, blake3::hash(&actual).to_hex().as_str());
        assert!(actual == body(id), "unexpected published bytes for {id}");
    }
}

enum First {
    History,
    Incremental,
}

async fn overlap(
    h: &Harness,
    clock: &AtomicI64,
    order: First,
    scratch: Option<&trove_management::scratch::ScratchAdmission>,
) {
    let (account, _) = fixture_account(h, "ready").await;
    let archive = match order {
        First::History => Some(subscribe(h, &account, ARCHIVE, 3600).await),
        First::Incremental => None,
    };
    let b = subscribe(h, &account, FEED, 60).await;
    let mut scans = h.management.start_history_scheduler_for_test(SPACE);
    let initial_b = settled(h, &b, FEED_HEAD).await;
    let due = initial_b.next_check_at_ms.unwrap();
    assert_eq!(due, START + 60_000);

    let mut scan = async |at| {
        clock.store(at, Ordering::SeqCst);
        h.management.wake_subscription_scheduler();
        timeout(LIMIT, async {
            // A completed scratch probe can itself wake the next due scan.
            while scans.recv().await.unwrap().0 != at {}
        })
        .await
        .unwrap_or_else(|_| panic!("history scan did not finish at offset {}", at - START));
    };
    let a = if let Some(archive) = archive {
        archive
    } else {
        // Finish a scan before the archive exists. The feed becomes due inside
        // the next scan interval, so its transfer can start alone.
        scan(due - 1_000).await;
        subscribe(h, &account, ARCHIVE, 3600).await
    };
    assert_ne!(a.item_id, b.item_id);
    let initial_a = settled(h, &a, ARCHIVE_HEAD).await;

    let history = async {
        // An initial head may settle before its worker leaves the dispatch map.
        let now = clock.load(Ordering::SeqCst);
        for offset in [10_000, 20_000, 30_000] {
            scan(now + offset).await;
            if state(h, &a).await.active_command_id.is_some() {
                break;
            }
        }
        let first = gate(h, b'a').await;
        let command = state(h, &a).await.active_command_id.unwrap();
        let progress = received(h, &command, FIRST_CHUNKS).await;
        (first, command, progress)
    };
    let incremental = async {
        clock.store(due, Ordering::SeqCst);
        h.management.wake_subscription_scheduler();
        gate(h, b'd').await.release().await;
        let feed = gate(h, b'b').await;
        let command = state(h, &b).await.active_command_id.unwrap();
        let progress = received(h, &command, FIRST_CHUNKS).await;
        (feed, command, progress)
    };
    let ((first, a_command, before), (feed, b_command, fresh)) = match order {
        First::History => {
            let started = history.await;
            assert_eq!(state(h, &b).await, initial_b);
            (started, incremental.await)
        }
        First::Incremental => {
            let started = incremental.await;
            assert_eq!(state(h, &a).await, initial_a);
            (history.await, started)
        }
    };
    assert_ne!(before.target_key, fresh.target_key);
    if let Some(scratch) = scratch {
        assert_eq!(scratch.active_reservations(), 2);
        assert_eq!(scratch.reserved_bytes(), 8 << 30);
    }
    first.release().await;
    let last = gate(h, b'c').await;
    let during = received(h, &a_command, HISTORY_CHUNKS).await;
    assert_eq!(before.target_key, during.target_key);
    assert_eq!(before.attempt, during.attempt);
    assert!(during.received_bytes > before.received_bytes);
    assert_eq!(
        received(h, &b_command, FIRST_CHUNKS).await.target_key,
        fresh.target_key
    );

    feed.release().await;
    let feed_last = gate(h, b'e').await;
    let advanced = received(h, &b_command, FEED_CHUNKS).await;
    assert_eq!(fresh.target_key, advanced.target_key);
    assert_eq!(fresh.attempt, advanced.attempt);
    assert!(advanced.received_bytes > fresh.received_bytes);
    assert_eq!(
        received(h, &a_command, HISTORY_CHUNKS).await.target_key,
        during.target_key
    );

    // Settle the second arrival first. The held stream must keep its command
    // and publish nothing until released, even after its peer commits.
    let (finished_a, finished_b) = match order {
        First::History => {
            feed_last.release().await;
            let finished_b = settled(h, &b, NEXT_HEAD).await;
            outputs(h, &[NEW]).await;
            assert_eq!(
                state(h, &a).await.active_command_id,
                Some(a_command.clone())
            );
            assert_eq!(
                h.management.job(&a_command).await.unwrap().published_files,
                0
            );
            last.release().await;
            let finished_a = settled(h, &a, ARCHIVE_HEAD).await;
            assert_eq!(state(h, &b).await, finished_b);
            (finished_a, finished_b)
        }
        First::Incremental => {
            last.release().await;
            let finished_a = settled(h, &a, ARCHIVE_HEAD).await;
            outputs(h, &[OLD]).await;
            let pending = state(h, &b).await;
            assert_eq!(pending.active_command_id, Some(b_command.clone()));
            assert_eq!(pending.checkpoint, FEED_HEAD);
            assert!(pending.backfills.is_empty());
            assert_eq!(
                h.management.job(&b_command).await.unwrap().published_files,
                0
            );
            feed_last.release().await;
            let finished_b = settled(h, &b, NEXT_HEAD).await;
            assert_eq!(state(h, &a).await, finished_a);
            (finished_a, finished_b)
        }
    };
    assert!(finished_b.backfills.is_empty());
    assert_eq!(finished_a.next_check_at_ms, initial_a.next_check_at_ms);
    assert_eq!(finished_a.backfills.len(), 1);
    let window = &finished_a.backfills[0];
    assert_eq!(window.after, b"trove.history.v1");
    assert_eq!(window.history.batches, 1);
    assert_eq!(window.history.published, 1);
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&window.through).unwrap(),
        serde_json::json!({"cursor":CURSOR,"since":null})
    );
    for (key, command, previous, committed) in [
        (&a, a_command, ARCHIVE_HEAD, ARCHIVE_HEAD),
        (&b, b_command, FEED_HEAD, NEXT_HEAD),
    ] {
        let history = h
            .management
            .list_subscription_runs(SubscriptionHistoryRequest {
                key: Some(key.clone()).into(),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(history.runs.len(), 2);
        let run = history
            .runs
            .iter()
            .find(|r| r.command_id == command)
            .unwrap();
        assert_eq!(run.state, "completed");
        assert_eq!((run.published, run.failed), (1, 0));
        assert_eq!(run.window_id.is_some(), key == &a);
        assert_eq!(run.previous_checkpoint, previous);
        assert_eq!(run.committed_checkpoint, committed);
    }
    outputs(h, &[OLD, NEW]).await;
}

struct OccupiedScratch;
impl trove_management::scratch::ScratchVolumeProbe for OccupiedScratch {
    fn probe(&self) -> std::io::Result<trove_management::scratch::VolumeSpace> {
        Ok(trove_management::scratch::VolumeSpace {
            available_bytes: 128 << 30,
            total_bytes: 256 << 30,
            used_bytes: Some(1),
        })
    }
}

async fn contract(database: Option<String>, order: First) {
    with_scratch(database, order, None).await
}

async fn with_scratch(
    database: Option<String>,
    order: First,
    scratch: Option<Arc<trove_management::scratch::ScratchAdmission>>,
) {
    if let Some(url) = &database {
        weft_core::service::Owner::migrate(url).await.unwrap();
    }
    let clock = Arc::new(AtomicI64::new(START));
    let read = clock.clone();
    let h = Harness::database_with_admissions(
        database,
        None,
        JobBudget::new(2).unwrap(),
        None,
        Some(Arc::new(move || read.load(Ordering::SeqCst))),
        scratch.clone(),
    )
    .await;
    let result = AssertUnwindSafe(overlap(&h, &clock, order, scratch.as_deref()))
        .catch_unwind()
        .await;
    let error = h.finish_with_gate_drain(result.is_err()).await;
    if let Err(panic) = result {
        std::panic::resume_unwind(panic);
    }
    assert_eq!(error, None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn account_pair_streams_history_during_incremental_import() {
    contract(None, First::History).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn account_pair_starts_history_after_incremental_receives_bytes() {
    contract(None, First::Incremental).await;
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
#[ignore = "requires a fresh isolated PostgreSQL database"]
async fn postgres_account_pair_streams_history_during_incremental_import() {
    let url = std::env::var("TROVE_TEST_DATABASE_URL").unwrap();
    contract(Some(url), First::History).await;
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
#[ignore = "requires a fresh isolated PostgreSQL database"]
async fn postgres_account_pair_starts_history_after_incremental_receives_bytes() {
    let url = std::env::var("TROVE_TEST_DATABASE_URL").unwrap();
    contract(Some(url), First::Incremental).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn account_pair_uses_the_same_scratch_slots_in_both_orders() {
    for order in [First::History, First::Incremental] {
        occupied_scratch(None, order).await;
    }
}

async fn occupied_scratch(database: Option<String>, order: First) {
    use trove_management::scratch::{ScratchAdmission, ScratchPolicy};
    let scratch = ScratchAdmission::with_probe(Arc::new(OccupiedScratch), ScratchPolicy::default());
    with_scratch(database, order, Some(scratch.clone())).await;
    assert_eq!(scratch.active_reservations(), 0);
    assert_eq!(scratch.reserved_bytes(), 0);
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
#[ignore = "requires a fresh isolated PostgreSQL database"]
async fn postgres_account_pair_shares_scratch_after_history_starts() {
    let url = std::env::var("TROVE_TEST_DATABASE_URL").unwrap();
    occupied_scratch(Some(url), First::History).await;
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
#[ignore = "requires a fresh isolated PostgreSQL database"]
async fn postgres_account_pair_shares_scratch_after_incremental_starts() {
    let url = std::env::var("TROVE_TEST_DATABASE_URL").unwrap();
    occupied_scratch(Some(url), First::Incremental).await;
}
