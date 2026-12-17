//! A single provider process streams two subscriptions on one account.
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
    async fn release(mut self) {
        self.0.take().unwrap().write_u8(b'r').await.unwrap();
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
            panic!("same-account incremental discovery never started during history transfer");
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

async fn overlap(h: &Harness, clock: &AtomicI64) {
    let (account, _) = fixture_account(h, "ready").await;
    let a = subscribe(h, &account, ARCHIVE, 3600).await;
    let b = subscribe(h, &account, FEED, 60).await;
    assert_ne!(a.item_id, b.item_id);
    let mut scans = h.management.start_history_scheduler_for_test(SPACE);
    let initial_a = settled(h, &a, ARCHIVE_HEAD).await;
    let initial_b = settled(h, &b, FEED_HEAD).await;
    let due = initial_b.next_check_at_ms.unwrap();
    assert_eq!(due, START + 60_000);

    // The initial heads may settle just before their workers leave the dispatch map.
    // Advance only to acknowledged scans, always before the feed is due.
    for at in [START + 10_000, START + 20_000, START + 30_000] {
        clock.store(at, Ordering::SeqCst);
        h.management.wake_subscription_scheduler();
        timeout(LIMIT, async {
            while scans.recv().await.unwrap() != (at, false) {}
        })
        .await
        .unwrap();
        if state(h, &a).await.active_command_id.is_some() {
            break;
        }
    }
    let first = gate(h, b'a').await;
    let a_command = state(h, &a).await.active_command_id.unwrap();
    let before = received(h, &a_command, 16).await;
    assert_eq!(state(h, &b).await, initial_b);
    clock.store(due, Ordering::SeqCst);
    h.management.wake_subscription_scheduler();

    gate(h, b'd').await.release().await;
    let feed = gate(h, b'b').await;
    let b_command = state(h, &b).await.active_command_id.unwrap();
    let fresh = received(h, &b_command, 1).await;
    assert_ne!(before.target_key, fresh.target_key);
    first.release().await;
    let last = gate(h, b'c').await;
    let during = received(h, &a_command, 48).await;
    assert_eq!(before.target_key, during.target_key);
    assert_eq!(before.attempt, during.attempt);
    assert!(during.received_bytes > before.received_bytes);
    assert_eq!(
        received(h, &b_command, 1).await.target_key,
        fresh.target_key
    );

    feed.release().await;
    let finished_b = settled(h, &b, NEXT_HEAD).await;
    assert!(finished_b.backfills.is_empty());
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
    assert_eq!(finished_a.next_check_at_ms, initial_a.next_check_at_ms);
    assert_eq!(state(h, &b).await, finished_b);
    assert_eq!(finished_a.backfills.len(), 1);
    let window = &finished_a.backfills[0];
    assert_eq!(window.after, b"trove.history.v1");
    assert_eq!(window.history.batches, 1);
    assert_eq!(window.history.published, 1);
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&window.through).unwrap(),
        serde_json::json!({"cursor":CURSOR,"since":null})
    );
    for (key, command) in [(&a, a_command), (&b, b_command)] {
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
    }
    outputs(h, &[OLD, NEW]).await;
}

async fn contract(database: Option<String>) {
    if let Some(url) = &database {
        weft_core::service::Owner::migrate(url).await.unwrap();
    }
    let clock = Arc::new(AtomicI64::new(START));
    let read = clock.clone();
    let h = Harness::database_with_clock(
        database,
        None,
        JobBudget::new(2).unwrap(),
        None,
        Some(Arc::new(move || read.load(Ordering::SeqCst))),
    )
    .await;
    let result = AssertUnwindSafe(overlap(&h, &clock)).catch_unwind().await;
    let error = h.finish_with_gate_drain(result.is_err()).await;
    if let Err(panic) = result {
        std::panic::resume_unwind(panic);
    }
    assert_eq!(error, None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn account_pair_streams_history_during_incremental_import() {
    contract(None).await;
}

#[cfg(feature = "postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
#[ignore = "requires a fresh isolated PostgreSQL database"]
async fn postgres_account_pair_streams_history_during_incremental_import() {
    contract(Some(std::env::var("TROVE_TEST_DATABASE_URL").unwrap())).await;
}
