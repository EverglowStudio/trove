use super::*;
mod guard;
use crate::scratch::{ScratchAdmission, ScratchPolicy, ScratchVolumeProbe, VolumeSpace};
use crate::store::subscriptions::{Admission, HistoryPriority, history_priority, runtime_wire};
use serde_json::{Value, json};
use weft_core::items::{GetItem, ItemQuery, ItemQueryScope};
use weft_plugin_sdk::{
    DiscoveryFrame, ReadFrame, Target, incremental_discovery::Start as Boundary,
};

const SOURCE: &str = "creator/history-file";
const PEER: &str = "creator/peer";
const TIED_PEER: &str = "creator/peer-tied";
const LATE_PEER: &str = "creator/peer-late";
const OTHER_PEER: &str = "creator/peer-other";
const FILE: &str = "earlier-file";
const CONTENT: &[u8] = b"history bytes from the synthetic provider";
const HEAD: &[u8] = b"\0ordinary\xff";
const CURSOR: &str = "opaque/頁+1";
const SINCE: &str = "2026-01-01T00:00:00Z";

#[derive(Clone)]
struct HistoryPlugin {
    provider: &'static str,
    listings: std::sync::mpsc::Sender<DiscoverRequest>,
    read_barrier: Option<Arc<tokio::sync::Barrier>>,
}

fn history_file() -> Target {
    let metadata = json!({
        "author":{"external_id":{"namespace":CAPABLE_PROVIDER,"value":SOURCE}},
        "work":{"external_id":{"namespace":CAPABLE_PROVIDER,"value":"earlier-work"},"title":"Earlier work"},
        "media":{"external_id":{"namespace":CAPABLE_PROVIDER,"value":FILE},"name":"earlier.bin","kind":"file"}
    });
    Target {
        id: FILE.into(),
        display_name: "earlier.bin".into(),
        size: Some(CONTENT.len() as u64),
        version: "v1".into(),
        public_metadata: serde_json::to_vec(&metadata).unwrap(),
        ..Default::default()
    }
}

impl Plugin for HistoryPlugin {
    fn manifest(&self) -> Manifest {
        let mut meta = capable_metadata();
        let target = &mut meta.subscriptions.as_mut().unwrap().targets[0];
        target.continuous_history = true;
        target.history_target = true;
        StubPlugin {
            plugin_id: self.provider.into(),
            artifact: "v1".into(),
            metadata: serde_json::to_vec(&meta).unwrap(),
        }
        .manifest()
    }

    async fn discover_stream(
        &self,
        call: Call,
        request: DiscoverRequest,
    ) -> std::result::Result<DiscoveryStream, ConnectError> {
        let entry = match request.target.as_str() {
            SOURCE | PEER | TIED_PEER | LATE_PEER | OTHER_PEER => Target {
                id: request.target.clone(),
                display_name: "Creator".into(),
                directory: true,
                version: "v1".into(),
                ..Default::default()
            },
            FILE if request.describe_only => history_file(),
            _ => {
                return Err(ConnectError::invalid_argument(
                    "unexpected discovery target",
                ));
            }
        };
        let mut frame = DiscoveryFrame {
            invocation: Some(call.invocation).into(),
            sequence: 1,
            r#final: true,
            entry: Some(entry).into(),
            ..Default::default()
        };
        if !request.describe_only {
            frame.candidate_checkpoint = match &request.incremental.start {
                None => HEAD.to_vec(),
                Some(Boundary::Checkpoint(_)) => b"new-head".to_vec(),
                Some(Boundary::Backfill(range)) => {
                    let through: Value = serde_json::from_slice(&range.through)
                        .map_err(|_| ConnectError::invalid_argument("history range"))?;
                    if through["cursor"].is_null() {
                        frame.targets.push(history_file());
                        frame.confirmed_skips = 1;
                        serde_json::to_vec(&json!({"cursor":CURSOR,"scanned":2})).unwrap()
                    } else {
                        br#"{"cursor":null,"scanned":0}"#.to_vec()
                    }
                }
            };
            self.listings.send(request).unwrap();
        }
        Ok(Box::pin(futures::stream::iter([Ok(frame)])))
    }

    async fn read(
        &self,
        call: Call,
        request: ReadRequest,
    ) -> std::result::Result<PluginStream, ConnectError> {
        if request.target.id != FILE {
            return Err(ConnectError::invalid_argument("unexpected read target"));
        }
        if let Some(barrier) = &self.read_barrier {
            barrier.wait().await;
            barrier.wait().await;
        }
        Ok(Box::pin(futures::stream::iter([
            Ok(ReadFrame {
                invocation: Some(call.invocation.clone()).into(),
                sequence: 1,
                data: CONTENT.to_vec(),
                ..Default::default()
            }),
            Ok(ReadFrame {
                invocation: Some(call.invocation).into(),
                sequence: 2,
                offset: CONTENT.len() as u64,
                complete: true,
                ..Default::default()
            }),
        ])))
    }
}

async fn assert_persisted_file(host: &TestHost) {
    let library = Library::local(host.owner.clone(), SPACE);
    let catalog = library.catalog();
    let works = catalog
        .works(
            ItemQuery {
                scope: ItemQueryScope::All,
                predicate: Default::default(),
                order: vec![],
            },
            String::new(),
            2,
        )
        .await
        .unwrap();
    assert_eq!(works.entries.len(), 1);
    let work = &works.entries[0].item;
    assert_eq!(work.title, "Earlier work");
    let files = catalog.files_for_work(&work.id).await.unwrap();
    assert_eq!(files.len(), 1);
    let file = host
        .owner
        .item_get_file_meta(GetItem {
            space: library.space(),
            item_id: files[0].summary.id.clone(),
        })
        .await
        .unwrap();
    assert_eq!(file.hash, blake3::hash(CONTENT).to_hex().as_str());
    let path = host._files.ready_path(&file.hash).await.unwrap();
    assert_eq!(tokio::fs::read(path).await.unwrap(), CONTENT);
}

async fn history_subscription(
    host: &TestHost,
    target: &str,
    account: Option<String>,
    checkpoint: &[u8],
) -> SubscriptionKey {
    let mut draft = base_draft(
        &host.management.store.node_id,
        CAPABLE_PROVIDER,
        target,
        account,
    );
    draft.config.enabled = false;
    draft.config.filters.include_attachments = Some(true);
    draft.config.initial_window = Some(SubscriptionInitialWindow::Since(
        "2026-01-01 08:00:00+08:00".into(),
    ));
    let key = host
        .management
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
        .unwrap();
    // The history file is also an ordinary retry. Its publication must not consume that retry.
    host.management
        .seed_subscription_runtime(SeedSubscriptionRuntimeRequest {
            key: Some(key.clone()).into(),
            checkpoint: checkpoint.to_vec(),
            skip_keys: vec!["skip".into()],
            retry_keys: vec![FILE.into()],
            ..Default::default()
        })
        .await
        .unwrap();
    host.management
        .set_subscription_enabled(SetSubscriptionEnabledRequest {
            command_id: id(),
            key: Some(key.clone()).into(),
            enabled: true,
            ..Default::default()
        })
        .await
        .unwrap();
    key
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn automatic_history_publishes_over_uds_and_preserves_the_next_incremental_request() {
    let (tx, listings) = std::sync::mpsc::channel();
    let plugin = HistoryPlugin {
        provider: CAPABLE_PROVIDER,
        listings: tx,
        read_barrier: None,
    };
    let now = utc_ms("2026-12-15T00:00:00Z");
    let mut host = TestHost::open_with_time(tempfile::tempdir_in("/tmp").unwrap(), Some(now)).await;
    host.attach_plugin(plugin.clone()).await;
    let key = history_subscription(&host, SOURCE, None, &[]).await;
    let run = async |host: &TestHost, history: bool| {
        host.management
            .check_subscription_mode_for_test(SPACE, &key.item_id, history)
            .await
            .unwrap();
        let state = host
            .management
            .get_subscription(key.clone())
            .await
            .unwrap()
            .runtime
            .into_option()
            .unwrap();
        assert!(state.active_command_id.is_none(), "{state:?}");
        let request = listings.try_recv().expect("expected a plugin listing");
        assert_eq!(request.target, SOURCE);
        assert!(request.cursor.is_empty());
        let context: Value = serde_json::from_slice(&request.context).unwrap();
        assert_eq!(context["filters"]["include_attachments"], true);
        assert_eq!(context["skip_keys"], json!(["skip"]));
        if history {
            assert_eq!(context["subscription_run"]["history_target"], SOURCE);
            assert!(context.get("retry_keys").is_none());
            assert!(context.get("completed_target_keys").is_none());
        } else {
            assert!(context["subscription_run"].get("history_target").is_none());
            assert_eq!(context["retry_keys"], json!([FILE]));
        }
        (request.incremental.into_option().unwrap().start, state)
    };

    let (initial, head) = run(&host, false).await;
    assert!(initial.is_none());
    assert_eq!(head.checkpoint, HEAD);
    assert!(head.backfills.is_empty());
    let due = now + 3_600_000;
    assert_eq!(head.next_check_at_ms, Some(due));

    let (page, published) = run(&host, true).await;
    let Some(Boundary::Backfill(first)) = page else {
        panic!("expected automatic history")
    };
    assert_eq!(first.after, b"trove.history.v1");
    assert_eq!(
        serde_json::from_slice::<Value>(&first.through).unwrap(),
        json!({"cursor":null,"since":SINCE})
    );
    let root = host.close().await;
    let mut host = TestHost::open_with_time(root, Some(due)).await;
    let saved = host
        .management
        .get_subscription(key.clone())
        .await
        .unwrap()
        .runtime
        .into_option()
        .unwrap();
    assert_eq!(saved, published);
    assert_eq!(saved.checkpoint, HEAD);
    assert_eq!(saved.next_check_at_ms, Some(due));
    assert_eq!(saved.retry_keys, [FILE]);
    assert_eq!(saved.backfills.len(), 1);
    let window = &saved.backfills[0];
    assert!(!window.completed);
    assert_eq!(window.after, first.after);
    assert_eq!(
        serde_json::from_slice::<Value>(&window.through).unwrap(),
        json!({"cursor":CURSOR,"since":SINCE})
    );
    assert_eq!(window.history.batches, 1);
    assert_eq!(window.history.scanned, 2);
    assert_eq!(window.history.published, 1);
    assert_eq!(window.history.skipped, 1);
    assert_eq!(window.history.gaps, 0);
    assert_eq!(window.history.failures, 0);
    assert_persisted_file(&host).await;

    host.attach_plugin(plugin).await;
    let (next, fresh) = run(&host, false).await;
    assert!(matches!(next, Some(Boundary::Checkpoint(bytes)) if bytes == HEAD));
    assert_eq!(fresh.checkpoint, b"new-head");
    assert_eq!(fresh.backfills, saved.backfills);

    let (last, end) = run(&host, true).await;
    let Some(Boundary::Backfill(last)) = last else {
        panic!("expected resumed history")
    };
    assert_eq!(last.after, window.after);
    assert_eq!(last.through, window.through);
    assert_eq!(end.checkpoint, b"new-head");
    assert_eq!(end.next_check_at_ms, fresh.next_check_at_ms);
    assert!(end.backfills[0].completed);
    assert_eq!(end.backfills[0].history.batches, 2);
    host.close().await;
}

#[derive(Default)]
struct HistoryProbe {
    sampled: tokio::sync::Notify,
    stall: std::sync::Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
    fail: std::sync::atomic::AtomicBool,
}

impl HistoryProbe {
    fn stall_next(&self) -> tokio::sync::oneshot::Sender<()> {
        let (release, stalled) = tokio::sync::oneshot::channel();
        *self.stall.lock().unwrap() = Some(stalled);
        release
    }
}

impl ScratchVolumeProbe for HistoryProbe {
    fn probe(&self) -> std::io::Result<VolumeSpace> {
        let stall = self.stall.lock().unwrap().take();
        self.sampled.notify_one();
        if let Some(release) = stall {
            let _ = release.blocking_recv();
        }
        if self.fail.load(std::sync::atomic::Ordering::Relaxed) {
            return Err(std::io::Error::other("fixture volume unavailable"));
        }
        Ok(VolumeSpace {
            available_bytes: 128 << 30,
            total_bytes: 256 << 30,
            // Two 8 GiB commitments no longer fit in the shared 16 GiB budget.
            used_bytes: Some(1),
        })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scratch_pressure_leaves_history_idle_and_the_account_free_for_incremental() {
    use crate::store::subscriptions::state_in;
    use futures::FutureExt;

    let probe = Arc::new(HistoryProbe::default());
    let scratch = ScratchAdmission::with_probe(probe.clone(), ScratchPolicy::default());
    let now = utc_ms("2026-12-15T00:00:00Z");
    let mut host = TestHost::open_with_scratch(
        tempfile::tempdir_in("/tmp").unwrap(),
        Some(now),
        Some(scratch.clone()),
    )
    .await;
    let (tx, listings) = std::sync::mpsc::channel();
    let read = Arc::new(tokio::sync::Barrier::new(2));
    host.attach_plugin(HistoryPlugin {
        provider: CAPABLE_PROVIDER,
        listings: tx,
        read_barrier: Some(read.clone()),
    })
    .await;
    let management = &host.management;
    let store = &management.store;
    let account = create_account(store, CAPABLE_PROVIDER, "history")
        .await
        .account
        .id
        .to_string();
    let key = history_subscription(&host, SOURCE, Some(account.clone()), &[]).await;
    management
        .check_subscription_for_test(SPACE, &key.item_id)
        .await
        .unwrap();
    assert_eq!(listings.try_recv().unwrap().target, SOURCE);
    let before = state_in(&store.connection, &key).await.unwrap();
    assert!(before.active_command_id.is_none());
    assert!(runtime_wire(&before).unwrap().backfills.is_empty());
    let peer = history_subscription(&host, PEER, Some(account.clone()), HEAD).await;
    let jobs = store.binding_ids("", 8).await.unwrap();
    let blocker = scratch.try_acquire(8 << 30).unwrap().unwrap();
    let _ = store.schedule_changed.notified().now_or_never();
    let history = || management.check_subscription_mode_for_test(SPACE, &key.item_id, true);
    let limit = Duration::from_secs(10);
    tokio::time::timeout(limit, history())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(state_in(&store.connection, &key).await.unwrap(), before);
    assert_eq!(store.binding_ids("", 8).await.unwrap(), jobs);
    assert!(store.schedule_changed.notified().now_or_never().is_none());
    assert!(
        !store
            .has_active_account_run(&store.node_id, &account, &peer.item_id)
            .await
            .unwrap()
    );
    assert_eq!(scratch.active_reservations(), 1);
    assert!(listings.try_recv().is_err());

    // Ordinary work may claim the same account and wait at the real gate.
    let _ = probe.sampled.notified().now_or_never();
    tokio::time::timeout(limit, async {
        let ordinary = management.check_subscription_for_test(SPACE, &peer.item_id);
        tokio::pin!(ordinary);
        tokio::select! {
            _ = probe.sampled.notified() => {}
            result = &mut ordinary => panic!("peer did not reach scratch: {result:?}"),
        }
        assert!(
            state_in(&store.connection, &peer)
                .await
                .unwrap()
                .active_command_id
                .is_some()
        );
        drop(blocker);
        ordinary.await.unwrap();
    })
    .await
    .unwrap();
    assert_eq!(listings.try_recv().unwrap().target, PEER);
    assert_eq!(
        state_in(&store.connection, &peer)
            .await
            .unwrap()
            .checkpoint_bytes,
        b"new-head"
    );

    // If the account is busy after probing, release the reservation immediately.
    let busy = management
        .acquire_account_slot_for_test(&account, &peer.item_id)
        .unwrap();
    history().await.unwrap();
    assert_eq!(scratch.reserved_bytes(), 0);
    assert_eq!(state_in(&store.connection, &key).await.unwrap(), before);
    drop(busy);

    // The first byte on disk makes a duplicate acquisition block at the gate.
    tokio::time::timeout(limit, async {
        let history = history();
        tokio::pin!(history);
        tokio::select! {
            _ = read.wait() => {}
            result = &mut history => panic!("history ended before read: {result:?}"),
        }
        assert_eq!(listings.try_recv().unwrap().target, SOURCE);
        assert_eq!(scratch.active_reservations(), 1);
        assert_eq!(scratch.reserved_bytes(), 8 << 30);
        read.wait().await;
        history.await.unwrap();
    })
    .await
    .unwrap();
    assert_eq!(scratch.reserved_bytes(), 0);
    let after = state_in(&store.connection, &key).await.unwrap();
    assert_eq!(after.next_check_at_ms, before.next_check_at_ms);
    let window = runtime_wire(&after).unwrap().backfills.remove(0);
    assert_eq!(window.history.published, 1);
    assert_persisted_file(&host).await;

    // Pressure between pages leaves the original window and cursor intact.
    let blocker = scratch.try_acquire(8 << 30).unwrap().unwrap();
    tokio::time::timeout(limit, history())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(state_in(&store.connection, &key).await.unwrap(), after);
    drop(blocker);
    tokio::time::timeout(limit, history())
        .await
        .unwrap()
        .unwrap();
    let end = runtime_wire(&state_in(&store.connection, &key).await.unwrap()).unwrap();
    assert_eq!(end.backfills[0].window_id, window.window_id);
    assert!(end.backfills[0].completed);
    assert_eq!(end.next_check_at_ms, before.next_check_at_ms);
    assert_eq!(scratch.active_reservations(), 0);
    host.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn non_scratch_history_publishes_with_the_entire_budget_reserved() {
    let scratch =
        ScratchAdmission::with_probe(Arc::new(HistoryProbe::default()), ScratchPolicy::default());
    let blocker = scratch
        .try_acquire(scratch.policy().max_shared_usage_bytes)
        .unwrap()
        .unwrap();
    let mut host = TestHost::open_with_scratch(
        tempfile::tempdir_in("/tmp").unwrap(),
        Some(utc_ms("2026-12-15T00:00:00Z")),
        Some(scratch.clone()),
    )
    .await;
    let (tx, listings) = std::sync::mpsc::channel();
    // A development socket registered directly does not declare scratch usage.
    let registration = host.serve_plugin(HistoryPlugin {
        provider: CAPABLE_PROVIDER,
        listings: tx,
        read_barrier: None,
    });
    host.management.register(registration, None).await.unwrap();
    let key = history_subscription(&host, SOURCE, None, &[]).await;
    for history in [false, true] {
        tokio::time::timeout(
            Duration::from_secs(10),
            host.management
                .check_subscription_mode_for_test(SPACE, &key.item_id, history),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(listings.try_recv().unwrap().target, SOURCE);
    }
    assert_eq!(scratch.reserved_bytes(), blocker.bytes());
    assert_persisted_file(&host).await;
    host.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stalled_history_probe_allows_manual_and_due_checks_to_settle_and_close() {
    use futures::FutureExt;
    let probe = Arc::new(HistoryProbe::default());
    let scratch = ScratchAdmission::with_probe(probe.clone(), ScratchPolicy::default());
    let mut host = TestHost::open_with_scratch(
        tempfile::tempdir_in("/tmp").unwrap(),
        Some(utc_ms("2026-12-15T00:00:00Z")),
        Some(scratch.clone()),
    )
    .await;
    let (tx, listings) = std::sync::mpsc::channel();
    host.attach_plugin(HistoryPlugin {
        provider: CAPABLE_PROVIDER,
        listings: tx,
        read_barrier: None,
    })
    .await;
    let m = &host.management;
    let account = create_account(&m.store, CAPABLE_PROVIDER, "history")
        .await
        .account
        .id
        .to_string();
    let key = history_subscription(&host, SOURCE, Some(account.clone()), &[]).await;
    m.check_subscription_for_test(SPACE, &key.item_id)
        .await
        .unwrap();
    assert_eq!(listings.try_recv().unwrap().target, SOURCE);
    let _ = probe.sampled.notified().now_or_never();
    let release = probe.stall_next();
    // Only the fixture's CAS free-space floor is overridden. The real scheduler
    // owns the probe and must continue serving the same subscription ID.
    m.start_history_scheduler_for_test(SPACE);
    tokio::time::timeout(Duration::from_secs(10), async {
        probe.sampled.notified().await;
        let before = m.get_subscription(key.clone()).await.unwrap();
        assert!(before.runtime.active_command_id.is_none());
        assert_eq!(scratch.active_reservations(), 0);
        let manual = m
            .run_subscription_now(RunSubscriptionNowRequest {
                command_id: id(),
                key: Some(key.clone()).into(),
                expected_revision: before.revision,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(manual.status, "accepted", "{manual:?}");
        let settled = async |key: &SubscriptionKey| {
            loop {
                let state = m.get_subscription(key.clone()).await.unwrap().runtime;
                if state.active_command_id.is_none() && state.checkpoint == b"new-head" {
                    assert!(state.backfills.is_empty());
                    break;
                }
                tokio::task::yield_now().await;
            }
        };
        settled(&key).await;
        assert_eq!(listings.try_recv().unwrap().target, SOURCE);
        let peer = history_subscription(&host, PEER, Some(account), HEAD).await;
        settled(&peer).await;
        assert_eq!(listings.try_recv().unwrap().target, PEER);
        m.close_for_shutdown().await.unwrap();
    })
    .await
    .unwrap();
    release.send(()).unwrap();
    host.close().await;
    assert_eq!(scratch.active_reservations(), 0);
}

async fn head_only_subscription(m: &Management, provider: &str) -> SubscriptionKey {
    let mut draft = base_draft(&m.store.node_id, provider, PEER, None);
    draft.config.initial_window = Some(SubscriptionInitialWindow::HeadOnly);
    m.ensure_subscription(EnsureSubscriptionRequest {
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn history_probe_yields_to_pending_acquire_from_another_provider() {
    use crate::store::subscriptions::state_in;
    use futures::FutureExt;

    let probe = Arc::new(HistoryProbe::default());
    let scratch = ScratchAdmission::with_probe(probe.clone(), ScratchPolicy::default());
    let mut host = TestHost::open_with_scratch(
        tempfile::tempdir_in("/tmp").unwrap(),
        Some(utc_ms("2026-12-15T00:00:00Z")),
        Some(scratch.clone()),
    )
    .await;
    let (tx, listings) = std::sync::mpsc::channel();
    for provider in [CAPABLE_PROVIDER, LEGACY_PROVIDER] {
        host.attach_plugin(HistoryPlugin {
            provider,
            listings: tx.clone(),
            read_barrier: None,
        })
        .await;
    }
    let m = &host.management;
    let key = history_subscription(&host, SOURCE, None, &[]).await;
    m.check_subscription_for_test(SPACE, &key.item_id)
        .await
        .unwrap();
    assert_eq!(listings.try_recv().unwrap().target, SOURCE);
    let before = state_in(&m.store.connection, &key).await.unwrap();
    let peer = head_only_subscription(m, LEGACY_PROVIDER).await;
    let history = || m.check_subscription_mode_for_test(SPACE, &key.item_id, true);
    let _ = probe.sampled.notified().now_or_never();
    tokio::time::timeout(Duration::from_secs(10), async {
        // Start the history sample before the peer registers, then finish it while
        // the peer is still probing. No reservation has changed the generation.
        let release_history = probe.stall_next();
        let early = history();
        tokio::pin!(early);
        tokio::select! {
            _ = probe.sampled.notified() => {}
            result = &mut early => panic!("history did not probe: {result:?}"),
        }
        let release_peer = probe.stall_next();
        let ordinary = m.check_subscription_for_test(SPACE, &peer.item_id);
        tokio::pin!(ordinary);
        tokio::select! {
            _ = probe.sampled.notified() => {}
            result = &mut ordinary => panic!("peer did not reach scratch: {result:?}"),
        }
        let jobs = m.store.binding_ids("", 8).await.unwrap();
        assert_eq!(scratch.reserved_bytes(), 0);
        release_history.send(()).unwrap();
        early.await.unwrap();
        history().await.unwrap();
        assert_eq!(state_in(&m.store.connection, &key).await.unwrap(), before);
        assert_eq!(m.store.binding_ids("", 8).await.unwrap(), jobs);
        assert!(listings.try_recv().is_err());
        assert_eq!(scratch.active_reservations(), 0);

        release_peer.send(()).unwrap();
        ordinary.await.unwrap();
        assert_eq!(listings.try_recv().unwrap().target, PEER);
        assert_eq!(
            state_in(&m.store.connection, &peer)
                .await
                .unwrap()
                .checkpoint_bytes,
            HEAD
        );
        history().await.unwrap();
        assert_eq!(listings.try_recv().unwrap().target, SOURCE);
    })
    .await
    .unwrap();
    assert_eq!(scratch.active_reservations(), 0);
    assert_persisted_file(&host).await;
    host.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn head_only_skips_the_probe_and_probe_errors_only_defer_history() {
    use futures::FutureExt;
    use std::sync::atomic::Ordering;
    let probe = Arc::new(HistoryProbe::default());
    let scratch = ScratchAdmission::with_probe(probe.clone(), ScratchPolicy::default());
    let mut host = TestHost::open_with_scratch(
        tempfile::tempdir_in("/tmp").unwrap(),
        Some(utc_ms("2026-12-15T00:00:00Z")),
        Some(scratch.clone()),
    )
    .await;
    let (tx, listings) = std::sync::mpsc::channel();
    host.attach_plugin(HistoryPlugin {
        provider: CAPABLE_PROVIDER,
        listings: tx,
        read_barrier: None,
    })
    .await;
    let m = &host.management;
    let head = head_only_subscription(m, CAPABLE_PROVIDER).await;
    let key = history_subscription(&host, SOURCE, None, &[]).await;
    for k in [&head, &key] {
        m.check_subscription_for_test(SPACE, &k.item_id)
            .await
            .unwrap();
        listings.try_recv().unwrap();
        assert_eq!(
            m.get_subscription(k.clone())
                .await
                .unwrap()
                .runtime
                .checkpoint,
            HEAD
        );
    }
    let before = m
        .get_subscription(key.clone())
        .await
        .unwrap()
        .runtime
        .into_option()
        .unwrap();
    let _ = probe.sampled.notified().now_or_never();
    probe.fail.store(true, Ordering::Relaxed);
    m.check_subscription_mode_for_test(SPACE, &head.item_id, true)
        .await
        .unwrap();
    assert!(probe.sampled.notified().now_or_never().is_none());
    m.check_subscription_mode_for_test(SPACE, &key.item_id, true)
        .await
        .unwrap();
    assert!(probe.sampled.notified().now_or_never().is_some());
    assert_eq!(
        m.get_subscription(key.clone())
            .await
            .unwrap()
            .runtime
            .into_option()
            .unwrap(),
        before
    );
    assert_eq!(scratch.active_reservations(), 0);
    probe.fail.store(false, Ordering::Relaxed);
    m.start_history_scheduler_for_test(SPACE);
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let state = m.get_subscription(key.clone()).await.unwrap().runtime;
            if state.active_command_id.is_none() && !state.backfills.is_empty() {
                assert_eq!(state.backfills[0].history.published, 1);
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_persisted_file(&host).await;
    m.close_for_shutdown().await.unwrap();
    host.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn serial_provider_joined_history_yields_to_incremental_before_projection_and_recovers() {
    use crate::store::{entities::subscription_run as runs, subscriptions::state_in};
    use futures::FutureExt;
    use weft_ingest::jobs::{JobRecord, JobState};

    let now = utc_ms("2026-12-15T00:00:00Z");
    let mut host = TestHost::serial_provider(tempfile::tempdir_in("/tmp").unwrap(), now).await;
    let (tx, listings) = std::sync::mpsc::channel();
    let read = Arc::new(tokio::sync::Barrier::new(2));
    host.attach_plugin(HistoryPlugin {
        provider: CAPABLE_PROVIDER,
        listings: tx,
        read_barrier: Some(read.clone()),
    })
    .await;
    let management = &host.management;
    let store = &management.store;
    let account = create_account(store, CAPABLE_PROVIDER, "history")
        .await
        .account
        .id
        .to_string();
    let key = history_subscription(&host, SOURCE, Some(account.clone()), &[]).await;
    management
        .check_subscription_for_test(SPACE, &key.item_id)
        .await
        .unwrap();
    assert_eq!(listings.try_recv().unwrap().target, SOURCE);
    let before = {
        let history = management.check_subscription_mode_for_test(SPACE, &key.item_id, true);
        tokio::pin!(history);
        tokio::select! {
            _ = read.wait() => {}
            result = &mut history => panic!("history ended before read: {result:?}"),
        }
        let request = listings.try_recv().unwrap();
        assert!(matches!(
            &request.incremental.start,
            Some(Boundary::Backfill(_))
        ));
        let before = state_in(&store.connection, &key).await.unwrap();
        let command = before.active_command_id.as_ref().unwrap();
        let job_key = crate::store::job_key(command).unwrap();
        let jobs = host._ingest.jobs();
        assert!(
            matches!(jobs.query(&job_key).await.unwrap(), JobRecord::Full(job)
            if job.state == JobState::Running && job.lease_until_ms.is_some())
        );
        let peer = history_subscription(&host, PEER, Some(account.clone()), HEAD).await;
        management
            .check_subscription_for_test(SPACE, &peer.item_id)
            .await
            .unwrap();
        assert!(management.account_slot_has_waiters_for_test(&account));
        assert!(
            store
                .has_active_account_run(&store.node_id, &account, &peer.item_id)
                .await
                .unwrap()
        );
        assert!(
            state_in(&store.connection, &peer)
                .await
                .unwrap()
                .active_command_id
                .is_none()
        );

        // Join the owned transfer without polling its scheduler observer. This leaves
        // the file for the authoritative final drain instead of live projection.
        read.wait().await;
        assert_eq!(management.wait(command).await.unwrap().state, "completed");
        assert!(management.account_slot_has_waiters_for_test(&account));
        // Discard any coalesced setup wake before observing the handoff.
        let _ = store.schedule_changed.notified().now_or_never();
        tokio::select! {
            biased;
            _ = store.schedule_changed.notified() => {}
            result = &mut history => panic!("history settled before waking its peer: {result:?}"),
        }
        let run = runs::Entity::find_by_id(command)
            .one(&store.connection)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(run.state, "projecting");
        assert!(run.finished_at_ms.is_none() && run.error.is_none());
        assert!(
            !store
                .has_active_account_run(&store.node_id, &account, &peer.item_id)
                .await
                .unwrap()
        );
        assert_eq!(state_in(&store.connection, &key).await.unwrap(), before);
        assert_eq!(
            jobs.pending_projections(&job_key, "", 1)
                .await
                .unwrap()
                .len(),
            1
        );

        // A second history admission cannot replace the command. The due peer
        // can finish a real incremental listing while the old projection is held.
        management
            .check_subscription_mode_for_test(SPACE, &key.item_id, true)
            .await
            .unwrap();
        management
            .check_subscription_for_test(SPACE, &peer.item_id)
            .await
            .unwrap();
        let request = listings.try_recv().unwrap();
        assert_eq!(request.target, PEER);
        assert!(
            matches!(&request.incremental.start, Some(Boundary::Checkpoint(bytes)) if bytes == HEAD)
        );
        assert_eq!(
            state_in(&store.connection, &peer)
                .await
                .unwrap()
                .checkpoint_bytes,
            b"new-head"
        );
        assert_eq!(state_in(&store.connection, &key).await.unwrap(), before);
        before
    };

    // Interrupt the observer and reopen without registering the plugin.
    let root = host.close().await;
    let host = TestHost::open_with_time(root, Some(now + 1)).await;
    host.management
        .check_subscription_for_test(SPACE, &key.item_id)
        .await
        .unwrap();
    let store = &host.management.store;
    let recovered = runtime_wire(&state_in(&store.connection, &key).await.unwrap()).unwrap();
    assert!(recovered.active_command_id.is_none());
    assert_eq!(recovered.checkpoint, HEAD);
    assert_eq!(recovered.retry_keys, [FILE]);
    assert_eq!(recovered.next_check_at_ms, before.next_check_at_ms);
    let window = &recovered.backfills[0];
    assert_eq!(window.history.batches, 1);
    assert_eq!(window.history.published, 1);
    assert_eq!(
        serde_json::from_slice::<Value>(&window.through).unwrap(),
        json!({"cursor": CURSOR, "since": SINCE})
    );
    let run = runs::Entity::find_by_id(before.active_command_id.unwrap())
        .one(&store.connection)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(run.state, "completed");
    assert!(run.finished_at_ms.is_some());
    assert_persisted_file(&host).await;
    host.close().await;
}

async fn wait_for_next_interval(
    store: &ManagementStore,
    key: &SubscriptionKey,
) -> crate::store::entities::subscription_runtime::Model {
    loop {
        let row = crate::store::subscriptions::state_in(&store.connection, key)
            .await
            .unwrap();
        if row.active_command_id.is_none()
            && row.next_check_at_ms.is_some_and(|due| due > store.now_ms())
        {
            return row;
        }
        tokio::task::yield_now().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn serial_provider_history_release_mid_scan_preserves_due_account_order() {
    use crate::store::{
        entities::{subscription_run as runs, subscription_runtime as states},
        subscriptions::state_in,
    };
    use futures::FutureExt;
    use sea_orm::sea_query::Expr;

    let now = utc_ms("2026-12-15T00:00:00Z");
    let mut host = TestHost::serial_provider(tempfile::tempdir_in("/tmp").unwrap(), now).await;
    let (tx, listings) = std::sync::mpsc::channel();
    let read = Arc::new(tokio::sync::Barrier::new(2));
    host.attach_plugin(HistoryPlugin {
        provider: CAPABLE_PROVIDER,
        listings: tx,
        read_barrier: Some(read.clone()),
    })
    .await;
    let m = &host.management;
    let store = &m.store;
    let account = create_account(store, CAPABLE_PROVIDER, "history")
        .await
        .account
        .id
        .to_string();
    let other = create_account(store, CAPABLE_PROVIDER, "other")
        .await
        .account
        .id
        .to_string();
    let source = history_subscription(&host, SOURCE, Some(account.clone()), &[]).await;
    m.check_subscription_for_test(SPACE, &source.item_id)
        .await
        .unwrap();
    assert_eq!(listings.try_recv().unwrap().target, SOURCE);

    let peer =
        async |target: &str| history_subscription(&host, target, Some(account.clone()), HEAD).await;
    let late = peer(LATE_PEER).await;
    let mut tied = [(PEER, peer(PEER).await), (TIED_PEER, peer(TIED_PEER).await)];
    tied.sort_by(|a, b| a.1.item_id.cmp(&b.1.item_id));
    let independent = history_subscription(&host, OTHER_PEER, Some(other), HEAD).await;
    // Publish all four due times atomically so no scan can see a partial queue.
    let schedule = async |last: i64| {
        let tx = store.begin().await.unwrap();
        for (key, due) in [
            (&tied[0].1, last - 2),
            (&tied[1].1, last - 2),
            (&independent, last - 1),
            (&late, last),
        ] {
            states::Entity::update_many()
                .col_expr(states::Column::NextCheckAtMs, Expr::val(due))
                .filter(states::Column::SubscriptionItemId.eq(&key.item_id))
                .exec(&tx)
                .await
                .unwrap();
        }
        tx.commit().await.unwrap();
    };
    schedule(now + 1000).await;
    m.start_history_scheduler_for_test(SPACE);
    tokio::time::timeout(Duration::from_secs(15), async {
        read.wait().await;
        let request = listings.try_recv().unwrap();
        assert!(matches!(
            request.incremental.start,
            Some(Boundary::Backfill(_))
        ));
        let before = state_in(&store.connection, &source).await.unwrap();
        let command = before.active_command_id.as_ref().unwrap();
        let mut gate = store.subscription_gate.lock().await;
        schedule(now).await;
        m.wake_subscription_scheduler();
        // Queue our next lock before releasing this one. The FIFO gate then lets
        // the dispatcher prepare at most one row between observations.
        while state_in(&store.connection, &independent)
            .await
            .unwrap()
            .active_command_id
            .is_none()
        {
            let next = tokio::task::unconstrained(store.subscription_gate.lock());
            tokio::pin!(next);
            assert!(futures::poll!(&mut next).is_pending());
            drop(gate);
            gate = next.await;
        }
        assert!(m.account_slot_has_waiters_for_test(&account));
        for key in [&tied[0].1, &tied[1].1, &late] {
            let row = state_in(&store.connection, key).await.unwrap();
            assert!(row.active_command_id.is_none() && row.next_check_at_ms.unwrap() <= now);
        }
        // Let the owned transfer finish between the second and third checks.
        // The gate holds settlement but does not prevent the projecting handoff.
        let _ = store.schedule_changed.notified().now_or_never();
        read.wait().await;
        assert_eq!(m.wait(command).await.unwrap().state, "completed");
        store.schedule_changed.notified().await;
        let run = runs::Entity::find_by_id(command)
            .one(&store.connection)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(run.state, "projecting");
        assert!(run.finished_at_ms.is_none());
        assert!(!m.account_slot_has_waiters_for_test(&account));
        drop(gate);

        for key in [&independent, &tied[0].1, &tied[1].1, &late] {
            let row = wait_for_next_interval(store, key).await;
            assert_eq!(row.checkpoint_bytes, b"new-head");
        }
        let row = wait_for_next_interval(store, &source).await;
        assert_eq!(row.checkpoint_bytes, HEAD);
        assert_eq!(row.next_check_at_ms, before.next_check_at_ms);
        assert_eq!(
            runtime_wire(&row).unwrap().backfills[0].history.published,
            1
        );
    })
    .await
    .unwrap();
    let mut order = Vec::new();
    for request in listings.try_iter() {
        assert!(
            matches!(&request.incremental.start, Some(Boundary::Checkpoint(bytes)) if bytes == HEAD)
        );
        order.push(request.target);
    }
    assert_eq!(order.len(), 4);
    order.retain(|target| target != OTHER_PEER);
    assert_eq!(order, [tied[0].0, tied[1].0, LATE_PEER]);
    host.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn frozen_increment_recovers_first_and_a_missing_route_does_not_block_a_ready_peer() {
    use crate::store::{entities::subscription_run as runs, subscriptions::state_in};

    let now = utc_ms("2026-12-15T00:00:00Z");
    let mut host = TestHost::open_with_time(tempfile::tempdir_in("/tmp").unwrap(), Some(now)).await;
    let (tx, listings) = std::sync::mpsc::channel();
    let plugin = HistoryPlugin {
        provider: CAPABLE_PROVIDER,
        listings: tx,
        read_barrier: None,
    };
    host.attach_plugin(plugin.clone()).await;
    let store = &host.management.store;
    let account = create_account(store, CAPABLE_PROVIDER, "recovery")
        .await
        .account
        .id
        .to_string();
    let mut draft = base_draft(
        &store.node_id,
        CAPABLE_PROVIDER,
        TIED_PEER,
        Some(account.clone()),
    );
    draft.config.route_policy = SubscriptionRoute::Inherit;
    let waiting = host
        .management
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
        .unwrap();
    let before = state_in(&store.connection, &waiting).await.unwrap();
    assert_eq!(before.next_check_at_ms, Some(now));
    let source = history_subscription(&host, SOURCE, Some(account.clone()), HEAD).await;
    let item = store
        .library(SPACE)
        .unwrap()
        .catalog()
        .subscription(source.item_id)
        .await
        .unwrap();
    let frozen = store
        .admit_subscription(SPACE, &item, "v1", None, None, now)
        .await
        .unwrap()
        .unwrap();

    // Reopen with a frozen command, an older unroutable row and a later ready row.
    let mut host = TestHost::open_with_time(host.close().await, Some(now + 1)).await;
    host.attach_plugin(plugin).await;
    let peer = history_subscription(&host, PEER, Some(account), HEAD).await;
    let store = &host.management.store;
    host.management.start_scheduler(SPACE);
    let settled = tokio::time::timeout(
        Duration::from_secs(10),
        wait_for_next_interval(store, &peer),
    )
    .await
    .unwrap();
    assert_eq!(settled.checkpoint_bytes, b"new-head");
    assert_eq!(state_in(&store.connection, &waiting).await.unwrap(), before);
    let run = runs::Entity::find_by_id(frozen.command_id)
        .one(&store.connection)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(run.state, "completed");
    assert_eq!(listings.try_recv().unwrap().target, SOURCE);
    assert_eq!(listings.try_recv().unwrap().target, PEER);
    assert!(listings.try_recv().is_err());
    host.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn continuous_history_keeps_head_due_time_and_cursor_across_restart() {
    let mut host = TestHost::open_with_time(
        tempfile::tempdir_in("/tmp").unwrap(),
        Some(utc_ms("2026-12-01T00:00:00Z")),
    )
    .await;
    let mut meta = capable_metadata();
    meta.subscriptions.as_mut().unwrap().targets[0].continuous_history = true;
    host.attach_stub(CAPABLE_PROVIDER, "v1", Some(&meta)).await;
    let mut draft = base_draft(
        &host.management.store.node_id,
        CAPABLE_PROVIDER,
        "creator/history",
        None,
    );
    let cutoff = "2026-01-01T00:00:00Z";
    draft.config.initial_window = Some(SubscriptionInitialWindow::Since(
        "2026-01-01 08:00:00+08:00".into(),
    ));
    let caps = meta.subscription_capabilities(draft.kind, &draft.external_id.value);
    let entry = host
        .management
        .ensure_subscription(EnsureSubscriptionRequest {
            workspace_id: SPACE.into(),
            command_id: id(),
            draft_json: serde_json::to_vec(&draft).unwrap(),
            ..Default::default()
        })
        .await
        .unwrap();
    let key = entry.key.into_option().unwrap();
    let item = Library::local(host.owner.clone(), SPACE)
        .catalog()
        .subscription(key.item_id.clone())
        .await
        .unwrap();
    let store = &host.management.store;
    let now = utc_ms("2027-01-01T00:00:00Z");
    assert!(
        store
            .admit_with_scan(
                SPACE,
                &item,
                "v1",
                None,
                caps,
                now,
                Admission::History,
                None
            )
            .await
            .unwrap()
            .is_none()
    );
    let initial = store
        .admit_subscription(SPACE, &item, "v1", None, caps, now)
        .await
        .unwrap()
        .unwrap();
    store
        .finish_subscription(
            Some(&item),
            &initial,
            empty_outcome("completed", None, Some(b"head".to_vec())),
            now + 1,
        )
        .await
        .unwrap();
    let due = now + 1 + 3_600_000;
    assert!(
        store
            .admit_with_scan(
                SPACE,
                &item,
                "v1",
                None,
                None,
                now + 2,
                Admission::History,
                None
            )
            .await
            .unwrap()
            .is_none()
    );
    let first = store
        .admit_with_scan(
            SPACE,
            &item,
            "v1",
            None,
            caps,
            now + 2,
            Admission::History,
            None,
        )
        .await
        .unwrap()
        .unwrap();
    assert!(first.window_id.is_some());
    let state = store
        .observe_subscription(SPACE, &item, now + 2)
        .await
        .unwrap();
    let progress = runtime_wire(&state).unwrap();
    assert_eq!(progress.backfills.len(), 1);
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&progress.backfills[0].through).unwrap(),
        serde_json::json!({"cursor":null,"since":cutoff})
    );
    let mut batch = empty_outcome(
        "completed",
        None,
        Some(br#"{"cursor":"previous","scanned":24}"#.to_vec()),
    );
    batch.files.all_expected_published_and_projected = true;
    batch.skipped = 24;
    batch.skip_counts = weft_plugin_sdk::SkipCounts::unknown(24);
    batch.discovered = 24;
    store
        .finish_subscription(Some(&item), &first, batch, now + 3)
        .await
        .unwrap();
    let root = host.close().await;
    let host = TestHost::open_in(root).await;
    let store = &host.management.store;
    let state = store
        .observe_subscription(SPACE, &item, now + 4)
        .await
        .unwrap();
    assert_eq!(state.checkpoint_bytes, b"head");
    assert_eq!(state.next_check_at_ms, Some(due));
    assert_eq!(
        history_priority(&state.backfill_windows, now + 4).unwrap(),
        Some(HistoryPriority::Ready(now + 3))
    );
    let progress = runtime_wire(&state).unwrap();
    let window = &progress.backfills[0];
    assert_eq!(window.history.scanned, 24);
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&window.through).unwrap(),
        serde_json::json!({"cursor":"previous","since":cutoff})
    );
    assert!(
        store
            .admit_with_scan(
                SPACE,
                &item,
                "v1",
                None,
                caps,
                due,
                Admission::History,
                None
            )
            .await
            .unwrap()
            .is_none()
    );
    let fresh = store
        .admit_subscription(SPACE, &item, "v1", None, caps, due)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(fresh.window_id, None);
    store
        .finish_subscription(
            Some(&item),
            &fresh,
            empty_outcome("completed", None, Some(b"new".to_vec())),
            due + 1,
        )
        .await
        .unwrap();
    let second = store
        .admit_with_scan(
            SPACE,
            &item,
            "v1",
            None,
            caps,
            due + 2,
            Admission::History,
            None,
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(second.window_id, first.window_id);
    let mut end = empty_outcome(
        "completed",
        None,
        Some(br#"{"cursor":null,"scanned":0}"#.to_vec()),
    );
    end.files.all_expected_published_and_projected = true;
    store
        .finish_subscription(Some(&item), &second, end, due + 3)
        .await
        .unwrap();
    let state = store
        .observe_subscription(SPACE, &item, due + 4)
        .await
        .unwrap();
    assert_eq!(state.checkpoint_bytes, b"new");
    assert_eq!(state.next_check_at_ms, Some(due + 1 + 3_600_000));
    assert_eq!(
        history_priority(&state.backfill_windows, due + 4).unwrap(),
        Some(HistoryPriority::WaitUntil(due + 3 + 604_800_000))
    );
    let window = runtime_wire(&state).unwrap().backfills.pop().unwrap();
    assert!(window.completed);
    assert_eq!(window.history.batches, 2);
    host.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn recovered_pending_history_yields_to_due_account_and_preserves_cursor() {
    recover_pending_history(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn recovered_pending_history_runs_beside_a_compatible_due_subscription() {
    recover_pending_history(true).await;
}

async fn recover_pending_history(paired: bool) {
    let now = utc_ms("2026-12-01T00:00:00Z");
    let mut host = TestHost::open_with_time(tempfile::tempdir_in("/tmp").unwrap(), Some(now)).await;
    let mut meta = capable_metadata();
    meta.subscriptions.as_mut().unwrap().targets[0].continuous_history = true;
    meta.subscriptions.as_mut().unwrap().targets[0].history_target = true;
    let (tx, listings) = std::sync::mpsc::channel();
    let plugin = HistoryPlugin {
        provider: CAPABLE_PROVIDER,
        listings: tx,
        read_barrier: None,
    };
    host.attach_plugin(plugin.clone()).await;
    let store = &host.management.store;
    let account = create_account(store, CAPABLE_PROVIDER, "history")
        .await
        .account
        .id
        .to_string();
    let create = |target| {
        let draft = base_draft(
            &store.node_id,
            CAPABLE_PROVIDER,
            target,
            Some(account.clone()),
        );
        let management = &host.management;
        let library = Library::local(host.owner.clone(), SPACE);
        async move {
            let entry = management
                .ensure_subscription(EnsureSubscriptionRequest {
                    workspace_id: SPACE.into(),
                    command_id: id(),
                    draft_json: serde_json::to_vec(&draft).unwrap(),
                    ..Default::default()
                })
                .await
                .unwrap();
            library
                .catalog()
                .subscription(entry.key.into_option().unwrap().item_id)
                .await
                .unwrap()
        }
    };
    let item = create(SOURCE).await;
    let caps = meta
        .subscription_capabilities(item.subscription.kind, &item.subscription.external_id.value);
    let head = store
        .admit_subscription(SPACE, &item, "v1", None, caps, now)
        .await
        .unwrap()
        .unwrap();
    store
        .finish_subscription(
            Some(&item),
            &head,
            empty_outcome("completed", None, Some(b"head".to_vec())),
            now,
        )
        .await
        .unwrap();
    let page = store
        .admit_with_scan(
            SPACE,
            &item,
            "v1",
            None,
            caps,
            now,
            Admission::History,
            None,
        )
        .await
        .unwrap()
        .unwrap();
    let before = store.observe_subscription(SPACE, &item, now).await.unwrap();
    assert_eq!(before.active_command_id.as_ref(), Some(&page.command_id));
    let due = create(PEER).await;
    assert!(
        store
            .has_active_account_run(&store.node_id, &account, &due.item_id)
            .await
            .unwrap()
    );
    let root = host.close().await;
    let mut host = if paired {
        TestHost::open_with_time(root, Some(now + 1)).await
    } else {
        TestHost::serial_provider(root, now + 1).await
    };
    host.attach_plugin(plugin).await;
    let store = &host.management.store;
    host.management
        .check_subscription_for_test(SPACE, &item.item_id)
        .await
        .unwrap();
    let after = store
        .observe_subscription(SPACE, &item, now + 1)
        .await
        .unwrap();
    assert_eq!(after.active_command_id, None);
    assert_eq!(after.checkpoint_bytes, b"head");
    assert_eq!(after.next_check_at_ms, before.next_check_at_ms);
    let after_window = runtime_wire(&after).unwrap().backfills.remove(0);
    if paired {
        assert_eq!(listings.try_recv().unwrap().target, SOURCE);
        assert_eq!(after_window.history.published, 1);
        assert_eq!(
            serde_json::from_slice::<Value>(&after_window.through).unwrap()["cursor"],
            CURSOR
        );
        assert_persisted_file(&host).await;
    } else {
        assert_eq!(
            runtime_wire(&before).unwrap().backfills[0].through,
            after_window.through
        );
    }
    assert!(listings.try_recv().is_err());
    let job = host
        ._ingest
        .jobs()
        .query(&crate::store::job_key(&page.command_id).unwrap())
        .await
        .unwrap();
    use weft_ingest::jobs::JobState;
    assert_eq!(
        job.state(),
        if paired {
            JobState::Completed
        } else {
            JobState::Cancelled
        }
    );
    assert!(
        !store
            .has_active_account_run(&store.node_id, &account, &due.item_id)
            .await
            .unwrap()
    );
    assert!(
        store
            .admit_subscription(SPACE, &due, "v1", None, caps, now + 1)
            .await
            .unwrap()
            .is_some()
    );
    host.close().await;
}

mod resolve;
mod wake;
