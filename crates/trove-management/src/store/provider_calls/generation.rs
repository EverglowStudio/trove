//! Instance-local quotas cannot be transferred to a replacement process.
//! A scope's first user records the open window before starting ingest. Its
//! last user closes it after all RPCs have joined, even on provider loss.
use super::*;
use crate::{Error, store::finish};
use records::ProviderWindow;
use std::{
    sync::{Weak, atomic::AtomicBool},
    time::Duration,
};

// A successful response can also impose a silent process-local cooldown.
// Explicit server deadlines are stored separately and never clamped here.
const PROCESS_WINDOW_MS: i64 = 300_000;

#[derive(Default)]
pub(super) struct AccountScope {
    pub(super) deadline: AtomicI64,
    current: tokio::sync::Mutex<Weak<SharedWindow>>,
    #[cfg(feature = "scheduler-fixture")]
    rechecks: std::sync::OnceLock<tokio::sync::watch::Sender<(i64, i64)>>,
}

pub(super) struct Usage {
    shared: Option<Arc<SharedWindow>>,
    pub(super) dispatched: AtomicBool,
}

struct SharedWindow {
    window: ProviderWindow,
    before: Option<ProviderWindow>,
    used_until_ms: AtomicI64,
}

impl ManagementStore {
    pub(in crate::store) async fn recover_provider_windows(
        &self,
        tx: &sea_orm::DatabaseTransaction,
    ) -> Result<()> {
        let until = self.now_ms().saturating_add(PROCESS_WINDOW_MS);
        ProviderWindow::recover_open(tx, until, |key| {
            // Never await a scope mutex under the database fence. A holder
            // entering or leaving the window may itself be waiting for SQL.
            self.active_holds.scope(key).is_some_and(|scope| {
                scope
                    .current
                    .try_lock()
                    .map_or(true, |current| current.strong_count() > 0)
            })
        })
        .await
    }

    #[cfg(feature = "scheduler-fixture")]
    #[doc(hidden)]
    pub async fn provider_window_recheck_for_test(
        &self,
        workspace: &str,
        provider: &str,
        account: &str,
        at: i64,
    ) -> Result<i64> {
        let key = records::provider_hold_key(workspace, provider, account)?;
        let scope = self.active_holds.attach(key, self.now_ms());
        let mut rechecks = scope
            .rechecks
            .get_or_init(|| tokio::sync::watch::channel((0, 0)).0)
            .subscribe();
        let (_, until) = *rechecks
            .wait_for(|&(now, _)| now == at)
            .await
            .expect("window observer attached");
        Ok(until)
    }
}

pub(crate) enum WindowWait {
    InUse,
    Until(i64),
}

impl WindowWait {
    pub(crate) async fn wait(self, calls: &ProviderCalls) {
        match self {
            Self::InUse => tokio::time::sleep(Duration::from_secs(1)).await,
            Self::Until(until) => loop {
                let now = calls.store.now_ms();
                let remaining = until.saturating_sub(now);
                if remaining <= 0 {
                    break;
                }
                #[cfg(feature = "scheduler-fixture")]
                if let Some(rechecks) = calls.scope.rechecks.get() {
                    rechecks.send_replace((now, until));
                }
                // Recheck only the owner clock, not storage or the registry.
                tokio::time::sleep(Duration::from_millis(remaining.min(1000) as u64)).await;
            },
        }
    }
}

impl ProviderCalls {
    pub(crate) async fn enter_window(
        &self,
        executor: &str,
        artifact: &str,
        instance_id: &str,
    ) -> Result<Option<WindowWait>> {
        if instance_id.is_empty() {
            return Err(Error::Invalid("missing provider instance"));
        }
        let bytes = serde_json::to_vec(&(executor, artifact, instance_id)).expect("instance key");
        let instance = blake3::hash(&bytes).to_hex().to_string();
        let mut current = self.scope.current.lock().await;
        if self.usage.lock().expect("provider usage").is_some() {
            return Err(Error::Conflict);
        }
        let shared = if let Some(live) = current.upgrade() {
            if live.window.instance != instance {
                return Ok(Some(WindowWait::InUse));
            }
            live
        } else {
            let tx = self.store.begin().await?;
            let result = async {
                ManagementStore::lock(&tx).await?;
                let before =
                    records::provider_window(&tx, &self.workspace, &self.provider, &self.account)
                        .await?;
                if let Some(previous) = &before {
                    // Only exclusive owner recovery may close an unowned marker.
                    let Some(until) = previous.until_ms else {
                        return Ok(Err(WindowWait::InUse));
                    };
                    if previous.instance != instance && until > self.store.now_ms() {
                        return Ok(Err(WindowWait::Until(until)));
                    }
                }
                let window = ProviderWindow::open(instance);
                records::save_provider_window(
                    &tx,
                    &self.workspace,
                    &self.provider,
                    &self.account,
                    Some(&window),
                )
                .await?;
                Ok(Ok(SharedWindow {
                    window,
                    before,
                    used_until_ms: AtomicI64::new(0),
                }))
            }
            .await;
            match finish(tx, result).await? {
                Ok(window) => Arc::new(window),
                Err(wait) => return Ok(Some(wait)),
            }
        };
        *current = Arc::downgrade(&shared);
        *self.usage.lock().expect("provider usage") = Some(Arc::new(Usage {
            shared: Some(shared),
            dispatched: AtomicBool::new(false),
        }));
        Ok(None)
    }

    /// Attach an adopted job's call policy without blocking on the prior host's
    /// closed `ProviderWindow` or conflicting with a paired sibling's window on
    /// the replacement host. Still enforces 429 `ProviderHold` deadlines on
    /// `admit()` and persists any new 429 holds via `failed()` + `drain()`.
    pub(crate) fn enter_adopted_window(&self) -> Result<()> {
        let mut usage = self.usage.lock().expect("provider usage");
        if usage.is_some() {
            return Err(Error::Conflict);
        }
        *usage = Some(Arc::new(Usage {
            shared: None,
            dispatched: AtomicBool::new(false),
        }));
        Ok(())
    }

    pub(crate) async fn release_window(&self) -> Result<()> {
        let mut current = self.scope.current.lock().await;
        let Some(usage) = self.usage.lock().expect("provider usage").take() else {
            return Ok(());
        };
        let Some(shared) = usage.shared.as_ref() else {
            return Ok(());
        };
        // Only a holder that dispatched can advance the last possible request.
        if usage.dispatched.load(Ordering::Acquire) {
            shared.used_until_ms.fetch_max(
                self.store.now_ms().saturating_add(PROCESS_WINDOW_MS),
                Ordering::AcqRel,
            );
        }
        // Only holders under this scope mutex can acquire a strong reference.
        if Arc::strong_count(shared) > 1 {
            return Ok(());
        }
        *current = Weak::new();
        let tx = match self.store.begin().await {
            Ok(tx) => tx,
            Err(error) if error.is_fenced() => return Ok(()),
            Err(error) => return Err(error),
        };
        let result = async {
            ManagementStore::lock(&tx).await?;
            let saved =
                records::provider_window(&tx, &self.workspace, &self.provider, &self.account)
                    .await?;
            if saved.as_ref() != Some(&shared.window) {
                return Err(Error::Conflict);
            }
            let deadline = shared.used_until_ms.load(Ordering::Acquire);
            let updated = if deadline > 0 {
                let mut closed = shared.window.clone();
                closed.until_ms = Some(
                    deadline.max(
                        shared
                            .before
                            .as_ref()
                            .and_then(|w| w.until_ms)
                            .unwrap_or_default(),
                    ),
                );
                Some(closed)
            } else {
                // Cancelled or denied before any provider RPC.
                shared.before.clone()
            };
            records::save_provider_window(
                &tx,
                &self.workspace,
                &self.provider,
                &self.account,
                updated.as_ref(),
            )
            .await
        }
        .await;
        match finish(tx, result).await {
            Ok(()) => Ok(()),
            Err(error) if error.is_fenced() => Ok(()),
            Err(error) => Err(error),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use weft_storage::Store;

    async fn store(db: &Store, clock: &Arc<AtomicI64>) -> ManagementStore {
        let clock = clock.clone();
        ManagementStore::open(db)
            .await
            .unwrap()
            .with_clock(Arc::new(move || clock.load(Ordering::SeqCst)))
    }

    async fn make(store: &ManagementStore, account: &str) -> Arc<ProviderCalls> {
        ProviderCalls::for_subscription(store, "space", "fixture", account, Default::default())
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn last_peer_closes_the_window_and_unused_admissions_never_extend_it() {
        let db = Store::open("sqlite::memory:").await.unwrap();
        let clock = Arc::new(AtomicI64::new(1000));
        let account = uuid::Uuid::now_v7().to_string();
        let host = store(&db, &clock).await;
        let a = make(&host, &account).await;
        let b = make(&host, &account).await;
        let other = make(&host, &account).await;
        let (first, second) = tokio::join!(
            a.enter_window("one", "v1", "original"),
            b.enter_window("one", "v1", "original"),
        );
        assert!(first.unwrap().is_none() && second.unwrap().is_none());
        a.admit().unwrap();
        a.dispatched();
        b.admit().unwrap();
        b.dispatched();
        a.drain().await.unwrap();
        assert!(a.admit().is_err());
        clock.store(600_000, Ordering::SeqCst);
        assert!(matches!(
            other.enter_window("one", "v2", "new").await.unwrap(),
            Some(WindowWait::InUse)
        ));
        assert!(
            other
                .enter_window("one", "v1", "original")
                .await
                .unwrap()
                .is_none()
        );
        other.admit().unwrap();
        b.drain().await.unwrap();
        // The last holder was cancelled in the queue, long after the last RPC.
        clock.store(700_000, Ordering::SeqCst);
        other.release_window().await.unwrap();
        clock.store(800_000, Ordering::SeqCst);
        // Same-instance scratch/claim refusal never dispatched a provider call.
        assert!(
            other
                .enter_window("one", "v1", "original")
                .await
                .unwrap()
                .is_none()
        );
        other.release_window().await.unwrap();
        let reopened = store(&db, &clock).await;
        let replacement = make(&reopened, &account).await;
        clock.store(899_999, Ordering::SeqCst);
        for (executor, version, instance) in [
            ("two", "v1", "original"),
            ("one", "v2", "original"),
            ("one", "v1", "new"),
        ] {
            assert!(matches!(
                replacement
                    .enter_window(executor, version, instance)
                    .await
                    .unwrap(),
                Some(WindowWait::Until(900_000))
            ));
        }
        clock.store(900_000, Ordering::SeqCst);
        assert!(
            replacement
                .enter_window("one", "v2", "new")
                .await
                .unwrap()
                .is_none()
        );
        replacement.admit().unwrap();
        replacement.dispatched();
        replacement.drain().await.unwrap();
    }

    #[tokio::test]
    async fn cancellation_and_open_failure_before_dispatch_leave_no_window() {
        let db = Store::open("sqlite::memory:").await.unwrap();
        let clock = Arc::new(AtomicI64::new(1000));
        let account = uuid::Uuid::now_v7().to_string();
        let host = store(&db, &clock).await;
        let calls = make(&host, &account).await;
        for (instance, admissions) in [("empty", 0), ("queued", 1), ("open", 2)] {
            assert!(
                calls
                    .enter_window("host", "v1", instance)
                    .await
                    .unwrap()
                    .is_none()
            );
            for _ in 0..admissions {
                calls.admit().unwrap();
            }
            calls.drain().await.unwrap();
            assert!(
                records::provider_window(&host.connection, "space", "fixture", &account)
                    .await
                    .unwrap()
                    .is_none()
            );
        }
    }

    async fn dispatched_calls(host: &ManagementStore, account: &str) -> Arc<ProviderCalls> {
        let calls = make(host, account).await;
        assert!(
            calls
                .enter_window("host", "v1", "old")
                .await
                .unwrap()
                .is_none()
        );
        calls.admit().unwrap();
        calls.dispatched();
        calls
    }

    #[tokio::test]
    async fn reopening_a_store_and_rechecking_recovery_leave_live_windows_open() {
        let db = Store::open("sqlite::memory:").await.unwrap();
        let clock = Arc::new(AtomicI64::new(1000));
        let account = uuid::Uuid::now_v7().to_string();
        let host = store(&db, &clock).await;
        let calls = dispatched_calls(&host, &account).await;
        let observer = store(&db, &clock).await;
        host.recover_dispatches_on_owner_start().await.unwrap();
        clock.store(600_000, Ordering::SeqCst);
        let new = make(&observer, &account).await;
        assert!(matches!(
            new.enter_window("host", "v1", "new").await.unwrap(),
            Some(WindowWait::InUse)
        ));
        calls.drain().await.unwrap();
        assert!(matches!(
            new.enter_window("host", "v1", "new").await.unwrap(),
            Some(WindowWait::Until(900_000))
        ));
    }

    #[tokio::test]
    async fn offline_recovery_keeps_the_same_deadline_on_owner_start() {
        let db = Store::open("sqlite::memory:").await.unwrap();
        let clock = Arc::new(AtomicI64::new(1000));
        let account = uuid::Uuid::now_v7().to_string();
        drop(dispatched_calls(&store(&db, &clock).await, &account).await);
        ManagementStore::recover_offline(db.connection())
            .await
            .unwrap();
        let deadline = records::provider_window(db.connection(), "space", "fixture", &account)
            .await
            .unwrap()
            .unwrap()
            .until_ms
            .unwrap();
        clock.store(deadline - 1, Ordering::SeqCst);
        let host = store(&db, &clock).await;
        host.recover_dispatches_on_owner_start().await.unwrap();
        let new = make(&host, &account).await;
        assert!(matches!(
            new.enter_window("host", "v1", "new").await.unwrap(),
            Some(WindowWait::Until(until)) if until == deadline
        ));
        clock.store(deadline, Ordering::SeqCst);
        assert!(
            new.enter_window("host", "v1", "new")
                .await
                .unwrap()
                .is_none()
        );
        new.drain().await.unwrap();
    }

    #[tokio::test]
    async fn abandoned_marker_is_converted_only_once_and_never_shortens_server_waits() {
        let db = Store::open("sqlite::memory:").await.unwrap();
        let clock = Arc::new(AtomicI64::new(1000));
        let account = uuid::Uuid::now_v7().to_string();
        {
            let host = store(&db, &clock).await;
            let _old = dispatched_calls(&host, &account).await;
            let tx = host.begin().await.unwrap();
            records::extend_provider_hold(&tx, "space", "fixture", &account, 901_000)
                .await
                .unwrap();
            tx.commit().await.unwrap();
            // Process loss after the RPC, before ordinary attempt cleanup.
        }
        // The scheduler honors the explicit hold before creating any calls.
        // Recovery must start the process wait even without an admission.
        for now in [10_000, 309_999, 901_000] {
            clock.store(now, Ordering::SeqCst);
            let host = store(&db, &clock).await;
            host.recover_dispatches_on_owner_start().await.unwrap();
            let saved = records::provider_window(&host.connection, "space", "fixture", &account)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(saved.until_ms, Some(310_000));
            assert_eq!(
                records::provider_hold_until(&host.connection, "space", "fixture", &account)
                    .await
                    .unwrap(),
                Some(901_000)
            );
        }
        let host = store(&db, &clock).await;
        let new = make(&host, &account).await;
        assert!(
            new.enter_window("host", "v1", "new")
                .await
                .unwrap()
                .is_none()
        );
        new.admit().unwrap();
        new.dispatched();
        new.drain().await.unwrap();
    }
}
