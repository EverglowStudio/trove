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
    current: tokio::sync::Mutex<Weak<Usage>>,
}

pub(super) struct Usage {
    window: ProviderWindow,
    before: Option<ProviderWindow>,
    pub(super) used: AtomicBool,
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
                let remaining = until.saturating_sub(calls.store.now_ms());
                if remaining <= 0 {
                    break;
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
        let usage = if let Some(live) = current.upgrade() {
            if live.window.instance != instance {
                return Ok(Some(WindowWait::InUse));
            }
            live
        } else {
            let tx = self.store.begin().await?;
            let result = async {
                ManagementStore::lock(&tx).await?;
                let mut before =
                    records::provider_window(&tx, &self.workspace, &self.provider, &self.account)
                        .await?;
                let now = self.store.now_ms();
                if let Some(previous) = &mut before {
                    // The exclusive owner lost the prior attempt without a close.
                    // Fold this uncertainty into one fixed deadline, once.
                    if previous.until_ms.is_none() {
                        previous.until_ms = Some(now.saturating_add(PROCESS_WINDOW_MS));
                        records::save_provider_window(
                            &tx,
                            &self.workspace,
                            &self.provider,
                            &self.account,
                            Some(previous),
                        )
                        .await?;
                    }
                    if previous.instance != instance
                        && let Some(until) = previous.until_ms
                        && until > now
                    {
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
                Ok(Ok(Usage {
                    window,
                    before,
                    used: AtomicBool::new(false),
                }))
            }
            .await;
            match finish(tx, result).await? {
                Ok(usage) => Arc::new(usage),
                Err(wait) => return Ok(Some(wait)),
            }
        };
        *current = Arc::downgrade(&usage);
        *self.usage.lock().expect("provider usage") = Some(usage);
        Ok(None)
    }

    pub(crate) async fn release_window(&self) -> Result<()> {
        let mut current = self.scope.current.lock().await;
        let Some(usage) = self.usage.lock().expect("provider usage").take() else {
            return Ok(());
        };
        // Only holders under this scope mutex can acquire a strong reference.
        if Arc::strong_count(&usage) > 1 {
            return Ok(());
        }
        *current = Weak::new();
        let tx = self.store.begin().await?;
        let result = async {
            ManagementStore::lock(&tx).await?;
            let saved =
                records::provider_window(&tx, &self.workspace, &self.provider, &self.account)
                    .await?;
            if saved.as_ref() != Some(&usage.window) {
                return Err(Error::Conflict);
            }
            let updated = if usage.used.load(Ordering::Acquire) {
                let mut closed = usage.window.clone();
                let deadline = self.store.now_ms().saturating_add(PROCESS_WINDOW_MS);
                closed.until_ms = Some(
                    deadline.max(
                        usage
                            .before
                            .as_ref()
                            .and_then(|w| w.until_ms)
                            .unwrap_or_default(),
                    ),
                );
                Some(closed)
            } else {
                // Cancelled or denied before any provider RPC.
                usage.before.clone()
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
        finish(tx, result).await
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
        b.admit().unwrap();
        a.drain().await.unwrap();
        assert!(a.admit().is_err());
        clock.store(600_000, Ordering::SeqCst);
        assert!(matches!(
            other.enter_window("one", "v2", "new").await.unwrap(),
            Some(WindowWait::InUse)
        ));
        b.drain().await.unwrap();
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
        replacement.drain().await.unwrap();
    }

    #[tokio::test]
    async fn abandoned_marker_is_converted_only_once_and_never_shortens_server_waits() {
        let db = Store::open("sqlite::memory:").await.unwrap();
        let clock = Arc::new(AtomicI64::new(1000));
        let account = uuid::Uuid::now_v7().to_string();
        {
            let host = store(&db, &clock).await;
            let old = make(&host, &account).await;
            assert!(
                old.enter_window("host", "v1", "old")
                    .await
                    .unwrap()
                    .is_none()
            );
            old.admit().unwrap();
            let tx = host.begin().await.unwrap();
            records::extend_provider_hold(&tx, "space", "fixture", &account, 901_000)
                .await
                .unwrap();
            tx.commit().await.unwrap();
            // Process loss after the RPC, before ordinary attempt cleanup.
        }
        for now in [10_000, 309_999] {
            clock.store(now, Ordering::SeqCst);
            let host = store(&db, &clock).await;
            let new = make(&host, &account).await;
            assert!(matches!(
                new.enter_window("host", "v1", "new").await.unwrap(),
                Some(WindowWait::Until(310_000))
            ));
            new.drain().await.unwrap();
        }
        let host = store(&db, &clock).await;
        let new = make(&host, &account).await;
        clock.store(310_000, Ordering::SeqCst);
        assert!(
            new.enter_window("host", "v1", "new")
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            retry::rpc_wait_ms(&new.admit().unwrap_err(), 310_000),
            591_000
        );
        new.drain().await.unwrap();
        let saved = records::provider_window(&host.connection, "space", "fixture", &account)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(saved.until_ms, Some(310_000));
        clock.store(901_000, Ordering::SeqCst);
        assert!(
            new.enter_window("host", "v1", "new")
                .await
                .unwrap()
                .is_none()
        );
        new.admit().unwrap();
        new.drain().await.unwrap();
    }
}
