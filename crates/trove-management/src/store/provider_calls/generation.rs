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
