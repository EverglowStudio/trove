//! Live subscription attempts share the admission floor of their frozen account.
//! The data-plane hook never blocks on SQL. The owner joins each raised floor
//! before releasing its execution, including cancellation and plugin replacement.
use super::{ManagementStore, Result, finish, records, retry};
use crate::error::ProviderDiagnostics;
use connectrpc::ConnectError;
use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicI64, Ordering},
    },
};
use tokio::task::JoinSet;
use weft_plugin_host::DataCallPolicy;

mod generation;
use generation::{AccountScope, Usage};

#[derive(Default)]
struct ActiveHoldsState {
    scopes: BTreeMap<String, Arc<AccountScope>>,
    live_calls: Vec<Weak<ProviderCalls>>,
}

#[derive(Clone, Default)]
pub(crate) struct ActiveHolds(Arc<Mutex<ActiveHoldsState>>);

impl ActiveHolds {
    fn attach(&self, key: String, now: i64) -> Arc<AccountScope> {
        let mut state = self.0.lock().expect("active provider holds");
        state.scopes.retain(|_, scope| {
            Arc::strong_count(scope) > 1 || scope.deadline.load(Ordering::Acquire) > now
        });
        state.scopes.entry(key).or_default().clone()
    }

    fn register_calls(&self, calls: &Arc<ProviderCalls>) {
        let mut state = self.0.lock().expect("active provider holds");
        state.live_calls.retain(|entry| entry.strong_count() > 0);
        state.live_calls.push(Arc::downgrade(calls));
    }

    fn live_calls(&self) -> Vec<Arc<ProviderCalls>> {
        let mut state = self.0.lock().expect("active provider holds");
        state.live_calls.retain(|entry| entry.strong_count() > 0);
        state
            .live_calls
            .iter()
            .filter_map(Weak::upgrade)
            .collect()
    }

    fn live_calls_for(
        &self,
        workspace: &str,
        provider: &str,
        account: &str,
    ) -> Vec<Arc<ProviderCalls>> {
        self.live_calls()
            .into_iter()
            .filter(|calls| {
                calls.workspace == workspace
                    && calls.provider == provider
                    && calls.account == account
            })
            .collect()
    }

    fn scope(&self, key: &str) -> Option<Arc<AccountScope>> {
        self.0
            .lock()
            .expect("active provider holds")
            .scopes
            .get(key)
            .cloned()
    }

    pub(crate) fn hydrate_entries(&self, holds: Vec<(String, i64)>, now: i64) {
        let mut state = self.0.lock().expect("active provider holds");
        state.scopes.retain(|_, scope| {
            Arc::strong_count(scope) > 1 || scope.deadline.load(Ordering::Acquire) > now
        });
        for (key, until) in holds {
            let scope = state.scopes.entry(key).or_default().clone();
            scope.deadline.fetch_max(until, Ordering::AcqRel);
        }
    }

    #[cfg(test)]
    pub(crate) fn deadline_for_test(&self, key: &str) -> Option<i64> {
        self.scope(key)
            .map(|scope| scope.deadline.load(Ordering::Acquire))
    }
}

impl ManagementStore {
    /// Publish the exact SQL floor to calls already attached to this account.
    /// Do this before commit so a live sibling cannot miss a longer settlement.
    /// A failed transaction cannot undo the underlying provider refusal.
    pub(crate) fn observe_provider_hold(
        &self,
        workspace: &str,
        provider: &str,
        account: &str,
        until: i64,
    ) -> Result<()> {
        let key = records::provider_hold_key(workspace, provider, account)?;
        let scope = self.active_holds.attach(key, self.now_ms());
        scope.deadline.fetch_max(until, Ordering::AcqRel);
        Ok(())
    }

    /// Persist a monotonic provider hold inside a fenced write transaction.
    pub(crate) async fn extend_provider_hold(
        &self,
        workspace: &str,
        provider: &str,
        account: &str,
        until: i64,
    ) -> Result<()> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            records::extend_provider_hold(&tx, workspace, provider, account, until).await
        }
        .await;
        finish(tx, result).await?;
        self.schedule_changed.notify_one();
        Ok(())
    }

    /// Hydrate in-memory `active_holds` from persisted SQL `provider-hold` rows
    /// without shortening any longer in-memory deadline.
    pub(crate) async fn hydrate_active_holds(&self) -> Result<()> {
        let now = self.now_ms();
        let holds = records::list_active_provider_holds(&self.connection, now).await?;
        self.active_holds.hydrate_entries(holds, now);
        Ok(())
    }

    /// Return all currently live `ProviderCalls` handles attached to `(workspace, provider, account)`.
    pub(crate) fn live_provider_calls_for(
        &self,
        workspace: &str,
        provider: &str,
        account: &str,
    ) -> Vec<Arc<ProviderCalls>> {
        self.active_holds
            .live_calls_for(workspace, provider, account)
    }

    /// Check whether `(workspace, provider, account)` currently has an active
    /// provider hold in memory or SQL, returning the remaining wait in milliseconds.
    pub(crate) async fn check_account_hold(
        &self,
        workspace: &str,
        provider: &str,
        account: &str,
    ) -> Result<Option<i64>> {
        let key = records::provider_hold_key(workspace, provider, account)?;
        let now = self.now_ms();
        let mut deadline = self
            .active_holds
            .scope(&key)
            .map(|scope| scope.deadline.load(Ordering::Acquire))
            .unwrap_or(0);
        if let Some(sql_until) =
            records::provider_hold_until(&self.connection, workspace, provider, account).await?
        {
            deadline = deadline.max(sql_until);
            if sql_until > now {
                let scope = self.active_holds.attach(key, now);
                scope.deadline.fetch_max(sql_until, Ordering::AcqRel);
            }
        }
        let remaining = deadline.saturating_sub(now);
        Ok((remaining > 0).then_some(remaining))
    }

    /// Drain all live `ProviderCalls` hold writes and close open non-detached
    /// provider windows during rolling handoff preparation.
    pub(crate) async fn drain_provider_calls_for_handoff(&self) -> Result<()> {
        let live = self.active_holds.live_calls();
        let mut first_error = Ok(());
        for calls in live {
            match calls.drain().await {
                Ok(()) => {}
                Err(error) if error.is_fenced() => {}
                Err(error) => {
                    if first_error.is_ok() {
                        first_error = Err(error);
                    }
                }
            }
        }
        first_error
    }
}

pub(crate) struct ProviderCalls {
    store: ManagementStore,
    workspace: String,
    provider: String,
    account: String,
    diagnostics: ProviderDiagnostics,
    scope: Arc<AccountScope>,
    usage: Mutex<Option<Arc<Usage>>>,
    writes: Mutex<JoinSet<Result<()>>>,
}

impl ProviderCalls {
    pub(crate) async fn attach(
        store: &ManagementStore,
        workspace: &str,
        provider: &str,
        account: &str,
        diagnostics: ProviderDiagnostics,
    ) -> Result<Arc<Self>> {
        Self::for_subscription(store, workspace, provider, account, diagnostics).await
    }

    pub(crate) async fn for_subscription(
        store: &ManagementStore,
        workspace: &str,
        provider: &str,
        account: &str,
        diagnostics: ProviderDiagnostics,
    ) -> Result<Arc<Self>> {
        // Join before reading so a concurrent RPC cannot fall into a gap
        // between the database snapshot and visibility to this attempt.
        let key = records::provider_hold_key(workspace, provider, account)?;
        let scope = store.active_holds.attach(key, store.now_ms());
        if let Some(until) =
            records::provider_hold_until(&store.connection, workspace, provider, account).await?
        {
            scope.deadline.fetch_max(until, Ordering::AcqRel);
        }
        let calls = Arc::new(Self {
            store: store.clone(),
            workspace: workspace.into(),
            provider: provider.into(),
            account: account.into(),
            diagnostics,
            scope,
            usage: Mutex::default(),
            writes: Mutex::default(),
        });
        store.active_holds.register_calls(&calls);
        Ok(calls)
    }

    // The active default can change during a long transfer. Only the
    // pinned instance's declaration can classify its own HTTP diagnostics.
    pub(crate) fn bind_manifest(&self, bytes: &[u8]) -> Result<()> {
        let metadata = trove_core::library::views::ProviderManifestMetadata::parse(bytes)
            .map_err(|_| crate::Error::Invalid("invalid plugin manifest metadata"))?;
        self.diagnostics
            .register(&self.provider, metadata.diagnostics);
        Ok(())
    }

    pub(crate) fn has_open_window(&self) -> bool {
        self.usage.lock().expect("provider usage").is_some()
    }

    pub(crate) async fn drain(&self) -> Result<()> {
        let mut writes = std::mem::take(&mut *self.writes.lock().expect("provider hold writes"));
        let mut result = Ok(());
        while let Some(next) = writes.join_next().await {
            result = result.and(next.unwrap_or_else(|error| Err(error.into())));
        }
        crate::Error::combine(result, self.release_window().await)
    }
}

impl DataCallPolicy for ProviderCalls {
    fn admit(&self) -> std::result::Result<(), ConnectError> {
        let remaining = self
            .scope
            .deadline
            .load(Ordering::Acquire)
            .saturating_sub(self.store.now_ms());
        if remaining <= 0 {
            self.usage
                .lock()
                .expect("provider usage")
                .as_ref()
                .ok_or_else(|| ConnectError::failed_precondition("provider window closed"))?;
            return Ok(());
        }
        let mut denied = ConnectError::resource_exhausted("provider wait in effect");
        let seconds = (remaining.min(86_400_000) + 999) / 1000;
        denied
            .response_headers_mut()
            .insert("retry-after", seconds.into());
        Err(denied)
    }

    fn dispatched(&self) {
        self.usage
            .lock()
            .expect("provider usage")
            .as_ref()
            .expect("admitted provider window")
            .dispatched
            .store(true, Ordering::Release);
    }

    fn failed(&self, error: &ConnectError) {
        let now = self.store.now_ms();
        let after = retry::rpc_wait_ms(error, now)
            .max(self.diagnostics.registered_wait_ms(&self.provider, error));
        let until = now.saturating_add(after);
        if after == 0 || self.scope.deadline.fetch_max(until, Ordering::AcqRel) >= until {
            return;
        }
        // Only the frozen scope and a bounded absolute timestamp reach SQL.
        // Independent siblings can finish in either order.
        let store = self.store.clone();
        let workspace = self.workspace.clone();
        let provider = self.provider.clone();
        let account = self.account.clone();
        self.writes
            .lock()
            .expect("provider hold writes")
            .spawn(async move {
                match store
                    .extend_provider_hold(&workspace, &provider, &account, until)
                    .await
                {
                    Ok(()) => Ok(()),
                    Err(error) if error.is_fenced() => {
                        tracing::debug!(
                            target: "trove::management",
                            provider_id = %provider,
                            "provider hold extension rejected by writer fence"
                        );
                        Err(crate::Error::Fenced)
                    }
                    Err(error) => Err(error),
                }
            });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use trove_core::library::views::ProviderDiagnosticRule;
    use weft_storage::Store;

    async fn calls(
        store: &ManagementStore,
        account: &str,
        diagnostics: ProviderDiagnostics,
    ) -> Arc<ProviderCalls> {
        let calls =
            ProviderCalls::for_subscription(store, "space", "fixture", account, diagnostics)
                .await
                .unwrap();
        assert!(
            calls
                .enter_window("host", "v1", "original")
                .await
                .unwrap()
                .is_none()
        );
        calls
    }

    fn wait(seconds: &str) -> ConnectError {
        let mut rpc = ConnectError::unavailable("provider unavailable");
        rpc.trailers_mut()
            .append("retry-after", seconds.parse().unwrap());
        rpc
    }

    #[tokio::test]
    async fn siblings_share_waits_before_drain_and_reopen_with_the_longest_deadline() {
        let platform = Store::open("sqlite::memory:").await.unwrap();
        let now = Arc::new(AtomicI64::new(1000));
        let clock = {
            let now = now.clone();
            Arc::new(move || now.load(Ordering::Acquire))
        };
        let store = ManagementStore::open(&platform)
            .await
            .unwrap()
            .with_clock(clock.clone());
        let id = uuid::Uuid::now_v7().to_string();
        let a = calls(&store, &id, Default::default()).await;
        let b = calls(&store, &id, Default::default()).await;
        let other = calls(
            &store,
            &uuid::Uuid::now_v7().to_string(),
            Default::default(),
        )
        .await;
        let unrelated =
            ProviderCalls::for_subscription(&store, "other", "fixture", &id, Default::default())
                .await
                .unwrap();
        assert!(
            unrelated
                .enter_window("host", "v1", "original")
                .await
                .unwrap()
                .is_none()
        );
        a.admit().unwrap();
        b.admit().unwrap();
        a.dispatched();
        b.dispatched();
        a.failed(&wait("13"));
        let error = b.admit().unwrap_err();
        assert_eq!(retry::rpc_wait_ms(&error, 1000), 13000);
        b.failed(&wait("92"));
        a.failed(&wait("1"));
        assert_eq!(retry::rpc_wait_ms(&a.admit().unwrap_err(), 1000), 92000);
        other.admit().unwrap();
        unrelated.admit().unwrap();
        b.drain().await.unwrap();
        a.drain().await.unwrap();
        let reopened = ManagementStore::open(&platform)
            .await
            .unwrap()
            .with_clock(clock);
        let recovered = calls(&reopened, &id, Default::default()).await;
        now.store(92999, Ordering::Release);
        assert_eq!(
            retry::rpc_wait_ms(&recovered.admit().unwrap_err(), 92999),
            1000
        );
        now.store(93000, Ordering::Release);
        recovered.admit().unwrap();
        recovered.drain().await.unwrap();
        // The original invocation was closed before reopening the store.
        // Reacquire its unchanged process before exercising the live floor.
        assert!(b.admit().is_err());
        assert!(
            b.enter_window("host", "v1", "original")
                .await
                .unwrap()
                .is_none()
        );
        b.admit().unwrap();
        b.drain().await.unwrap();
    }

    #[tokio::test]
    async fn registered_limits_apply_without_headers_and_untrusted_text_does_not() {
        let platform = Store::open("sqlite::memory:").await.unwrap();
        let store = ManagementStore::open(&platform)
            .await
            .unwrap()
            .with_clock(Arc::new(|| 30));
        let id = uuid::Uuid::now_v7().to_string();
        let a = calls(&store, &id, Default::default()).await;
        let other = calls(&store, &id, Default::default()).await;
        let manifest = trove_core::library::views::ProviderManifestMetadata {
            diagnostics: vec![ProviderDiagnosticRule {
                code: "resource_exhausted".into(),
                message_exact: None,
                message_prefix: Some("Rate ".into()),
                label: "plugin.rpc/resource_exhausted/remote.http_429".into(),
                http_status: None,
            }],
            ..Default::default()
        };
        a.bind_manifest(&serde_json::to_vec(&manifest).unwrap())
            .unwrap();
        other.bind_manifest(&[]).unwrap();
        other.failed(&ConnectError::resource_exhausted("Rate retry_after=7200"));
        a.failed(&ConnectError::resource_exhausted("wait retry_after=7200"));
        a.failed(&ConnectError::unavailable("Rate retry_after=7200"));
        a.admit().unwrap();
        a.failed(&ConnectError::resource_exhausted("Rate retry_after=2"));
        assert_eq!(retry::rpc_wait_ms(&other.admit().unwrap_err(), 30), 300000);
        a.failed(&ConnectError::resource_exhausted("Rate retry_after=900"));
        a.drain().await.unwrap();
        assert_eq!(
            records::provider_hold_until(&store.connection, "space", "fixture", &id)
                .await
                .unwrap(),
            Some(900030)
        );
    }
}
