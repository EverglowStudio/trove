//! Live subscription attempts share the admission floor of their frozen account.
//! The data-plane hook never blocks on SQL. The owner joins each raised floor
//! before releasing its execution, including cancellation and plugin replacement.
use super::{ManagementStore, Result, records, retry};
use crate::error::ProviderDiagnostics;
use connectrpc::ConnectError;
use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicI64, Ordering},
    },
};
use tokio::task::JoinSet;
use weft_plugin_host::DataCallPolicy;

#[derive(Clone, Default)]
pub(crate) struct ActiveHolds(Arc<Mutex<BTreeMap<String, Arc<AtomicI64>>>>);

impl ActiveHolds {
    fn attach(&self, key: String, now: i64) -> Arc<AtomicI64> {
        let mut entries = self.0.lock().expect("active provider holds");
        entries.retain(|_, deadline| {
            Arc::strong_count(deadline) > 1 || deadline.load(Ordering::Acquire) > now
        });
        entries.entry(key).or_default().clone()
    }
}

pub(crate) struct ProviderCalls {
    store: ManagementStore,
    workspace: String,
    provider: String,
    account: String,
    diagnostics: ProviderDiagnostics,
    deadline: Arc<AtomicI64>,
    writes: Mutex<JoinSet<Result<()>>>,
}

impl ProviderCalls {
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
        let deadline = store.active_holds.attach(key, store.now_ms());
        if let Some(until) =
            records::provider_hold_until(&store.connection, workspace, provider, account).await?
        {
            deadline.fetch_max(until, Ordering::AcqRel);
        }
        Ok(Arc::new(Self {
            store: store.clone(),
            workspace: workspace.into(),
            provider: provider.into(),
            account: account.into(),
            diagnostics,
            deadline,
            writes: Mutex::default(),
        }))
    }

    pub(crate) async fn drain(&self) -> Result<()> {
        let mut writes = std::mem::take(&mut *self.writes.lock().expect("provider hold writes"));
        let mut result = Ok(());
        while let Some(next) = writes.join_next().await {
            result = result.and(next.unwrap_or_else(|error| Err(error.into())));
        }
        result
    }
}

impl DataCallPolicy for ProviderCalls {
    fn admit(&self) -> std::result::Result<(), ConnectError> {
        let remaining = self
            .deadline
            .load(Ordering::Acquire)
            .saturating_sub(self.store.now_ms());
        if remaining <= 0 {
            return Ok(());
        }
        let mut denied = ConnectError::resource_exhausted("provider wait in effect");
        let seconds = (remaining.min(86_400_000) + 999) / 1000;
        denied
            .response_headers_mut()
            .insert("retry-after", seconds.into());
        Err(denied)
    }

    fn failed(&self, error: &ConnectError) {
        let now = self.store.now_ms();
        let after = retry::rpc_wait_ms(error, now)
            .max(self.diagnostics.registered_wait_ms(&self.provider, error));
        let until = now.saturating_add(after);
        if after == 0 || self.deadline.fetch_max(until, Ordering::AcqRel) >= until {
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
                let tx = store.begin().await?;
                records::extend_provider_hold(&tx, &workspace, &provider, &account, until).await?;
                tx.commit().await?;
                store.schedule_changed.notify_one();
                Ok(())
            });
    }
}
