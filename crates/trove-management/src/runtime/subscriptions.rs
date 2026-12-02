use super::*;
use crate::store::subscriptions::{
    has_pending_preview, page_limit, runtime_wire, state_in, validate_key,
};
use serde::de::DeserializeOwned;
use trove_core::library::catalog::{SubscriptionConfig, SubscriptionDraft, SubscriptionItem};

fn payload<T: DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    if bytes.len() > 16 * 1024 {
        return Err(Error::Capacity);
    }
    serde_json::from_slice(bytes).map_err(|_| Error::Invalid("invalid catalog subscription JSON"))
}
pub(super) fn catalog_error(error: weft_core::ConnectError) -> Error {
    Error::Catalog(Arc::new(error))
}
fn entry(
    workspace: &str,
    item: SubscriptionItem,
    state: Option<SubscriptionRuntimeState>,
) -> Result<SubscriptionEntry> {
    Ok(SubscriptionEntry {
        key: Some(SubscriptionKey {
            workspace_id: workspace.into(),
            item_id: item.item_id,
            ..Default::default()
        })
        .into(),
        draft_json: serde_json::to_vec(&item.subscription).map_err(|_| Error::Schema)?,
        runtime: state.into(),
        ..Default::default()
    })
}

impl Management {
    pub fn wake_subscription_scheduler(&self) {
        self.store.schedule_changed.notify_one();
    }

    async fn subscription_entry(
        &self,
        workspace: &str,
        item: SubscriptionItem,
    ) -> Result<SubscriptionEntry> {
        let state = self
            .store
            .observe_subscription(workspace, &item, scheduler::now_ms())
            .await?;
        entry(workspace, item, Some(runtime_wire(&state)?))
    }

    async fn subscription_receipt(
        &self,
        library: &trove_core::library::Library,
        receipt: SubscriptionItem,
    ) -> Result<SubscriptionEntry> {
        let current = library
            .catalog()
            .subscription(receipt.item_id.clone())
            .await
            .map_err(catalog_error)?;
        let workspace = library.space().workspace_id;
        let state = self
            .store
            .observe_subscription(&workspace, &current, scheduler::now_ms())
            .await?;
        entry(&workspace, receipt, Some(runtime_wire(&state)?))
    }

    pub async fn ensure_subscription(
        &self,
        r: EnsureSubscriptionRequest,
    ) -> Result<SubscriptionEntry> {
        store::uuid(&r.command_id)?;
        let draft: SubscriptionDraft = payload(&r.draft_json)?;
        let library = self.store.library(&r.workspace_id)?;
        let _gate = self.store.subscription_gate.lock().await;
        library
            .catalog()
            .initialize()
            .await
            .map_err(catalog_error)?;
        let item = library
            .catalog()
            .ensure_subscription(r.command_id, draft)
            .await
            .map_err(catalog_error)?;
        let entry = self.subscription_receipt(&library, item).await?;
        self.wake_subscription_scheduler();
        Ok(entry)
    }

    pub async fn update_subscription(
        &self,
        r: UpdateSubscriptionRequest,
    ) -> Result<SubscriptionEntry> {
        store::uuid(&r.command_id)?;
        let key = r
            .key
            .into_option()
            .ok_or(Error::Invalid("subscription key required"))?;
        validate_key(&key)?;
        let config: SubscriptionConfig = payload(&r.config_json)?;
        let library = self.store.library(&key.workspace_id)?;
        let _gate = self.store.subscription_gate.lock().await;
        if let Some(receipt) = library
            .catalog()
            .subscription_update_receipt(&r.command_id, &key.item_id, &config)
            .await
            .map_err(catalog_error)?
        {
            return self.subscription_receipt(&library, receipt).await;
        }
        let current = library
            .catalog()
            .subscription(key.item_id.clone())
            .await
            .map_err(catalog_error)?;
        let state = self
            .store
            .observe_subscription(&key.workspace_id, &current, scheduler::now_ms())
            .await?;
        let previous = &current.subscription.config;
        let allow_reassignment = previous.execution_node_id != config.execution_node_id
            && !previous.enabled
            && !config.enabled
            && state.active_command_id.is_none()
            && self.scheduled_workspace().as_deref() == Some(key.workspace_id.as_str())
            && !has_pending_preview(&state)?;
        let item = library
            .catalog()
            .update_subscription(r.command_id, key.item_id, config, allow_reassignment)
            .await
            .map_err(catalog_error)?;
        let entry = self.subscription_receipt(&library, item).await?;
        self.wake_subscription_scheduler();
        Ok(entry)
    }

    pub async fn set_subscription_enabled(
        &self,
        r: SetSubscriptionEnabledRequest,
    ) -> Result<SubscriptionEntry> {
        store::uuid(&r.command_id)?;
        let key = r
            .key
            .into_option()
            .ok_or(Error::Invalid("subscription key required"))?;
        validate_key(&key)?;
        let library = self.store.library(&key.workspace_id)?;
        let _gate = self.store.subscription_gate.lock().await;
        let item = library
            .catalog()
            .set_subscription_enabled(r.command_id, key.item_id, r.enabled)
            .await
            .map_err(catalog_error)?;
        let entry = self.subscription_receipt(&library, item).await?;
        self.wake_subscription_scheduler();
        Ok(entry)
    }

    pub async fn get_subscription(&self, key: SubscriptionKey) -> Result<SubscriptionEntry> {
        validate_key(&key)?;
        let library = self.store.library(&key.workspace_id)?;
        let _gate = self.store.subscription_gate.lock().await;
        let item = library
            .catalog()
            .subscription(key.item_id)
            .await
            .map_err(catalog_error)?;
        self.subscription_entry(&key.workspace_id, item).await
    }

    pub async fn list_subscriptions(
        &self,
        r: ListSubscriptionsRequest,
    ) -> Result<SubscriptionEntries> {
        let limit = page_limit(r.limit)?;
        let library = self.store.library(&r.workspace_id)?;
        let _gate = self.store.subscription_gate.lock().await;
        let page = library
            .catalog()
            .subscriptions(r.after, limit)
            .await
            .map_err(catalog_error)?;
        let mut entries = Vec::with_capacity(page.entries.len());
        for summary in page.entries {
            let item = library
                .catalog()
                .subscription(summary.item.id)
                .await
                .map_err(catalog_error)?;
            entries.push(self.subscription_entry(&r.workspace_id, item).await?);
        }
        Ok(SubscriptionEntries {
            entries,
            next: if page.has_more {
                page.through
            } else {
                String::new()
            },
            ..Default::default()
        })
    }

    pub async fn put_subscription_backfill(
        &self,
        r: PutSubscriptionBackfillRequest,
    ) -> Result<SubscriptionEntry> {
        let key = r
            .key
            .as_option()
            .ok_or(Error::Invalid("subscription key required"))?
            .clone();
        validate_key(&key)?;
        let _gate = self.store.subscription_gate.lock().await;
        let item = self
            .store
            .library(&key.workspace_id)?
            .catalog()
            .subscription(key.item_id.clone())
            .await
            .map_err(catalog_error)?;
        if r.dry_run
            && !r.archive
            && item.subscription.config.execution_node_id != self.store.node_id
        {
            return Err(Error::Invalid(
                "discovery preview requires the publishing node",
            ));
        }
        self.store
            .observe_subscription(&key.workspace_id, &item, scheduler::now_ms())
            .await?;
        self.store
            .put_backfill(&key, r, scheduler::now_ms())
            .await?;
        self.wake_subscription_scheduler();
        entry(
            &key.workspace_id,
            item,
            Some(runtime_wire(
                &state_in(&self.store.connection, &key).await?,
            )?),
        )
    }

    pub async fn seed_subscription_runtime(
        &self,
        r: SeedSubscriptionRuntimeRequest,
    ) -> Result<SubscriptionEntry> {
        let key = r
            .key
            .as_option()
            .ok_or(Error::Invalid("subscription key required"))?
            .clone();
        validate_key(&key)?;
        let _gate = self.store.subscription_gate.lock().await;
        let item = self
            .store
            .library(&key.workspace_id)?
            .catalog()
            .subscription(key.item_id.clone())
            .await
            .map_err(catalog_error)?;
        if item.subscription.config.enabled {
            return Err(Error::Conflict);
        }
        self.store
            .observe_subscription(&key.workspace_id, &item, scheduler::now_ms())
            .await?;
        self.store.seed_subscription(&key, r).await?;
        entry(
            &key.workspace_id,
            item,
            Some(runtime_wire(
                &state_in(&self.store.connection, &key).await?,
            )?),
        )
    }

    pub async fn list_subscription_runs(
        &self,
        r: SubscriptionHistoryRequest,
    ) -> Result<SubscriptionHistory> {
        let key = r
            .key
            .as_option()
            .ok_or(Error::Invalid("subscription key required"))?;
        self.store
            .subscription_history(key, &r.after, r.limit, r.newest_first)
            .await
    }
}
