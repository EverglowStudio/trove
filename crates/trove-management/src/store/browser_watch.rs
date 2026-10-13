//! One bounded local configuration table, under the original Management fence.
use super::*;
use crate::browser_watch::{BrowserWatchBinding, BrowserWatchBindingRecord, MAX_BINDINGS};
use entities::browser_watch as watch;

impl ManagementStore {
    /// Trusted local configuration, not an Account mutation or credential write.
    /// The runtime wrapper separately checks the currently registered collection.
    pub async fn put_browser_watch_binding(
        &self,
        binding: BrowserWatchBinding,
        expected_revision: u64,
    ) -> Result<BrowserWatchBindingRecord> {
        binding.validate()?;
        if expected_revision >= i64::MAX as u64 {
            return Err(Error::Capacity);
        }
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let existing = bindings_in(&tx).await?;
            let old = existing
                .iter()
                .find(|record| record.binding.binding_id == binding.binding_id);
            if old.map_or(0, |record| record.revision) != expected_revision {
                return Err(Error::Conflict);
            }
            account_in(&tx, &binding.account_id).await?;
            // Keep one configuration per Account and one extension per profile,
            // including disabled entries that may later be enabled.
            if existing.iter().any(|record| {
                record.binding.binding_id != binding.binding_id
                    && record.binding.browser_id == binding.browser_id
                    && (record.binding.account_id == binding.account_id
                        || record.binding.extension_origin != binding.extension_origin)
            }) {
                return Err(Error::Conflict);
            }
            if let Some(old) = old
                && old.binding == binding
            {
                return Ok((old.clone(), false));
            }
            if old.is_none() && existing.len() == MAX_BINDINGS {
                return Err(Error::Capacity);
            }
            let revision = expected_revision + 1;
            watch::Entity::insert(watch::ActiveModel {
                binding_id: Set(binding.binding_id.clone()),
                account_id: Set(binding.account_id.clone()),
                browser_id: Set(binding.browser_id.clone()),
                tab_id: Set(binding.tab_id as i64),
                page_url: Set(binding.page_url.clone()),
                extension_origin: Set(binding.extension_origin.clone()),
                enabled: Set(binding.enabled),
                revision: Set(revision as i64),
            })
            .on_conflict(
                OnConflict::column(watch::Column::BindingId)
                    .update_columns([
                        watch::Column::AccountId,
                        watch::Column::BrowserId,
                        watch::Column::TabId,
                        watch::Column::PageUrl,
                        watch::Column::ExtensionOrigin,
                        watch::Column::Enabled,
                        watch::Column::Revision,
                    ])
                    .to_owned(),
            )
            .exec_without_returning(&tx)
            .await?;
            Ok((BrowserWatchBindingRecord { binding, revision }, true))
        }
        .await;
        self.finish_private(tx, result).await
    }

    /// Complete deterministic snapshot. Disabled entries count toward the cap.
    /// An incomplete or corrupt ninth row is rejected rather than truncated.
    pub async fn list_browser_watch_bindings(&self) -> Result<Vec<BrowserWatchBindingRecord>> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            bindings_in(&tx).await
        }
        .await;
        finish(tx, result).await
    }
}

async fn account_in(db: &impl ConnectionTrait, account_id: &str) -> Result<()> {
    let record = read(db, "account", account_id).await?;
    let Some(record::Value::Account(account)) = record.value else {
        return Err(Error::Schema);
    };
    text(&account.provider, 128)?;
    let private = private_metadata_in(db, &crate::account_private::key(account_id)).await?;
    if private.binding != crate::account_private::identity(&account) {
        return Err(PrivateError::BindingMismatch.into());
    }
    Ok(())
}

async fn bindings_in(db: &impl ConnectionTrait) -> Result<Vec<BrowserWatchBindingRecord>> {
    let rows = watch::Entity::find()
        .order_by_asc(watch::Column::BindingId)
        .limit((MAX_BINDINGS + 1) as u64)
        .all(db)
        .await?;
    if rows.len() > MAX_BINDINGS {
        return Err(Error::Schema);
    }
    let mut bindings = Vec::with_capacity(rows.len());
    let mut accounts = std::collections::BTreeSet::new();
    let mut origins = std::collections::BTreeMap::new();
    for row in rows {
        if row.revision <= 0 || row.tab_id < 0 {
            return Err(Error::Schema);
        }
        let binding = BrowserWatchBinding {
            binding_id: row.binding_id,
            account_id: row.account_id,
            browser_id: row.browser_id,
            tab_id: row.tab_id as u64,
            page_url: row.page_url,
            extension_origin: row.extension_origin,
            enabled: row.enabled,
        };
        binding.validate()?;
        account_in(db, &binding.account_id).await?;
        if !accounts.insert((binding.browser_id.clone(), binding.account_id.clone())) {
            return Err(Error::Schema);
        }
        if origins
            .insert(binding.browser_id.clone(), binding.extension_origin.clone())
            .is_some_and(|origin| origin != binding.extension_origin)
        {
            return Err(Error::Schema);
        }
        bindings.push(BrowserWatchBindingRecord {
            binding,
            revision: row.revision as u64,
        });
    }
    Ok(bindings)
}

pub(super) async fn check(db: &impl ConnectionTrait) -> Result<()> {
    bindings_in(db).await.map(|_| ())
}

#[cfg(test)]
mod tests;
