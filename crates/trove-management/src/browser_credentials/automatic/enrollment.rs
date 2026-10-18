//! First watches use an already selected profile and public tab metadata only.
//! Discovery never reads credentials or chooses between accounts/profiles/pages.

use std::{collections::BTreeSet, time::Duration};

use trove_browser_contract::{rules::CollectionRule, unix_ms};
use trove_browser_helper::native;

use super::{Result, Worker};
use crate::{Error, browser_credentials::dto, browser_watch::BrowserWatchBinding};

const INTERVAL: Duration = Duration::from_secs(30);
const DISCOVERY_MS: u64 = 5_000;

impl Worker {
    pub(super) async fn enroll(&mut self) -> Result<()> {
        let snapshot = match self.management.store.browser_enrollment_snapshot().await {
            Ok(snapshot) => snapshot,
            // An incomplete account set cannot establish uniqueness. Existing
            // explicit watches remain usable at the original configuration cap.
            Err(Error::Capacity) => {
                self.enrollment_due = None;
                return Ok(());
            }
            Err(error) => return Err(error.into()),
        };
        let registered: BTreeSet<_> = self
            .management
            .plugins()
            .await
            .plugins
            .into_iter()
            .map(|plugin| plugin.plugin_id)
            .collect();
        let candidates: Vec<_> = snapshot
            .candidates()
            .into_iter()
            .filter(|account| registered.contains(&account.provider))
            .collect();
        if candidates.is_empty() || self.stop.is_cancelled() {
            self.enrollment_due = None;
            return Ok(());
        }
        let now = tokio::time::Instant::now();
        if self.enrollment_due.is_some_and(|due| due > now) {
            return Ok(());
        }
        self.enrollment_due = Some(now + INTERVAL);
        let account = candidates
            .iter()
            .find(|account| {
                self.enrollment_after
                    .as_ref()
                    .is_none_or(|after| account.id > *after)
            })
            .unwrap_or(&candidates[0]);
        self.enrollment_after = Some(account.id.clone());
        let prepared = match self
            .management
            .prepare_browser_credential(&account.id)
            .await
        {
            Ok(prepared) => prepared,
            Err(
                Error::NotFound
                | Error::Disabled
                | Error::Invalid(_)
                | Error::CredentialUnavailable(_),
            ) => return Ok(()),
            Err(error) => return Err(error.into()),
        };
        let rule = dto::rule_contract(prepared.rule.into_option().ok_or(Error::Schema)?);
        let collection: CollectionRule =
            serde_json::from_slice(&prepared.collection_json).map_err(|_| Error::Schema)?;
        let (browser_id, extension_origin) = snapshot.profile().ok_or(Error::Conflict)?;
        let browser = native::Client::new(native::Config {
            directory: self.directory.clone(),
            extension_origin: extension_origin.into(),
        })?;
        let expires = unix_ms()
            .map_err(Error::from)?
            .checked_add(DISCOVERY_MS)
            .ok_or(Error::Schema)?;
        let tabs = match browser
            .credential_tabs(browser_id, rule.clone(), collection, expires, &self.stop)
            .await
        {
            Ok(tabs) => tabs,
            Err(error) => {
                // A page/permission/old frontend failure is local to enrollment.
                // No existing listener or account write is retried or discarded.
                tracing::debug!(target: "trove::management", code = %error,
                    "browser watch enrollment unavailable");
                return Ok(());
            }
        };
        if tabs.len() != 1 || self.stop.is_cancelled() {
            return Ok(());
        }
        let tab = &tabs[0];
        let binding = BrowserWatchBinding {
            binding_id: uuid::Uuid::new_v4().to_string(),
            account_id: account.id.clone(),
            browser_id: browser_id.into(),
            tab_id: tab.tab_id,
            page_url: tab.page_url.clone(),
            extension_origin: extension_origin.into(),
            enabled: true,
        };
        match self
            .management
            .enroll_browser_watch(&snapshot, binding, &rule)
            .await
        {
            Ok(_)
            | Err(
                Error::Conflict
                | Error::Capacity
                | Error::NotFound
                | Error::Disabled
                | Error::CredentialUnavailable(_),
            ) => Ok(()),
            Err(error) => Err(error.into()),
        }
    }
}
