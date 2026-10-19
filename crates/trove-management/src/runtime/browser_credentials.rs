//! Browser rules share the original plugin registration and credential transaction.
use super::*;
use crate::browser_credentials::dto;
use crate::browser_watch::{BrowserWatchBinding, BrowserWatchBindingRecord, EnrollmentSnapshot};
use trove_browser_contract::CredentialRefresh;

impl Management {
    pub(crate) async fn enroll_browser_watch(
        &self,
        snapshot: &EnrollmentSnapshot,
        binding: BrowserWatchBinding,
        rule: &trove_browser_contract::rules::RuleRef,
    ) -> Result<BrowserWatchBindingRecord> {
        binding.validate()?;
        if !snapshot.admits(&binding) || self.stop.is_cancelled() {
            return Err(Error::Conflict);
        }
        let account = snapshot
            .candidates()
            .into_iter()
            .chain(snapshot.rebind_candidates())
            .find(|a| a.id == binding.account_id)
            .ok_or(Error::Conflict)?;
        // Registration -> metadata is the same order as credential CAS. Hold
        // the registered declaration through the configuration commit.
        let plugins = self.plugins.lock().await;
        if self.stop.is_cancelled() {
            return Err(Error::Closed);
        }
        let plugin = plugins.get(&account.provider).ok_or(Error::Conflict)?;
        let declaration = plugin.browser_credentials.as_ref().ok_or(Error::Conflict)?;
        if declaration.rule_ref(&plugin.handle.manifest().artifact)? != *rule {
            return Err(Error::Conflict);
        }
        let url = trove_browser_contract::http_url(&binding.page_url)?;
        declaration
            .collection()
            .validate_origin(&url.origin().ascii_serialization())?;
        self.store.enroll_browser_watch(snapshot, binding).await
    }

    pub async fn prepare_browser_credential(
        &self,
        account_id: &str,
    ) -> Result<BrowserCredentialBinding> {
        if self.stop.is_cancelled() {
            return Err(Error::Closed);
        }
        // Finish the Store transaction before acquiring registration: no reverse lock nesting.
        let mut binding = self.store.prepare_browser_credential(account_id).await?;
        let account = binding.account.as_option().ok_or(Error::Schema)?;
        let plugins = self.plugins.lock().await;
        if self.stop.is_cancelled() {
            return Err(Error::Closed);
        }
        let plugin = plugins.get(&account.provider).ok_or(Error::NotFound)?;
        let declaration = plugin.browser_credentials.as_ref().ok_or(Error::Invalid(
            "plugin has no browser credential declaration",
        ))?;
        binding.rule = Some(dto::rule_wire(
            declaration.rule_ref(&plugin.handle.manifest().artifact)?,
        ))
        .into();
        binding.collection_json =
            serde_json::to_vec(declaration.collection()).map_err(|_| Error::Schema)?;
        Ok(binding)
    }

    pub async fn refresh_browser_credential(
        &self,
        request: RefreshBrowserCredentialRequest,
    ) -> Result<CredentialStatus> {
        if self.stop.is_cancelled() {
            return Err(Error::Closed);
        }
        let refresh =
            CredentialRefresh::parse(&request.refresh_json, trove_browser_contract::unix_ms()?)?;
        let plugins = self.plugins.lock().await;
        if self.stop.is_cancelled() {
            return Err(Error::Closed);
        }
        let plugin = plugins.get(&refresh.provider).ok_or(Error::NotFound)?;
        let declaration = plugin.browser_credentials.as_ref().ok_or(Error::Invalid(
            "plugin has no browser credential declaration",
        ))?;
        let current = declaration.rule_ref(&plugin.handle.manifest().artifact)?;
        if current != refresh.rule_ref {
            return Err(Error::Conflict);
        }
        // Registration -> metadata is the only nested order. Remove/replacement must
        // wait through validation, credential CAS, and the transaction's actual commit.
        self.store
            .refresh_browser_credential(&request, declaration, &refresh)
            .await
    }
}
