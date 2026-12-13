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
        let plugin = plugins
            .current
            .get(&account.provider)
            .ok_or(Error::Conflict)?;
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
        let plugin = plugins
            .current
            .get(&account.provider)
            .ok_or(Error::NotFound)?;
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
        let _work = self.admit_work()?;
        if self.stop.is_cancelled() {
            return Err(Error::Closed);
        }
        let refresh =
            CredentialRefresh::parse(&request.refresh_json, trove_browser_contract::unix_ms()?)?;
        let plugins = self.plugins.lock().await;
        if self.stop.is_cancelled() {
            return Err(Error::Closed);
        }
        let plugin = plugins
            .current
            .get(&refresh.provider)
            .ok_or(Error::NotFound)?;
        let declaration = plugin.browser_credentials.as_ref().ok_or(Error::Invalid(
            "plugin has no browser credential declaration",
        ))?;
        let current = declaration.rule_ref(&plugin.handle.manifest().artifact)?;
        if current != refresh.rule_ref {
            return Err(Error::Conflict);
        }
        // Registration -> metadata is the only nested order. Remove/replacement must
        // wait through validation, credential CAS, and the transaction's actual commit.
        let status = self
            .store
            .refresh_browser_credential_with_wake(&request, declaration, &refresh, false)
            .await?;
        drop(plugins);
        if status.present {
            self.on_credentials_updated(&request.account_id).await?;
        }
        Ok(status)
    }

    pub async fn put_credential(
        &self,
        account_id: &str,
        expected_revision: u64,
        bytes: Vec<u8>,
        command_id: &str,
    ) -> Result<CredentialStatus> {
        let _work = self.admit_work()?;
        let status = self
            .store
            .put_credential_without_inventory_wake(account_id, expected_revision, bytes, command_id)
            .await?;
        if status.present {
            self.on_credentials_updated(account_id).await?;
        }
        Ok(status)
    }

    pub async fn resolve_credential(
        &self,
        account_id: &str,
        expected_revision: u64,
        bytes: Vec<u8>,
        command_id: &str,
    ) -> Result<CredentialStatus> {
        let _work = self.admit_work()?;
        let status = self
            .store
            .resolve_credential_without_inventory_wake(
                account_id,
                expected_revision,
                bytes,
                command_id,
            )
            .await?;
        if status.present {
            self.on_credentials_updated(account_id).await?;
        }
        Ok(status)
    }

    pub async fn restore_credential(
        &self,
        account_id: &str,
        expected_revision: u64,
        bytes: Vec<u8>,
        command_id: &str,
    ) -> Result<CredentialStatus> {
        let _work = self.admit_work()?;
        let status = self
            .store
            .restore_credential_without_inventory_wake(
                account_id,
                expected_revision,
                bytes,
                command_id,
            )
            .await?;
        if status.present {
            self.on_credentials_updated(account_id).await?;
        }
        Ok(status)
    }

    async fn on_credentials_updated(&self, account_id: &str) -> Result<()> {
        if self.stop.is_cancelled() {
            return Ok(());
        }
        // If `whoami` detects an identity mismatch on an already-bound account, fail closed
        // and block execution without waking inventory or subscription schedulers!
        self.try_auto_bind_whoami(account_id).await?;
        if let Err(error) = self.store.wake_account_inventory(account_id).await {
            let _ = Failure::record(error, "credential_wake_account_inventory");
        }
        self.wake_subscription_scheduler();
        Ok(())
    }
}
