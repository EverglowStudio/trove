//! Save user-supplied browser session material without asserting upstream identity.
use super::*;
use trove_browser_contract::{CredentialRefresh, rules::ValidatedDeclaration};

impl ManagementStore {
    /// Observe the selected Account and this node's credential status together.
    /// This snapshot creates no grant; refresh rechecks both revisions.
    pub(crate) async fn prepare_browser_credential(
        &self,
        account_id: &str,
    ) -> Result<BrowserCredentialBinding> {
        uuid(account_id)?;
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let record = read(&tx, "account", account_id).await?;
            let account_revision = record.revision;
            let account = browser_account(record)?;
            let metadata = self.private_metadata_in(&tx, account_id).await?;
            if !matches!(metadata.phase, PrivatePhase::Missing | PrivatePhase::Ready) {
                crate::account_private::require_ready(metadata.phase)?;
            }
            let credential = self.credential_state_in(&tx, account_id).await?;
            Ok(BrowserCredentialBinding {
                account: Some(account).into(),
                account_revision,
                credential: Some(credential).into(),
                node_id: self.node_id.clone(),
                ..Default::default()
            })
        }
        .await;
        finish(tx, result).await
    }

    /// Refresh only authentication fields for the explicitly selected Account.
    /// Account, node and both revisions are checked under the original lock.
    #[cfg(test)]
    pub(crate) async fn refresh_browser_credential(
        &self,
        request: &RefreshBrowserCredentialRequest,
        declaration: &ValidatedDeclaration,
        refresh: &CredentialRefresh,
    ) -> Result<CredentialStatus> {
        self.refresh_browser_credential_with_wake(request, declaration, refresh, true)
            .await
    }

    pub(crate) async fn refresh_browser_credential_with_wake(
        &self,
        request: &RefreshBrowserCredentialRequest,
        declaration: &ValidatedDeclaration,
        refresh: &CredentialRefresh,
        wake_inventory: bool,
    ) -> Result<CredentialStatus> {
        uuid(&request.account_id)?;
        validate::node_id(&request.expected_node_id)?;
        let provider = declaration.provider();
        refresh.validate(trove_browser_contract::unix_ms()?)?;
        let now = self.now_ms();
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            if request.expected_node_id != self.node_id {
                return Err(Error::Conflict);
            }
            let account = read(&tx, "account", &request.account_id).await?;
            if account.revision != request.expected_account_revision {
                return Err(Error::Conflict);
            }
            if account.value.as_ref().is_some_and(|value| {
                matches!(
                    value, record::Value::Account(account) if account.provider != provider
                )
            }) {
                return Err(Error::Conflict);
            }
            let account = browser_account(account)?;
            let current =
                private_read_in(&tx, &crate::account_private::key(&request.account_id)).await?;
            if current.state.binding != crate::account_private::identity(&account) {
                return Err(PrivateError::BindingMismatch.into());
            }
            if current.revision != request.expected_credential_revision {
                return Err(Error::Conflict);
            }
            if !matches!(current.phase, PrivatePhase::Missing | PrivatePhase::Ready) {
                crate::account_private::require_ready(current.phase)?;
            }
            // Validation and expiry are repeated after acquiring the original metadata lock.
            // The caller retains the matching registration mutex through this CAS and commit.
            let previous = current.ready_payload();
            if let Some(previous) = previous {
                json_context(previous)?;
            }
            let payload =
                declaration.apply_context(previous, refresh, trove_browser_contract::unix_ms()?)?;
            credential_context(&payload)?;
            let receipt = private_write_in(
                &tx,
                &PrivateWrite {
                    key: crate::account_private::key(&request.account_id),
                    command_id: refresh.request_id.clone(),
                    expected_revision: request.expected_credential_revision,
                    intent: PrivateIntent::Put(payload),
                },
            )
            .await?;
            let mut woke = false;
            if wake_inventory && receipt.changed && receipt.phase == PrivatePhase::Ready {
                woke = self
                    .wake_account_inventory_rules_in(&tx, &request.account_id, now)
                    .await?;
            }
            Ok((
                (
                    self.credential_state_in(&tx, &request.account_id).await?,
                    woke,
                ),
                receipt.changed,
            ))
        }
        .await;
        let (status, woke) = self.finish_private(tx, result).await?;
        if woke {
            self.inventory_wake.notify_one();
        }
        Ok(status)
    }
}

fn browser_account(record: Record) -> Result<Account> {
    let Some(record::Value::Account(account)) = record.value else {
        return Err(Error::Schema);
    };
    if !account.enabled {
        return Err(Error::Disabled);
    }
    Ok(*account)
}
