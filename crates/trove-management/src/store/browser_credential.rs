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
            let credential = credential_state_in(&tx, &self.node_id, account_id).await?;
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
    pub(crate) async fn refresh_browser_credential(
        &self,
        request: &RefreshBrowserCredentialRequest,
        declaration: &ValidatedDeclaration,
        refresh: &CredentialRefresh,
    ) -> Result<CredentialStatus> {
        uuid(&request.account_id)?;
        validate::node_id(&request.expected_node_id)?;
        let provider = declaration.provider();
        refresh.validate(trove_browser_contract::unix_ms()?)?;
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
            browser_account(account)?;
            let current =
                credential::Entity::find_by_id((self.node_id.clone(), request.account_id.clone()))
                    .one(&tx)
                    .await?;
            let revision = current.as_ref().map_or(0, |row| row.revision);
            if current.is_some() && revision < 1 {
                return Err(Error::Schema);
            }
            if revision as u64 != request.expected_credential_revision {
                return Err(Error::Conflict);
            }
            let revision = revision.checked_add(1).ok_or(Error::Capacity)?;
            // Validation and expiry are repeated after acquiring the original metadata lock.
            // The caller retains the matching registration mutex through this CAS and commit.
            let previous = current.as_ref().and_then(|row| row.payload.as_deref());
            if let Some(previous) = previous {
                json_context(previous)?;
            }
            let payload =
                declaration.apply_context(previous, refresh, trove_browser_contract::unix_ms()?)?;
            json_context(&payload)?;
            credential::Entity::insert(credential::ActiveModel {
                node_id: Set(self.node_id.clone()),
                account_id: Set(request.account_id.clone()),
                revision: Set(revision),
                payload: Set(Some(payload)),
            })
            .on_conflict(
                OnConflict::columns([credential::Column::NodeId, credential::Column::AccountId])
                    .update_columns([credential::Column::Revision, credential::Column::Payload])
                    .to_owned(),
            )
            .exec_without_returning(&tx)
            .await?;
            Ok(CredentialStatus {
                present: true,
                revision: revision as u64,
                ..Default::default()
            })
        }
        .await;
        finish(tx, result).await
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
