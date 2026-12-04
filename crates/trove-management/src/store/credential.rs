//! Credentials have one authority: the same-database Weft private projection.
use super::*;
use crate::account_private::{identity, key, require_ready, status};

impl ManagementStore {
    pub async fn put_credential(
        &self,
        account_id: &str,
        expected_revision: u64,
        bytes: Vec<u8>,
        command_id: &str,
    ) -> Result<CredentialStatus> {
        self.write_credential(
            account_id,
            expected_revision,
            PrivateIntent::Put(bytes),
            command_id,
        )
        .await
    }

    pub async fn resolve_credential(
        &self,
        account_id: &str,
        expected_revision: u64,
        bytes: Vec<u8>,
        command_id: &str,
    ) -> Result<CredentialStatus> {
        self.write_credential(
            account_id,
            expected_revision,
            PrivateIntent::Resolve(bytes),
            command_id,
        )
        .await
    }

    pub async fn restore_credential(
        &self,
        account_id: &str,
        expected_revision: u64,
        bytes: Vec<u8>,
        command_id: &str,
    ) -> Result<CredentialStatus> {
        self.write_credential(
            account_id,
            expected_revision,
            PrivateIntent::Restore(bytes),
            command_id,
        )
        .await
    }

    pub async fn delete_credential(
        &self,
        account_id: &str,
        expected_revision: u64,
        command_id: &str,
    ) -> Result<CredentialStatus> {
        self.write_credential(
            account_id,
            expected_revision,
            PrivateIntent::Delete,
            command_id,
        )
        .await
    }

    async fn write_credential(
        &self,
        account_id: &str,
        expected_revision: u64,
        intent: PrivateIntent,
        command_id: &str,
    ) -> Result<CredentialStatus> {
        uuid(account_id)?;
        uuid(command_id)?;
        if let PrivateIntent::Put(bytes)
        | PrivateIntent::Resolve(bytes)
        | PrivateIntent::Restore(bytes) = &intent
        {
            credential_context(bytes)?;
        }
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            self.private_metadata_in(&tx, account_id).await?;
            let receipt = private_write_in(
                &tx,
                &PrivateWrite {
                    key: key(account_id),
                    command_id: command_id.into(),
                    expected_revision,
                    intent,
                },
            )
            .await?;
            let mut result = self.credential_state_in(&tx, account_id).await?;
            // The command's original receipt survives later edits. Sync status
            // always describes the currently committed projection.
            result.revision = receipt.revision;
            result.phase = match receipt.phase {
                PrivatePhase::Missing => CredentialPhase::Missing,
                PrivatePhase::Ready => CredentialPhase::Ready,
                PrivatePhase::Conflict => CredentialPhase::Conflict,
                PrivatePhase::Deleted => CredentialPhase::Deleted,
                PrivatePhase::Bootstrapping => CredentialPhase::Bootstrapping,
            }
            .into();
            result.present = receipt.phase == PrivatePhase::Ready;
            Ok((result, receipt.changed))
        }
        .await;
        self.finish_private(tx, result).await
    }

    pub async fn credential_state(&self, account_id: &str) -> Result<CredentialStatus> {
        uuid(account_id)?;
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            self.credential_state_in(&tx, account_id).await
        }
        .await;
        finish(tx, result).await
    }

    pub(crate) async fn private_metadata_in(
        &self,
        tx: &DatabaseTransaction,
        account_id: &str,
    ) -> Result<PrivateMetadata> {
        let account = read(tx, "account", account_id).await?;
        let Some(record::Value::Account(account)) = account.value else {
            return Err(Error::Schema);
        };
        let metadata = private_metadata_in(tx, &key(account_id)).await?;
        if metadata.binding != identity(&account) {
            return Err(PrivateError::BindingMismatch.into());
        }
        Ok(metadata)
    }

    pub(super) async fn credential_state_in(
        &self,
        tx: &DatabaseTransaction,
        account_id: &str,
    ) -> Result<CredentialStatus> {
        let metadata = self.private_metadata_in(tx, account_id).await?;
        let progress = private_progress_in(tx, &key(account_id)).await?;
        Ok(status(&metadata, &progress))
    }

    /// Caller retains the original metadata lock through revision admission.
    pub(crate) async fn credential_snapshot_in(
        &self,
        tx: &DatabaseTransaction,
        account_id: &str,
        provider: &str,
    ) -> Result<CredentialSnapshot> {
        let (account_revision, view) = self.credential_view_in(tx, account_id, provider).await?;
        Ok(CredentialSnapshot {
            account_revision,
            credential_revision: view.revision,
            payload: credential_payload(&view)?,
        })
    }

    async fn credential_view_in(
        &self,
        tx: &DatabaseTransaction,
        account_id: &str,
        provider: &str,
    ) -> Result<(u64, LocalPrivateView)> {
        uuid(account_id)?;
        let record = read(tx, "account", account_id).await?;
        let account_revision = record.revision;
        let Some(record::Value::Account(account)) = record.value else {
            return Err(Error::Schema);
        };
        if account.provider != provider {
            return Err(Error::Conflict);
        }
        if !account.enabled {
            return Err(Error::Disabled);
        }
        let view = private_read_in(tx, &key(account_id)).await?;
        if view.state.binding != identity(&account) {
            return Err(PrivateError::BindingMismatch.into());
        }
        Ok((account_revision, view))
    }

    /// Bind a local subscription's revision to the exact private view used by its attempt.
    /// Missing/deleted/conflicting views also have a revision, captured before checking readiness.
    pub(crate) async fn attempt_credentials(
        &self,
        account: &str,
        provider: &str,
        local_subscription_command: Option<&str>,
        observed: &std::sync::OnceLock<u64>,
    ) -> Result<Vec<u8>> {
        use entities::subscription_runtime as runtime;
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let (_, view) = self.credential_view_in(&tx, account, provider).await?;
            if let Some(command) = local_subscription_command {
                let revision = i64::try_from(view.revision).map_err(|_| Error::Schema)?;
                let updated = runtime::Entity::update_many()
                    .col_expr(
                        runtime::Column::PausedCredentialRevision,
                        Expr::val(revision),
                    )
                    .filter(runtime::Column::ActiveCommandId.eq(command))
                    .exec(&tx)
                    .await?;
                if updated.rows_affected != 1 {
                    return Err(Error::Conflict);
                }
            }
            Ok(view)
        }
        .await;
        let view = finish(tx, result).await?;
        observed.set(view.revision).map_err(|_| Error::Conflict)?;
        credential_payload(&view)
    }

    #[cfg(test)]
    pub(crate) async fn credentials(&self, account_id: &str, provider: &str) -> Result<Vec<u8>> {
        Ok(self
            .credential_snapshot(account_id, provider)
            .await?
            .payload)
    }

    pub(crate) async fn credential_snapshot(
        &self,
        account_id: &str,
        provider: &str,
    ) -> Result<CredentialSnapshot> {
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            self.credential_snapshot_in(&tx, account_id, provider).await
        }
        .await;
        finish(tx, result).await
    }
}

fn credential_payload(view: &LocalPrivateView) -> Result<Vec<u8>> {
    require_ready(view.phase)?;
    let payload = view.ready_payload().ok_or(Error::Schema)?;
    credential_context(payload)?;
    Ok(payload.to_vec())
}
