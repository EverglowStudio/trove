use super::*;
use trove_integration_protocol as wire;

pub(crate) struct SessionSnapshot {
    pub credentials: CredentialSnapshot,
    pub remote_id: String,
}

impl ManagementStore {
    /// The same metadata lock protects Account, Source and credential reads.
    /// No session table or synthetic operation is created.
    pub(crate) async fn session_snapshot(
        &self,
        request: &wire::SessionRequest,
    ) -> Result<SessionSnapshot> {
        crate::session::inspect_request(request)?;
        let binding = &request.execution.binding;
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            if binding.node_id != self.node_id {
                return Err(Error::Conflict);
            }
            let source = read(&tx, "source", &binding.source.id.to_string()).await?;
            let account = read(&tx, "account", &binding.account.id.to_string()).await?;
            if source.revision != binding.source.revision
                || account.revision != binding.account.revision
            {
                return Err(Error::Conflict);
            }
            let (Some(record::Value::Source(source)), Some(record::Value::Account(account))) =
                (source.value, account.value)
            else {
                return Err(Error::Schema);
            };
            if !source.enabled || !account.enabled {
                return Err(Error::Disabled);
            }
            if source.execution_node_id != self.node_id
                || source.workspace_id != binding.workspace_id
                || source.provider != binding.provider.provider_id
                || account.provider != binding.provider.provider_id
                || source.remote_id.as_bytes() != request.execution.source.bytes
            {
                return Err(Error::Conflict);
            }
            let credentials = self
                .credential_snapshot_in(
                    &tx,
                    &binding.account.id.to_string(),
                    &binding.provider.provider_id,
                )
                .await?;
            if credentials.account_revision != binding.account.revision
                || credentials.credential_revision != binding.credential_revision
            {
                return Err(Error::Conflict);
            }
            Ok(SessionSnapshot {
                credentials,
                remote_id: account.remote_id.clone(),
            })
        }
        .await;
        finish(tx, result).await
    }
}
