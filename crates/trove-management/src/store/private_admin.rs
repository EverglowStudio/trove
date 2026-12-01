//! Explicit local control-plane operations. No transport callbacks enter here.
use super::*;
use crate::account_private::{
    AcceptBinding, AccountPrivateBinding, BindingReceipt, GrantReceipt, GrantRequest, IssuerAck,
    identity, key,
};

impl ManagementStore {
    /// Trusted local Rust entry point. RPC callers require the local-admin router.
    pub async fn issue_private_grant(&self, request: GrantRequest) -> Result<GrantReceipt> {
        uuid(&request.account_id)?;
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let metadata = self.private_metadata_in(&tx, &request.account_id).await?;
            let grant = private_issue_grant_in(
                &tx,
                &PrivateGrantRequest {
                    scope: metadata.key.scope,
                    binding: metadata.binding,
                    peer_id: request.peer_id,
                    resources: vec![crate::account_private::CREDENTIAL_RESOURCE.into()],
                },
            )
            .await?;
            Ok((
                GrantReceipt {
                    grant_id: grant.grant_id,
                    token: grant.token,
                    audience: grant.audience,
                    revision: grant.revision,
                },
                true,
            ))
        }
        .await;
        self.finish_private(tx, result).await
    }

    /// Admits an explicitly shared Account and pins a real Library Pair locally.
    /// New Accounts start Bootstrapping; incoming sync never invokes this method.
    pub async fn accept_private_binding(&self, input: AcceptBinding) -> Result<BindingReceipt> {
        input.account.validate()?;
        uuid(&input.binding_id)?;
        if input.grant.audience != input.expected_remote_node {
            return Err(PrivateError::BindingMismatch.into());
        }
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let account = input.account.account();
            let scope = key(&account.id).scope;
            let binding = identity(&account);
            let account_revision = self.admit_account_in(&tx, input.account, account).await?;
            let revision = private_pair_put_in(
                &tx,
                &PrivatePairBinding {
                    binding_id: input.binding_id.clone(),
                    pair_space: input.pair_space,
                    pairing_id: input.pairing_id,
                    scope,
                    binding,
                    expected_remote_node: input.expected_remote_node,
                    authorization: PrivateAuthorization {
                        grant_id: input.grant.grant_id,
                        token: input.grant.token,
                    },
                    resources: vec![crate::account_private::CREDENTIAL_RESOURCE.into()],
                    enabled: input.enabled,
                    revision: input.expected_binding_revision,
                },
            )
            .await?;
            Ok((
                BindingReceipt {
                    binding_id: input.binding_id,
                    binding_revision: revision,
                    account_revision,
                },
                true,
            ))
        }
        .await;
        self.finish_private(tx, result).await
    }

    /// The local Account admission and its private replication relation commit together.
    pub(super) async fn admit_account_in(
        &self,
        tx: &DatabaseTransaction,
        input: AccountPrivateBinding,
        account: Account,
    ) -> Result<u64> {
        let receipt = self
            .mutate_in(
                tx,
                Mutation {
                    command_id: input.command_id,
                    expected_revision: input.expected_account_revision,
                    record: Some(Record {
                        value: Some(record::Value::Account(account.into())),
                        ..Default::default()
                    })
                    .into(),
                    ..Default::default()
                },
                ScopeInitialization::Bootstrap,
            )
            .await?;
        Ok(receipt.record.as_option().ok_or(Error::Schema)?.revision)
    }

    /// Read a single member's committed acknowledgement on the issuing Owner.
    pub async fn private_ack_status(&self, request: GrantRequest) -> Result<IssuerAck> {
        uuid(&request.account_id)?;
        uuid(
            request
                .peer_id
                .strip_prefix("owner-")
                .ok_or(Error::Invalid("private pull peer Owner"))?,
        )?;
        let tx = self.begin().await?;
        let result = async {
            let metadata = self.private_metadata_in(&tx, &request.account_id).await?;
            let progress = private_progress_in(&tx, &metadata.key)
                .await?
                .into_iter()
                .find(|row| row.peer_id == request.peer_id)
                .ok_or(Error::NotFound)?;
            Ok(IssuerAck {
                owner: self.node_id.clone(),
                progress,
            })
        }
        .await;
        finish(tx, result).await
    }

    pub async fn revoke_private_grant(&self, grant_id: &str) -> Result<()> {
        uuid(grant_id)?;
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            private_revoke_grant_in(&tx, grant_id).await?;
            Ok(((), true))
        }
        .await;
        self.finish_private(tx, result).await
    }
}
