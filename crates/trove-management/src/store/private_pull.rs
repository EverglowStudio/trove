use super::*;
use crate::account_private::{
    AcceptPull, AppliedCredential, BindingReceipt, PullKey, PullReceipt, identity, key,
};
use std::{
    collections::BTreeMap,
    sync::{Mutex, OnceLock, Weak},
};
use weft_core::{ErrorCode, client::Client, peer::PeerScope, transport::Transport};

#[derive(Default)]
pub(super) struct Receiver {
    workspace: OnceLock<String>,
    sources: Mutex<BTreeMap<String, Client>>,
}

impl ManagementStore {
    /// Set from the local host's actual PeerService workspace at assembly.
    pub fn bind_private_pull_workspace(&self, workspace: &str) -> Result<()> {
        PeerScope {
            app_id: crate::account_private::APP_ID.into(),
            workspace_id: workspace.into(),
        }
        .validate()
        .map_err(|_| Error::Invalid("private pull workspace"))?;
        self.pull_receiver
            .workspace
            .set(workspace.into())
            .map_err(|_| Error::Conflict)
    }

    /// Borrow a product HTTPS transport independently authorized for this receiver.
    /// UDS requests cannot install a connection, supply a Library token or choose a URL.
    pub fn attach_private_pull_source(&self, source_node: &str, source: &Client) -> Result<()> {
        uuid(
            source_node
                .strip_prefix("owner-")
                .ok_or(Error::Invalid("private pull source Owner"))?,
        )?;
        if source_node == self.node_id {
            return Err(PrivateError::BindingMismatch.into());
        }
        let Some((Transport::Http(_), config)) = source.connection() else {
            return Err(Error::Invalid(
                "private pull requires an authorized HTTPS source",
            ));
        };
        if config.base_uri().scheme_str() != Some("https")
            || !config.default_headers().contains_key("authorization")
            || [
                "x-weft-remote",
                "x-weft-pair",
                weft_account_private::CAPABILITY_HEADER,
            ]
            .iter()
            .any(|key| config.default_headers().contains_key(*key))
        {
            return Err(Error::Invalid(
                "private pull requires an authorized HTTPS source",
            ));
        }
        let mut sources = self
            .pull_receiver
            .sources
            .lock()
            .expect("private source registry");
        if sources.contains_key(source_node) {
            return Err(Error::Conflict);
        }
        if sources.len() == 2 {
            return Err(Error::Capacity);
        }
        sources.insert(source_node.into(), source.clone());
        Ok(())
    }

    fn check_pull_destination(&self, node: &str, workspace: &str) -> Result<()> {
        let actual_workspace = self
            .pull_receiver
            .workspace
            .get()
            .ok_or(Error::PrivatePull(ErrorCode::FailedPrecondition))?;
        if node != self.node_id || workspace != actual_workspace {
            return Err(PrivateError::PermissionDenied.into());
        }
        Ok(())
    }

    pub async fn accept_private_pull(&self, input: AcceptPull) -> Result<BindingReceipt> {
        self.check_pull_destination(&input.destination_node, &input.destination_workspace)?;
        input.account.validate()?;
        uuid(&input.binding_id)?;
        uuid(
            input
                .source_node
                .strip_prefix("owner-")
                .ok_or(Error::Invalid("private pull source Owner"))?,
        )?;
        let account = input.account.account();
        let resources = vec![crate::account_private::CREDENTIAL_RESOURCE.to_owned()];
        let binding = PrivatePullBinding {
            binding_id: input.binding_id.clone(),
            destination_node: input.destination_node,
            source_node: input.source_node,
            source_space: weft_storage::items::ItemSpaceKey {
                app_id: crate::account_private::APP_ID.into(),
                workspace_id: input.source_workspace,
            },
            scope: key(&account.id).scope,
            binding: identity(&account),
            resources: resources.clone(),
        };
        let issue = input.issuance;
        let grant = PrivatePullGrant {
            request: PrivateGrantRequest {
                scope: key(&issue.request.account_id).scope,
                binding: AccountBinding {
                    provider: issue.provider,
                    remote_id: issue.remote_id,
                },
                peer_id: issue.request.peer_id,
                resources,
            },
            issued: IssuedPrivateGrant {
                grant_id: issue.receipt.grant_id,
                token: issue.receipt.token,
                audience: issue.receipt.audience,
                revision: issue.receipt.revision,
            },
        };
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let account_revision = self.admit_account_in(&tx, input.account, account).await?;
            let binding_revision =
                private_pull_accept_in(&tx, &binding, &grant, input.expected_binding_revision)
                    .await?;
            Ok((
                BindingReceipt {
                    binding_id: input.binding_id,
                    binding_revision,
                    account_revision,
                },
                true,
            ))
        }
        .await;
        self.finish_private(tx, result).await
    }

    fn check_pull_key(&self, key: &PullKey) -> Result<()> {
        self.check_pull_destination(&key.destination_node, &key.destination_workspace)?;
        uuid(&key.binding_id)?;
        if key.expected_revision == 0 || key.expected_revision > i64::MAX as u64 {
            return Err(Error::Invalid("private pull revision"));
        }
        Ok(())
    }

    pub async fn revoke_private_pull(&self, key: PullKey) -> Result<u64> {
        self.check_pull_key(&key)?;
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            Ok((
                private_pull_revoke_in(&tx, &key.binding_id, key.expected_revision).await?,
                true,
            ))
        }
        .await;
        self.finish_private(tx, result).await
    }

    pub async fn sync_private_pull(&self, key: PullKey) -> Result<PullReceipt> {
        self.check_pull_key(&key)?;
        let tx = self.begin().await?;
        let result = private_pull_binding_in(&tx, &key.binding_id, key.expected_revision)
            .await
            .map_err(Error::from);
        let binding = finish(tx, result).await?;
        let source = self
            .pull_receiver
            .sources
            .lock()
            .expect("private source registry")
            .get(&binding.source_node)
            .cloned()
            .ok_or(Error::PrivatePull(ErrorCode::FailedPrecondition))?;
        let owner = self
            .owner
            .as_ref()
            .and_then(Weak::upgrade)
            .ok_or(Error::Closed)?;
        let result = private_pull_once(&owner, &source, &key.binding_id, key.expected_revision)
            .await
            .map_err(|e| Error::PrivatePull(e.code))?;
        let confirmed = result
            .acknowledgements
            .iter()
            .filter(|ack| **ack == AckOutcome::Confirmed)
            .count() as u32;
        let applied = match result.applied.as_slice() {
            [] => None,
            [ack] if ack.key.resource == crate::account_private::CREDENTIAL_RESOURCE => {
                Some(AppliedCredential {
                    epoch: ack.cursor.epoch.clone(),
                    position: ack.cursor.position,
                    digest: ack.digest.clone(),
                })
            }
            _ => return Err(Error::PrivatePull(ErrorCode::DataLoss)),
        };
        Ok(PullReceipt {
            confirmed,
            has_more: result.has_more,
            through: result.through,
            applied,
        })
    }
}
