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

    /// Admits an explicitly shared Account and pins a real Library Pair or host-verified fixed
    /// mount route locally. New Accounts start Bootstrapping; incoming sync never invokes this.
    pub async fn accept_private_binding(&self, input: AcceptBinding) -> Result<BindingReceipt> {
        input.account.validate()?;
        uuid(&input.binding_id)?;
        if input.grant.audience != input.expected_remote_node {
            return Err(PrivateError::BindingMismatch.into());
        }
        let trusted_fixed_route = self.lookup_fixed_route(&input.pair_space, &input.pairing_id);
        if let Some(trusted) = trusted_fixed_route.as_ref() {
            if input.expected_remote_node != trusted.expected_remote_node {
                return Err(PrivateError::BindingMismatch.into());
            }
            if input.enabled {
                let owner = self
                    .owner
                    .as_ref()
                    .and_then(std::sync::Weak::upgrade)
                    .ok_or(PrivateError::PermissionDenied)?;
                if !owner.has_route_pairing(&trusted.pair_space, &trusted.pairing_id) {
                    return Err(PrivateError::PermissionDenied.into());
                }
            }
        }
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let account = input.account.account();
            let scope = key(&account.id).scope;
            let binding = identity(&account);
            let account_revision = self.admit_account_in(&tx, input.account, account).await?;
            let pair_binding = PrivatePairBinding {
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
            };
            let revision = if let Some(trusted) = trusted_fixed_route.as_ref() {
                private_pair_put_trusted_route_in(&tx, &pair_binding, trusted).await?
            } else {
                private_pair_put_in(&tx, &pair_binding).await?
            };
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

#[cfg(test)]
mod fixed_route_tests {
    use super::*;
    use weft_core::service::Owner;
    use weft_storage::{Store, items::ItemSpaceKey};

    fn uid() -> String {
        ::uuid::Uuid::now_v7().to_string()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn accept_private_binding_supports_host_verified_fixed_route_without_weft_pairing() {
        let dir = tempfile::tempdir().unwrap();
        let url = format!("sqlite:{}", dir.path().join("fixed-route.db").display());
        Store::migrate(&url).await.unwrap();

        let pair_space = ItemSpaceKey {
            app_id: "trove".into(),
            workspace_id: "fixed-mount".into(),
        };
        let pairing_id = "fixed-mount-read".to_owned();
        let remote_node = format!("owner-{}", uid());

        // 0. Open ManagementStore WITHOUT an attached Owner -> must fail closed with
        //    PermissionDenied even when a fixed route is attached.
        let unattached_platform = Store::open(&url).await.unwrap();
        let unattached_store = ManagementStore::open(&unattached_platform).await.unwrap();
        unattached_store.attach_fixed_route(TrustedFixedRoute {
            pair_space: pair_space.clone(),
            pairing_id: pairing_id.clone(),
            expected_remote_node: remote_node.clone(),
        });

        // 1. Open Owner WITHOUT reserving the route pairing -> must fail closed with PermissionDenied
        //    even if a fixed route is attached.
        let unreserved_owner = Owner::open(&url).await.unwrap();
        let platform = Store::open(&url).await.unwrap();
        let mut store = ManagementStore::open(&platform).await.unwrap();
        store.attach_owner(&unreserved_owner);

        let account_id = uid();
        let make_accept = |expected_remote: String, enabled: bool| AcceptBinding {
            account: AccountPrivateBinding {
                command_id: uid(),
                account_id: account_id.clone(),
                provider: "fixture-provider".into(),
                remote_id: "remote-acct-1".into(),
                label: "Fixed Route Account".into(),
                enabled: true,
                expected_account_revision: 0,
            },
            binding_id: uid(),
            pair_space: pair_space.clone(),
            pairing_id: pairing_id.clone(),
            expected_remote_node: expected_remote.clone(),
            grant: GrantReceipt {
                grant_id: uid(),
                token: "grant-token-fixed-route-0123456789abcdef".into(),
                audience: expected_remote,
                revision: 1,
            },
            expected_binding_revision: 0,
            enabled,
        };

        // Attached fixed route with no Owner -> PermissionDenied (fail closed).
        let err = unattached_store
            .accept_private_binding(make_accept(remote_node.clone(), true))
            .await
            .unwrap_err();
        assert_eq!(err.code(), connectrpc::ErrorCode::PermissionDenied);
        drop(unattached_store);
        drop(unattached_platform);

        // Unregistered fixed route without weft_pairing -> NotFound.
        let err = store
            .accept_private_binding(make_accept(remote_node.clone(), true))
            .await
            .unwrap_err();
        assert_eq!(err.code(), connectrpc::ErrorCode::NotFound);

        // Attach fixed route, but Owner didn't reserve it -> PermissionDenied.
        store.attach_fixed_route(TrustedFixedRoute {
            pair_space: pair_space.clone(),
            pairing_id: pairing_id.clone(),
            expected_remote_node: remote_node.clone(),
        });
        let err = store
            .accept_private_binding(make_accept(remote_node.clone(), true))
            .await
            .unwrap_err();
        assert_eq!(err.code(), connectrpc::ErrorCode::PermissionDenied);

        // Wrong expected_remote_node -> BindingMismatch (Aborted).
        let wrong_node = format!("owner-{}", uid());
        let err = store
            .accept_private_binding(make_accept(wrong_node, true))
            .await
            .unwrap_err();
        assert_eq!(err.code(), connectrpc::ErrorCode::Aborted);

        drop(store);
        drop(platform);
        unreserved_owner.close().await.unwrap();

        // 2. Open Owner WITH reserved fixed route pairing (0 rows in weft_pairing!) -> succeeds!
        let route_cfg = weft_core::peer::RouteConfig {
            scope: weft_core::peer::PeerScope {
                app_id: pair_space.app_id.clone(),
                workspace_id: pair_space.workspace_id.clone(),
            },
            target_node_id: remote_node.clone(),
            lan_pairing_id: pairing_id.clone(),
            cloud: None,
            cached_lan_origins: Vec::new(),
        };
        let routed_owner = Owner::open_existing_with_route(&url, Some(&route_cfg))
            .await
            .unwrap();
        assert!(routed_owner.has_route_pairing(&pair_space, &pairing_id));
        let platform = Store::open(&url).await.unwrap();
        let mut store = ManagementStore::open(&platform).await.unwrap();
        store.attach_owner(&routed_owner);
        store.attach_fixed_route(TrustedFixedRoute::from_route_config(&route_cfg).unwrap());

        let receipt = store
            .accept_private_binding(make_accept(remote_node, true))
            .await
            .unwrap();
        assert_eq!(receipt.account_revision, 1);
        assert_eq!(receipt.binding_revision, 1);

        // Account is committed in Bootstrapping phase while weft_pairing remains empty.
        assert!(platform.pairing_restore().await.unwrap().is_empty());
        let status = store.credential_state(&account_id).await.unwrap();
        assert_eq!(status.phase, CredentialPhase::Bootstrapping);

        drop(store);
        drop(platform);
        routed_owner.close().await.unwrap();
    }
}
