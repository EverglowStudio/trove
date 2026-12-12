//! Read access issued by the account owner for one inventory collection.
use super::{MAX_COMMAND_BYTES, Observations, collection_id, reconcile::list_inventory_in};
use crate::{
    Error, Failure, ManagementStore, Result,
    account_private::{APP_ID, identity},
    api::{
        AccountInventoryReader, AccountInventoryReaderClient, AccountInventoryReaderExt,
        InventoryReadPage, PrivateAccountOutput,
    },
    store::finish,
};
use connectrpc::{ConnectError, Limits, RequestContext, Response, ServiceRequest, ServiceResult};
use hyper::header::HeaderValue;
use serde::{Deserialize, Serialize};
use std::{fmt, sync::Arc};
use uuid::Uuid;
use weft_account_private::{
    CAPABILITY_HEADER, PrivateError, PrivateIntent, PrivateKey, PrivatePhase, PrivateWrite,
    ScopeInitialization, private_ensure_scope_in, private_read_in, private_write_in,
};
use weft_core::{client::Client, items::ItemSpaceKey, transport::Transport};

const PATH: &str = "/trove.management.v1.AccountInventoryReader/List";

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReadCredential {
    pub authority: String,
    pub account_id: Uuid,
    pub collection: String,
    pub token: String,
}

impl fmt::Debug for ReadCredential {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ReadCredential")
            .field("authority", &self.authority)
            .field("account_id", &self.account_id)
            .field("collection", &self.collection)
            .finish_non_exhaustive()
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Verifier {
    digest: String,
}

fn key(account_id: Uuid, collection: &str) -> Result<PrivateKey> {
    collection_id(collection)?;
    if account_id.is_nil() {
        return Err(Error::Invalid("account identity"));
    }
    Ok(PrivateKey {
        scope: weft_account_private::AccountPrivateScope {
            space: ItemSpaceKey {
                app_id: APP_ID.into(),
                workspace_id: "inventory-readers".into(),
            },
            account_id: account_id.to_string(),
        },
        resource: collection.into(),
    })
}

fn digest(authority: &str, account: Uuid, collection: &str, token: &str) -> blake3::Hash {
    blake3::Hasher::new_derive_key("trove.account-inventory.reader.v1")
        .update(authority.as_bytes())
        .update(&[0])
        .update(account.as_bytes())
        .update(collection.as_bytes())
        .update(&[0])
        .update(token.as_bytes())
        .finalize()
}

fn valid_token(token: &str) -> bool {
    token.len() == 64 && token.bytes().all(|c| c.is_ascii_hexdigit())
}

fn denied() -> Error {
    PrivateError::PermissionDenied.into()
}

impl ManagementStore {
    pub(crate) async fn grant_inventory_read(
        &self,
        command_id: Uuid,
        account_id: Uuid,
        collection: &str,
    ) -> Result<ReadCredential> {
        let key = key(account_id, collection)?;
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let (account, _) = super::store::registered_account(&tx, account_id).await?;
            private_ensure_scope_in(
                &tx,
                &key.scope,
                &identity(&account),
                ScopeInitialization::Original,
            )
            .await?;
            let current = private_read_in(&tx, &key).await?;
            let token = weft_storage::random_secret_hex().map_err(|_| Error::Schema)?;
            let payload = super::encode(&Verifier {
                digest: digest(&self.node_id, account_id, collection, &token)
                    .to_hex()
                    .to_string(),
            })?;
            let intent = match current.phase {
                PrivatePhase::Missing | PrivatePhase::Ready => PrivateIntent::Put(payload),
                PrivatePhase::Deleted => PrivateIntent::Restore(payload),
                PrivatePhase::Conflict | PrivatePhase::Bootstrapping => return Err(Error::Schema),
            };
            private_write_in(
                &tx,
                &PrivateWrite {
                    key,
                    command_id: command_id.to_string(),
                    expected_revision: current.revision,
                    intent,
                },
            )
            .await?;
            Ok(ReadCredential {
                authority: self.node_id.clone(),
                account_id,
                collection: collection.into(),
                token,
            })
        }
        .await;
        finish(tx, result).await
    }

    pub(crate) async fn revoke_inventory_read(
        &self,
        command_id: Uuid,
        account_id: Uuid,
        collection: &str,
    ) -> Result<()> {
        let key = key(account_id, collection)?;
        let tx = self.begin().await?;
        let result = async {
            Self::lock(&tx).await?;
            let current = match private_read_in(&tx, &key).await {
                Ok(current) => current,
                Err(PrivateError::NotFound) => return Ok(()),
                Err(error) => return Err(error.into()),
            };
            if matches!(current.phase, PrivatePhase::Missing | PrivatePhase::Deleted) {
                return Ok(());
            }
            private_write_in(
                &tx,
                &PrivateWrite {
                    key,
                    command_id: command_id.to_string(),
                    expected_revision: current.revision,
                    intent: PrivateIntent::Delete,
                },
            )
            .await?;
            Ok(())
        }
        .await;
        finish(tx, result).await
    }

    pub(super) async fn list_inventory_authenticated(
        &self,
        request: InventoryReadPage,
        token: &str,
    ) -> Result<Observations> {
        if request.authority != self.node_id || !valid_token(token) {
            return Err(denied());
        }
        let account_id = Uuid::parse_str(&request.account_id).map_err(|_| denied())?;
        let key = key(account_id, &request.collection).map_err(|_| denied())?;
        let tx = self.begin().await?;
        let result = async {
            // The account's enabled state, read grant and page are checked together.
            Self::lock(&tx).await?;
            let view = match private_read_in(&tx, &key).await {
                Ok(view) => view,
                Err(PrivateError::NotFound) => return Err(denied()),
                Err(error) => return Err(error.into()),
            };
            let payload = view.ready_payload().ok_or_else(denied)?;
            let verifier: Verifier = super::decode(payload).map_err(|_| Error::Schema)?;
            let expected = blake3::Hash::from_hex(verifier.digest).map_err(|_| Error::Schema)?;
            if expected != digest(&self.node_id, account_id, &request.collection, token) {
                return Err(denied());
            }
            let (account, _) = match super::store::registered_account(&tx, account_id).await {
                Ok(account) => account,
                Err(Error::NotFound | Error::Disabled) => return Err(denied()),
                Err(error) => return Err(error),
            };
            if view.state.binding != identity(&account) {
                return Err(denied());
            }
            list_inventory_in(
                &tx,
                account_id,
                &request.collection,
                request.after.as_deref(),
                request.limit,
            )
            .await
        }
        .await;
        finish(tx, result).await
    }
}

pub struct ReaderRpc(ManagementStore);

impl ReaderRpc {
    /// The NAS account issuer authenticates its TLS transport independently.
    pub fn register(store: ManagementStore, router: connectrpc::Router) -> connectrpc::Router {
        Arc::new(Self(store)).register(router).with_route_limits(
            PATH,
            Limits::default()
                .with_max_request_body_size(4096)
                .with_max_message_size(MAX_COMMAND_BYTES * 2),
        )
    }
}

#[allow(refining_impl_trait)]
impl AccountInventoryReader for ReaderRpc {
    async fn list(
        &self,
        context: RequestContext,
        request: ServiceRequest<'_, InventoryReadPage>,
    ) -> ServiceResult<PrivateAccountOutput> {
        let deny = || ConnectError::permission_denied("inventory read access denied");
        let mut values = context.headers().get_all(CAPABILITY_HEADER).iter();
        let token = values
            .next()
            .and_then(|value| value.to_str().ok())
            .ok_or_else(deny)?;
        if values.next().is_some()
            || context.header("x-weft-remote").is_some()
            || context.header("x-weft-pair").is_some()
        {
            return Err(deny());
        }
        let failure = |error| Failure::record(error, "inventory_reader").connect_error();
        let page = self
            .0
            .list_inventory_authenticated(request.to_owned_message(), token)
            .await
            .map_err(|error| match error {
                Error::Private(PrivateError::PermissionDenied) => deny(),
                error => failure(error),
            })?;
        Ok(Response::new(PrivateAccountOutput {
            private_json: super::encode(&page).map_err(failure)?,
            ..Default::default()
        }))
    }
}

pub async fn list_remote(
    client: &Client,
    credential: ReadCredential,
    after: Option<String>,
    limit: u32,
) -> std::result::Result<Observations, ConnectError> {
    let (transport, config) = client.connection().ok_or_else(|| {
        ConnectError::failed_precondition("inventory reader requires the NAS TLS endpoint")
    })?;
    if !matches!(transport, Transport::Http(_)) || config.base_uri().scheme_str() != Some("https") {
        return Err(ConnectError::failed_precondition(
            "inventory reader requires the NAS TLS endpoint",
        ));
    }
    let mut header = HeaderValue::from_str(&credential.token)
        .map_err(|_| ConnectError::invalid_argument("invalid inventory read credential"))?;
    header.set_sensitive(true);
    let config = config
        .with_default_header(CAPABILITY_HEADER, header)
        .with_default_max_message_size(MAX_COMMAND_BYTES * 2)
        .with_default_element_memory_limit(MAX_COMMAND_BYTES * 2);
    client
        .run(async move {
            let response = AccountInventoryReaderClient::new(transport, config)
                .list(InventoryReadPage {
                    authority: credential.authority,
                    account_id: credential.account_id.to_string(),
                    collection: credential.collection,
                    after,
                    limit,
                    ..Default::default()
                })
                .await?
                .into_owned();
            super::decode(&response.private_json)
                .map_err(|_| ConnectError::internal("invalid inventory reader response"))
        })
        .await
}
