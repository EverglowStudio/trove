//! Read-only provider Resolve bound to an existing account's local credentials.
use crate::{Error, Result, api, store};
use uuid::Uuid;

#[derive(Clone)]
pub struct ResolveAccount {
    pub command_id: Uuid,
    pub account_id: Uuid,
    pub provider_id: String,
    pub expected_artifact: String,
    pub target: String,
    pub route: api::RouteChoice,
}

/// Provider metadata only, after the original call and route have drained.
#[derive(Clone, Debug, PartialEq)]
pub struct AccountQueryReceipt {
    pub command_id: Uuid,
    pub account_revision: u64,
    pub credential_revision: u64,
    pub provider_id: String,
    pub artifact: String,
    pub target: weft_plugin_sdk::Target,
}

impl ResolveAccount {
    pub(crate) fn validate(&self) -> Result<()> {
        if self.command_id.is_nil() || self.account_id.is_nil() {
            return Err(Error::Invalid("account query identity"));
        }
        store::text(&self.provider_id, 128)?;
        store::text(&self.expected_artifact, 256)?;
        store::text(&self.target, 4096)?;
        match self.route.selection.as_ref() {
            Some(api::route_choice::Selection::Direct(true)) => Ok(()),
            Some(
                api::route_choice::Selection::Node(id) | api::route_choice::Selection::Pool(id),
            ) => store::text(id, 128),
            _ => Err(Error::Invalid("explicit network route required")),
        }
    }
}

pub(crate) fn command_id(value: api::AccountQueryId) -> Result<Uuid> {
    store::uuid(&value.command_id)?;
    Uuid::parse_str(&value.command_id).map_err(|_| Error::Invalid("account query command ID"))
}

impl TryFrom<api::AccountResolve> for ResolveAccount {
    type Error = Error;
    fn try_from(value: api::AccountResolve) -> Result<Self> {
        if !value.__buffa_unknown_fields.is_empty() {
            return Err(Error::Invalid("unknown account query fields"));
        }
        store::uuid(&value.account_id)?;
        let input = Self {
            command_id: command_id(api::AccountQueryId {
                command_id: value.command_id,
                ..Default::default()
            })?,
            account_id: Uuid::parse_str(&value.account_id)
                .map_err(|_| Error::Invalid("account query account ID"))?,
            provider_id: value.provider_id,
            expected_artifact: value.expected_artifact,
            target: value.target,
            route: value
                .route
                .into_option()
                .ok_or(Error::Invalid("account query route"))?,
        };
        input.validate()?;
        Ok(input)
    }
}

impl From<AccountQueryReceipt> for api::AccountQueryReceipt {
    fn from(value: AccountQueryReceipt) -> Self {
        Self {
            command_id: value.command_id.to_string(),
            account_revision: value.account_revision,
            credential_revision: value.credential_revision,
            provider_id: value.provider_id,
            artifact: value.artifact,
            target: Some(value.target.into()).into(),
            ..Default::default()
        }
    }
}
