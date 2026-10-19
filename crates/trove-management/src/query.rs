//! Read-only account Resolve and account-free page metadata Action contracts.
use crate::{Error, Failure, Result, api, store};
use trove_browser_contract::metadata::{PageMetadata, PageMetadataRequest, TitleSource};
use uuid::Uuid;

#[derive(Clone)]
pub struct PageMetadataQuery {
    pub command_id: Uuid,
    pub provider_id: String,
    pub expected_artifact: String,
    pub url: String,
    pub route: api::RouteChoice,
}

/// Validated page metadata after the original SDK call and route have drained.
/// These are actual execution/route identities, not account credential versions.
#[derive(Clone, Debug, PartialEq)]
pub struct PageMetadataReceipt {
    pub command_id: Uuid,
    pub provider_id: String,
    pub artifact: String,
    pub node_id: String,
    pub route_node_id: String,
    pub metadata: PageMetadata,
}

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
        validate_route(&self.route)
    }
}

fn validate_route(route: &api::RouteChoice) -> Result<()> {
    if !route.__buffa_unknown_fields.is_empty() {
        return Err(Error::Invalid("unknown query route fields"));
    }
    match route.selection.as_ref() {
        Some(api::route_choice::Selection::Direct(true)) => Ok(()),
        Some(api::route_choice::Selection::Node(id) | api::route_choice::Selection::Pool(id)) => {
            store::text(id, 128)
        }
        _ => Err(Error::Invalid("explicit network route required")),
    }
}

impl PageMetadataQuery {
    pub(crate) fn validate(&self) -> Result<()> {
        if self.command_id.is_nil() {
            return Err(Error::Invalid("page metadata query identity"));
        }
        store::text(&self.provider_id, 128)?;
        store::text(&self.expected_artifact, 256)?;
        PageMetadataRequest {
            url: self.url.clone(),
        }
        .validate()
        .map_err(page_metadata_error)?;
        validate_route(&self.route)
    }
}

pub(crate) fn page_metadata_command_id(value: api::PageMetadataQueryId) -> Result<Uuid> {
    if !value.__buffa_unknown_fields.is_empty() {
        return Err(Error::Invalid("unknown page metadata query fields"));
    }
    store::uuid(&value.command_id)?;
    Uuid::parse_str(&value.command_id).map_err(|_| Error::Invalid("page metadata command ID"))
}

impl TryFrom<api::PageMetadataQuery> for PageMetadataQuery {
    type Error = Error;

    fn try_from(value: api::PageMetadataQuery) -> Result<Self> {
        if !value.__buffa_unknown_fields.is_empty() {
            return Err(Error::Invalid("unknown page metadata query fields"));
        }
        let input = Self {
            command_id: page_metadata_command_id(api::PageMetadataQueryId {
                command_id: value.command_id,
                ..Default::default()
            })?,
            provider_id: value.provider_id,
            expected_artifact: value.expected_artifact,
            url: value.url,
            route: value
                .route
                .into_option()
                .ok_or(Error::Invalid("page metadata query route"))?,
        };
        input.validate()?;
        Ok(input)
    }
}

pub(crate) fn decode_page_metadata(bytes: &[u8]) -> Result<PageMetadata> {
    PageMetadata::parse(bytes).map_err(page_metadata_error)
}

pub(crate) fn page_metadata_error(error: trove_browser_contract::Error) -> Error {
    match error {
        trove_browser_contract::Error::Capacity => Error::Capacity,
        _ => Error::Invalid("page metadata contract"),
    }
}

impl From<PageMetadataReceipt> for api::PageMetadataReceipt {
    fn from(value: PageMetadataReceipt) -> Self {
        Self {
            command_id: value.command_id.to_string(),
            provider_id: value.provider_id,
            artifact: value.artifact,
            node_id: value.node_id,
            route_node_id: value.route_node_id,
            metadata: Some(api::PageMetadata {
                url: value.metadata.url,
                title: value.metadata.title,
                title_source: match value.metadata.title_source {
                    TitleSource::OpenGraph => "open_graph",
                    TitleSource::Document => "document",
                }
                .into(),
                source_key: value.metadata.source_key,
                ..Default::default()
            })
            .into(),
            ..Default::default()
        }
    }
}

/// Keep the provider's typed HTTP failure intact on this read-only RPC. The
/// original Failure still owns and records any separate cleanup failure.
pub(crate) fn page_metadata_connect_error(failure: Failure) -> connectrpc::ConnectError {
    let mut cause = &failure.cause;
    while let Error::Cleanup { cause: primary, .. } = cause {
        cause = primary;
    }
    if let Error::Plugin(error) = cause {
        let mut error = error;
        while let weft_plugin_host::Error::CallCleanup { cause: primary, .. }
        | weft_plugin_host::Error::CallObservation { cause: primary, .. } = error
        {
            error = primary;
        }
        if let weft_plugin_host::Error::Rpc(error) | weft_plugin_host::Error::RemoteTimeout(error) =
            error
        {
            return error.as_ref().clone();
        }
    }
    failure.connect_error()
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn page_http_error_keeps_typed_details_while_completion_retains_cleanup() {
        let mut primary = connectrpc::ConnectError::permission_denied("HTTP 403");
        primary.details.push(connectrpc::ErrorDetail {
            type_url: "trove.page.HttpFailure".into(),
            value: None,
            debug: Some(serde_json::json!({"status": 403})),
        });
        let failure = Failure {
            id: "metadata-error".into(),
            cause: Error::Cleanup {
                cause: Arc::new(Error::Plugin(weft_plugin_host::Error::CallCleanup {
                    cause: Arc::new(weft_plugin_host::Error::Rpc(Arc::new(primary.clone()))),
                    cleanup: Arc::new(weft_plugin_host::Error::Timeout),
                })),
                cleanup: Arc::new(Error::Closed),
            },
        };
        assert_eq!(
            serde_json::to_value(page_metadata_connect_error(failure.clone())).unwrap(),
            serde_json::to_value(primary).unwrap()
        );
        let Error::Cleanup { cause, cleanup } = &failure.cause else {
            panic!("route cleanup must remain in the original completion");
        };
        assert!(matches!(cleanup.as_ref(), Error::Closed));
        assert!(matches!(
            cause.as_ref(),
            Error::Plugin(weft_plugin_host::Error::CallCleanup { .. })
        ));
        let invalid = Failure {
            id: "invalid-metadata".into(),
            cause: Error::Invalid("page metadata contract"),
        };
        let public = page_metadata_connect_error(invalid);
        assert_eq!(public.code, connectrpc::ErrorCode::InvalidArgument);
        assert!(public.message.unwrap().contains("invalid-metadata"));
    }
}
