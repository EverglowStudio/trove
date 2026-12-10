//! Shared projections between Management RPC messages and the Integration protocol.
use crate::{Error, Result, api as a, store};
use trove_integration_protocol as p;
use uuid::Uuid;

pub(crate) fn id(value: &str) -> Result<Uuid> {
    store::uuid(value)?;
    Uuid::parse_str(value).map_err(|_| Error::Invalid("UUID"))
}

impl From<p::Format> for a::IntegrationFormat {
    fn from(v: p::Format) -> Self {
        Self {
            name: v.name,
            version: v.version,
            ..Default::default()
        }
    }
}
impl From<a::IntegrationFormat> for p::Format {
    fn from(v: a::IntegrationFormat) -> Self {
        Self {
            name: v.name,
            version: v.version,
        }
    }
}
impl From<p::ProviderIdentity> for a::IntegrationProvider {
    fn from(v: p::ProviderIdentity) -> Self {
        Self {
            provider_id: v.provider_id,
            artifact: v.artifact,
            ..Default::default()
        }
    }
}
impl From<a::IntegrationProvider> for p::ProviderIdentity {
    fn from(v: a::IntegrationProvider) -> Self {
        Self {
            provider_id: v.provider_id,
            artifact: v.artifact,
        }
    }
}

impl TryFrom<a::IntegrationDigest> for p::Digest {
    type Error = Error;
    fn try_from(v: a::IntegrationDigest) -> Result<Self> {
        Ok(Self(
            v.value
                .try_into()
                .map_err(|_| Error::Invalid("digest requires 32 bytes"))?,
        ))
    }
}
impl From<p::Digest> for a::IntegrationDigest {
    fn from(v: p::Digest) -> Self {
        Self {
            value: v.0.to_vec(),
            ..Default::default()
        }
    }
}
impl TryFrom<a::IntegrationRecordRef> for p::RecordRef {
    type Error = Error;
    fn try_from(v: a::IntegrationRecordRef) -> Result<Self> {
        if v.revision == 0 {
            return Err(Error::Invalid("record revision"));
        }
        Ok(Self {
            id: id(&v.id)?,
            revision: v.revision,
        })
    }
}
impl From<p::RecordRef> for a::IntegrationRecordRef {
    fn from(v: p::RecordRef) -> Self {
        Self {
            id: v.id.to_string(),
            revision: v.revision,
            ..Default::default()
        }
    }
}
impl TryFrom<a::IntegrationReference> for p::TypedRef {
    type Error = Error;
    fn try_from(v: a::IntegrationReference) -> Result<Self> {
        Ok(Self {
            format: v
                .format
                .into_option()
                .ok_or(Error::Invalid("reference format"))?
                .into(),
            key: v.key,
        })
    }
}
impl From<p::TypedRef> for a::IntegrationReference {
    fn from(v: p::TypedRef) -> Self {
        Self {
            format: Some(v.format.into()).into(),
            key: v.key,
            ..Default::default()
        }
    }
}
impl TryFrom<a::IntegrationRemoteAccount> for p::RemoteAccount {
    type Error = Error;
    fn try_from(v: a::IntegrationRemoteAccount) -> Result<Self> {
        Ok(Self {
            reference: v
                .reference
                .into_option()
                .ok_or(Error::Invalid("account reference"))?
                .try_into()?,
            revision: v.revision,
        })
    }
}
impl From<p::RemoteAccount> for a::IntegrationRemoteAccount {
    fn from(v: p::RemoteAccount) -> Self {
        Self {
            reference: Some(v.reference.into()).into(),
            revision: v.revision,
            ..Default::default()
        }
    }
}
impl TryFrom<a::IntegrationStatePart> for p::StatePart {
    type Error = Error;
    fn try_from(v: a::IntegrationStatePart) -> Result<Self> {
        let value = Self {
            format: v
                .format
                .into_option()
                .ok_or(Error::Invalid("state format"))?
                .into(),
            scope: v
                .scope
                .into_option()
                .ok_or(Error::Invalid("state scope"))?
                .try_into()?,
            length: v.length,
            digest: v
                .digest
                .into_option()
                .ok_or(Error::Invalid("state digest"))?
                .try_into()?,
            bytes: v.value,
        };
        value.validate(value.scope)?;
        Ok(value)
    }
}
impl From<p::StatePart> for a::IntegrationStatePart {
    fn from(v: p::StatePart) -> Self {
        Self {
            format: Some(v.format.into()).into(),
            scope: Some(v.scope.into()).into(),
            length: v.length,
            digest: Some(v.digest.into()).into(),
            value: v.bytes,
            ..Default::default()
        }
    }
}
impl TryFrom<a::IntegrationMaterial> for p::Material {
    type Error = Error;
    fn try_from(v: a::IntegrationMaterial) -> Result<Self> {
        let value = Self {
            format: v
                .format
                .into_option()
                .ok_or(Error::Invalid("state format"))?
                .into(),
            scope: v
                .scope
                .into_option()
                .ok_or(Error::Invalid("state scope"))?
                .try_into()?,
            length: v.length,
            digest: v
                .digest
                .into_option()
                .ok_or(Error::Invalid("state digest"))?
                .try_into()?,
            bytes: v.value,
        };
        value.validate(value.scope)?;
        Ok(value)
    }
}
impl From<p::Material> for a::IntegrationMaterial {
    fn from(v: p::Material) -> Self {
        Self {
            format: Some(v.format.into()).into(),
            scope: Some(v.scope.into()).into(),
            length: v.length,
            digest: Some(v.digest.into()).into(),
            value: v.bytes,
            ..Default::default()
        }
    }
}
impl TryFrom<a::IntegrationBinding> for p::FrozenBinding {
    type Error = Error;
    fn try_from(v: a::IntegrationBinding) -> Result<Self> {
        Ok(Self {
            workspace_id: v.workspace_id,
            node_id: v.node_id,
            provider: v
                .provider
                .into_option()
                .ok_or(Error::Invalid("provider"))?
                .into(),
            source: v
                .source
                .into_option()
                .ok_or(Error::Invalid("source"))?
                .try_into()?,
            account: v
                .account
                .into_option()
                .ok_or(Error::Invalid("account"))?
                .try_into()?,
            remote_account: v
                .remote_account
                .into_option()
                .map(TryInto::try_into)
                .transpose()?,
            credential_revision: v.credential_revision,
            subscription: v
                .subscription
                .into_option()
                .map(TryInto::try_into)
                .transpose()?,
            association: v
                .association
                .into_option()
                .map(TryInto::try_into)
                .transpose()?,
            selection_digest: v
                .selection_digest
                .into_option()
                .ok_or(Error::Invalid("selection digest"))?
                .try_into()?,
            identity_format: v
                .identity_format
                .into_option()
                .ok_or(Error::Invalid("identity format"))?
                .into(),
            capability: match v.capability.to_i32() {
                1 => p::Capability::Session,
                3 => p::Capability::ExternalOperation,
                4 => p::Capability::AccountInventory,
                5 => p::Capability::MetadataLookup,
                _ => return Err(Error::Invalid("capability")),
            },
            capability_version: v.capability_version,
            state_format: v
                .state_format
                .into_option()
                .ok_or(Error::Invalid("state format"))?
                .into(),
        })
    }
}
impl From<p::FrozenBinding> for a::IntegrationBinding {
    fn from(v: p::FrozenBinding) -> Self {
        Self {
            workspace_id: v.workspace_id,
            node_id: v.node_id,
            provider: Some(v.provider.into()).into(),
            source: Some(v.source.into()).into(),
            account: Some(v.account.into()).into(),
            remote_account: v.remote_account.map(Into::into).into(),
            credential_revision: v.credential_revision,
            subscription: v.subscription.map(Into::into).into(),
            association: v.association.map(Into::into).into(),
            selection_digest: Some(v.selection_digest.into()).into(),
            identity_format: Some(v.identity_format.into()).into(),
            capability: (match v.capability {
                p::Capability::Session => 1,
                p::Capability::ExternalOperation => 3,
                p::Capability::AccountInventory => 4,
                p::Capability::MetadataLookup => 5,
            })
            .into(),
            capability_version: v.capability_version,
            state_format: Some(v.state_format.into()).into(),
            ..Default::default()
        }
    }
}
impl TryFrom<a::IntegrationExecution> for p::Execution {
    type Error = Error;
    fn try_from(v: a::IntegrationExecution) -> Result<Self> {
        let value = Self {
            binding: v
                .binding
                .into_option()
                .ok_or(Error::Invalid("binding"))?
                .try_into()?,
            source: v
                .source
                .into_option()
                .ok_or(Error::Invalid("source"))?
                .try_into()?,
            selection: v
                .selection
                .into_option()
                .ok_or(Error::Invalid("selection"))?
                .try_into()?,
        };
        let scope = p::binding_digest(&value.binding)?;
        value.source.validate(scope)?;
        value.selection.validate(scope)?;
        if value.binding.selection_digest != value.selection.digest {
            return Err(Error::Conflict);
        }
        Ok(value)
    }
}
impl From<p::Execution> for a::IntegrationExecution {
    fn from(v: p::Execution) -> Self {
        Self {
            binding: Some(v.binding.into()).into(),
            source: Some(v.source.into()).into(),
            selection: Some(v.selection.into()).into(),
            ..Default::default()
        }
    }
}
impl From<weft_plugin_sdk::Target> for a::IntegrationTarget {
    fn from(v: weft_plugin_sdk::Target) -> Self {
        Self {
            id: v.id,
            display_name: v.display_name,
            version: v.version,
            directory: v.directory,
            size: v.size,
            metadata: v.metadata,
            public_metadata: v.public_metadata,
            ..Default::default()
        }
    }
}
impl From<a::IntegrationTarget> for weft_plugin_sdk::Target {
    fn from(v: a::IntegrationTarget) -> Self {
        Self {
            id: v.id,
            display_name: v.display_name,
            version: v.version,
            directory: v.directory,
            size: v.size,
            metadata: v.metadata,
            public_metadata: v.public_metadata,
            ..Default::default()
        }
    }
}
