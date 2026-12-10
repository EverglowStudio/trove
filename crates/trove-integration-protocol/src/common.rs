use crate::{InventoryCollection, MetadataLookupAuthMode, MetadataLookupKeyKind};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub const ACTION: &str = "trove.integration.v1";
pub const VERSION: u32 = 1;
pub const MAX_PAYLOAD_BYTES: usize = 512 * 1024;
pub const MAX_STATE_BYTES: usize = 64 * 1024;
pub const MAX_MATERIAL_BYTES: usize = 32 * 1024;
pub const MAX_PAGE_ROWS: usize = 128;
pub const MAX_KEY_BYTES: usize = 4096;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Digest(pub [u8; 32]);

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Format {
    pub name: String,
    pub version: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderIdentity {
    pub provider_id: String,
    pub artifact: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RecordRef {
    pub id: Uuid,
    pub revision: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TypedRef {
    pub format: Format,
    pub key: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RemoteAccount {
    pub reference: TypedRef,
    pub revision: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Capability {
    Session,
    ExternalOperation,
    AccountInventory,
    MetadataLookup,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum CapabilitySpec {
    Session {
        version: u32,
        refresh: bool,
        formats: Vec<Format>,
    },
    ExternalOperation {
        version: u32,
        formats: Vec<Format>,
        reference_formats: Vec<Format>,
    },
    AccountInventory {
        version: u32,
        formats: Vec<Format>,
        collections: Vec<InventoryCollection>,
        cancellation: bool,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        whoami: bool,
    },
    MetadataLookup {
        version: u32,
        formats: Vec<Format>,
        key_kinds: Vec<MetadataLookupKeyKind>,
        max_batch_size: u32,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        url_patterns: Vec<String>,
        auth_mode: MetadataLookupAuthMode,
        rule_version: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Descriptor {
    pub version: u32,
    pub provider: ProviderIdentity,
    pub identity_format: Format,
    pub account_format: Format,
    pub capabilities: Vec<CapabilitySpec>,
}

/// Immutable execution inputs. Credential bytes travel only in Action.context.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FrozenBinding {
    pub workspace_id: String,
    pub node_id: String,
    pub provider: ProviderIdentity,
    pub source: RecordRef,
    pub account: RecordRef,
    pub remote_account: Option<RemoteAccount>,
    pub credential_revision: u64,
    // The v1 binding digest includes both fields as explicit nulls for a one-time Source.
    pub subscription: Option<RecordRef>,
    pub association: Option<RecordRef>,
    pub selection_digest: Digest,
    pub identity_format: Format,
    pub capability: Capability,
    pub capability_version: u32,
    pub state_format: Format,
}

impl FrozenBinding {
    pub fn is_one_time_source(&self) -> bool {
        self.subscription.is_none() && self.association.is_none()
    }
}

/// Route-scoped execution binding for anonymous operations that must still traverse
/// an explicit host-selected network route without attaching account credentials.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AnonymousBinding {
    pub workspace_id: String,
    pub route_digest: Digest,
    pub capability_version: u32,
}

/// Execution binding selecting either an authenticated account binding or a
/// route-only anonymous binding.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    content = "value",
    rename_all = "snake_case",
    deny_unknown_fields
)]
#[allow(
    clippy::large_enum_variant,
    reason = "Bounded wire DTOs retain direct public payload types"
)]
pub enum ExecutionBinding {
    Account(FrozenBinding),
    Anonymous(AnonymousBinding),
}

/// A checked, scoped state fragment; Debug deliberately omits its bytes.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StatePart {
    pub format: Format,
    pub scope: Digest,
    pub length: u32,
    pub digest: Digest,
    #[serde(with = "crate::codec::base64_bytes")]
    pub bytes: Vec<u8>,
}

/// Provider-owned request, confirmation or result material, limited to 32 KiB.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Material {
    pub format: Format,
    pub scope: Digest,
    pub length: u32,
    pub digest: Digest,
    #[serde(with = "crate::codec::base64_bytes")]
    pub bytes: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Execution {
    pub binding: FrozenBinding,
    pub source: StatePart,
    pub selection: StatePart,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DescribeRequest {
    pub expected: ProviderIdentity,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionMode {
    Inspect,
    Refresh,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionRequest {
    pub execution: Execution,
    pub mode: SessionMode,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CredentialRenewal {
    pub expected_revision: u64,
    pub credentials: StatePart,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
#[allow(
    clippy::large_enum_variant,
    reason = "Bounded wire DTOs retain direct public payload types"
)]
pub enum SessionObservation {
    Authenticated {
        remote_account: TypedRef,
        facts: StatePart,
        renewal: Option<CredentialRenewal>,
    },
    Unauthenticated {
        reason: SessionRejection,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionRejection {
    MissingCredentials,
    Expired,
    Rejected,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionResponse {
    pub binding_digest: Digest,
    pub mode: SessionMode,
    pub observation: SessionObservation,
}
