//! Versioned Trove integration data over the existing Weft Action transport.
//! No storage, network, scheduler, durable actor or provider-specific policy.

mod codec;
mod common;
mod external;
mod inventory;
mod metadata;
mod validate;

pub use codec::*;
pub use common::*;
pub use external::*;
pub use inventory::*;
pub use metadata::*;
pub use validate::*;

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(
    tag = "method",
    content = "value",
    rename_all = "snake_case",
    deny_unknown_fields
)]
#[allow(
    clippy::large_enum_variant,
    reason = "One bounded wire envelope, with stable direct method DTOs"
)]
pub enum Request {
    Describe(DescribeRequest),
    Session(SessionRequest),
    Quote(QuoteRequest),
    Dispatch(DispatchRequest),
    InspectExternal(InspectExternalRequest),
    AccountInventory(InventoryRequest),
    LookupMetadata(MetadataLookupRequest),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(
    tag = "method",
    content = "value",
    rename_all = "snake_case",
    deny_unknown_fields
)]
#[allow(
    clippy::large_enum_variant,
    reason = "One bounded wire envelope, with stable direct method DTOs"
)]
pub enum Response {
    Describe(Descriptor),
    Session(SessionResponse),
    Quote(QuoteResponse),
    Dispatch(DispatchResponse),
    InspectExternal(InspectExternalResponse),
    AccountInventory(InventoryResponse),
    LookupMetadata(MetadataLookupResponse),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RequestEnvelope {
    pub version: u32,
    pub context_digest: Digest,
    pub request: Request,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResponseEnvelope {
    pub version: u32,
    pub request_digest: Digest,
    pub response: Response,
}
