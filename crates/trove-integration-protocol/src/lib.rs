//! Versioned Trove integration data over the existing Weft Action transport.
//! No storage, network, scheduler, durable actor or provider-specific policy.

mod codec;
mod common;
mod external;
mod fold;
mod scan;
mod validate;

pub use codec::*;
pub use common::*;
pub use external::*;
pub use fold::*;
pub use scan::*;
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
    ScanStep(ScanStepRequest),
    Quote(QuoteRequest),
    Dispatch(DispatchRequest),
    InspectExternal(InspectExternalRequest),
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
    ScanStep(ScanStepResponse),
    Quote(QuoteResponse),
    Dispatch(DispatchResponse),
    InspectExternal(InspectExternalResponse),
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
