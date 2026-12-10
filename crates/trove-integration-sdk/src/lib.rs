//! Typed Trove methods on an existing Weft Action/Invocation lifecycle.
//! The caller owns durable state; the original SDK owns finalization.
pub use trove_integration_protocol as protocol;

mod packing;
pub use packing::pack_lookup_response;

#[cfg(unix)]
mod dispatch;
#[cfg(unix)]
mod provider;
#[cfg(unix)]
mod route;
#[cfg(unix)]
pub use dispatch::dispatch;
#[cfg(unix)]
pub use provider::Integration;
#[cfg(unix)]
pub use route::{
    decode_anonymous_route_context, encode_anonymous_route_context, extract_route_lease,
    route_lease_digest,
};

#[cfg(all(unix, feature = "client"))]
mod client;
#[cfg(all(unix, feature = "client"))]
pub use client::{CallCorrelation, CallError, CallFailure, Client};
