//! Typed Trove methods on an existing Weft Action/Invocation lifecycle.
//! The caller owns durable state; the original SDK owns finalization.
pub use trove_integration_protocol as protocol;

#[cfg(unix)]
mod dispatch;
#[cfg(unix)]
mod provider;
#[cfg(unix)]
pub use dispatch::dispatch;
#[cfg(unix)]
pub use provider::Integration;

#[cfg(all(unix, feature = "client"))]
mod client;
#[cfg(all(unix, feature = "client"))]
pub use client::{CallCorrelation, CallError, CallFailure, Client};
