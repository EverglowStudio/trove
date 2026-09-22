//! Node-owned external operations over the shared typed Integration protocol.
//! Provider material is opaque; confirmation and dispatch facts live here.
pub mod api;
pub(crate) mod codec;
pub(crate) mod entities;
pub(crate) mod facts;
mod gate;
mod offline;
pub(crate) mod persistence;
pub(crate) mod phase;
pub(crate) mod schema;
pub(crate) mod wire;

pub use api::*;
pub(crate) use offline::{check_offline, check_recoverable, recover_in_transaction};

#[cfg(test)]
pub(crate) mod tests;
