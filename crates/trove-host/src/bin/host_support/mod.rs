//! File-only role configuration and safe host diagnostics; no business RPC.
pub mod error;
pub mod peer;
pub mod private_file;
pub use error::{Error, Result};
