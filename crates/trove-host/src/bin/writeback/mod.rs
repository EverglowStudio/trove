//! Exact published-version receipt coordination; writeback and CAS own all mutations.
pub mod config;
#[cfg(target_os = "macos")]
pub mod coordinator;
#[cfg(target_os = "macos")]
pub mod mac;
#[cfg(target_os = "macos")]
pub mod observation;
pub mod peer;
pub mod receiver;
pub mod rpc;
pub mod types;
mod wire;

use crate::host_support::{Error, Result};
use futures::{FutureExt, future::BoxFuture};
pub type Completion = futures::future::Shared<BoxFuture<'static, Result<()>>>;
pub const CONTROL_BYTES: usize = 1024 * 1024;
pub const OBSERVE: std::time::Duration = std::time::Duration::from_secs(30);
pub const POLL: std::time::Duration = std::time::Duration::from_millis(250);

pub fn completion(task: tokio::task::JoinHandle<Result<()>>) -> Completion {
    async move { task.await? }.boxed().shared()
}

pub fn cancelled() -> Error {
    weft_core::ConnectError::canceled("writeback observation stopped").into()
}

pub fn invalid() -> Error {
    weft_core::ConnectError::invalid_argument("invalid writeback request").into()
}

pub fn mismatch() -> Error {
    weft_core::ConnectError::failed_precondition("writeback identity changed").into()
}

pub fn integrity() -> Error {
    weft_core::ConnectError::data_loss("writeback content verification failed").into()
}
