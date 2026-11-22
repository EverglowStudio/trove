//! One execution owner's placement intent attached to the original file binding.
//! Processing, retention and release are distinct facts; a published file alone
//! never constitutes a durable promise by another node to retain its bytes.
#[cfg(test)]
mod contracts;
mod intent;
mod obligations;
mod persistence;
pub mod release;
pub mod retention;
mod validate;

pub use intent::*;
pub use obligations::{PlacementFileObligation, PlacementFileRole};
pub(crate) use persistence::check_processing;

use futures::future::BoxFuture;
use tokio_util::sync::CancellationToken;

/// Host processing tail run inside the original Management admission and join.
/// No task, route or database owner is created by this interface.
pub trait PlacementProcessor: Send + Sync {
    fn process(
        &self,
        store: crate::ManagementStore,
        placement: PlacementSnapshot,
        cancel: CancellationToken,
        shutdown: CancellationToken,
    ) -> BoxFuture<'static, crate::Result<()>>;
}

/// A ready host processor and its matching CAS owner for replay of a frozen placement.
pub type PlacementRecovery = std::sync::Arc<
    dyn Fn(
            &PlacementSnapshot,
        ) -> Option<(
            std::sync::Arc<dyn PlacementProcessor>,
            std::sync::Arc<weft_core::managed_files::ManagedFiles>,
        )> + Send
        + Sync,
>;
