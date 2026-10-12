//! Exact fixed-artifact saves through existing Pair/FileService/ManagedFiles.
pub mod control;
mod receiver;
mod sender;
mod verify;

pub use receiver::RetentionReceiver;
pub use sender::Replication;

use futures::future::BoxFuture;
use tokio_util::sync::CancellationToken;
use trove_management::{Result, placement::retention::*};
use weft_storage::items::ItemSpaceKey;

/// Trusted host configuration selected after control authorization. The receiver
/// resolves this local Pair; remote callers cannot supply an address or token.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RetentionAccess {
    pub execution_node_id: String,
    pub space: ItemSpaceKey,
    /// None is allowed only when E and T are the same actual Owner.
    pub reverse_pairing_id: Option<String>,
}

/// An authorized control route to one exact node. The original Host/Connect
/// adapter must signal cancellation and join Ensure before returning an error.
/// A lost reply may use Get for reconciliation, but fresh success needs Ensure.
pub trait RetentionTarget: Send + Sync {
    fn node_id(&self) -> &str;
    fn ensure(
        &self,
        request: RetentionRequest,
        cancel: CancellationToken,
        shutdown: CancellationToken,
    ) -> BoxFuture<'static, Result<RetentionRecord>>;
    fn get(&self, key: RetentionKey) -> BoxFuture<'static, Result<RetentionRecord>>;
}
