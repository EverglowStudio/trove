//! Trove identities, explicit provider execution, and typed management transport.
#[allow(clippy::all)]
pub mod proto {
    include!(concat!(env!("OUT_DIR"), "/_connectrpc.rs"));
}
pub use proto::trove::management::v1 as api;

#[cfg(unix)]
pub mod account_private;
#[cfg(unix)]
pub mod browser_credentials;
#[cfg(unix)]
pub mod browser_watch;
#[cfg(unix)]
mod error;
#[cfg(unix)]
pub mod external;
#[cfg(unix)]
mod integration_wire;
#[cfg(unix)]
pub mod placement;
#[cfg(unix)]
pub mod query;
#[cfg(unix)]
pub mod remote;
#[cfg(unix)]
pub mod rpc;
#[cfg(unix)]
mod runtime;
#[cfg(unix)]
pub mod scan;
#[cfg(unix)]
pub mod session;
#[cfg(unix)]
mod store;
#[cfg(unix)]
pub use error::{Error, Failure, Result};
#[cfg(unix)]
pub use query::{PageMetadataQuery, PageMetadataReceipt};
#[cfg(unix)]
pub use runtime::subscription_pull;
#[cfg(unix)]
pub use runtime::ScanExecution;
#[cfg(unix)]
pub use runtime::{
    CaptureWritebackPage, Execution, JobProgressStream, Management, provider_views_from_plugins,
};
#[cfg(unix)]
pub use store::ManagementStore;

#[cfg(unix)]
pub use store::subscriptions::{PullSubscriptionAssignment, SubscriptionDigestRow};
