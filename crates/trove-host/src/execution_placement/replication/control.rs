//! Authorized retention control on an existing Host/Connect transport.
//! Management admission owns work; this module owns no worker, task table or listener.
mod client;
pub(crate) mod failure;
mod rpc;
mod types;
pub(crate) mod wire;

// connectrpc-build's unified generator uses package-relative paths. Generate only
// retention.proto, then mount the imported packages as their original Rust types.
#[allow(clippy::all)]
mod proto {
    pub mod trove {
        pub mod management {
            pub use trove_management::api as v1;
        }
        pub mod library {
            pub mod remux {
                pub use trove_core::library::remux::api as v1;
            }
        }
        pub mod retention {
            pub mod v1 {
                include!(concat!(env!("OUT_DIR"), "/trove.retention.v1.mod.rs"));
            }
        }
    }
}

pub use client::RemoteRetentionTarget;
pub use proto::trove::retention::v1 as api;
pub use rpc::RetentionControl;
pub use types::{Accepted, ControlFailure, Finished, RetentionScope};

pub const MAX_CONTROL_BYTES: usize = trove_management::rpc::MAX_CONTROL_BYTES;
pub const ENSURE_PATH: &str = "/trove.retention.v1.RetentionControl/Ensure";
pub const CANCEL_PATH: &str = "/trove.retention.v1.RetentionControl/CancelAndWait";
pub const GET_PATH: &str = "/trove.retention.v1.RetentionControl/Get";

/// No listener or implicit authorization. The supplied service must enforce its
/// explicit management authorization; route-local bounds preserve the 1 MiB limit.
pub fn register<S: api::RetentionControl>(
    router: connectrpc::Router,
    service: std::sync::Arc<S>,
) -> connectrpc::Router {
    use api::RetentionControlExt;
    let limits = connectrpc::Limits::default()
        .with_max_request_body_size(MAX_CONTROL_BYTES + 5)
        .with_max_message_size(MAX_CONTROL_BYTES)
        .with_element_memory_limit(MAX_CONTROL_BYTES * 4);
    service
        .register(router)
        .with_route_limits(ENSURE_PATH, limits)
        .with_route_limits(CANCEL_PATH, limits)
        .with_route_limits(GET_PATH, limits)
}
