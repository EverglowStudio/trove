//! Typed control over the original placement/Management lifetime and admission.
mod client;
#[cfg(test)]
mod contracts;
mod rpc;
mod types;
mod wire;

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
            pub use crate::execution_placement::replication::control::api as v1;
        }
        pub mod placement {
            pub mod v1 {
                include!(concat!(env!("OUT_DIR"), "/trove.placement.v1.mod.rs"));
            }
        }
    }
}

pub use super::replication::control::ControlFailure;
pub use client::PlacementClient;
pub use proto::trove::placement::v1 as api;
pub use rpc::PlacementControl;
pub use types::{ExecutionIdentity, Finished, PlacementScope, RunOptions, Snapshot};

pub const MAX_CONTROL_BYTES: usize = trove_management::rpc::MAX_CONTROL_BYTES;
pub const SUBMIT_PATH: &str = "/trove.placement.v1.PlacementControl/Submit";
pub const RUN_PATH: &str = "/trove.placement.v1.PlacementControl/Run";
pub const GET_PATH: &str = "/trove.placement.v1.PlacementControl/Get";
pub const CANCEL_PATH: &str = "/trove.placement.v1.PlacementControl/CancelAndWait";

/// A caller-owned authenticated router; this function opens no listener.
pub fn register<S: api::PlacementControl>(
    router: connectrpc::Router,
    service: std::sync::Arc<S>,
) -> connectrpc::Router {
    use api::PlacementControlExt;
    let limits = connectrpc::Limits::default()
        .with_max_request_body_size(MAX_CONTROL_BYTES + 5)
        .with_max_message_size(MAX_CONTROL_BYTES)
        .with_element_memory_limit(MAX_CONTROL_BYTES * 4);
    service
        .register(router)
        .with_route_limits(SUBMIT_PATH, limits)
        .with_route_limits(RUN_PATH, limits)
        .with_route_limits(GET_PATH, limits)
        .with_route_limits(CANCEL_PATH, limits)
}

fn rpc_error(error: connectrpc::ConnectError) -> trove_management::Error {
    trove_management::Error::Plugin(weft_plugin_host::Error::Rpc(std::sync::Arc::new(error)))
}

fn rejected(cause: trove_management::Error) -> connectrpc::ConnectError {
    // Reuse Management's exhaustive code classification without exposing raw
    // driver/input diagnostics or manufacturing an owned Failure identity.
    let code = trove_management::Failure {
        id: String::new(),
        cause,
    }
    .connect_error()
    .code;
    connectrpc::ConnectError::new(code, "placement control rejected")
}
