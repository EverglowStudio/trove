//! Explicit source probe and MP4 stream copy on the existing authenticated connection.

mod client;
mod types;
mod validate;
mod wire;

#[allow(clippy::all)]
mod proto {
    include!(concat!(env!("OUT_DIR"), "/_remote_remux.rs"));
}

pub use client::RemoteRemuxClient;
pub use proto::trove::library::remux::v1 as api;
pub use types::*;

/// Register an authorized host adapter with route-local limits on its existing router.
pub fn register<S: api::RemoteRemux>(
    router: connectrpc::Router,
    service: std::sync::Arc<S>,
) -> connectrpc::Router {
    use api::RemoteRemuxExt;
    let limits = connectrpc::Limits::default()
        .with_max_request_body_size(MAX_CONTROL_BYTES + 5)
        .with_max_message_size(MAX_FRAME_BYTES)
        .with_element_memory_limit(MAX_FRAME_BYTES);
    service
        .register(router)
        .with_route_limits(PROBE_PATH, limits)
        .with_route_limits(REMUX_PATH, limits)
        .with_route_limits(CANCEL_AND_WAIT_PATH, limits)
}

#[cfg(test)]
mod tests;
