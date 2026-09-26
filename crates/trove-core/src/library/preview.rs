//! Fixed Thumbnail and oriented Tile control on the existing authenticated connection.

mod client;
mod types;
mod validate;
mod wire;

#[allow(clippy::all)]
mod proto {
    include!(concat!(env!("OUT_DIR"), "/_image_preview.rs"));
}

pub use client::ImagePreviewClient;
pub use proto::trove::library::preview::v1 as api;
pub use types::*;

/// Register an authorized host adapter on its existing router with preview-only limits.
pub fn register<S: api::ImagePreview>(
    router: connectrpc::Router,
    service: std::sync::Arc<S>,
) -> connectrpc::Router {
    use api::ImagePreviewExt;
    let limits = connectrpc::Limits::default()
        .with_max_request_body_size(MAX_CONTROL_BYTES + 5)
        .with_max_message_size(MAX_FRAME_BYTES)
        .with_element_memory_limit(MAX_FRAME_BYTES);
    service
        .register(router)
        .with_route_limits(THUMBNAIL_PATH, limits)
        .with_route_limits(TILE_PATH, limits)
        .with_route_limits(CANCEL_AND_WAIT_PATH, limits)
}

#[cfg(test)]
mod tests;
