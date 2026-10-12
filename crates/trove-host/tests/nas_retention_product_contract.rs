#![cfg(target_os = "macos")]
#![forbid(unsafe_code)]

#[path = "placement_support/media.rs"]
#[allow(dead_code)]
mod media;
mod nas_retention_product_support;
#[allow(dead_code)]
mod placement_support;

use std::sync::Arc;
use trove_management::placement::{PlacementKey, PublishedFile};

#[test]
#[ignore = "original SDK child; only the owned PluginHost starts this exact helper"]
fn placement_fixture() {
    placement_support::serve();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "actual Linux NAS, original owner and explicit private input refs required"]
async fn nas_target_media_release_read_and_reopen() {
    nas_retention_product_support::run(nas_retention_product_support::bootstrap_ref()).await;
}
