#![cfg(target_os = "macos")]
//! Same-media composition over checked internal SQLite product instances.
mod composed_placement_support;
#[path = "placement_support/media.rs"]
#[allow(dead_code)]
mod media;
#[allow(dead_code)]
mod placement_support;

// The reused media helper imports these actual placement types from its parent.
use std::sync::Arc;
use trove_management::placement::{PlacementKey, PublishedFile};

#[test]
#[ignore = "actual SDK fixture subprocess entrypoint; not a product contract PASS"]
fn placement_fixture() {
    placement_support::serve();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue only: requires WEFT_M10_CORPUS, WEFT_M12_DERIVE_EXECUTABLE, and trusted media tools"]
async fn same_video_processed_and_retained_only_on_execution_node() {
    let _media_guard = media::TEST_LOCK.lock().await;
    composed_placement_support::run(composed_placement_support::Case::Local).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue only: requires WEFT_M10_CORPUS, WEFT_M12_DERIVE_EXECUTABLE, and trusted media tools"]
async fn same_video_retained_on_execution_and_target_refuses_local_release() {
    let _media_guard = media::TEST_LOCK.lock().await;
    composed_placement_support::run(composed_placement_support::Case::LocalAndTarget).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central queue only: requires WEFT_M10_CORPUS, WEFT_M12_DERIVE_EXECUTABLE, and trusted media tools"]
async fn same_video_two_targets_release_execution_then_pair_read_and_reopen_all() {
    let _media_guard = media::TEST_LOCK.lock().await;
    composed_placement_support::run(composed_placement_support::Case::TwoTargets).await;
}
