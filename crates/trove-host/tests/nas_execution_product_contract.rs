#![cfg(all(unix, not(target_os = "ios")))]
#![forbid(unsafe_code)]

mod nas_execution_product_support;
#[allow(dead_code)]
mod placement_support;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "physical NAS, fixed media, original Owner and explicit private refs required"]
async fn nas_execution_media_saves_and_reopens() {
    nas_execution_product_support::run(nas_execution_product_support::bootstrap_ref()).await;
}
