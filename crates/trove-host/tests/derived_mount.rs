//! Central opt-in gates for the real Trove lazy namespace, local-import and FSKit.
//! See derived_mount/README.md for the exact inputs and acceptance boundaries.
#![cfg(target_os = "macos")]

#[path = "derived_mount/contract.rs"]
mod contract;
#[path = "derived_mount/fixture.rs"]
mod fixture;
#[path = "derived_mount/harness.rs"]
mod harness;
#[path = "derived_mount/source_tree.rs"]
mod source_tree;
#[path = "derived_mount/syscalls.rs"]
mod syscalls;

use std::{fs::OpenOptions, io::Write, path::Path, time::SystemTime};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

fn id() -> String {
    uuid::Uuid::now_v7().to_string()
}

fn check(condition: bool, message: &'static str) -> Result<()> {
    if condition {
        Ok(())
    } else {
        Err(std::io::Error::other(message).into())
    }
}

fn record(run: &Path, event: &str, value: serde_json::Value) -> Result<()> {
    let utc_ns = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)?
        .as_nanos()
        .to_string();
    let mut output = OpenOptions::new()
        .create(true)
        .append(true)
        .open(run.join("events.jsonl"))?;
    writeln!(
        output,
        "{}",
        serde_json::json!({"event":event,"utc_ns":utc_ns,"value":value})
    )?;
    output.sync_data()?;
    eprintln!("[product-derived-mount] {event}");
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central only: matching local-import and signed/enabled isolated weftvq3 FSKit"]
async fn actual_product_stable_list_799_800_801_800_retained_and_reopen() {
    harness::run(harness::Case::StableList).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central only: matching local-import and signed/enabled isolated weftvq3 FSKit"]
async fn actual_product_native_source_hash_lookup_and_reopen() {
    harness::run(harness::Case::SourceTree).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "central only: matching local-import and signed/enabled isolated weftvq3 FSKit"]
async fn actual_product_failed_candidate_keeps_current_and_typed_failure() {
    harness::run(harness::Case::Failure).await.unwrap();
}
