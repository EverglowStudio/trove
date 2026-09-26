//! P21 production pairing on the existing post-audit million-item Trove library.
#![forbid(unsafe_code)]

#[cfg(unix)]
#[path = "p21_library_sync/mod.rs"]
mod driver;

#[cfg(unix)]
#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> std::process::ExitCode {
    driver::main().await
}

#[cfg(not(unix))]
fn main() -> std::process::ExitCode {
    eprintln!("p21_library_sync requires the native Unix TroveHost");
    std::process::ExitCode::FAILURE
}
