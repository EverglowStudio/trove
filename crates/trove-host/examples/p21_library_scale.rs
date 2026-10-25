//! Product metadata scale driver. Build and run only through the central verification queue.
#![forbid(unsafe_code)]

#[cfg(unix)]
#[path = "p21_library_scale/mod.rs"]
mod driver;

#[cfg(unix)]
#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> std::process::ExitCode {
    driver::main().await
}

#[cfg(not(unix))]
fn main() -> std::process::ExitCode {
    eprintln!("p21_library_scale requires the native Unix TroveHost");
    std::process::ExitCode::FAILURE
}
