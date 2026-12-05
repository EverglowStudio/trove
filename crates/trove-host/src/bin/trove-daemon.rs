#[cfg(unix)]
#[path = "../cli.rs"]
mod cli;
#[cfg(target_os = "macos")]
#[path = "host_support/mod.rs"]
pub mod host_support;

#[cfg(unix)]
#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> std::process::ExitCode {
    trove_host::ensure_default_nofile_soft_limit();
    cli::main().await
}

#[cfg(not(unix))]
fn main() -> std::process::ExitCode {
    eprintln!("trove-daemon requires a native Unix host");
    std::process::ExitCode::FAILURE
}
