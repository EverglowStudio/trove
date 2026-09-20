#[cfg(unix)]
#[path = "../cli.rs"]
mod cli;

#[cfg(unix)]
#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> std::process::ExitCode {
    cli::main().await
}

#[cfg(not(unix))]
fn main() -> std::process::ExitCode {
    eprintln!("Trove management CLI requires a native Unix host");
    std::process::ExitCode::FAILURE
}
