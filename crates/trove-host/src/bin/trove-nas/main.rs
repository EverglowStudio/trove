#![forbid(unsafe_code)]
#[cfg(unix)]
mod config;
#[cfg(unix)]
mod layout;
#[cfg(unix)]
#[path = "../p19_support/mod.rs"]
mod p19_support;
#[cfg(unix)]
#[path = "../p19_writeback/mod.rs"]
pub mod p19_writeback;
#[cfg(unix)]
#[path = "../trove-nas-mount/pair.rs"]
mod pair;
#[cfg(unix)]
mod runtime;
#[cfg(unix)]
mod schema;
#[cfg(unix)]
#[path = "../p19_support/signals.rs"]
mod signals;
#[cfg(unix)]
mod transport;

#[cfg(unix)]
use {
    clap::{Parser, Subcommand},
    p19_support::{Error, Result},
    runtime::NasHost,
    signals::Signals,
};

#[cfg(unix)]
#[derive(Parser)]
#[command(about = "Trove NAS PG/CAS role; private file configuration only")]
struct Args {
    #[arg(long)]
    config: std::path::PathBuf,
    #[command(subcommand)]
    command: Command,
}
#[cfg(unix)]
#[derive(Subcommand)]
enum Command {
    Init,
    Run,
}

#[cfg(unix)]
#[tokio::main(worker_threads = 2)]
async fn main() -> std::process::ExitCode {
    match execute(Args::parse()).await {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("Trove NAS failed: {error}");
            std::process::ExitCode::FAILURE
        }
    }
}

#[cfg(unix)]
async fn execute(args: Args) -> Result<()> {
    let mut signals = Signals::install()?;
    let config = tokio::task::spawn_blocking(move || config::Config::read(&args.config)).await??;
    let host = match args.command {
        Command::Init => NasHost::initialize(config).await?,
        Command::Run => NasHost::open(config).await?,
    };
    let result = async {
        host.logging().install_global()?;
        match args.command {
            Command::Init => { println!("{}", serde_json::json!({"initialized": true, "node_id": host.owner().identity()})); Ok(()) },
            Command::Run => {
                // A real PG/P17 query must work before announcing readiness.
                host.management().routes().await?;
                let endpoints = host.endpoints().ok_or(Error::Invalid("NAS listeners missing"))?;
                println!("{}", serde_json::json!({
                    "management_socket": endpoints.management_socket,
                    "platform_socket": endpoints.platform_socket,
                    "listen": endpoints.listen,
                    "writeback_enabled": host.receiver().is_some(),
                }));
                tokio::select! { result = host.wait_stopped() => result, _ = signals.wait() => Ok(()) }
            }
        }
    }.await;
    Error::combine(result, host.close().await)
}

#[cfg(not(unix))]
fn main() -> std::process::ExitCode {
    eprintln!("Trove NAS requires a Unix host");
    std::process::ExitCode::FAILURE
}
