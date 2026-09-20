use clap::{Parser, Subcommand};
use std::{path::PathBuf, process::ExitCode, sync::Arc, time::Duration};
use trove_host::{Config, Error, Result, TroveHost};
use weft_plugin_host::{Endpoint, Executable, Registration};

#[derive(Parser)]
#[command(
    name = "trove-daemon",
    about = "Own a local Trove library and its private Connect sockets"
)]
struct Args {
    /// A new root for init, or an existing current library for run.
    #[arg(long)]
    data_root: PathBuf,
    /// Maximum total raw ingest scratch bytes. CAS needs additional disk space.
    #[arg(long, default_value_t = 64 * 1024 * 1024 * 1024u64)]
    staging_bytes: u64,
    #[arg(long, default_value = "info")]
    log_filter: String,
    #[command(subcommand)]
    command: Command,
}
#[derive(Subcommand)]
enum Command {
    /// Explicitly initialize a new library; never replace or repair one.
    Init,
    /// Validate and run an existing library. Recovery requires an explicit job start.
    Run {
        /// An already built local-import executable, checked by P05's handshake.
        #[arg(long, requires = "local_import_artifact")]
        local_import: Option<PathBuf>,
        #[arg(long, requires = "local_import")]
        local_import_artifact: Option<String>,
        /// P06's pinned archive; required for proxy routes, never downloaded here.
        #[arg(long)]
        mihomo_archive: Option<PathBuf>,
        #[arg(long, default_value = "127.0.0.1:19090")]
        route_controller: std::net::SocketAddr,
    },
}

pub async fn main() -> ExitCode {
    match execute(Args::parse()).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            // Never print provider context, database URLs or executable arguments.
            eprintln!("Trove host failed: {error}");
            ExitCode::FAILURE
        }
    }
}
async fn execute(args: Args) -> Result<()> {
    // Install signal handlers before opening pools or starting a provider.
    // A signal during bounded startup stays queued for the normal close path.
    let mut interrupt = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?;
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let routes = match &args.command {
        Command::Run {
            mihomo_archive: Some(path),
            route_controller,
            ..
        } => {
            let artifact = weft_core::routes::MihomoArtifact::verify(path.clone())
                .await
                .map_err(trove_management::Error::from)?;
            Some(weft_core::routes::RouteEngineConfig {
                artifact,
                directory: args.data_root.join("routes"),
                controller: *route_controller,
            })
        }
        _ => None,
    };
    let config = Config {
        files: weft_file_host::Config {
            data_root: args.data_root,
            ingest: weft_ingest::Config {
                lease_ms: 30_000,
                call_timeout: Duration::from_secs(3600),
                max_staging_bytes: args.staging_bytes,
            },
            log_filter: args.log_filter,
        },
        routes,
    };
    let host = match &args.command {
        Command::Init => TroveHost::initialize(config).await?,
        Command::Run { .. } => TroveHost::open(config).await?,
    };
    let result = async {
        host.files().logging().install_global().map_err(|error| weft_file_host::Error::LoggingInit(Arc::new(error)))?;
        match args.command {
            Command::Init => { println!("{{\"initialized\":true}}"); Ok(()) },
            Command::Run { local_import, local_import_artifact, .. } => {
                if let (Some(executable), Some(artifact)) = (local_import, local_import_artifact) {
                    let plugin = host.files().register_local_import(Registration {
                        plugin_id: weft_file_host::LOCAL_IMPORT_PLUGIN.into(), artifact,
                        endpoint: Endpoint::Executable(Executable::new(executable)),
                        startup_timeout: Duration::from_secs(30), shutdown_timeout: Duration::from_secs(5),
                    }).await?;
                    host.management().attach_plugin(plugin).await?;
                }
                let endpoints = host.listen()?;
                println!("{}", serde_json::json!({"management_socket":endpoints.management,"platform_socket":endpoints.platform}));
                tokio::select! {
                    result = host.wait_stopped() => result,
                    _ = interrupt.recv() => Ok(()),
                    _ = terminate.recv() => Ok(()),
                }
            }
        }
    }.await;
    if let Err(error) = &result {
        tracing::dispatcher::with_default(&host.files().logging().dispatch(), || {
            tracing::error!(target: "trove::host", operation = "run", error = %error, "host stopped with an error");
        });
    }
    Error::combine(result, host.close().await)
}
