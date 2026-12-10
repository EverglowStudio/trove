#![forbid(unsafe_code)]
#[cfg(unix)]
mod config;
#[cfg(unix)]
#[path = "../host_support/mod.rs"]
mod host_support;
#[cfg(unix)]
mod image_tools;
#[cfg(unix)]
mod layout;
#[cfg(unix)]
#[path = "../trove-nas-mount/pair.rs"]
mod pair;
#[cfg(unix)]
mod retention;
#[cfg(unix)]
mod runtime;
#[cfg(unix)]
mod schema;
#[cfg(unix)]
mod transport;
#[cfg(unix)]
mod video_tools;
#[cfg(unix)]
#[path = "../writeback/mod.rs"]
pub mod writeback;

#[cfg(unix)]
use {
    clap::{Parser, Subcommand},
    host_support::{Error, Result},
    runtime::NasHost,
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
    Run {
        /// Owner-only JSON containing trusted absolute image-tool executable paths.
        #[arg(long)]
        image_tools_config: Option<std::path::PathBuf>,
        /// Owner-only JSON containing trusted worker, ffmpeg and ffprobe paths.
        #[arg(long)]
        video_tools_config: Option<std::path::PathBuf>,
        /// Explicitly authorize a legacy import shell provider slug for controlled promotion.
        #[arg(long = "legacy-import-shell", value_name = "SLUG")]
        legacy_import_shells: Vec<String>,
    },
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
    trove_host::ensure_default_nofile_soft_limit();
    let mut signals = weft_host::Signals::install()
        .map_err(|error| Error::io("install shutdown signals", error))?;
    let mut config =
        tokio::task::spawn_blocking(move || config::Config::read(&args.config)).await??;
    if let Command::Run {
        legacy_import_shells,
        ..
    } = &args.command
        && !legacy_import_shells.is_empty()
    {
        config
            .legacy_import_shells
            .extend(legacy_import_shells.iter().cloned());
        config.validate()?;
    }
    let host = match &args.command {
        Command::Init => NasHost::initialize(config).await?,
        Command::Run {
            image_tools_config,
            video_tools_config,
            ..
        } => match (image_tools_config, video_tools_config) {
            (Some(path), None) => {
                let path = path.clone();
                let tools = tokio::task::spawn_blocking(move || image_tools::read(&path)).await??;
                NasHost::open_with_image_preview(config, tools).await?
            }
            (None, None) => NasHost::open(config).await?,
            (image, Some(path)) => {
                let path = path.clone();
                let video = tokio::task::spawn_blocking(move || video_tools::read(&path)).await??;
                let image = match image {
                    Some(path) => {
                        let path = path.clone();
                        Some(tokio::task::spawn_blocking(move || image_tools::read(&path)).await??)
                    }
                    None => None,
                };
                NasHost::open_with_remote_remux(config, image, video).await?
            }
        },
    };
    let result = async {
        host.logging().install_global()?;
        match args.command {
            Command::Init => { println!("{}", serde_json::json!({"initialized": true, "node_id": host.owner().identity()})); Ok(()) },
            Command::Run { .. } => {
                // A real PG/Management query must work before announcing readiness.
                host.management().routes().await?;
                let endpoints = host.endpoints().ok_or(Error::Invalid("NAS listeners missing"))?;
                println!("{}", serde_json::json!({
                    "management_socket": endpoints.management_socket,
                    "platform_socket": endpoints.platform_socket,
                    "listen": endpoints.listen,
                    "health": endpoints.health,
                    "writeback_enabled": host.receiver().is_some(),
                    "image_preview_enabled": host.image_preview_enabled(),
                    "remote_remux_enabled": host.remote_remux_enabled(),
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
