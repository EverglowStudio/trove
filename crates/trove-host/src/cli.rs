use clap::{Args as ClapArgs, Parser, Subcommand};
use std::{path::PathBuf, process::ExitCode, sync::Arc, time::Duration};
use trove_host::{Config, Error, Result, TroveHost};
use weft_plugin_host::{Endpoint, Executable, Registration};

#[path = "cli/plugins.rs"]
mod plugins;

#[derive(Parser)]
#[command(
    name = "trove-daemon",
    about = "Own a local Trove library and its private Connect sockets"
)]
struct Args {
    /// A new root for init, or an existing current library for other commands.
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
    Run(RunArgs),
    /// Initialize a new mount domain in an existing library, then mount it.
    #[cfg(target_os = "macos")]
    MountInit(Box<MountArgs>),
    /// Strictly reopen an existing mount domain, then mount it.
    #[cfg(target_os = "macos")]
    Mount(Box<MountArgs>),
}

#[derive(ClapArgs)]
struct RunArgs {
    /// Restore explicit provider registrations from a local JSON manifest.
    #[arg(long, value_name = "FILE")]
    plugins: Option<PathBuf>,
    /// An already built local-import executable, checked by the plugin handshake.
    #[arg(long, requires = "local_import_artifact")]
    local_import: Option<PathBuf>,
    #[arg(long, requires = "local_import")]
    local_import_artifact: Option<String>,
    /// The route engine's pinned archive; required for proxy routes, never downloaded here.
    #[arg(long)]
    mihomo_archive: Option<PathBuf>,
    #[arg(long, default_value = "127.0.0.1:19090")]
    route_controller: std::net::SocketAddr,
}

impl Command {
    fn runtime(&self) -> Option<&RunArgs> {
        match self {
            Self::Init => None,
            Self::Run(args) => Some(args),
            #[cfg(target_os = "macos")]
            Self::MountInit(args) | Self::Mount(args) => Some(&args.runtime),
        }
    }

    #[cfg(target_os = "macos")]
    fn mount(&self) -> Option<(&MountArgs, bool)> {
        match self {
            Self::MountInit(args) => Some((args, true)),
            Self::Mount(args) => Some((args, false)),
            _ => None,
        }
    }
}

#[cfg(target_os = "macos")]
#[derive(ClapArgs)]
struct MountArgs {
    #[command(flatten)]
    runtime: RunArgs,
    /// Existing Item workspace; app_id is always trove.
    #[arg(long)]
    workspace_id: String,
    /// Existing folder Item UUID, never created by this command.
    #[arg(long)]
    root_item_id: String,
    /// Explicit UUID of the node-local mount domain.
    #[arg(long)]
    mount_id: String,
    /// Existing empty owned canonical directory, outside the library root.
    #[arg(long)]
    mount_path: PathBuf,
    #[arg(long)]
    volume_name: String,
    #[arg(long)]
    uid: u32,
    #[arg(long)]
    gid: u32,
    #[arg(long, default_value_t = 1_000_000)]
    max_realized_entries: u64,
    #[arg(long, default_value_t = 2 * 1024 * 1024 * 1024u64)]
    cache_bytes: u64,
    #[arg(long, default_value_t = 8 * 1024 * 1024u64)]
    cache_resident_bytes: u64,
    #[arg(long, default_value_t = 8192)]
    cache_blocks: usize,
    /// Raw dirty/redo budget. CAS needs additional disk space.
    #[arg(long, default_value_t = 64 * 1024 * 1024 * 1024u64)]
    dirty_bytes: u64,
    #[arg(long, default_value_t = 128)]
    write_sessions: u32,
    #[arg(long, default_value_t = 1_000_000)]
    write_operations: u32,
}

#[cfg(target_os = "macos")]
impl MountArgs {
    fn config(&self) -> trove_host::mount::Config {
        trove_host::mount::Config {
            workspace_id: self.workspace_id.clone(),
            root_item_id: self.root_item_id.clone(),
            mount_id: self.mount_id.clone(),
            path: self.mount_path.clone(),
            volume_name: self.volume_name.clone(),
            uid: self.uid,
            gid: self.gid,
            max_realized_entries: self.max_realized_entries,
            cache: trove_host::mount::CacheLimits {
                disk_bytes: self.cache_bytes,
                resident_bytes: self.cache_resident_bytes,
                blocks: self.cache_blocks,
            },
            writeback: trove_host::mount::WritebackLimits {
                max_dirty_bytes: self.dirty_bytes,
                max_sessions: self.write_sessions,
                max_operations_per_session: self.write_operations,
            },
            remote: None,
        }
    }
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
    let plugins = match args.command.runtime() {
        Some(runtime) => runtime
            .plugins
            .as_deref()
            .map(|path| plugins::Manifest::read(path, runtime.local_import.is_some()))
            .transpose()?,
        None => None,
    };
    let routes = match args.command.runtime() {
        Some(RunArgs {
            mihomo_archive: Some(path),
            route_controller,
            ..
        }) => {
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
        _ => TroveHost::open(config).await?,
    };
    let result = async {
        host.files().logging().install_global().map_err(|error| weft_file_host::Error::LoggingInit(Arc::new(error)))?;
        match args.command {
            Command::Init => { println!("{{\"initialized\":true}}"); Ok(()) },
            command => {
                let RunArgs { local_import, local_import_artifact, .. } = command.runtime().expect("run command");
                if let (Some(executable), Some(artifact)) = (local_import, local_import_artifact) {
                    let plugin = host.files().register_local_import(Registration {
                        plugin_id: weft_file_host::LOCAL_IMPORT_PLUGIN.into(), artifact: artifact.clone(),
                        endpoint: Endpoint::Executable(Executable::new(executable)),
                        startup_timeout: Duration::from_secs(30), shutdown_timeout: Duration::from_secs(5),
                    }).await?;
                    host.management().attach_plugin(plugin, None).await?;
                }
                if let Some(plugins) = plugins {
                    plugins.restore(host.management().as_ref()).await?;
                }
                let endpoints = host.listen()?;
                let status = serde_json::json!({"management_socket":endpoints.management,"platform_socket":endpoints.platform});
                #[cfg(target_os = "macos")]
                let status = if let Some((options, initialize)) = command.mount() {
                    let mounted = tokio::select! {
                        result = async {
                            if initialize { host.initialize_mount(options.config()).await }
                            else { host.open_mount(options.config()).await }
                        } => result?,
                        _ = interrupt.recv() => return Ok(()),
                        _ = terminate.recv() => return Ok(()),
                    };
                    let mut status = status;
                    status["mount_path"] = serde_json::json!(mounted.path);
                    status["mount_id"] = serde_json::json!(mounted.info.session.mount_id);
                    status["mount_session"] = serde_json::json!(mounted.info.session.session_id);
                    status
                } else { status };
                println!("{status}");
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn startup_plugins_cli_accepts_run_manifest_without_changing_local_import_pair() {
        let args = Args::try_parse_from([
            "trove-daemon",
            "--data-root",
            "/library",
            "run",
            "--plugins",
            "/plugins.json",
        ])
        .unwrap();
        assert_eq!(
            args.command.runtime().unwrap().plugins.as_deref(),
            Some(std::path::Path::new("/plugins.json"))
        );
        assert!(
            Args::try_parse_from([
                "trove-daemon",
                "--data-root",
                "/library",
                "run",
                "--plugins",
                "/plugins.json",
                "--local-import",
                "/local-import",
            ])
            .is_err()
        );
        assert!(
            Args::try_parse_from([
                "trove-daemon",
                "--data-root",
                "/library",
                "run",
                "--plugins",
                "/plugins.json",
                "--local-import",
                "/local-import",
                "--local-import-artifact",
                "local:fixed",
            ])
            .is_ok()
        );
    }

    #[test]
    fn startup_plugins_cli_does_not_restore_during_init() {
        assert!(
            Args::try_parse_from([
                "trove-daemon",
                "--data-root",
                "/library",
                "init",
                "--plugins",
                "/plugins.json",
            ])
            .is_err()
        );
    }
}
