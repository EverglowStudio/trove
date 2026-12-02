use clap::{Args as ClapArgs, Parser, Subcommand};
use std::{path::PathBuf, process::ExitCode, sync::Arc, time::Duration};
#[cfg(target_os = "macos")]
use trove_host::mount::RemoteVolume;
use trove_host::{Config, Error, Result, TroveHost};
use weft_plugin_host::{Endpoint, Executable, Registration};

use trove_host::startup_plugins as plugins;
#[cfg(target_os = "macos")]
#[path = "cli/pull.rs"]
mod pull;
#[cfg(target_os = "macos")]
#[path = "cli/remote_read.rs"]
mod remote_read;
#[cfg(all(target_os = "macos", test))]
#[path = "cli/remote_read_tests.rs"]
mod remote_read_tests;
#[cfg(target_os = "macos")]
#[path = "cli/views.rs"]
mod views;

#[derive(Parser)]
#[command(
    name = "trove-daemon",
    about = "Own a local Trove library and its private Connect sockets"
)]
struct Args {
    /// A new root for init, or an existing current library for other commands.
    #[arg(long)]
    data_root: PathBuf,
    /// Explicit external CAS binding; reuse the same directory on every open.
    #[arg(long, global = true, value_name = "DIRECTORY")]
    cas_root: Option<PathBuf>,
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
    /// Validate and run an existing library, restoring eligible jobs as their providers register.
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
    /// Run the assigned Mac subscription worker with its private TLS peer configuration.
    #[cfg(target_os = "macos")]
    #[arg(long, value_name = "FILE")]
    subscription_pull: Option<PathBuf>,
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
    /// Private JSON mapping the local Item workspace to an authenticated NAS read peer.
    #[arg(long, value_name = "FILE")]
    remote_read_config: Option<PathBuf>,
    /// Synchronize the mounted Item workspace with the verified NAS node.
    #[arg(long, requires = "remote_read_config")]
    sync_metadata: bool,
    /// Existing Item workspace; app_id is always trove.
    #[arg(long)]
    workspace_id: String,
    /// Existing folder Item UUID, never created by this command.
    #[arg(long)]
    root_item_id: String,
    /// Publish a saved View or its visible subdirectory as a read-only child.
    #[arg(long = "view", value_name = "ID[/PATH]=NAME")]
    views: Vec<String>,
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
    async fn remote_read(&self) -> crate::host_support::Result<Option<remote_read::MountPeer>> {
        let Some(path) = self.remote_read_config.clone() else {
            return Ok(None);
        };
        let workspace_id = self.workspace_id.clone();
        let sync_metadata = self.sync_metadata;
        tokio::task::spawn_blocking(move || {
            remote_read::read(&path, &workspace_id, sync_metadata).map(Some)
        })
        .await?
    }

    fn config(&self, remote: Option<&RemoteVolume>) -> trove_host::mount::Config {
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
            remote: remote.cloned(),
        }
    }
}

#[derive(Debug, thiserror::Error)]
enum DaemonError {
    #[error(transparent)]
    Host(#[from] Error),
    #[cfg(target_os = "macos")]
    #[error("remote read configuration: {0}")]
    RemoteRead(#[from] crate::host_support::Error),
}

pub async fn main() -> ExitCode {
    match execute(Args::parse()).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            // Never print provider context, database URLs or executable arguments.
            eprintln!("Trove host failed: {error}");
            match &error {
                DaemonError::Host(error) => report_cleanup_causes(error, 0),
                #[cfg(target_os = "macos")]
                DaemonError::RemoteRead(_) => {}
            }
            ExitCode::FAILURE
        }
    }
}

fn report_cleanup_causes(error: &Error, depth: usize) {
    if depth >= 8 {
        return;
    }
    match error {
        Error::Cleanup { cause, cleanup } => {
            eprintln!("operation: {cause}; cleanup: {cleanup}");
            report_cleanup_causes(cause, depth + 1);
            report_cleanup_causes(cleanup, depth + 1);
        }
        Error::Files(error) => report_file_cleanup_causes(error, depth + 1),
        _ => {}
    }
}

fn report_file_cleanup_causes(error: &weft_file_host::Error, depth: usize) {
    if depth >= 8 {
        return;
    }
    if let weft_file_host::Error::Cleanup { cause, cleanup } = error {
        // Use only the public, redacted Display contract, never source()/Debug.
        eprintln!("file operation: {cause}; file cleanup: {cleanup}");
        report_file_cleanup_causes(cause, depth + 1);
        report_file_cleanup_causes(cleanup, depth + 1);
    }
}
async fn execute(args: Args) -> std::result::Result<(), DaemonError> {
    // Install handlers before reading the peer or opening the library. A signal
    // during bounded startup stays queued for the normal close path.
    let signals = weft_host::Signals::install().map_err(Error::from)?;
    #[cfg(target_os = "macos")]
    let mut remote = match args.command.mount() {
        Some((options, _)) => options.remote_read().await?,
        None => None,
    };
    let result = run(
        args,
        signals,
        #[cfg(target_os = "macos")]
        remote.as_mut(),
    )
    .await
    .map_err(DaemonError::Host);
    #[cfg(target_os = "macos")]
    if let Some(peer) = remote {
        // Host close has joined unmount and file-cache reads, even on a startup
        // or signal exit. HTTPS does not support a server cleanup ACK.
        peer.volume.close().await;
    }
    result
}

async fn run(
    args: Args,
    mut signals: weft_host::Signals,
    #[cfg(target_os = "macos")] mut remote: Option<&mut remote_read::MountPeer>,
) -> Result<()> {
    #[cfg(target_os = "macos")]
    let views = match args.command.mount() {
        Some((options, _)) => {
            let manages_files = remote
                .as_ref()
                .is_none_or(|peer| peer.volume.manages_files());
            views::parse(&options.views, manages_files)?
        }
        None => Vec::new(),
    };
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
            let artifact = weft_route::MihomoArtifact::verify(path.clone())
                .await
                .map_err(trove_management::Error::from)?;
            Some(weft_route::RouteEngineConfig {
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
                provider_capacity: Default::default(),
                lease_ms: 30_000,
                call_timeout: Duration::from_secs(3600),
                max_staging_bytes: args.staging_bytes,
            },
            log_filter: args.log_filter,
        },
        routes,
    };
    let host = match (&args.command, args.cas_root) {
        #[cfg(target_os = "macos")]
        (Command::MountInit(_) | Command::Mount(_), cas_root) => {
            let route = remote.as_ref().and_then(|peer| peer.metadata_route());
            TroveHost::open_for_mount(config, cas_root, route).await?
        }
        (Command::Init, Some(cas_root)) => TroveHost::initialize_with_cas(config, cas_root).await?,
        (Command::Init, None) => TroveHost::initialize(config).await?,
        (_, Some(cas_root)) => TroveHost::open_with_cas(config, cas_root).await?,
        (_, None) => TroveHost::open(config).await?,
    };
    #[cfg(target_os = "macos")]
    let mut metadata_session = None;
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
                #[cfg(target_os = "macos")]
                let mounted = if let Some((options, initialize)) = command.mount() {
                    if let Some(peer) = remote.as_deref_mut() {
                        metadata_session = peer.start_metadata(&host.files().owner()).await?;
                    }
                    let volume = remote.as_ref().map(|peer| &peer.volume);
                    let mounted = tokio::select! {
                        result = async {
                            if metadata_session.is_some() {
                                let ids: Vec<_> = views.iter().map(|selection| selection.item_id.as_str()).collect();
                                trove_host::mount::wait_for_inputs(&host, &options.workspace_id, &options.root_item_id, &ids, Duration::from_secs(120)).await?;
                            }
                            if initialize { host.initialize_mount(options.config(volume)).await }
                            else { host.open_mount(options.config(volume)).await }
                        } => result?,
                        error = host.wait_file_services_failure() => return Err(error),
                        _ = signals.wait() => return Ok(()),
                    };
                    tokio::select! {
                        result = views::publish(&host, &mounted, &options.workspace_id, &views) => result?,
                        result = host.wait_mount_stopped() => return result,
                        _ = signals.wait() => return Ok(()),
                    }
                    Some(mounted)
                } else { None };
                let endpoints = host.listen()?;
                let status = serde_json::json!({"management_socket":endpoints.management,"platform_socket":endpoints.platform});
                #[cfg(target_os = "macos")]
                let status = if let Some(mounted) = mounted {
                    let mut status = status;
                    status["mount_path"] = serde_json::json!(mounted.path);
                    status["mount_id"] = serde_json::json!(mounted.info.session.mount_id);
                    status["mount_session"] = serde_json::json!(mounted.info.session.session_id);
                    status
                } else { status };
                #[cfg(target_os = "macos")]
                if let Some(path) = &command.runtime().expect("run command").subscription_pull {
                    return pull::serve(path, &host, &mut signals, args.staging_bytes, status).await;
                }
                weft_host::announce(status).map_err(Error::from)?;
                tokio::select! {
                    result = host.wait_stopped() => result,
                    _ = signals.wait() => Ok(()),
                }
            }
        }
    }.await;
    if let Err(error) = &result {
        tracing::dispatcher::with_default(&host.files().logging().dispatch(), || {
            tracing::error!(target: "trove::host", operation = "run", error = %error, "host stopped with an error");
        });
    }
    #[cfg(target_os = "macos")]
    let result = match metadata_session {
        Some(session) => Error::combine(result, session.close().await.map_err(Error::from)),
        None => result,
    };
    Error::combine(result, host.close().await)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cas_root_is_optional_and_global_for_init_and_run() {
        for command in ["init", "run"] {
            let args =
                Args::try_parse_from(["trove-daemon", "--data-root", "/library", command]).unwrap();
            assert!(args.cas_root.is_none());
            for options in [
                vec!["--cas-root", "/external-cas", command],
                vec![command, "--cas-root", "/external-cas"],
            ] {
                let args = Args::try_parse_from(
                    ["trove-daemon", "--data-root", "/library"]
                        .into_iter()
                        .chain(options),
                )
                .unwrap();
                assert_eq!(
                    args.cas_root.as_deref(),
                    Some(std::path::Path::new("/external-cas"))
                );
            }
            assert!(
                Args::try_parse_from([
                    "trove-daemon",
                    "--data-root",
                    "/library",
                    command,
                    "--view",
                    "unused=目录",
                ])
                .is_err()
            );
        }
    }

    #[cfg(target_os = "macos")]
    fn mount_args(command: &str, extra: &[&str]) -> Args {
        mount_args_for(command, "views", extra)
    }

    #[cfg(target_os = "macos")]
    pub(super) fn mount_args_for(command: &str, workspace: &str, extra: &[&str]) -> Args {
        Args::try_parse_from(
            [
                "trove-daemon",
                "--data-root",
                "/private-unused-library",
                command,
                "--workspace-id",
                workspace,
                "--root-item-id",
                "11111111-1111-4111-8111-111111111111",
                "--mount-id",
                "22222222-2222-4222-8222-222222222222",
                "--mount-path",
                "/private-unused-mount",
                "--volume-name",
                "Trove",
                "--uid",
                "501",
                "--gid",
                "20",
            ]
            .into_iter()
            .chain(extra.iter().copied()),
        )
        .unwrap()
    }

    #[cfg(target_os = "macos")]
    #[test]
    fn mount_selections_accept_multiple_views_and_preserve_ordinary_mounts() {
        for command in ["mount-init", "mount"] {
            assert!(
                mount_args(command, &[])
                    .command
                    .mount()
                    .unwrap()
                    .0
                    .views
                    .is_empty()
            );
            let args = mount_args(
                command,
                &[
                    "--cas-root",
                    "/external-cas",
                    "--view",
                    "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa=文件库",
                    "--view",
                    "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb=评分影片",
                ],
            );
            assert_eq!(
                args.cas_root.as_deref(),
                Some(std::path::Path::new("/external-cas"))
            );
            let (options, initialize) = args.command.mount().unwrap();
            assert_eq!(initialize, command == "mount-init");
            assert_eq!(views::parse(&options.views, true).unwrap().len(), 2);
        }
    }

    #[cfg(target_os = "macos")]
    #[tokio::test]
    async fn invalid_view_input_is_rejected_before_opening_host_or_mount() {
        let error = execute(mount_args(
            "mount",
            &["--view", "private-invalid-id=private-name"],
        ))
        .await
        .unwrap_err();
        assert!(matches!(
            error,
            DaemonError::Host(Error::Invalid("--view requires a saved View Item UUID"))
        ));
        assert!(!error.to_string().contains("private"));
    }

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
