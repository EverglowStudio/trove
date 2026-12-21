use clap::{Args as ClapArgs, Parser, Subcommand};
use std::{
    path::{Path, PathBuf},
    process::ExitCode,
    sync::Arc,
    time::Duration,
};
#[cfg(target_os = "macos")]
use trove_host::mount::RemoteVolume;
use trove_host::{
    Config, Error, Result, TroveHost,
    progress::{ProgressCursor, ProgressEmitter, ProgressUpdate},
    sync_init::{
        DEFAULT_POLL_INTERVAL_MS, FrozenTarget, SyncError, SyncInitOptions, parse_target_json,
        run_sync_init,
    },
};
use weft_core::items::ItemSpaceKey;
use weft_plugin_host::{Endpoint, Executable, Registration};

use trove_host::startup_plugins as plugins;
#[path = "cli/browser_bridge.rs"]
mod browser_bridge;
#[cfg(target_os = "macos")]
#[path = "cli/pull.rs"]
mod pull;
#[path = "cli/remote_read.rs"]
mod remote_read;
#[cfg(all(target_os = "macos", test))]
#[path = "cli/remote_read_tests.rs"]
mod remote_read_tests;
#[path = "cli/views.rs"]
mod views;

const MAX_TARGET_VERSION_BYTES: u64 = 1024 * 1024;

#[derive(Parser)]
#[command(
    name = "trove-daemon",
    about = "Own a local Trove library and its private Connect sockets"
)]
struct Args {
    /// A new root for init, or an existing current library for other commands.
    #[arg(long)]
    data_root: Option<PathBuf>,
    /// Explicit external CAS binding; reuse the same directory on every open.
    #[arg(long, global = true, value_name = "DIRECTORY")]
    cas_root: Option<PathBuf>,
    /// Optional run-scoped JSON progress heartbeat file written atomically.
    #[arg(long, global = true, value_name = "FILE")]
    progress_file: Option<PathBuf>,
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
    /// Synchronize an existing library against one explicitly specified candidate peer
    /// using vector-version prefix coverage, verify readiness, run SQLite ANALYZE, and drain cleanly.
    SyncInit(Box<SyncInitArgs>),
    /// Initialize a new mount domain in an existing library, then mount it.
    #[cfg(target_os = "macos")]
    MountInit(Box<MountArgs>),
    /// Strictly reopen an existing mount domain, then mount it.
    #[cfg(target_os = "macos")]
    Mount(Box<MountArgs>),
    /// View management utilities (isolated M01-M03 migration rehearsal).
    Views(ViewsArgs),
}

#[derive(ClapArgs)]
struct ViewsArgs {
    #[command(subcommand)]
    command: views::ViewsCommand,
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
    /// Attach the Native Messaging browser bridge using a private JSON configuration file.
    #[arg(long, value_name = "FILE")]
    browser_bridge: Option<PathBuf>,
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
    /// Explicitly authorize a legacy import shell provider slug for controlled work/member promotion.
    #[arg(long = "legacy-import-shell", value_name = "SLUG")]
    legacy_import_shells: Vec<String>,
}

#[derive(ClapArgs)]
struct SyncInitArgs {
    /// Private JSON mapping the local Item workspace to the candidate HTTPS peer.
    #[arg(long, value_name = "FILE")]
    remote_read_config: PathBuf,
    /// Existing Item workspace; app_id is always trove.
    #[arg(long)]
    workspace_id: String,
    /// Optional JSON file specifying a frozen target applied_version vector (and optional epoch).
    #[arg(long, value_name = "FILE")]
    target_version: Option<PathBuf>,
    /// Optional root folder Item UUID to verify after sync convergence.
    #[arg(long)]
    root_item_id: Option<String>,
    /// Optional `trove:view` Item UUID(s) to verify after sync convergence.
    #[arg(long = "view", value_name = "UUID")]
    views: Vec<String>,
    /// Optional work_body Item UUID(s) to select and verify ready after sync convergence.
    #[arg(long = "work-body", value_name = "UUID")]
    work_bodies: Vec<String>,
    /// Select and verify every replicated work_body item in the workspace.
    #[arg(long)]
    select_all_work_bodies: bool,
    /// Maximum seconds to wait for sync convergence and post-sync verification.
    #[arg(long, default_value_t = 1800)]
    timeout_seconds: u64,
    /// Poll interval in milliseconds (bounded 10..=5000; defaults to 5000).
    #[arg(long, default_value_t = DEFAULT_POLL_INTERVAL_MS)]
    poll_interval_ms: u64,
}

impl SyncInitArgs {
    async fn load_target(&self) -> Result<Option<FrozenTarget>> {
        let Some(path) = self.target_version.clone() else {
            return Ok(None);
        };
        let space = ItemSpaceKey {
            app_id: "trove".into(),
            workspace_id: self.workspace_id.clone(),
        };
        tokio::task::spawn_blocking(move || -> Result<FrozenTarget> {
            use std::io::Read;
            let meta = std::fs::metadata(&path)?;
            if !meta.is_file() || meta.len() > MAX_TARGET_VERSION_BYTES {
                return Err(Error::from(SyncError::InvalidTargetVersion));
            }
            let file = std::fs::File::open(&path)?;
            let mut bytes = Vec::new();
            file.take(MAX_TARGET_VERSION_BYTES + 1)
                .read_to_end(&mut bytes)?;
            if bytes.len() as u64 > MAX_TARGET_VERSION_BYTES {
                return Err(Error::from(SyncError::InvalidTargetVersion));
            }
            parse_target_json(&bytes, &space).map_err(Error::from)
        })
        .await?
        .map(Some)
    }

    fn build_options(&self, frozen_target: Option<FrozenTarget>) -> Result<SyncInitOptions> {
        let options = SyncInitOptions {
            workspace_id: self.workspace_id.clone(),
            frozen_target,
            root_item_id: self.root_item_id.clone(),
            view_ids: self.views.clone(),
            work_body_ids: self.work_bodies.clone(),
            select_all_work_bodies: self.select_all_work_bodies,
            timeout: Duration::from_secs(self.timeout_seconds),
            poll_interval: Duration::from_millis(self.poll_interval_ms),
        };
        options.validate().map_err(Error::from)?;
        Ok(options)
    }

    async fn sync_peer(&self) -> crate::host_support::Result<remote_read::SyncPeer> {
        let path = self.remote_read_config.clone();
        let workspace_id = self.workspace_id.clone();
        let (peer, probe) =
            tokio::task::spawn_blocking(move || remote_read::read_sync_peer(&path, &workspace_id))
                .await??;
        probe.close().await;
        Ok(peer)
    }
}

impl Command {
    fn runtime(&self) -> Option<&RunArgs> {
        match self {
            Self::Init | Self::SyncInit(_) | Self::Views(_) => None,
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

    fn protected_progress_targets(&self) -> Vec<&Path> {
        let mut protected = Vec::new();
        if let Some(runtime) = self.runtime() {
            #[cfg(target_os = "macos")]
            if let Some(path) = runtime.subscription_pull.as_deref() {
                protected.push(path);
            }
            if let Some(path) = runtime.plugins.as_deref() {
                protected.push(path);
            }
            if let Some(path) = runtime.browser_bridge.as_deref() {
                protected.push(path);
            }
            if let Some(path) = runtime.local_import.as_deref() {
                protected.push(path);
            }
            if let Some(path) = runtime.mihomo_archive.as_deref() {
                protected.push(path);
            }
        }
        match self {
            Self::Init | Self::Run(_) | Self::Views(_) => {}
            Self::SyncInit(sync) => {
                protected.push(sync.remote_read_config.as_path());
                if let Some(path) = sync.target_version.as_deref() {
                    protected.push(path);
                }
            }
            #[cfg(target_os = "macos")]
            Self::MountInit(mount) | Self::Mount(mount) => {
                protected.push(mount.mount_path.as_path());
                if let Some(path) = mount.remote_read_config.as_deref() {
                    protected.push(path);
                }
            }
        }
        protected
    }
}

#[cfg(target_os = "macos")]
#[derive(ClapArgs)]
struct MountArgs {
    /// Keep serving the local library after a clean Finder eject.
    #[arg(long)]
    keep_serving_after_detach: bool,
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
    /// Publish a `trove:view` mount or its visible subdirectory as a read-only child.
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
    #[error("remote read configuration: {0}")]
    RemoteRead(#[from] crate::host_support::Error),
    #[error("browser bridge configuration: {0}")]
    BrowserBridge(crate::host_support::Error),
}

pub async fn main() -> ExitCode {
    match execute(Args::parse()).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            // Never print provider context, database URLs or executable arguments.
            eprintln!("Trove host failed: {error}");
            match &error {
                DaemonError::Host(error) => report_cleanup_causes(error, 0),
                DaemonError::RemoteRead(_) | DaemonError::BrowserBridge(_) => {}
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
    if let Command::Views(views_args) = args.command {
        if args.data_root.is_some() || args.cas_root.is_some() || args.progress_file.is_some() {
            return Err(DaemonError::Host(Error::Invalid(
                "views subcommands use their own target flags and do not accept --data-root, --cas-root, or --progress-file",
            )));
        }
        return views::run_command(views_args.command)
            .await
            .map_err(DaemonError::Host);
    }
    let data_root = args
        .data_root
        .clone()
        .ok_or(DaemonError::Host(Error::Invalid("--data-root is required")))?;
    // Install handlers before reading the peer or opening the library. A signal
    // during bounded startup stays queued for the normal close path.
    let signals = weft_host::Signals::install().map_err(Error::from)?;
    let progress = {
        let protected = args.command.protected_progress_targets();
        args.progress_file
            .clone()
            .map(|path| {
                ProgressEmitter::new_validated(
                    path,
                    &data_root,
                    args.cas_root.as_deref(),
                    &protected,
                )
            })
            .transpose()?
    };

    if let Command::SyncInit(options) = args.command {
        let frozen_target = options.load_target().await?;
        let sync_options = options.build_options(frozen_target)?;
        let sync_peer = options.sync_peer().await?;
        if let Some(emitter) = progress.as_ref() {
            let extra: Vec<&Path> = sync_peer
                .protected_files
                .iter()
                .map(PathBuf::as_path)
                .collect();
            emitter.ensure_not_protected(&extra)?;
        }
        let config = Config {
            files: weft_file_host::Config {
                data_root,
                ingest: weft_ingest::Config {
                    provider_capacity: Default::default(),
                    lease_ms: 30_000,
                    call_timeout: Duration::from_secs(3600),
                    max_staging_bytes: args.staging_bytes,
                },
                log_filter: args.log_filter,
            },
            routes: None,
        };
        return run_sync_command(
            config,
            args.cas_root,
            sync_peer,
            sync_options,
            progress,
            signals,
        )
        .await
        .map_err(DaemonError::Host);
    }

    #[cfg(target_os = "macos")]
    let mut remote = match args.command.mount() {
        Some((options, _)) => options.remote_read().await?,
        None => None,
    };
    let browser_bridge_path = args
        .command
        .runtime()
        .and_then(|runtime| runtime.browser_bridge.clone());
    let mut browser_bridge = match browser_bridge_path {
        Some(path) => match browser_bridge::load(path).await {
            Ok(prepared) => Some(prepared),
            Err(error) => {
                #[cfg(target_os = "macos")]
                if let Some(peer) = remote {
                    peer.volume.close().await;
                }
                return Err(DaemonError::BrowserBridge(error));
            }
        },
        None => None,
    };
    let extra_check = if let Some(emitter) = progress.as_ref() {
        let mut extra: Vec<&Path> = Vec::new();
        #[cfg(target_os = "macos")]
        if let Some(peer) = remote.as_ref() {
            extra.extend(peer.protected_files.iter().map(PathBuf::as_path));
        }
        if let Some(bridge) = browser_bridge.as_ref() {
            extra.extend(bridge.protected_files.iter().map(PathBuf::as_path));
        }
        if extra.is_empty() {
            Ok(())
        } else {
            emitter.ensure_not_protected(&extra)
        }
    } else {
        Ok(())
    };
    let result = match extra_check {
        Ok(()) => run(
            data_root,
            args,
            signals,
            progress,
            browser_bridge.take(),
            #[cfg(target_os = "macos")]
            remote.as_mut(),
        )
        .await
        .map_err(DaemonError::Host),
        Err(error) => {
            if let Some(bridge) = browser_bridge.take() {
                bridge.close_clients().await;
            }
            Err(DaemonError::Host(error))
        }
    };
    #[cfg(target_os = "macos")]
    if let Some(peer) = remote {
        // Host close has joined unmount and file-cache reads, even on a startup
        // or signal exit. HTTPS does not support a server cleanup ACK.
        peer.volume.close().await;
    }
    result
}

async fn run_sync_command(
    config: Config,
    cas_root: Option<PathBuf>,
    sync_peer: remote_read::SyncPeer,
    sync_options: SyncInitOptions,
    progress: Option<ProgressEmitter>,
    mut signals: weft_host::Signals,
) -> Result<()> {
    let host = TroveHost::open_for_sync(config, cas_root, sync_peer.route.clone()).await?;
    let result = async {
        host.files()
            .logging()
            .install_global()
            .map_err(|error| weft_file_host::Error::LoggingInit(Arc::new(error)))?;
        let cancel = tokio_util::sync::CancellationToken::new();
        let sync_cancel = cancel.clone();
        let sync_future = run_sync_init(
            &host,
            sync_peer.route,
            sync_peer.record,
            sync_options,
            progress.as_ref(),
            sync_cancel,
        );
        tokio::pin!(sync_future);
        let report = tokio::select! {
            result = &mut sync_future => result?,
            _ = signals.wait() => {
                cancel.cancel();
                sync_future.await?
            }
        };
        let encoded = serde_json::to_string(&report)
            .map_err(|_| Error::Invalid("failed to serialize sync-init report"))?;
        println!("{encoded}");
        Ok(())
    }
    .await;
    if let Err(error) = &result {
        tracing::dispatcher::with_default(&host.files().logging().dispatch(), || {
            tracing::error!(
                target: "trove::host",
                operation = "sync_init",
                error = %error,
                "standalone initial sync stopped with an error"
            );
        });
    }
    Error::combine(result, host.close().await)
}

async fn run(
    data_root: PathBuf,
    args: Args,
    mut signals: weft_host::Signals,
    progress: Option<ProgressEmitter>,
    mut browser_bridge: Option<browser_bridge::PreparedBridge>,
    #[cfg(target_os = "macos")] mut remote: Option<&mut remote_read::MountPeer>,
) -> Result<()> {
    struct PreparedRun {
        #[cfg(target_os = "macos")]
        views: Vec<views::Selection>,
        plugins: Option<plugins::Manifest>,
        host: Arc<TroveHost>,
    }
    let prepared = async {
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
        let mut promotion_policy = trove_management::PromotionSourcePolicy::standard();
        if let Some(runtime) = args.command.runtime() {
            for slug in &runtime.legacy_import_shells {
                promotion_policy = promotion_policy
                    .with_legacy_import_shell(slug)
                    .map_err(|_| Error::Invalid("invalid --legacy-import-shell provider slug"))?;
            }
        }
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
                    directory: data_root.join("routes"),
                    controller: *route_controller,
                })
            }
            _ => None,
        };
        let config = Config {
            files: weft_file_host::Config {
                data_root,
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
            (Command::Init, Some(cas_root)) => {
                TroveHost::initialize_with_cas(config, cas_root).await?
            }
            (Command::Init, None) => TroveHost::initialize(config).await?,
            (_, Some(cas_root)) => TroveHost::open_with_cas(config, cas_root).await?,
            (_, None) => TroveHost::open(config).await?,
        };
        host.management().set_promotion_policy(promotion_policy);
        Ok::<_, Error>(PreparedRun {
            #[cfg(target_os = "macos")]
            views,
            plugins,
            host,
        })
    }
    .await;
    let PreparedRun {
        #[cfg(target_os = "macos")]
        views,
        plugins,
        host,
    } = match prepared {
        Ok(value) => value,
        Err(error) => {
            if let Some(bridge) = browser_bridge.take() {
                bridge.close_clients().await;
            }
            return Err(error);
        }
    };
    let mut browser_bridge_live: Option<Arc<trove_host::browser_capture::NativeBridge>> = None;
    #[cfg(target_os = "macos")]
    let mut metadata_session = None;
    let mut signal_shutdown = false;
    let result = async {
        host.files().logging().install_global().map_err(|error| weft_file_host::Error::LoggingInit(Arc::new(error)))?;
        match args.command {
            Command::Init => { println!("{{\"initialized\":true}}"); Ok(()) },
            Command::SyncInit(_) | Command::Views(_) => unreachable!("sync-init and views are dispatched before ordinary daemon startup"),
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
                if let Some(bridge_config) = browser_bridge
                    .as_mut()
                    .and_then(browser_bridge::PreparedBridge::take_config)
                {
                    browser_bridge_live = Some(host.enable_native_browser_bridge(bridge_config)?);
                }
                #[cfg(target_os = "macos")]
                let mounted = if let Some((options, initialize)) = command.mount() {
                    if let Some(peer) = remote.as_deref_mut() {
                        metadata_session = peer.start_metadata(&host.files().owner()).await?;
                    }
                    let volume = remote.as_ref().map(|peer| &peer.volume);
                    let startup_views = host.begin_view_publication_window();
                    let mounted = tokio::select! {
                        result = async {
                            if metadata_session.is_some() {
                                if let Some(emitter) = progress.as_ref() {
                                    emitter.emit(ProgressUpdate {
                                        phase: "waiting_inputs",
                                        view: None,
                                        items_done: 0,
                                        pages_done: 0,
                                        pending: u32::try_from(views.len() + 1).unwrap_or(u32::MAX),
                                        cursor: ProgressCursor::MountInputs,
                                    })?;
                                }
                                let ids: Vec<_> = views.iter().map(|selection| selection.item_id.as_str()).collect();
                                trove_host::mount::wait_for_inputs(&host, &options.workspace_id, &options.root_item_id, &ids, Duration::from_secs(120)).await?;
                            }
                            if let Some(emitter) = progress.as_ref() {
                                emitter.emit(ProgressUpdate {
                                    phase: "mounting",
                                    view: None,
                                    items_done: 0,
                                    pages_done: 0,
                                    pending: 0,
                                    cursor: ProgressCursor::FskitMount,
                                })?;
                            }
                            if initialize { host.initialize_mount(options.config(volume)).await }
                            else { host.open_mount(options.config(volume)).await }
                        } => result?,
                        error = host.wait_file_services_failure() => return Err(error),
                        _ = signals.wait() => {
                            signal_shutdown = true;
                            return Ok(());
                        }
                    };
                    tokio::select! {
                        result = views::publish(&host, &mounted, &options.workspace_id, &views, progress.as_ref()) => result?,
                        result = host.wait_mount_stopped() => return result,
                        _ = signals.wait() => {
                            signal_shutdown = true;
                            return Ok(());
                        }
                    }
                    drop(startup_views);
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
                if let Some(emitter) = progress.as_ref() {
                    emitter.emit(ProgressUpdate {
                        phase: "serving",
                        view: None,
                        items_done: 0,
                        pages_done: 0,
                        pending: 0,
                        cursor: ProgressCursor::Serving,
                    })?;
                }
                let serving = async {
                    #[cfg(target_os = "macos")]
                    if command.mount().is_some_and(|(args, _)| args.keep_serving_after_detach) {
                        return host.wait_shared_stopped().await;
                    }
                    host.wait_stopped().await
                };
                #[cfg(target_os = "macos")]
                if let Some(path) = &command.runtime().expect("run command").subscription_pull {
                    return pull::serve(path, &host, &mut signals, args.staging_bytes, status, serving).await;
                }
                weft_host::announce(status).map_err(Error::from)?;
                tokio::select! {
                    result = serving => result,
                    _ = signals.wait() => {
                        signal_shutdown = true;
                        Ok(())
                    }
                }
            }
        }
    }.await;
    if let Err(error) = &result {
        tracing::dispatcher::with_default(&host.files().logging().dispatch(), || {
            tracing::error!(target: "trove::host", operation = "run", error = %error, "host stopped with an error");
        });
    }
    let result = match browser_bridge_live.take() {
        Some(bridge) => Error::combine(result, bridge.close().await),
        None => result,
    };
    if let Some(prepared) = browser_bridge.take() {
        prepared.close_clients().await;
    }
    #[cfg(target_os = "macos")]
    let result = match metadata_session {
        Some(session) => Error::combine(result, session.close().await.map_err(Error::from)),
        None => result,
    };
    finalize_shutdown(result, host.close().await, signal_shutdown)
}

/// Treat `Error::MountCancelled` during an operator-initiated signal shutdown
/// (`SIGTERM`/`SIGINT`) as a clean exit (`0`) so macOS LaunchAgents configured
/// with `KeepAlive: { SuccessfulExit: False }` do not respawn on graceful stop.
fn finalize_shutdown(
    run_result: Result<()>,
    close_result: Result<()>,
    signal_shutdown: bool,
) -> Result<()> {
    let close_result = match close_result {
        #[cfg(target_os = "macos")]
        Err(Error::MountCancelled) if signal_shutdown => Ok(()),
        other => other,
    };
    Error::combine(run_result, close_result)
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
            assert!(args.progress_file.is_none());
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

    #[test]
    fn sync_init_cli_parses_all_options_and_global_flags() {
        let args = Args::try_parse_from([
            "trove-daemon",
            "--data-root",
            "/library",
            "sync-init",
            "--cas-root",
            "/external-cas",
            "--progress-file",
            "/tmp/sync.heartbeat.json",
            "--remote-read-config",
            "/private/remote-read.json",
            "--workspace-id",
            "candidate-ws",
            "--target-version",
            "/private/target.json",
            "--root-item-id",
            "11111111-1111-4111-8111-111111111111",
            "--view",
            "22222222-2222-4222-8222-222222222222",
            "--view",
            "33333333-3333-4333-8333-333333333333",
            "--work-body",
            "44444444-4444-4444-8444-444444444444",
            "--select-all-work-bodies",
            "--timeout-seconds",
            "300",
            "--poll-interval-ms",
            "100",
        ])
        .unwrap();
        assert_eq!(
            args.cas_root.as_deref(),
            Some(std::path::Path::new("/external-cas"))
        );
        assert_eq!(
            args.progress_file.as_deref(),
            Some(std::path::Path::new("/tmp/sync.heartbeat.json"))
        );
        let Command::SyncInit(sync) = args.command else {
            panic!("expected sync-init command");
        };
        assert_eq!(sync.workspace_id, "candidate-ws");
        assert_eq!(
            sync.remote_read_config,
            PathBuf::from("/private/remote-read.json")
        );
        assert_eq!(
            sync.target_version,
            Some(PathBuf::from("/private/target.json"))
        );
        assert_eq!(
            sync.root_item_id.as_deref(),
            Some("11111111-1111-4111-8111-111111111111")
        );
        assert_eq!(sync.views.len(), 2);
        assert_eq!(sync.work_bodies.len(), 1);
        assert!(sync.select_all_work_bodies);
        assert_eq!(sync.timeout_seconds, 300);
        assert_eq!(sync.poll_interval_ms, 100);

        // sync-init rejects mount-only flags.
        assert!(
            Args::try_parse_from([
                "trove-daemon",
                "--data-root",
                "/library",
                "sync-init",
                "--remote-read-config",
                "/private/remote-read.json",
                "--workspace-id",
                "ws",
                "--mount-path",
                "/mnt",
            ])
            .is_err()
        );
    }

    #[test]
    fn sync_init_cli_defaults_to_5000ms_poll_interval() {
        let args = Args::try_parse_from([
            "trove-daemon",
            "--data-root",
            "/library",
            "sync-init",
            "--remote-read-config",
            "/private/remote-read.json",
            "--workspace-id",
            "candidate-ws",
        ])
        .unwrap();
        let Command::SyncInit(sync) = args.command else {
            panic!("expected sync-init command");
        };
        assert_eq!(sync.poll_interval_ms, DEFAULT_POLL_INTERVAL_MS);
        assert_eq!(sync.poll_interval_ms, 5_000);
        let options = sync.build_options(None).unwrap();
        assert_eq!(options.poll_interval, Duration::from_millis(5_000));
    }

    #[tokio::test]
    async fn sync_init_rejects_invalid_inputs_before_opening_library_or_peer() {
        let temp = tempfile::tempdir().unwrap();
        let args = Args::try_parse_from([
            "trove-daemon",
            "--data-root",
            temp.path().join("absent-library").to_str().unwrap(),
            "sync-init",
            "--remote-read-config",
            temp.path().join("absent-peer.json").to_str().unwrap(),
            "--workspace-id",
            "candidate-ws",
            "--root-item-id",
            "not-a-uuid",
        ])
        .unwrap();
        let error = execute(args).await.unwrap_err();
        assert!(matches!(
            error,
            DaemonError::Host(Error::SyncInit(ref sync))
                if matches!(sync.as_ref(), SyncError::InvalidInput(_))
        ));
        assert!(!temp.path().join("absent-library").exists());
    }

    #[tokio::test]
    async fn progress_file_rejects_library_sqlite_cas_and_config_collisions_before_touching_disk() {
        let temp = tempfile::tempdir().unwrap();
        let data_root = temp.path().join("library");
        let cas_root = temp.path().join("external-cas");
        std::fs::create_dir_all(&data_root).unwrap();
        std::fs::create_dir_all(&cas_root).unwrap();

        let sqlite = data_root.join("library.sqlite");
        let wal = data_root.join("library.sqlite-wal");
        let remote_cfg = temp.path().join("remote-read.json");
        let target_cfg = temp.path().join("target-version.json");
        std::fs::write(&sqlite, b"sqlite-bytes").unwrap();
        std::fs::write(&wal, b"wal-bytes").unwrap();
        std::fs::write(&remote_cfg, b"{\"sentinel\":\"remote\"}").unwrap();
        std::fs::write(&target_cfg, b"{\"sentinel\":\"target\"}").unwrap();

        for bad_progress in [
            sqlite.clone(),
            wal.clone(),
            cas_root.join("hb.json"),
            remote_cfg.clone(),
            target_cfg.clone(),
        ] {
            let args = Args::try_parse_from([
                "trove-daemon",
                "--data-root",
                data_root.to_str().unwrap(),
                "--cas-root",
                cas_root.to_str().unwrap(),
                "--progress-file",
                bad_progress.to_str().unwrap(),
                "sync-init",
                "--remote-read-config",
                remote_cfg.to_str().unwrap(),
                "--target-version",
                target_cfg.to_str().unwrap(),
                "--workspace-id",
                "candidate-ws",
            ])
            .unwrap();
            let err = execute(args).await.unwrap_err();
            assert!(
                matches!(err, DaemonError::Host(Error::Invalid(_))),
                "expected Error::Invalid for {}, got {err:?}",
                bad_progress.display()
            );
        }

        assert_eq!(std::fs::read(&sqlite).unwrap(), b"sqlite-bytes");
        assert_eq!(std::fs::read(&wal).unwrap(), b"wal-bytes");
        assert_eq!(
            std::fs::read(&remote_cfg).unwrap(),
            b"{\"sentinel\":\"remote\"}"
        );
        assert_eq!(
            std::fs::read(&target_cfg).unwrap(),
            b"{\"sentinel\":\"target\"}"
        );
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
    fn shared_mount_requires_explicit_opt_in() {
        for command in ["mount-init", "mount"] {
            let ordinary = mount_args(command, &[]);
            let shared = mount_args(command, &["--keep-serving-after-detach"]);
            assert!(
                !ordinary
                    .command
                    .mount()
                    .unwrap()
                    .0
                    .keep_serving_after_detach
            );
            assert!(shared.command.mount().unwrap().0.keep_serving_after_detach);
        }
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
            DaemonError::Host(Error::Invalid("--view requires a view Item UUID"))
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

    #[cfg(target_os = "macos")]
    #[test]
    fn signal_shutdown_treats_mount_cancelled_as_clean_exit_for_launchd_keepalive() {
        assert!(finalize_shutdown(Ok(()), Err(Error::MountCancelled), true).is_ok());
        assert!(matches!(
            finalize_shutdown(Ok(()), Err(Error::MountCancelled), false),
            Err(Error::MountCancelled)
        ));
        assert!(matches!(
            finalize_shutdown(Ok(()), Err(Error::Invalid("close failed")), true),
            Err(Error::Invalid("close failed"))
        ));
        assert!(matches!(
            finalize_shutdown(
                Err(Error::Invalid("run failed")),
                Err(Error::MountCancelled),
                true
            ),
            Err(Error::Invalid("run failed"))
        ));
    }

    #[test]
    fn browser_bridge_cli_flag_parses_for_run_and_mount_and_protects_progress_targets() {
        let plain_run =
            Args::try_parse_from(["trove-daemon", "--data-root", "/library", "run"]).unwrap();
        assert!(
            plain_run
                .command
                .runtime()
                .unwrap()
                .browser_bridge
                .is_none()
        );

        let run_args = Args::try_parse_from([
            "trove-daemon",
            "--data-root",
            "/library",
            "run",
            "--browser-bridge",
            "/private/browser-bridge.json",
        ])
        .unwrap();
        assert_eq!(
            run_args
                .command
                .runtime()
                .unwrap()
                .browser_bridge
                .as_deref(),
            Some(Path::new("/private/browser-bridge.json"))
        );
        assert!(
            run_args
                .command
                .protected_progress_targets()
                .contains(&Path::new("/private/browser-bridge.json"))
        );

        #[cfg(target_os = "macos")]
        for command in ["mount", "mount-init"] {
            let args = mount_args(
                command,
                &["--browser-bridge", "/private/browser-bridge.json"],
            );
            assert_eq!(
                args.command.runtime().unwrap().browser_bridge.as_deref(),
                Some(Path::new("/private/browser-bridge.json"))
            );
            assert!(
                args.command
                    .protected_progress_targets()
                    .contains(&Path::new("/private/browser-bridge.json"))
            );
        }

        // init and sync-init do not accept --browser-bridge.
        assert!(
            Args::try_parse_from([
                "trove-daemon",
                "--data-root",
                "/library",
                "init",
                "--browser-bridge",
                "/private/browser-bridge.json",
            ])
            .is_err()
        );
        assert!(
            Args::try_parse_from([
                "trove-daemon",
                "--data-root",
                "/library",
                "sync-init",
                "--remote-read-config",
                "/private/remote-read.json",
                "--workspace-id",
                "ws",
                "--browser-bridge",
                "/private/browser-bridge.json",
            ])
            .is_err()
        );
    }

    #[tokio::test]
    async fn browser_bridge_invalid_config_and_progress_collision_fail_before_opening_library() {
        use std::io::Write;
        use std::os::unix::fs::OpenOptionsExt;

        let temp = tempfile::tempdir().unwrap();
        let root = std::fs::canonicalize(temp.path()).unwrap();
        let absent_library = root.join("absent-library");
        let cfg_path = root.join("bridge.json");

        // 1) Invalid config fails before touching absent_library.
        std::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(&cfg_path)
            .unwrap()
            .write_all(br#"{"extension_origin":"https://bad","local_workspace_id":"ws-local"}"#)
            .unwrap();
        let args = Args::try_parse_from([
            "trove-daemon",
            "--data-root",
            absent_library.to_str().unwrap(),
            "run",
            "--browser-bridge",
            cfg_path.to_str().unwrap(),
        ])
        .unwrap();
        assert!(matches!(
            execute(args).await,
            Err(DaemonError::BrowserBridge(
                crate::host_support::Error::Invalid("invalid browser bridge extension_origin")
            ))
        ));
        assert!(!absent_library.exists());

        // 2) --progress-file colliding with --browser-bridge config is rejected before touching disk.
        let valid_bytes = br#"{"extension_origin":"chrome-extension://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","local_workspace_id":"ws-local"}"#;
        std::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(&cfg_path)
            .unwrap()
            .write_all(valid_bytes)
            .unwrap();
        let args = Args::try_parse_from([
            "trove-daemon",
            "--data-root",
            absent_library.to_str().unwrap(),
            "--progress-file",
            cfg_path.to_str().unwrap(),
            "run",
            "--browser-bridge",
            cfg_path.to_str().unwrap(),
        ])
        .unwrap();
        assert!(matches!(
            execute(args).await,
            Err(DaemonError::Host(Error::Invalid(_)))
        ));
        assert_eq!(std::fs::read(&cfg_path).unwrap(), valid_bytes);
        assert!(!absent_library.exists());

        // 3) --progress-file targeting native_dir (nodes.json, bridge-preferences.json, or any
        //    new file inside native_dir) is strictly rejected before opening library or touching disk.
        let native_dir = root.join("native-dir");
        std::fs::create_dir(&native_dir).unwrap();
        let nodes_path = native_dir.join("nodes.json");
        let prefs_path = native_dir.join("bridge-preferences.json");
        std::fs::write(&nodes_path, br#"{"nodes":[]}"#).unwrap();
        std::fs::write(&prefs_path, br#"{}"#).unwrap();
        let cfg_with_dir = serde_json::to_vec(&serde_json::json!({
            "extension_origin": "chrome-extension://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "native_dir": native_dir,
            "local_workspace_id": "ws-local",
        }))
        .unwrap();
        std::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(&cfg_path)
            .unwrap()
            .write_all(&cfg_with_dir)
            .unwrap();
        for blocked_target in [
            nodes_path.clone(),
            prefs_path.clone(),
            native_dir.join("new-heartbeat.json"),
        ] {
            let args = Args::try_parse_from([
                "trove-daemon",
                "--data-root",
                absent_library.to_str().unwrap(),
                "--progress-file",
                blocked_target.to_str().unwrap(),
                "run",
                "--browser-bridge",
                cfg_path.to_str().unwrap(),
            ])
            .unwrap();
            assert!(
                matches!(
                    execute(args).await,
                    Err(DaemonError::Host(Error::Invalid(_)))
                ),
                "expected native_dir progress target {} to be rejected",
                blocked_target.display()
            );
        }
        assert_eq!(std::fs::read(&nodes_path).unwrap(), br#"{"nodes":[]}"#);
        assert_eq!(std::fs::read(&prefs_path).unwrap(), br#"{}"#);
        assert!(!native_dir.join("new-heartbeat.json").exists());
        assert!(!absent_library.exists());
    }

    #[test]
    fn views_migrate_rehearsal_cli_parses_without_data_root_and_rejects_data_root_conflict() {
        let args = Args::try_parse_from([
            "trove-daemon",
            "views",
            "migrate-rehearsal",
            "--snapshot",
            "/tmp/legacy.json",
            "--target-root",
            "/tmp/rehearsal",
            "--workspace",
            "rehearsal-ws",
        ])
        .unwrap();
        assert!(args.data_root.is_none());
        let Command::Views(views_args) = args.command else {
            panic!("expected views subcommand");
        };
        let views::ViewsCommand::MigrateRehearsal(rehearsal) = views_args.command else {
            panic!("expected migrate-rehearsal subcommand");
        };
        assert_eq!(rehearsal.snapshot, PathBuf::from("/tmp/legacy.json"));
        assert_eq!(rehearsal.target_root, PathBuf::from("/tmp/rehearsal"));
        assert_eq!(rehearsal.workspace, "rehearsal-ws");
        assert!(!rehearsal.dry_run);

        let dry_args = Args::try_parse_from([
            "trove-daemon",
            "views",
            "migrate-dry-run",
            "--snapshot",
            "/tmp/legacy.json",
            "--platform-socket",
            "/tmp/platform.sock",
            "--workspace",
            "rehearsal-ws",
        ])
        .unwrap();
        let Command::Views(dry_views) = dry_args.command else {
            panic!("expected views subcommand");
        };
        let views::ViewsCommand::MigrateDryRun(dry) = dry_views.command else {
            panic!("expected migrate-dry-run subcommand");
        };
        assert_eq!(dry.snapshot, PathBuf::from("/tmp/legacy.json"));
        assert_eq!(
            dry.platform_socket,
            Some(PathBuf::from("/tmp/platform.sock"))
        );
        assert!(dry.library_root.is_none());
        assert_eq!(dry.workspace, "rehearsal-ws");
    }
}
