#![forbid(unsafe_code)]
#[cfg(target_os = "macos")]
mod config;
#[cfg(target_os = "macos")]
#[path = "../host_support/mod.rs"]
mod host_support;
#[cfg(target_os = "macos")]
mod pair;
#[cfg(target_os = "macos")]
#[path = "../writeback/mod.rs"]
pub mod writeback;
#[cfg(target_os = "macos")]
use {
    clap::{Parser, Subcommand},
    host_support::{Error, Result},
    trove_host::TroveHost,
};

#[cfg(target_os = "macos")]
#[derive(Parser)]
#[command(about = "Trove NAS peer and real macOS FSKit mount")]
struct Args {
    #[arg(long)]
    config: std::path::PathBuf,
    #[command(subcommand)]
    command: Command,
}
#[cfg(target_os = "macos")]
#[derive(Subcommand)]
enum Command {
    Init,
    Pair,
    MountInit,
    Mount,
}

#[cfg(target_os = "macos")]
#[tokio::main(worker_threads = 2)]
async fn main() -> std::process::ExitCode {
    match execute(Args::parse()).await {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("Trove NAS mount failed: {error}");
            std::process::ExitCode::FAILURE
        }
    }
}

#[cfg(target_os = "macos")]
async fn execute(args: Args) -> Result<()> {
    // Startup is awaited rather than raced/dropped on signal. TroveHost owns
    // startup and mount work; a queued signal enters its normal drain path.
    let mut signals = weft_host::Signals::install()
        .map_err(|error| Error::io("install shutdown signals", error))?;
    let config = tokio::task::spawn_blocking(move || config::Config::read(&args.config)).await??;
    let peer = if matches!(args.command, Command::Init) {
        None
    } else {
        let path = config.pair_file.clone();
        let workspace = config.workspace_id.clone();
        Some(tokio::task::spawn_blocking(move || pair::Pair::read(&path, &workspace)).await??)
    };
    let opened = match args.command {
        Command::Init => TroveHost::initialize(config.host()).await,
        Command::Pair => TroveHost::open(config.host()).await,
        Command::MountInit | Command::Mount => TroveHost::open_for_mount(config.host(), None).await,
    };
    let host = match opened {
        Ok(host) => host,
        Err(error) => {
            if let Some(peer) = &peer {
                peer.close().await;
            }
            return Err(error.into());
        }
    };
    let mut writeback_role = None;
    let result = async {
        host.files().logging().install_global()?;
        if matches!(args.command, Command::Init) {
            println!("{}", serde_json::json!({"initialized": true, "node_id": host.files().owner().identity()}));
            return Ok(());
        }
        let peer = peer.as_ref().expect("configured peer");
        // Persist and start formal metadata synchronization; never select file bytes.
        peer.save(&host.files().owner()).await?;
        if matches!(args.command, Command::Pair) {
            println!("{{\"pair_saved\":true}}");
            return Ok(());
        }
        if let Some(writeback) = &config.writeback {
            writeback_role = Some(writeback::mac::MacRole::listen(
                host.clone(), writeback.clone(), weft_core::items::ItemSpaceKey {
                    app_id: "trove".into(), workspace_id: config.workspace_id.clone(),
                }, config.mount_id.clone(), peer.pairing_id().to_owned(),
            ).await?);
        }
        tokio::select! {
            result = wait_root(&host, &config) => result?,
            error = host.wait_file_services_failure() => return Err(error.into()),
            result = async {
                match &writeback_role {
                    Some(role) => role.wait_stopped().await,
                    None => futures::future::pending().await,
                }
            } => return result,
            _ = signals.wait() => return Ok(()),
        }
        let mounted = tokio::select! {
            result = async {
                if matches!(args.command, Command::MountInit) {
                    host.initialize_mount(config.mount(peer.client())).await
                } else { host.open_mount(config.mount(peer.client())).await }
            } => result?,
            error = host.wait_file_services_failure() => return Err(error.into()),
            _ = signals.wait() => return Ok(()),
            result = async {
                match &writeback_role {
                    Some(role) => role.wait_stopped().await,
                    None => futures::future::pending().await,
                }
            } => return result,
        };
        let endpoints = host.listen()?;
        println!(
            "{}",
            serde_json::json!({
                "management_socket": endpoints.management, "platform_socket": endpoints.platform,
                "mount_path": mounted.path, "mount_id": mounted.info.session.mount_id,
                "mount_session": mounted.info.session.session_id,
                "writeback_listen": writeback_role.as_ref().map(|role| role.listen),
            })
        );
        let mut status = match &writeback_role {
            Some(role) => Some(role.start_coordinator()?),
            None => None,
        };
        loop {
            tokio::select! {
                result = host.wait_stopped() => return result.map_err(Error::from),
                _ = signals.wait() => return Ok(()),
                result = async {
                    match &writeback_role {
                        Some(role) => role.wait_stopped().await,
                        None => futures::future::pending().await,
                    }
                } => return result,
                result = async {
                    match &mut status {
                        Some(status) => {
                            status.changed().await.map_err(|_| Error::Invalid("writeback status stopped"))?;
                            Ok::<_, Error>(status.borrow_and_update().clone())
                        },
                        None => futures::future::pending().await,
                    }
                } => println!("{}", serde_json::json!({"writeback": result?})),
            }
        }
    }
    .await;
    // The same authenticated Client outlives actual unmount, publisher and cache
    // drainage. A Client close boolean is not a NAS byte/ACK receipt.
    let result = match writeback_role {
        Some(role) => Error::combine(result, role.close().await),
        None => result,
    };
    let result = Error::combine(result, host.close().await.map_err(Error::from));
    if let Some(peer) = &peer {
        peer.close().await;
    }
    result
}

#[cfg(target_os = "macos")]
async fn wait_root(host: &TroveHost, config: &config::Config) -> Result<()> {
    let owner = host.files().owner();
    let mut changes = owner.changes();
    tokio::time::timeout(
        std::time::Duration::from_secs(config.root_wait_seconds),
        async {
            loop {
                changes.borrow_and_update().clone()?;
                match owner
                    .item_get(weft_core::items::GetItem {
                        space: weft_core::items::ItemSpaceKey {
                            app_id: "trove".into(),
                            workspace_id: config.workspace_id.clone(),
                        },
                        item_id: config.root_item_id.clone(),
                    })
                    .await
                {
                    Ok(item)
                        if item.summary.kind == weft_core::items::ItemContentKind::Metadata
                            && item
                                .summary
                                .types
                                .iter()
                                .any(|t| t == weft_core::items::DIRECTORY_TYPE) =>
                    {
                        return Ok(());
                    }
                    Ok(_) => return Err(Error::Invalid("mount root must be an existing folder")),
                    Err(error) if error.code == weft_core::ErrorCode::NotFound => {}
                    Err(error) => return Err(error.into()),
                }
                changes
                    .changed()
                    .await
                    .map_err(|_| Error::Invalid("local organization stream stopped"))?;
            }
        },
    )
    .await
    .map_err(|_| Error::Invalid("root metadata did not arrive before the configured deadline"))?
}

#[cfg(not(target_os = "macos"))]
fn main() -> std::process::ExitCode {
    eprintln!("Trove NAS mount requires macOS and the installed FSKit extension");
    std::process::ExitCode::FAILURE
}
