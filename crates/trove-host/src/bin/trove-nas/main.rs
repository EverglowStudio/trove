#![forbid(unsafe_code)]
#[cfg(unix)]
mod config;
#[cfg(unix)]
mod executor;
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
    /// Control the running NAS through its existing private platform socket.
    #[command(subcommand)]
    Rollout(trove_host::nas_rollout::Command),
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
    if std::env::args_os()
        .nth(1)
        .is_some_and(|role| role == "executor")
    {
        return match executor::run().await {
            Ok(()) => std::process::ExitCode::SUCCESS,
            Err(_) => std::process::ExitCode::FAILURE,
        };
    }
    match execute(Args::parse()).await {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("Trove NAS failed: {}", runtime::failure_summary(&error));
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
    let initialize = matches!(args.command, Command::Init);
    let host = match args.command {
        Command::Rollout(command) => {
            let status = tokio::select! {
                result = command.execute(config.data_root.join("platform.sock")) => result?,
                _ = signals.wait() => return Err(Error::Invalid("NAS rollout result unconfirmed")),
            };
            println!(
                "{}",
                serde_json::to_string(&status)
                    .map_err(|_| Error::Invalid("cannot encode rollout status"))?
            );
            return Ok(());
        }
        Command::Init => NasHost::initialize(config).await?,
        Command::Run {
            image_tools_config,
            video_tools_config,
            legacy_import_shells,
        } => {
            if !legacy_import_shells.is_empty() {
                config.legacy_import_shells.extend(legacy_import_shells);
                config.validate()?;
            }
            match (image_tools_config, video_tools_config) {
                (None, None) => NasHost::open(config).await?,
                (Some(path), None) => {
                    let tools =
                        tokio::task::spawn_blocking(move || image_tools::read(&path)).await??;
                    NasHost::open_with_image_preview(config, tools).await?
                }
                (image, Some(path)) => {
                    let video =
                        tokio::task::spawn_blocking(move || video_tools::read(&path)).await??;
                    let image = match image {
                        Some(path) => Some(
                            tokio::task::spawn_blocking(move || image_tools::read(&path)).await??,
                        ),
                        None => None,
                    };
                    NasHost::open_with_remote_remux(config, image, video).await?
                }
            }
        }
    };
    let result: Result<()> = async {
        host.logging().install_global()?;
        if initialize {
            println!(
                "{}",
                serde_json::json!({"initialized": true, "node_id": host.owner().identity()})
            );
            Ok(())
        } else {
            // A real PG/Management query must work before announcing readiness.
            host.management().routes().await?;
            let endpoints = host
                .endpoints()
                .ok_or(Error::Invalid("NAS listeners missing"))?;
            println!(
                "{}",
                serde_json::json!({
                    "management_socket": endpoints.management_socket,
                    "platform_socket": endpoints.platform_socket,
                    "listen": endpoints.listen,
                    "health": endpoints.health,
                    "writeback_enabled": host.receiver().is_some(),
                    "image_preview_enabled": host.image_preview_enabled(),
                    "remote_remux_enabled": host.remote_remux_enabled(),
                })
            );
            Ok(())
        }
    }
    .await;
    if result.is_ok() && !initialize {
        tokio::select! {
            // Both methods observe the same owned shutdown, including cleanup.
            stopped = host.wait_stopped() => return stopped,
            _ = signals.wait() => {}
        }
    }
    Error::combine(result, host.close().await)
}

#[cfg(not(unix))]
fn main() -> std::process::ExitCode {
    eprintln!("Trove NAS requires a Unix host");
    std::process::ExitCode::FAILURE
}

#[cfg(all(test, unix))]
fn parse_rollout(args: &[&str]) -> std::result::Result<Args, clap::Error> {
    Args::try_parse_from(
        ["trove-nas", "--config", "/config/nas.json", "rollout"]
            .into_iter()
            .chain(args.iter().copied()),
    )
}

#[cfg(all(test, unix))]
#[test]
fn rollout_takes_the_release_or_exact_plugin_version_as_positional_arguments() {
    for arguments in [
        &["plugin-status"][..],
        &["plugin-activate", "v2"],
        &["plugin-select", "trove.fixture", "build-1"],
        &["plugin-retire", "trove.fixture", "build-2"],
    ] {
        let args = parse_rollout(arguments).unwrap();
        assert!(matches!(args.command, Command::Rollout(_)));
    }
}

#[cfg(all(test, unix))]
#[test]
fn discovery_stats_requires_only_the_exact_plugin_key() {
    let artifact = "ab01".repeat(16);
    let args = [
        "discovery-stats",
        "--plugin-id",
        "trove.fixture",
        "--artifact",
        &artifact,
    ];
    let Command::Rollout(trove_host::nas_rollout::Command::DiscoveryStats {
        plugin_id,
        artifact: selected,
    }) = parse_rollout(&args).unwrap().command
    else {
        panic!("expected discovery statistics");
    };
    assert_eq!(plugin_id, "trove.fixture");
    assert_eq!(selected, artifact);
    assert!(parse_rollout(&args[..3]).is_err());
    assert!(parse_rollout(&["discovery-stats", "--artifact", &artifact]).is_err());
    for invalid in ["", "bad\nkey", &"x".repeat(257)] {
        assert!(parse_rollout(&[&args[..4], &[invalid]].concat()).is_err());
    }
    for extra in ["--account", "--context", "--action"] {
        assert!(parse_rollout(&[&args[..], &[extra, "value"]].concat()).is_err());
    }
}

#[cfg(all(test, unix))]
#[test]
fn rollout_drain_requires_bounded_timeout_or_one_token() {
    for timeout in ["1", "900000"] {
        assert!(parse_rollout(&["drain-begin", timeout]).is_ok());
    }
    for invalid in ["0", "900001", "-1", "1.5"] {
        assert!(parse_rollout(&["drain-begin", invalid]).is_err());
    }
    for operation in ["drain-status", "drain-resume", "drain-seal"] {
        assert!(parse_rollout(&[operation, "token"]).is_ok());
        assert!(parse_rollout(&[operation]).is_err());
        assert!(parse_rollout(&[operation, "token", "extra"]).is_err());
    }
}

#[cfg(all(test, unix))]
#[test]
fn rollout_executor_accepts_lowercase_digests_and_selects_builtin_only_for_rollback() {
    assert!(parse_rollout(&["executor-status"]).is_ok());
    let digest = "ab01".repeat(16);
    for operation in ["executor-activate", "executor-select", "executor-retire"] {
        assert!(parse_rollout(&[operation, &digest]).is_ok());
        assert_eq!(
            parse_rollout(&[operation, "builtin"]).is_ok(),
            operation == "executor-select"
        );
        for invalid in [
            &digest[..63],
            &digest.to_uppercase(),
            &"g".repeat(64),
            "../binary",
        ] {
            assert!(parse_rollout(&[operation, invalid]).is_err());
        }
    }
}
