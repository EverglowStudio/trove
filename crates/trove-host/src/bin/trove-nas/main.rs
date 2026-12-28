#![forbid(unsafe_code)]

// The integration crates reuse these modules but run their own contracts.
#[cfg(all(unix, test))]
macro_rules! nas_unit_tests {
    ($name:ident, $file:literal) => {
        #[path = $file]
        mod $name;
    };
    ($($item:item)*) => {
        mod tests {
            $($item)*
        }
    };
}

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
    runtime::{NasHost, RollingOptions},
    std::{
        collections::BTreeMap,
        net::SocketAddr,
        path::{Component, Path, PathBuf},
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
        time::Duration,
    },
    tokio::sync::oneshot,
    tokio_util::sync::CancellationToken,
    trove_host::rolling::{
        BackendTarget, Ingress, IngressConfig, SlotEndpoints, TransferSpec, TransferWorker,
        WorkerSupervisor,
    },
};

#[cfg(unix)]
pub const BUILD_VARIANT: &str = match option_env!("TROVE_NAS_BUILD_VARIANT") {
    Some(v) => v,
    None => "default",
};
#[cfg(unix)]
const DEFAULT_DRAIN_GRACE_SECS: u64 = 30;
#[cfg(unix)]
const DEFAULT_HOLD_MS: u64 = 5_000;

#[cfg(unix)]
#[derive(Parser)]
#[command(
    about = "Trove NAS PG/CAS role; private file configuration only",
    version = BUILD_VARIANT
)]
struct Args {
    #[arg(long)]
    config: Option<PathBuf>,
    #[command(subcommand)]
    command: Command,
}

#[cfg(unix)]
fn parse_rolling_slot(value: &str) -> std::result::Result<String, &'static str> {
    if matches!(value, "blue" | "green" | "primary") {
        Ok(value.to_owned())
    } else {
        Err("slot must be 'blue', 'green', or 'primary'")
    }
}

#[cfg(unix)]
fn parse_loopback_addr(value: &str) -> std::result::Result<SocketAddr, &'static str> {
    let addr: SocketAddr = value
        .parse()
        .map_err(|_| "expected a loopback socket address (for example '127.0.0.1:8788')")?;
    if !addr.ip().is_loopback() {
        return Err("health listen address must be a loopback address");
    }
    Ok(addr)
}

#[cfg(unix)]
fn resolve_ingress_health_listen(
    cli: Option<SocketAddr>,
    env_val: Option<&str>,
    config_health_listen: SocketAddr,
) -> Result<SocketAddr> {
    let addr = if let Some(addr) = cli {
        addr
    } else if let Some(raw) = env_val.map(str::trim).filter(|s| !s.is_empty()) {
        raw.parse::<SocketAddr>()
            .map_err(|_| Error::Invalid("TROVE_INGRESS_HEALTH_LISTEN must be a valid SocketAddr"))?
    } else {
        config_health_listen
    };
    if !addr.ip().is_loopback() {
        return Err(Error::Invalid(
            "ingress health_listen must be a loopback address",
        ));
    }
    Ok(addr)
}

#[cfg(unix)]
fn resolve_nas_health_listen(
    cli: Option<SocketAddr>,
    env_val: Option<&str>,
    config_health_listen: SocketAddr,
) -> Result<SocketAddr> {
    let addr = if let Some(addr) = cli {
        addr
    } else if let Some(raw) = env_val.map(str::trim).filter(|s| !s.is_empty()) {
        raw.parse::<SocketAddr>()
            .map_err(|_| Error::Invalid("TROVE_NAS_HEALTH_LISTEN must be a valid SocketAddr"))?
    } else {
        config_health_listen
    };
    if !addr.ip().is_loopback() {
        return Err(Error::Invalid(
            "NAS health_listen must be a loopback address",
        ));
    }
    Ok(addr)
}

#[cfg(unix)]
fn read_committed_supervisor_socket(slots_dir: &Path) -> Option<PathBuf> {
    #[derive(serde::Deserialize)]
    struct CommittedSlot {
        #[serde(default)]
        active_supervisor_socket: Option<String>,
    }
    let committed_path = slots_dir.join("committed-slot.json");
    let meta = std::fs::symlink_metadata(&committed_path).ok()?;
    if !meta.is_file() || meta.file_type().is_symlink() {
        return None;
    }
    let bytes = std::fs::read(&committed_path).ok()?;
    let committed: CommittedSlot = serde_json::from_slice(&bytes).ok()?;
    let raw = committed.active_supervisor_socket?;
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.contains(['\0', '\n', '\r']) {
        return None;
    }
    let candidate = PathBuf::from(trimmed);
    if !candidate.is_absolute()
        || candidate
            .components()
            .any(|c| matches!(c, Component::ParentDir | Component::CurDir))
    {
        return None;
    }
    let parent = candidate.parent()?;
    let same_dir = parent == slots_dir
        || std::fs::canonicalize(parent)
            .ok()
            .zip(std::fs::canonicalize(slots_dir).ok())
            .is_some_and(|(a, b)| a == b);
    if !same_dir {
        return None;
    }
    let name = candidate.file_name()?.to_str()?;
    if name.is_empty()
        || name.len() > 128
        || name.starts_with('.')
        || name.contains("..")
        || !name.ends_with(".sock")
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    {
        return None;
    }
    if let Ok(sock_meta) = std::fs::symlink_metadata(&candidate)
        && sock_meta.file_type().is_symlink()
    {
        return None;
    }
    Some(candidate)
}

#[cfg(unix)]
fn resolve_run_worker_supervisor_socket(
    slots_dir: &Path,
    cli_socket: Option<PathBuf>,
    env_socket: Option<&str>,
) -> Option<PathBuf> {
    read_committed_supervisor_socket(slots_dir)
        .or(cli_socket)
        .or_else(|| {
            env_socket
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(PathBuf::from)
        })
}

#[cfg(unix)]
#[derive(Subcommand)]
enum Command {
    Init,
    /// Control the running NAS, ingress, or worker-supervisor over local Unix sockets.
    Rollout {
        /// Explicit control Unix socket path (overrides automatic slot/service discovery).
        #[arg(long)]
        socket: Option<PathBuf>,
        /// Slots directory containing per-slot sockets and ingress/supervisor sockets.
        #[arg(long)]
        slots_dir: Option<PathBuf>,
        #[command(subcommand)]
        command: trove_host::nas_rollout::Command,
    },
    Run {
        /// Owner-only JSON containing trusted absolute image-tool executable paths.
        #[arg(long)]
        image_tools_config: Option<PathBuf>,
        /// Owner-only JSON containing trusted worker, ffmpeg and ffprobe paths.
        #[arg(long)]
        video_tools_config: Option<PathBuf>,
        /// Explicitly authorize a legacy import shell provider slug for controlled promotion.
        #[arg(long = "legacy-import-shell", value_name = "SLUG")]
        legacy_import_shells: Vec<String>,
        /// Rolling host slot identity (`blue` or `green`; also respects TROVE_NAS_SLOT).
        #[arg(long, value_parser = parse_rolling_slot)]
        slot: Option<String>,
        /// Boot in strictly read-only standby warmup mode without acquiring host.lock.
        #[arg(long)]
        standby: bool,
        /// Directory holding per-slot sockets (`<slots_dir>/<slot>/{platform,management,backend-http}.sock`).
        #[arg(long)]
        slots_dir: Option<PathBuf>,
        /// Explicit build digest reported in host-status and attribution headers (default: SHA-256 of current binary).
        #[arg(long)]
        build_digest: Option<String>,
        /// WorkerSupervisor UDS socket path (also respects TROVE_NAS_WORKER_SUPERVISOR_SOCKET).
        #[arg(long)]
        worker_supervisor_socket: Option<PathBuf>,
        /// Graceful drain budget in seconds for rolling mode listeners (default: 30).
        #[arg(long)]
        drain_grace_secs: Option<u64>,
        /// Loopback HTTP health listen address (also respects TROVE_NAS_HEALTH_LISTEN).
        #[arg(long, value_parser = parse_loopback_addr)]
        health_listen: Option<SocketAddr>,
        /// Optional rolling-mode volume free-space reserve override in bytes for isolated CI/dev disks.
        #[arg(long, hide = true)]
        volume_reserve_bytes: Option<u64>,
    },
    /// Run the stable L7 TLS reverse proxy and client UDS forwarder for dual-slot rolling upgrades.
    Ingress {
        #[arg(long)]
        slots_dir: PathBuf,
        #[arg(long)]
        analyzer_sockets_dir: PathBuf,
        #[arg(long)]
        client_sockets_dir: PathBuf,
        /// Receive live listening FDs via SCM_RIGHTS from the outgoing ingress instead of binding directly.
        #[arg(long)]
        handoff_receive: bool,
        /// Initial active backend slot when no persisted ingress-state.json exists.
        #[arg(long, default_value = "blue", value_parser = parse_rolling_slot)]
        initial_slot: String,
        /// Graceful drain budget in seconds after shutdown or handoff (default: 30).
        #[arg(long, default_value_t = DEFAULT_DRAIN_GRACE_SECS)]
        drain_grace_secs: u64,
        /// Loopback HTTP health listen address (also respects TROVE_INGRESS_HEALTH_LISTEN).
        #[arg(long, value_parser = parse_loopback_addr)]
        health_listen: Option<SocketAddr>,
    },
    /// Run the decoupled UDS supervisor spawning and reaping detached transfer workers.
    #[command(name = "worker-supervisor")]
    WorkerSupervisor {
        #[arg(long)]
        socket: PathBuf,
    },
    /// Execute a single detached transfer worker reading its validated JSON spec over stdin.
    #[command(name = "transfer-worker")]
    TransferWorker {
        #[arg(long)]
        transfer_id: String,
        #[arg(long, required = true)]
        spec_stdin: bool,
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
#[derive(Default, Debug, PartialEq, Eq)]
struct Pid1Hints {
    role: Option<String>,
    slot: Option<String>,
    slots_dir: Option<PathBuf>,
    supervisor_socket: Option<PathBuf>,
}

#[cfg(all(unix, any(target_os = "linux", test)))]
fn parse_pid1_hints(argv: &[String]) -> Pid1Hints {
    let mut hints = Pid1Hints::default();
    let mut i = 1usize;
    while i < argv.len() {
        let arg = argv[i].as_str();
        match arg {
            "run" | "ingress" | "worker-supervisor" if hints.role.is_none() => {
                hints.role = Some(arg.to_owned());
            }
            "--slot" => {
                if let Some(val) = argv.get(i + 1) {
                    hints.slot = Some(val.clone());
                    i += 1;
                }
            }
            "--slots-dir" => {
                if let Some(val) = argv.get(i + 1) {
                    hints.slots_dir = Some(PathBuf::from(val));
                    i += 1;
                }
            }
            "--socket" => {
                if let Some(val) = argv.get(i + 1) {
                    hints.supervisor_socket = Some(PathBuf::from(val));
                    i += 1;
                }
            }
            _ => {
                if let Some(val) = arg.strip_prefix("--slot=") {
                    hints.slot = Some(val.to_owned());
                } else if let Some(val) = arg.strip_prefix("--slots-dir=") {
                    hints.slots_dir = Some(PathBuf::from(val));
                } else if let Some(val) = arg.strip_prefix("--socket=") {
                    hints.supervisor_socket = Some(PathBuf::from(val));
                }
            }
        }
        i += 1;
    }
    if hints.role.as_deref() != Some("worker-supervisor") {
        hints.supervisor_socket = None;
    }
    hints
}

#[cfg(unix)]
fn read_pid1_hints() -> Pid1Hints {
    #[cfg(target_os = "linux")]
    {
        if let Ok(bytes) = std::fs::read("/proc/1/cmdline") {
            let argv: Vec<String> = bytes
                .split(|&b| b == 0)
                .filter(|s| !s.is_empty())
                .map(|s| String::from_utf8_lossy(s).into_owned())
                .collect();
            return parse_pid1_hints(&argv);
        }
    }
    Pid1Hints::default()
}

#[cfg(unix)]
fn default_slots_dir(data_root: &Path, explicit: Option<PathBuf>, hints: &Pid1Hints) -> PathBuf {
    if let Some(dir) = explicit {
        return dir;
    }
    if let Some(dir) = &hints.slots_dir {
        return dir.clone();
    }
    let container_slots = Path::new("/slots");
    if container_slots.is_dir() {
        return container_slots.to_path_buf();
    }
    data_root.join("slots")
}

#[cfg(unix)]
fn resolve_host_socket(
    data_root: &Path,
    explicit_socket: Option<PathBuf>,
    explicit_slots_dir: Option<PathBuf>,
    hints: &Pid1Hints,
) -> PathBuf {
    if let Some(socket) = explicit_socket {
        return socket;
    }
    let env_slot = std::env::var("TROVE_NAS_SLOT")
        .ok()
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty());
    let slot = env_slot.or_else(|| hints.slot.clone());
    let slots_dir = default_slots_dir(data_root, explicit_slots_dir, hints);
    if let Some(slot_name) = slot {
        return slots_dir.join(slot_name).join("platform.sock");
    }
    let legacy = data_root.join("platform.sock");
    if legacy.exists() {
        return legacy;
    }
    let candidates: Vec<PathBuf> = ["blue", "green", "primary"]
        .into_iter()
        .map(|name| slots_dir.join(name).join("platform.sock"))
        .filter(|path| path.exists())
        .collect();
    if candidates.len() == 1 {
        return candidates.into_iter().next().expect("single slot socket");
    }
    legacy
}

#[cfg(unix)]
fn resolve_supervisor_control_socket(
    data_root: &Path,
    supervisor_socket: Option<PathBuf>,
    rollout_socket: Option<PathBuf>,
    slots_dir: Option<PathBuf>,
    hints: &Pid1Hints,
) -> PathBuf {
    supervisor_socket
        .or(rollout_socket)
        .or_else(|| hints.supervisor_socket.clone())
        .or_else(|| {
            std::env::var("TROVE_NAS_WORKER_SUPERVISOR_SOCKET")
                .ok()
                .map(|s| s.trim().to_owned())
                .filter(|s| !s.is_empty())
                .map(PathBuf::from)
        })
        .unwrap_or_else(|| {
            let resolved_slots = default_slots_dir(data_root, slots_dir, hints);
            if let Some(committed) = read_committed_supervisor_socket(&resolved_slots) {
                return committed;
            }
            let default_sock = resolved_slots.join("worker-supervisor.sock");
            let next_sock = resolved_slots.join("worker-supervisor-next.sock");
            if default_sock.exists() {
                default_sock
            } else if next_sock.exists() {
                next_sock
            } else {
                default_sock
            }
        })
}

#[cfg(unix)]
fn resolve_rollout_command(
    data_root: &Path,
    socket: Option<PathBuf>,
    slots_dir: Option<PathBuf>,
    command: trove_host::nas_rollout::Command,
    hints: &Pid1Hints,
) -> (trove_host::nas_rollout::Command, PathBuf) {
    use trove_host::nas_rollout::Command as RolloutCmd;
    match command {
        RolloutCmd::IngressStatus { control_socket } => {
            let resolved = control_socket.or(socket).unwrap_or_else(|| {
                default_slots_dir(data_root, slots_dir, hints).join("ingress-control.sock")
            });
            (
                RolloutCmd::IngressStatus {
                    control_socket: Some(resolved.clone()),
                },
                resolved,
            )
        }
        RolloutCmd::IngressSwitch {
            slot,
            hold_ms,
            control_socket,
        } => {
            let resolved = control_socket.or(socket).unwrap_or_else(|| {
                default_slots_dir(data_root, slots_dir, hints).join("ingress-control.sock")
            });
            (
                RolloutCmd::IngressSwitch {
                    slot,
                    hold_ms,
                    control_socket: Some(resolved.clone()),
                },
                resolved,
            )
        }
        RolloutCmd::IngressHold {
            max_ms,
            control_socket,
        } => {
            let resolved = control_socket.or(socket).unwrap_or_else(|| {
                default_slots_dir(data_root, slots_dir, hints).join("ingress-control.sock")
            });
            (
                RolloutCmd::IngressHold {
                    max_ms,
                    control_socket: Some(resolved.clone()),
                },
                resolved,
            )
        }
        RolloutCmd::IngressReleaseHold { control_socket } => {
            let resolved = control_socket.or(socket).unwrap_or_else(|| {
                default_slots_dir(data_root, slots_dir, hints).join("ingress-control.sock")
            });
            (
                RolloutCmd::IngressReleaseHold {
                    control_socket: Some(resolved.clone()),
                },
                resolved,
            )
        }
        RolloutCmd::IngressHandoff {
            target_socket,
            control_socket,
        } => {
            let resolved = control_socket.or(socket).unwrap_or_else(|| {
                default_slots_dir(data_root, slots_dir, hints).join("ingress-control.sock")
            });
            (
                RolloutCmd::IngressHandoff {
                    target_socket,
                    control_socket: Some(resolved.clone()),
                },
                resolved,
            )
        }
        RolloutCmd::WorkerSupervisorDrain { supervisor_socket } => {
            let resolved = resolve_supervisor_control_socket(
                data_root,
                supervisor_socket,
                socket,
                slots_dir,
                hints,
            );
            (
                RolloutCmd::WorkerSupervisorDrain {
                    supervisor_socket: Some(resolved.clone()),
                },
                resolved,
            )
        }
        RolloutCmd::WorkerSupervisorResume { supervisor_socket } => {
            let resolved = resolve_supervisor_control_socket(
                data_root,
                supervisor_socket,
                socket,
                slots_dir,
                hints,
            );
            (
                RolloutCmd::WorkerSupervisorResume {
                    supervisor_socket: Some(resolved.clone()),
                },
                resolved,
            )
        }
        RolloutCmd::TransferStatus { supervisor_socket } => {
            if let Some(sup) = supervisor_socket {
                return (
                    RolloutCmd::TransferStatus {
                        supervisor_socket: Some(sup.clone()),
                    },
                    sup,
                );
            }
            if let Some(explicit) = socket {
                let is_sup = hints.role.as_deref() == Some("worker-supervisor")
                    || explicit
                        .file_name()
                        .and_then(|n| n.to_str())
                        .is_some_and(|n| n.starts_with("worker-supervisor"));
                if is_sup {
                    return (
                        RolloutCmd::TransferStatus {
                            supervisor_socket: Some(explicit.clone()),
                        },
                        explicit,
                    );
                }
                return (
                    RolloutCmd::TransferStatus {
                        supervisor_socket: None,
                    },
                    explicit,
                );
            }
            if let Some(pid1_sup) = &hints.supervisor_socket {
                return (
                    RolloutCmd::TransferStatus {
                        supervisor_socket: Some(pid1_sup.clone()),
                    },
                    pid1_sup.clone(),
                );
            }
            let host_sock = resolve_host_socket(data_root, None, slots_dir.clone(), hints);
            if hints.role.as_deref() == Some("run") || host_sock.exists() {
                return (
                    RolloutCmd::TransferStatus {
                        supervisor_socket: None,
                    },
                    host_sock,
                );
            }
            let resolved_slots = default_slots_dir(data_root, slots_dir, hints);
            let env_sup = std::env::var("TROVE_NAS_WORKER_SUPERVISOR_SOCKET")
                .ok()
                .map(|s| s.trim().to_owned())
                .filter(|s| !s.is_empty())
                .map(PathBuf::from);
            let sup_candidates = env_sup.into_iter().chain([
                resolved_slots.join("worker-supervisor.sock"),
                resolved_slots.join("worker-supervisor-next.sock"),
                PathBuf::from("/slots/worker-supervisor.sock"),
                PathBuf::from("/slots/worker-supervisor-next.sock"),
            ]);
            for candidate in sup_candidates {
                if candidate.exists() {
                    return (
                        RolloutCmd::TransferStatus {
                            supervisor_socket: Some(candidate.clone()),
                        },
                        candidate,
                    );
                }
            }
            (
                RolloutCmd::TransferStatus {
                    supervisor_socket: None,
                },
                host_sock,
            )
        }
        other => {
            let host_sock = resolve_host_socket(data_root, socket, slots_dir, hints);
            (other, host_sock)
        }
    }
}

#[cfg(unix)]
async fn execute(args: Args) -> Result<()> {
    trove_host::ensure_default_nofile_soft_limit();

    // `transfer-worker` reads its full configuration from stdin (`--spec-stdin`) and does not need `--config`.
    if let Command::TransferWorker {
        transfer_id,
        spec_stdin,
    } = args.command
    {
        if !spec_stdin {
            return Err(Error::Invalid(
                "--spec-stdin is required for transfer-worker",
            ));
        }
        let spec = tokio::task::spawn_blocking(move || TransferSpec::read_from_stdin(&transfer_id))
            .await?
            .map_err(|e| {
                Error::Connect(Arc::new(connectrpc::ConnectError::invalid_argument(
                    e.to_string(),
                )))
            })?;
        TransferWorker::run(spec).await.map_err(|e| {
            Error::Connect(Arc::new(connectrpc::ConnectError::unavailable(
                e.to_string(),
            )))
        })?;
        return Ok(());
    }

    let config_path = args
        .config
        .ok_or(Error::Invalid("--config <path> is required"))?;
    let mut signals = weft_host::Signals::install()
        .map_err(|error| Error::io("install shutdown signals", error))?;
    let mut config =
        tokio::task::spawn_blocking(move || config::Config::read(&config_path)).await??;

    match args.command {
        Command::TransferWorker { .. } => unreachable!("handled above"),
        Command::Rollout {
            socket,
            slots_dir,
            command,
        } => {
            let hints = read_pid1_hints();
            let (command, target_socket) =
                resolve_rollout_command(&config.data_root, socket, slots_dir, command, &hints);
            let status = tokio::select! {
                result = command.execute(target_socket) => result?,
                _ = signals.wait() => return Err(Error::Invalid("NAS rollout result unconfirmed")),
            };
            println!(
                "{}",
                serde_json::to_string(&status)
                    .map_err(|_| Error::Invalid("cannot encode rollout status"))?
            );
            Ok(())
        }
        Command::Ingress {
            slots_dir,
            analyzer_sockets_dir,
            client_sockets_dir,
            handoff_receive,
            initial_slot,
            drain_grace_secs,
            health_listen,
        } => {
            run_ingress(
                config,
                slots_dir,
                analyzer_sockets_dir,
                client_sockets_dir,
                handoff_receive,
                initial_slot,
                Duration::from_secs(drain_grace_secs.max(1)),
                health_listen,
                signals,
            )
            .await
        }
        Command::WorkerSupervisor { socket } => {
            let stop = CancellationToken::new();
            let data_root = config.data_root.clone();
            let cas_root = config.data_root.join("cas");
            let sup_stop = stop.clone();
            let mut serve = Box::pin(WorkerSupervisor::serve(
                &socket, &data_root, &cas_root, sup_stop,
            ));
            let result = tokio::select! {
                res = &mut serve => res,
                _ = signals.wait() => {
                    stop.cancel();
                    serve.await
                }
            };
            result.map_err(|e| {
                Error::Connect(Arc::new(connectrpc::ConnectError::unavailable(
                    e.to_string(),
                )))
            })?;
            Ok(())
        }
        Command::Init => {
            let host = NasHost::initialize(config).await?;
            let result: Result<()> = async {
                host.logging().install_global()?;
                println!(
                    "{}",
                    serde_json::json!({"initialized": true, "node_id": host.owner().identity()})
                );
                Ok(())
            }
            .await;
            Error::combine(result, host.close().await)
        }
        Command::Run {
            image_tools_config,
            video_tools_config,
            legacy_import_shells,
            slot,
            standby,
            slots_dir,
            build_digest,
            worker_supervisor_socket,
            drain_grace_secs,
            health_listen,
            volume_reserve_bytes,
        } => {
            let env_health_listen = std::env::var("TROVE_NAS_HEALTH_LISTEN").ok();
            config.health_listen = resolve_nas_health_listen(
                health_listen,
                env_health_listen.as_deref(),
                config.health_listen,
            )?;
            if !legacy_import_shells.is_empty() {
                config.legacy_import_shells.extend(legacy_import_shells);
                config.validate()?;
            }
            let image_tools = match image_tools_config {
                Some(path) => {
                    Some(tokio::task::spawn_blocking(move || image_tools::read(&path)).await??)
                }
                None => None,
            };
            let video_tools = match video_tools_config {
                Some(path) => {
                    Some(tokio::task::spawn_blocking(move || video_tools::read(&path)).await??)
                }
                None => None,
            };

            let env_slot = std::env::var("TROVE_NAS_SLOT")
                .ok()
                .map(|s| s.trim().to_owned())
                .filter(|s| !s.is_empty());
            let resolved_slot = slot.or(env_slot);
            let rolling_mode = resolved_slot.is_some() || standby || slots_dir.is_some();

            let host = if rolling_mode {
                let effective_slot = resolved_slot.unwrap_or_else(|| "primary".to_owned());
                let resolved_slots_dir = slots_dir
                    .or_else(|| {
                        std::env::var("TROVE_NAS_SLOTS_DIR")
                            .ok()
                            .map(|s| s.trim().to_owned())
                            .filter(|s| !s.is_empty())
                            .map(PathBuf::from)
                    })
                    .unwrap_or_else(|| {
                        let container_slots = Path::new("/slots");
                        if container_slots.is_dir() {
                            container_slots.to_path_buf()
                        } else {
                            config.data_root.join("slots")
                        }
                    });
                let resolved_digest = build_digest.or_else(|| {
                    std::env::var("TROVE_NAS_BUILD_DIGEST")
                        .ok()
                        .map(|s| s.trim().to_owned())
                        .filter(|s| !s.is_empty())
                });
                let env_supervisor = std::env::var("TROVE_NAS_WORKER_SUPERVISOR_SOCKET").ok();
                let resolved_supervisor = resolve_run_worker_supervisor_socket(
                    &resolved_slots_dir,
                    worker_supervisor_socket,
                    env_supervisor.as_deref(),
                );
                let options = RollingOptions {
                    slot: effective_slot,
                    standby,
                    slots_dir: resolved_slots_dir,
                    build_digest: resolved_digest,
                    worker_supervisor_socket: resolved_supervisor,
                    drain_grace: Duration::from_secs(
                        drain_grace_secs.unwrap_or(DEFAULT_DRAIN_GRACE_SECS).max(1),
                    ),
                    shared_capacity_limit: None,
                    volume_reserve_bytes,
                };
                NasHost::open_rolling(config, options, image_tools, video_tools).await?
            } else {
                match (image_tools, video_tools) {
                    (None, None) => NasHost::open(config).await?,
                    (Some(tools), None) => NasHost::open_with_image_preview(config, tools).await?,
                    (image, Some(video)) => {
                        NasHost::open_with_remote_remux(config, image, video).await?
                    }
                }
            };

            let result: Result<()> = async {
                host.logging().install_global()?;
                tracing::info!(build_variant = BUILD_VARIANT, "trove-nas host ready");
                // A real PG/Management query must work before announcing readiness.
                host.management().routes().await?;
                let endpoints = host
                    .endpoints()
                    .ok_or(Error::Invalid("NAS listeners missing"))?;
                let mut ready_json = serde_json::json!({
                    "management_socket": endpoints.management_socket,
                    "platform_socket": endpoints.platform_socket,
                    "listen": endpoints.listen,
                    "health": endpoints.health,
                    "writeback_enabled": host.receiver().is_some(),
                    "image_preview_enabled": host.image_preview_enabled(),
                    "remote_remux_enabled": host.remote_remux_enabled(),
                });
                if let Some(obj) = ready_json.as_object_mut() {
                    if let Some(backend) = &endpoints.backend_http_socket {
                        obj.insert("backend_http_socket".into(), serde_json::json!(backend));
                    }
                    if let Some(analyzer) = &endpoints.analyzer_platform_socket {
                        obj.insert(
                            "analyzer_platform_socket".into(),
                            serde_json::json!(analyzer),
                        );
                    }
                    if let Some(slot) = &endpoints.slot {
                        obj.insert("slot".into(), serde_json::json!(slot));
                        obj.insert("build_variant".into(), serde_json::json!(BUILD_VARIANT));
                    }
                }
                println!("{ready_json}");
                Ok(())
            }
            .await;
            if result.is_ok() {
                tokio::select! {
                    // Both methods observe the same owned shutdown, including cleanup.
                    stopped = host.wait_stopped() => return stopped,
                    _ = signals.wait() => {}
                }
            }
            Error::combine(result, host.close().await)
        }
    }
}

#[cfg(unix)]
#[allow(clippy::too_many_arguments)]
async fn run_ingress(
    config: config::Config,
    slots_dir: PathBuf,
    analyzer_sockets_dir: PathBuf,
    client_sockets_dir: PathBuf,
    handoff_receive: bool,
    initial_slot: String,
    drain_grace: Duration,
    health_listen: Option<SocketAddr>,
    mut signals: weft_host::Signals,
) -> Result<()> {
    let env_health_listen = std::env::var("TROVE_INGRESS_HEALTH_LISTEN").ok();
    let effective_health_listen = resolve_ingress_health_listen(
        health_listen,
        env_health_listen.as_deref(),
        config.health_listen,
    )?;

    let tls_cfg = config.clone();
    let (tls_cert_pem, tls_key_pem) =
        tokio::task::spawn_blocking(move || tls_cfg.read_tls_pem()).await??;

    let has_issuer = config.account_pull_issuer.is_some();
    let mut slots = BTreeMap::new();
    for slot_name in ["blue", "green"] {
        let slot_dir = slots_dir.join(slot_name);
        slots.insert(
            slot_name.to_owned(),
            SlotEndpoints {
                lan: BackendTarget::Unix {
                    path: slot_dir.join("backend-http.sock"),
                },
                // Forward analyzer platform.sock EXCLUSIVELY to the least-privilege analyzer router!
                platform_socket: slot_dir.join("analyzer-platform.sock"),
                management_socket: slot_dir.join("management.sock"),
                account_pull_issuer: has_issuer.then(|| BackendTarget::Unix {
                    path: slot_dir.join("issuer-http.sock"),
                }),
            },
        );
    }

    let ingress_config = IngressConfig {
        listen: config.listen,
        account_pull_issuer_listen: config.account_pull_issuer.as_ref().map(|c| c.listen()),
        tls_cert_pem,
        tls_key_pem,
        backend_tls_ca_pem: None,
        slots_dir,
        analyzer_sockets_dir,
        client_sockets_dir,
        slots,
        initial_slot,
        default_hold_ms: DEFAULT_HOLD_MS,
        drain_grace,
        control_socket: None,
        handoff_socket: None,
    };

    let health_listener = tokio::net::TcpListener::bind(effective_health_listen)
        .await
        .map_err(|e| Error::io("bind ingress health listener", e))?;
    let health_addr = health_listener
        .local_addr()
        .map_err(|e| Error::io("read ingress health address", e))?;

    let stop = CancellationToken::new();
    let ready_flag = Arc::new(AtomicBool::new(false));
    let health_task = tokio::spawn(transport::health::serve_ready_flag(
        health_listener,
        ready_flag.clone(),
        stop.clone(),
    ));

    let ready_flag_for_task = ready_flag.clone();
    let ingress_stop = stop.clone();
    let ingress_result = if handoff_receive {
        let (handoff_tx, handoff_rx) = oneshot::channel::<PathBuf>();
        let (serving_tx, serving_rx) =
            oneshot::channel::<trove_host::rolling::ingress::IngressBoundEndpoints>();
        let ready_printer = tokio::spawn(async move {
            if let Ok(handoff_socket) = handoff_rx.await {
                ready_flag_for_task.store(true, Ordering::Release);
                println!(
                    "{}",
                    serde_json::json!({
                        "ingress": true,
                        "handoff_receive": true,
                        "handoff_socket": handoff_socket,
                        "health": health_addr,
                    })
                );
            }
            if let Ok(bound) = serving_rx.await {
                ready_flag_for_task.store(true, Ordering::Release);
                println!(
                    "{}",
                    serde_json::json!({
                        "ingress": true,
                        "handed_off_ready": true,
                        "listen": bound.listen,
                        "platform_socket": bound.platform_socket,
                        "management_socket": bound.management_socket,
                        "control_socket": bound.control_socket,
                        "instance_id": bound.instance_id,
                        "instance_control_socket": bound.instance_control_socket,
                        "health": health_addr,
                    })
                );
            }
        });
        let mut serve = Box::pin(Ingress::serve_handoff_receive(
            ingress_config,
            Some(handoff_tx),
            Some(serving_tx),
            ingress_stop,
        ));
        let res = tokio::select! {
            res = &mut serve => res,
            _ = signals.wait() => {
                stop.cancel();
                serve.await
            }
        };
        ready_printer.abort();
        res
    } else {
        let (ready_tx, ready_rx) =
            oneshot::channel::<trove_host::rolling::ingress::IngressBoundEndpoints>();
        let ready_printer = tokio::spawn(async move {
            if let Ok(bound) = ready_rx.await {
                ready_flag_for_task.store(true, Ordering::Release);
                println!(
                    "{}",
                    serde_json::json!({
                        "ingress": true,
                        "listen": bound.listen,
                        "platform_socket": bound.platform_socket,
                        "management_socket": bound.management_socket,
                        "control_socket": bound.control_socket,
                        "instance_id": bound.instance_id,
                        "instance_control_socket": bound.instance_control_socket,
                        "health": health_addr,
                    })
                );
            }
        });
        let mut serve = Box::pin(Ingress::serve_with_ready(
            ingress_config,
            Some(ready_tx),
            ingress_stop,
        ));
        let res = tokio::select! {
            res = &mut serve => res,
            _ = signals.wait() => {
                stop.cancel();
                serve.await
            }
        };
        ready_printer.abort();
        res
    };

    stop.cancel();
    let health_result = health_task
        .await?
        .map_err(|e| Error::io("ingress health server", e));
    let ingress_result = ingress_result.map_err(|e| {
        Error::Connect(Arc::new(connectrpc::ConnectError::unavailable(
            e.to_string(),
        )))
    });
    Error::combine(ingress_result, health_result)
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
        assert!(matches!(args.command, Command::Rollout { .. }));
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
    let Command::Rollout {
        command:
            trove_host::nas_rollout::Command::DiscoveryStats {
                plugin_id,
                artifact: selected,
            },
        ..
    } = parse_rollout(&args).unwrap().command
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

#[cfg(all(test, unix))]
#[test]
fn rolling_subcommands_parse_all_compose_and_deploy_flags() {
    // run --slot --standby --slots-dir --build-digest --worker-supervisor-socket --drain-grace-secs
    let parsed = Args::try_parse_from([
        "trove-nas",
        "--config",
        "/config/nas.json",
        "run",
        "--slot",
        "green",
        "--standby",
        "--slots-dir",
        "/slots",
        "--build-digest",
        "sha256:abc123",
        "--worker-supervisor-socket",
        "/slots/worker-supervisor.sock",
        "--drain-grace-secs",
        "45",
    ])
    .unwrap();
    let Command::Run {
        slot,
        standby,
        slots_dir,
        build_digest,
        worker_supervisor_socket,
        drain_grace_secs,
        ..
    } = parsed.command
    else {
        panic!("expected Run");
    };
    assert_eq!(slot.as_deref(), Some("green"));
    assert!(standby);
    assert_eq!(slots_dir, Some(PathBuf::from("/slots")));
    assert_eq!(build_digest.as_deref(), Some("sha256:abc123"));
    assert_eq!(
        worker_supervisor_socket,
        Some(PathBuf::from("/slots/worker-supervisor.sock"))
    );
    assert_eq!(drain_grace_secs, Some(45));

    // Legacy `run` without any rolling flags stays valid.
    assert!(Args::try_parse_from(["trove-nas", "--config", "/config/nas.json", "run"]).is_ok());
    // Invalid slot rejected.
    assert!(
        Args::try_parse_from([
            "trove-nas",
            "--config",
            "/config/nas.json",
            "run",
            "--slot",
            "purple"
        ])
        .is_err()
    );

    // ingress + --analyzer-sockets-dir + --handoff-receive
    let ingress = Args::try_parse_from([
        "trove-nas",
        "--config",
        "/config/nas.json",
        "ingress",
        "--slots-dir",
        "/slots",
        "--analyzer-sockets-dir",
        "/analyzer-sockets",
        "--client-sockets-dir",
        "/client-sockets",
        "--handoff-receive",
    ])
    .unwrap();
    let Command::Ingress {
        slots_dir,
        analyzer_sockets_dir,
        client_sockets_dir,
        handoff_receive,
        initial_slot,
        ..
    } = ingress.command
    else {
        panic!("expected Ingress");
    };
    assert_eq!(slots_dir, PathBuf::from("/slots"));
    assert_eq!(analyzer_sockets_dir, PathBuf::from("/analyzer-sockets"));
    assert_eq!(client_sockets_dir, PathBuf::from("/client-sockets"));
    assert!(handoff_receive);
    assert_eq!(initial_slot, "blue");

    // worker-supervisor
    let sup = Args::try_parse_from([
        "trove-nas",
        "--config",
        "/config/nas.json",
        "worker-supervisor",
        "--socket",
        "/slots/worker-supervisor.sock",
    ])
    .unwrap();
    assert!(matches!(
        sup.command,
        Command::WorkerSupervisor { socket } if socket == Path::new("/slots/worker-supervisor.sock")
    ));

    // transfer-worker (both with and without --config; requires --transfer-id + --spec-stdin)
    let tw1 = Args::try_parse_from([
        "trove-nas",
        "--config",
        "/config/nas.json",
        "transfer-worker",
        "--transfer-id",
        "xfer-t1",
        "--spec-stdin",
    ])
    .unwrap();
    assert!(matches!(
        tw1.command,
        Command::TransferWorker {
            transfer_id,
            spec_stdin: true
        } if transfer_id == "xfer-t1"
    ));
    let tw2 = Args::try_parse_from([
        "trove-nas",
        "transfer-worker",
        "--transfer-id",
        "xfer-t2",
        "--spec-stdin",
    ])
    .unwrap();
    assert!(tw2.config.is_none());
    assert!(matches!(
        tw2.command,
        Command::TransferWorker {
            transfer_id,
            spec_stdin: true
        } if transfer_id == "xfer-t2"
    ));
    assert!(
        Args::try_parse_from(["trove-nas", "transfer-worker", "--transfer-id", "xfer-t3"]).is_err()
    );
    assert!(
        Args::try_parse_from([
            "trove-nas",
            "transfer-worker",
            "--spec-file",
            "/volume/library/transfers/t1.spec.json",
        ])
        .is_err()
    );
}

#[cfg(all(test, unix))]
#[test]
fn rollout_host_transfer_and_ingress_subcommands_parse_exact_deploy_cli() {
    use trove_host::nas_rollout::Command as RC;

    assert!(matches!(
        parse_rollout(&["host-status"]).unwrap().command,
        Command::Rollout {
            command: RC::HostStatus,
            ..
        }
    ));
    assert!(matches!(
        parse_rollout(&["host-epoch"]).unwrap().command,
        Command::Rollout {
            command: RC::HostEpoch,
            ..
        }
    ));
    assert!(matches!(
        parse_rollout(&["host-handoff-prepare", "30000"])
            .unwrap()
            .command,
        Command::Rollout {
            command: RC::HostHandoffPrepare { timeout_ms: 30_000 },
            ..
        }
    ));
    assert!(parse_rollout(&["host-handoff-prepare", "0"]).is_err());

    let Command::Rollout {
        command:
            RC::HostPromote {
                expected_prev_epoch,
                previous_holder_id,
            },
        ..
    } = parse_rollout(&[
        "host-promote",
        "--expected-prev-epoch",
        "12",
        "--previous-holder-id",
        "inst-blue-1",
    ])
    .unwrap()
    .command
    else {
        panic!("expected HostPromote");
    };
    assert_eq!(expected_prev_epoch, 12);
    assert_eq!(previous_holder_id, "inst-blue-1");
    assert!(parse_rollout(&["host-promote", "--expected-prev-epoch", "12"]).is_err());

    assert!(matches!(
        parse_rollout(&["host-demote"]).unwrap().command,
        Command::Rollout {
            command: RC::HostDemote { timeout_ms: None },
            ..
        }
    ));
    assert!(matches!(
        parse_rollout(&["host-demote", "15000"]).unwrap().command,
        Command::Rollout {
            command: RC::HostDemote {
                timeout_ms: Some(15_000)
            },
            ..
        }
    ));
    assert!(matches!(
        parse_rollout(&["host-resume"]).unwrap().command,
        Command::Rollout {
            command: RC::HostResume,
            ..
        }
    ));
    assert!(matches!(
        parse_rollout(&["transfer-status"]).unwrap().command,
        Command::Rollout {
            command: RC::TransferStatus {
                supervisor_socket: None
            },
            ..
        }
    ));
    assert!(matches!(
        parse_rollout(&["ingress-status"]).unwrap().command,
        Command::Rollout {
            command: RC::IngressStatus {
                control_socket: None
            },
            ..
        }
    ));
    let Command::Rollout {
        command:
            RC::IngressSwitch {
                slot,
                hold_ms,
                control_socket,
            },
        ..
    } = parse_rollout(&["ingress-switch", "green", "--hold-ms", "7500"])
        .unwrap()
        .command
    else {
        panic!("expected IngressSwitch");
    };
    assert_eq!(slot, "green");
    assert_eq!(hold_ms, 7_500);
    assert!(control_socket.is_none());

    // Default hold_ms is 5000.
    let Command::Rollout {
        command: RC::IngressSwitch { hold_ms, .. },
        ..
    } = parse_rollout(&["ingress-switch", "blue"]).unwrap().command
    else {
        panic!("expected IngressSwitch");
    };
    assert_eq!(hold_ms, 5_000);

    assert!(matches!(
        parse_rollout(&["ingress-hold", "--max-ms", "10000"])
            .unwrap()
            .command,
        Command::Rollout {
            command: RC::IngressHold {
                max_ms: 10_000,
                control_socket: None
            },
            ..
        }
    ));
    assert!(matches!(
        parse_rollout(&["ingress-release-hold"]).unwrap().command,
        Command::Rollout {
            command: RC::IngressReleaseHold {
                control_socket: None
            },
            ..
        }
    ));
    assert!(matches!(
        parse_rollout(&["worker-supervisor-drain"]).unwrap().command,
        Command::Rollout {
            command: RC::WorkerSupervisorDrain {
                supervisor_socket: None
            },
            ..
        }
    ));
    assert!(matches!(
        parse_rollout(&["ingress-handoff"]).unwrap().command,
        Command::Rollout {
            command: RC::IngressHandoff {
                target_socket: None,
                control_socket: None
            },
            ..
        }
    ));
    assert!(matches!(
        parse_rollout(&[
            "ingress-handoff",
            "--target-socket",
            "/slots/ingress-handoff.sock"
        ])
        .unwrap()
        .command,
        Command::Rollout {
            command: RC::IngressHandoff {
                target_socket: Some(p),
                ..
            },
            ..
        } if p == Path::new("/slots/ingress-handoff.sock")
    ));
    assert!(matches!(
        parse_rollout(&[
            "worker-supervisor-switch",
            "/slots/worker-supervisor-next.sock"
        ])
        .unwrap()
        .command,
        Command::Rollout {
            command: RC::WorkerSupervisorSwitch { socket },
            ..
        } if socket == Path::new("/slots/worker-supervisor-next.sock")
    ));

    // Rollout-level --socket and --slots-dir options work before subcommands.
    let parsed = Args::try_parse_from([
        "trove-nas",
        "--config",
        "/config/nas.json",
        "rollout",
        "--socket",
        "/tmp/custom.sock",
        "--slots-dir",
        "/tmp/slots",
        "host-status",
    ])
    .unwrap();
    let Command::Rollout {
        socket, slots_dir, ..
    } = parsed.command
    else {
        panic!("expected Rollout");
    };
    assert_eq!(socket, Some(PathBuf::from("/tmp/custom.sock")));
    assert_eq!(slots_dir, Some(PathBuf::from("/tmp/slots")));
}

#[cfg(all(test, unix))]
#[test]
fn pid1_hints_and_rollout_socket_resolution_disambiguate_shared_slots_containers() {
    let blue_hints = parse_pid1_hints(&[
        "/usr/local/bin/trove-nas".into(),
        "--config".into(),
        "/config/nas.json".into(),
        "run".into(),
        "--slot".into(),
        "blue".into(),
    ]);
    assert_eq!(blue_hints.role.as_deref(), Some("run"));
    assert_eq!(blue_hints.slot.as_deref(), Some("blue"));
    assert!(blue_hints.supervisor_socket.is_none());

    let sup_hints = parse_pid1_hints(&[
        "/usr/local/bin/trove-nas".into(),
        "--config".into(),
        "/config/nas.json".into(),
        "worker-supervisor".into(),
        "--socket".into(),
        "/slots/worker-supervisor-abc123.sock".into(),
    ]);
    assert_eq!(sup_hints.role.as_deref(), Some("worker-supervisor"));
    assert_eq!(
        sup_hints.supervisor_socket,
        Some(PathBuf::from("/slots/worker-supervisor-abc123.sock"))
    );

    let data_root = Path::new("/volume/library");
    let (_, blue_sock) = resolve_rollout_command(
        data_root,
        None,
        Some(PathBuf::from("/slots")),
        trove_host::nas_rollout::Command::HostStatus,
        &blue_hints,
    );
    assert_eq!(blue_sock, PathBuf::from("/slots/blue/platform.sock"));

    let (cmd, sup_sock) = resolve_rollout_command(
        data_root,
        None,
        Some(PathBuf::from("/slots")),
        trove_host::nas_rollout::Command::TransferStatus {
            supervisor_socket: None,
        },
        &sup_hints,
    );
    assert_eq!(
        sup_sock,
        PathBuf::from("/slots/worker-supervisor-abc123.sock")
    );
    assert!(matches!(
        cmd,
        trove_host::nas_rollout::Command::TransferStatus {
            supervisor_socket: Some(p)
        } if p == Path::new("/slots/worker-supervisor-abc123.sock")
    ));

    let (_, ingress_sock) = resolve_rollout_command(
        data_root,
        None,
        Some(PathBuf::from("/slots")),
        trove_host::nas_rollout::Command::IngressStatus {
            control_socket: None,
        },
        &Pid1Hints::default(),
    );
    assert_eq!(ingress_sock, PathBuf::from("/slots/ingress-control.sock"));

    let (_, hold_sock) = resolve_rollout_command(
        data_root,
        None,
        Some(PathBuf::from("/slots")),
        trove_host::nas_rollout::Command::IngressHold {
            max_ms: 10_000,
            control_socket: None,
        },
        &Pid1Hints::default(),
    );
    assert_eq!(hold_sock, PathBuf::from("/slots/ingress-control.sock"));

    let (drain_cmd, drain_sock) = resolve_rollout_command(
        data_root,
        None,
        Some(PathBuf::from("/slots")),
        trove_host::nas_rollout::Command::WorkerSupervisorDrain {
            supervisor_socket: None,
        },
        &sup_hints,
    );
    assert_eq!(
        drain_sock,
        PathBuf::from("/slots/worker-supervisor-abc123.sock")
    );
    assert!(matches!(
        drain_cmd,
        trove_host::nas_rollout::Command::WorkerSupervisorDrain {
            supervisor_socket: Some(p)
        } if p == Path::new("/slots/worker-supervisor-abc123.sock")
    ));

    let (resume_cmd, resume_sock) = resolve_rollout_command(
        data_root,
        None,
        Some(PathBuf::from("/slots")),
        trove_host::nas_rollout::Command::WorkerSupervisorResume {
            supervisor_socket: None,
        },
        &sup_hints,
    );
    assert_eq!(
        resume_sock,
        PathBuf::from("/slots/worker-supervisor-abc123.sock")
    );
    assert!(matches!(
        resume_cmd,
        trove_host::nas_rollout::Command::WorkerSupervisorResume {
            supervisor_socket: Some(p)
        } if p == Path::new("/slots/worker-supervisor-abc123.sock")
    ));
}

#[cfg(all(test, unix))]
#[test]
fn ingress_health_listen_and_supervisor_resume_cli_and_committed_socket_resolution() {
    use trove_host::nas_rollout::Command as RC;

    // 1. CLI parsing for `trove-nas ingress --health-listen` and loopback validation.
    let parsed_ingress = Args::try_parse_from([
        "trove-nas",
        "--config",
        "/config/nas.json",
        "ingress",
        "--slots-dir",
        "/slots",
        "--analyzer-sockets-dir",
        "/analyzer-sockets",
        "--client-sockets-dir",
        "/client-sockets",
        "--health-listen",
        "127.0.0.1:18788",
        "--handoff-receive",
    ])
    .unwrap();
    let Command::Ingress { health_listen, .. } = parsed_ingress.command else {
        panic!("expected Ingress");
    };
    assert_eq!(health_listen, Some("127.0.0.1:18788".parse().unwrap()));

    assert!(
        Args::try_parse_from([
            "trove-nas",
            "--config",
            "/config/nas.json",
            "ingress",
            "--slots-dir",
            "/slots",
            "--analyzer-sockets-dir",
            "/analyzer-sockets",
            "--client-sockets-dir",
            "/client-sockets",
            "--health-listen",
            "0.0.0.0:18788",
        ])
        .is_err(),
        "non-loopback --health-listen must be rejected"
    );

    // Resolution precedence: CLI > TROVE_INGRESS_HEALTH_LISTEN > config.health_listen.
    let cfg_addr: SocketAddr = "127.0.0.1:8788".parse().unwrap();
    let cli_addr: SocketAddr = "127.0.0.1:18788".parse().unwrap();
    assert_eq!(
        resolve_ingress_health_listen(Some(cli_addr), Some("127.0.0.1:28788"), cfg_addr).unwrap(),
        cli_addr
    );
    assert_eq!(
        resolve_ingress_health_listen(None, Some("127.0.0.1:28788"), cfg_addr).unwrap(),
        "127.0.0.1:28788".parse::<SocketAddr>().unwrap()
    );
    assert_eq!(
        resolve_ingress_health_listen(None, None, cfg_addr).unwrap(),
        cfg_addr
    );
    assert!(resolve_ingress_health_listen(None, Some("0.0.0.0:18788"), cfg_addr).is_err());
    assert!(resolve_ingress_health_listen(None, Some("not-an-addr"), cfg_addr).is_err());

    // 2. CLI parsing for `ingress-hold` up to 180_000ms and `worker-supervisor-resume`.
    assert!(matches!(
        parse_rollout(&["ingress-hold", "--max-ms", "180000"])
            .unwrap()
            .command,
        Command::Rollout {
            command: RC::IngressHold {
                max_ms: 180_000,
                control_socket: None
            },
            ..
        }
    ));
    assert!(parse_rollout(&["ingress-hold", "--max-ms", "180001"]).is_err());

    assert!(matches!(
        parse_rollout(&["worker-supervisor-resume"])
            .unwrap()
            .command,
        Command::Rollout {
            command: RC::WorkerSupervisorResume {
                supervisor_socket: None
            },
            ..
        }
    ));
    assert!(matches!(
        parse_rollout(&[
            "worker-supervisor-resume",
            "--socket",
            "/slots/worker-supervisor-next.sock",
        ])
        .unwrap()
        .command,
        Command::Rollout {
            command: RC::WorkerSupervisorResume {
                supervisor_socket: Some(p)
            },
            ..
        } if p == Path::new("/slots/worker-supervisor-next.sock")
    ));
    assert!(matches!(
        parse_rollout(&[
            "worker-supervisor-resume",
            "--supervisor-socket",
            "/slots/worker-supervisor-next.sock",
        ])
        .unwrap()
        .command,
        Command::Rollout {
            command: RC::WorkerSupervisorResume {
                supervisor_socket: Some(p)
            },
            ..
        } if p == Path::new("/slots/worker-supervisor-next.sock")
    ));

    // 3. `resolve_run_worker_supervisor_socket` prefers committed-slot.json over stale env/CLI
    // and rejects unsafe paths outside slots_dir.
    let dir = tempfile::tempdir().unwrap();
    let slots_dir = dir.path().join("slots");
    std::fs::create_dir_all(&slots_dir).unwrap();
    let stale_env = slots_dir.join("worker-supervisor.sock");
    let upgraded_sock = slots_dir.join("worker-supervisor-next.sock");

    // Without committed-slot.json: falls back to CLI then env.
    assert_eq!(
        resolve_run_worker_supervisor_socket(&slots_dir, None, Some(&stale_env.to_string_lossy()),),
        Some(stale_env.clone())
    );

    // With valid committed-slot.json: prefers active_supervisor_socket over stale env/CLI.
    std::fs::write(
        slots_dir.join("committed-slot.json"),
        serde_json::to_vec(&serde_json::json!({
            "active_slot": "blue",
            "active_supervisor_socket": upgraded_sock.to_string_lossy(),
        }))
        .unwrap(),
    )
    .unwrap();
    assert_eq!(
        resolve_run_worker_supervisor_socket(
            &slots_dir,
            Some(stale_env.clone()),
            Some(&stale_env.to_string_lossy()),
        ),
        Some(upgraded_sock)
    );

    // Unsafe active_supervisor_socket values are ignored and fall back safely.
    for bad in [
        "/etc/passwd",
        &format!("{}/../escape.sock", slots_dir.display()),
        &format!("{}/not-a-socket.txt", slots_dir.display()),
        &format!("{}/sub/worker-supervisor.sock", slots_dir.display()),
        "",
    ] {
        std::fs::write(
            slots_dir.join("committed-slot.json"),
            serde_json::to_vec(&serde_json::json!({
                "active_slot": "blue",
                "active_supervisor_socket": bad,
            }))
            .unwrap(),
        )
        .unwrap();
        assert_eq!(
            resolve_run_worker_supervisor_socket(
                &slots_dir,
                None,
                Some(&stale_env.to_string_lossy()),
            ),
            Some(stale_env.clone()),
            "unsafe active_supervisor_socket '{bad}' must not be accepted"
        );
    }
}

#[cfg(all(test, unix))]
#[tokio::test]
async fn ingress_coexists_with_distinct_health_ports_across_two_consecutive_handoffs() {
    use bytes::Bytes;
    use http::{Request, Response, StatusCode, header};
    use http_body_util::{BodyExt as _, Full};
    use hyper::body::Incoming;
    use hyper_util::{
        rt::{TokioExecutor, TokioIo},
        server::conn::auto as hyper_auto,
    };
    use std::convert::Infallible;
    use tokio::{
        io::{AsyncReadExt as _, AsyncWriteExt as _},
        net::{TcpListener, TcpStream, UnixListener, UnixStream},
    };
    use tokio_rustls::{
        TlsConnector,
        rustls::{
            self,
            pki_types::{CertificateDer, ServerName, pem::PemObject},
        },
    };
    use trove_host::rolling::{BackendHttpProtocol, IngressClient};

    async fn probe_healthz(addr: SocketAddr) -> u16 {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream
            .write_all(b"GET /healthz HTTP/1.0\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        let mut buf = Vec::new();
        stream.read_to_end(&mut buf).await.unwrap();
        let text = String::from_utf8(buf).unwrap();
        let first_line = text.lines().next().unwrap();
        first_line
            .split_whitespace()
            .nth(1)
            .unwrap()
            .parse()
            .unwrap()
    }

    async fn tls_file_get(addr: SocketAddr, cert_pem: &[u8], path: &str) -> (StatusCode, String) {
        let mut roots = rustls::RootCertStore::empty();
        for cert in CertificateDer::pem_slice_iter(cert_pem) {
            roots.add(cert.unwrap()).unwrap();
        }
        #[allow(deprecated)]
        let provider = rustls::crypto::ring::default_provider();
        let mut cfg = rustls::ClientConfig::builder_with_provider(Arc::new(provider))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
        cfg.alpn_protocols = vec![b"http/1.1".to_vec()];
        let connector = TlsConnector::from(Arc::new(cfg));
        let tcp = TcpStream::connect(addr).await.unwrap();
        let tls = connector
            .connect(ServerName::try_from("localhost").unwrap(), tcp)
            .await
            .unwrap();
        let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(tls))
            .await
            .unwrap();
        tokio::spawn(async move {
            let _ = conn.await;
        });
        sender.ready().await.unwrap();
        let resp = sender
            .send_request(
                Request::builder()
                    .method("GET")
                    .uri(path)
                    .header(header::HOST, "localhost")
                    .body(Full::new(Bytes::new()))
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = resp.status();
        let body = resp.into_body().collect().await.unwrap().to_bytes();
        (status, String::from_utf8(body.to_vec()).unwrap())
    }

    async fn uds_mgmt_call(socket: &Path, path: &str) -> (StatusCode, String) {
        let stream = UnixStream::connect(socket).await.unwrap();
        let (mut sender, conn) =
            hyper::client::conn::http2::handshake(TokioExecutor::new(), TokioIo::new(stream))
                .await
                .unwrap();
        tokio::spawn(async move {
            let _ = conn.await;
        });
        sender.ready().await.unwrap();
        let resp = sender
            .send_request(
                Request::builder()
                    .method("POST")
                    .uri(format!("http://localhost{path}"))
                    .body(Full::new(Bytes::new()))
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = resp.status();
        let body = resp.into_body().collect().await.unwrap().to_bytes();
        (status, String::from_utf8(body.to_vec()).unwrap())
    }

    let dir = tempfile::tempdir_in("/tmp").unwrap();
    let slots_dir = dir.path().join("slots");
    let analyzer_sockets_dir = dir.path().join("analyzer-sockets");
    let client_sockets_dir = dir.path().join("client-sockets");
    let blue_dir = slots_dir.join("blue");
    for d in [
        &slots_dir,
        &analyzer_sockets_dir,
        &client_sockets_dir,
        &blue_dir,
    ] {
        std::fs::create_dir_all(d).unwrap();
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::set_permissions(d, std::fs::Permissions::from_mode(0o700)).unwrap();
    }

    let certified = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let cert_pem = certified.cert.pem().into_bytes();
    let key_pem = certified.signing_key.serialize_pem().into_bytes();

    // Start real LAN/file backend + management/platform UDS backends.
    let backend_stop = CancellationToken::new();
    let file_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let file_addr = file_listener.local_addr().unwrap();
    let file_backend = tokio::spawn({
        let stop = backend_stop.clone();
        async move {
            loop {
                tokio::select! {
                    biased;
                    _ = stop.cancelled() => break,
                    accepted = file_listener.accept() => {
                        let Ok((stream, _)) = accepted else { break };
                        tokio::spawn(async move {
                            let svc = hyper::service::service_fn(|req: Request<Incoming>| async move {
                                Ok::<_, Infallible>(
                                    Response::builder()
                                        .status(StatusCode::OK)
                                        .body(Full::new(Bytes::from(format!("file:{}", req.uri().path()))))
                                        .unwrap(),
                                )
                            });
                            let _ = hyper_auto::Builder::new(TokioExecutor::new())
                                .serve_connection(TokioIo::new(stream), svc)
                                .await;
                        });
                    }
                }
            }
        }
    });

    let blue_plat = blue_dir.join("analyzer-platform.sock");
    let blue_mgmt = blue_dir.join("management.sock");
    let mgmt_listener = UnixListener::bind(&blue_mgmt).unwrap();
    let mgmt_backend = tokio::spawn({
        let stop = backend_stop.clone();
        async move {
            loop {
                tokio::select! {
                    biased;
                    _ = stop.cancelled() => break,
                    accepted = mgmt_listener.accept() => {
                        let Ok((stream, _)) = accepted else { break };
                        tokio::spawn(async move {
                            let svc = hyper::service::service_fn(|req: Request<Incoming>| async move {
                                Ok::<_, Infallible>(
                                    Response::builder()
                                        .status(StatusCode::OK)
                                        .body(Full::new(Bytes::from(format!("mgmt:{}", req.uri().path()))))
                                        .unwrap(),
                                )
                            });
                            let _ = hyper::server::conn::http2::Builder::new(TokioExecutor::new())
                                .serve_connection(TokioIo::new(stream), svc)
                                .await;
                        });
                    }
                }
            }
        }
    });
    let plat_listener = UnixListener::bind(&blue_plat).unwrap();
    let plat_backend = tokio::spawn({
        let stop = backend_stop.clone();
        async move {
            loop {
                tokio::select! {
                    biased;
                    _ = stop.cancelled() => break,
                    accepted = plat_listener.accept() => {
                        if accepted.is_err() {
                            break;
                        }
                    }
                }
            }
        }
    });

    let mut slots = BTreeMap::new();
    slots.insert(
        "blue".into(),
        SlotEndpoints {
            lan: BackendTarget::Tcp {
                addr: file_addr.to_string(),
                use_tls: false,
                tls_server_name: None,
                protocol: BackendHttpProtocol::Auto,
            },
            platform_socket: blue_plat,
            management_socket: blue_mgmt,
            account_pull_issuer: None,
        },
    );

    let cfg = IngressConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        account_pull_issuer_listen: None,
        tls_cert_pem: cert_pem.clone(),
        tls_key_pem: key_pem,
        backend_tls_ca_pem: None,
        slots_dir,
        analyzer_sockets_dir,
        client_sockets_dir,
        slots,
        initial_slot: "blue".into(),
        default_hold_ms: 5_000,
        drain_grace: Duration::from_secs(5),
        control_socket: None,
        handoff_socket: None,
    };

    // 1. Start ingress-1 with loopback health port H1.
    let h1_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let h1_addr = h1_listener.local_addr().unwrap();
    let h1_stop = CancellationToken::new();
    let h1_ready = Arc::new(AtomicBool::new(false));
    let h1_health_task = tokio::spawn(transport::health::serve_ready_flag(
        h1_listener,
        h1_ready.clone(),
        h1_stop.clone(),
    ));
    let ing1_stop = CancellationToken::new();
    let (ing1_tx, ing1_rx) = oneshot::channel();
    let ing1_task = tokio::spawn(Ingress::serve_with_ready(
        cfg.clone(),
        Some(ing1_tx),
        ing1_stop.clone(),
    ));
    let bound1 = ing1_rx.await.unwrap();
    h1_ready.store(true, Ordering::Release);

    assert_eq!(probe_healthz(h1_addr).await, 200);
    assert_eq!(
        tls_file_get(bound1.listen, &cert_pem, "/weft/files/step1").await,
        (StatusCode::OK, "file:/weft/files/step1".to_owned())
    );
    assert_eq!(
        uds_mgmt_call(&bound1.management_socket, "/mgmt/step1").await,
        (StatusCode::OK, "mgmt:/mgmt/step1".to_owned())
    );

    // 2. Start ingress-next simultaneously on distinct loopback health port H2 (zero EADDRINUSE!).
    let h2_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let h2_addr = h2_listener.local_addr().unwrap();
    assert_ne!(h1_addr, h2_addr);
    let h2_stop = CancellationToken::new();
    let h2_ready = Arc::new(AtomicBool::new(false));
    let h2_health_task = tokio::spawn(transport::health::serve_ready_flag(
        h2_listener,
        h2_ready.clone(),
        h2_stop.clone(),
    ));
    let ing_next_stop = CancellationToken::new();
    let (next_handoff_tx, next_handoff_rx) = oneshot::channel();
    let (next_serving_tx, next_serving_rx) = oneshot::channel();
    let ing_next_task = tokio::spawn(Ingress::serve_handoff_receive(
        cfg.clone(),
        Some(next_handoff_tx),
        Some(next_serving_tx),
        ing_next_stop.clone(),
    ));
    let _ = next_handoff_rx.await.unwrap();
    h2_ready.store(true, Ordering::Release);

    // Both health endpoints coexist cleanly on the same loopback host simultaneously!
    assert_eq!(probe_healthz(h1_addr).await, 200);
    assert_eq!(probe_healthz(h2_addr).await, 200);

    // First SCM_RIGHTS handoff: ingress-1 -> ingress-next.
    let mut ctrl1 = IngressClient::connect(&bound1.control_socket)
        .await
        .unwrap();
    let ho1 = ctrl1.handoff_fds(None).await.unwrap();
    assert!(ho1.handed_off && ho1.fd_transferred);
    drop(ctrl1);

    let bound_next = next_serving_rx.await.unwrap();
    assert_eq!(bound_next.listen, bound1.listen);
    assert_eq!(bound_next.management_socket, bound1.management_socket);
    ing1_task.await.unwrap().unwrap();
    h1_stop.cancel();
    h1_health_task.await.unwrap().unwrap();

    // Uninterrupted file & management serving on ingress-next.
    assert_eq!(probe_healthz(h2_addr).await, 200);
    assert_eq!(
        tls_file_get(bound_next.listen, &cert_pem, "/weft/files/step2").await,
        (StatusCode::OK, "file:/weft/files/step2".to_owned())
    );
    assert_eq!(
        uds_mgmt_call(&bound_next.management_socket, "/mgmt/step2").await,
        (StatusCode::OK, "mgmt:/mgmt/step2".to_owned())
    );

    // 3. Start ingress-2 simultaneously on loopback health port H1 (rebinding H1 while H2 serves!).
    let h3_listener = TcpListener::bind(h1_addr).await.unwrap();
    let h3_stop = CancellationToken::new();
    let h3_ready = Arc::new(AtomicBool::new(false));
    let h3_health_task = tokio::spawn(transport::health::serve_ready_flag(
        h3_listener,
        h3_ready.clone(),
        h3_stop.clone(),
    ));
    let ing2_stop = CancellationToken::new();
    let (ing2_handoff_tx, ing2_handoff_rx) = oneshot::channel();
    let (ing2_serving_tx, ing2_serving_rx) = oneshot::channel();
    let ing2_task = tokio::spawn(Ingress::serve_handoff_receive(
        cfg,
        Some(ing2_handoff_tx),
        Some(ing2_serving_tx),
        ing2_stop.clone(),
    ));
    let _ = ing2_handoff_rx.await.unwrap();
    h3_ready.store(true, Ordering::Release);

    // Both health ports (H2 and rebound H1) coexist simultaneously with zero EADDRINUSE!
    assert_eq!(probe_healthz(h2_addr).await, 200);
    assert_eq!(probe_healthz(h1_addr).await, 200);

    // Second consecutive SCM_RIGHTS handoff: ingress-next -> ingress-2.
    let mut ctrl2 = IngressClient::connect(&bound_next.control_socket)
        .await
        .unwrap();
    let ho2 = ctrl2.handoff_fds(None).await.unwrap();
    assert!(ho2.handed_off && ho2.fd_transferred);
    drop(ctrl2);

    let bound2 = ing2_serving_rx.await.unwrap();
    assert_eq!(bound2.listen, bound1.listen);
    assert_eq!(bound2.management_socket, bound1.management_socket);
    ing_next_task.await.unwrap().unwrap();
    h2_stop.cancel();
    h2_health_task.await.unwrap().unwrap();

    // Uninterrupted file & management serving on ingress-2 after two consecutive handoffs.
    assert_eq!(probe_healthz(h1_addr).await, 200);
    assert_eq!(
        tls_file_get(bound2.listen, &cert_pem, "/weft/files/step3").await,
        (StatusCode::OK, "file:/weft/files/step3".to_owned())
    );
    assert_eq!(
        uds_mgmt_call(&bound2.management_socket, "/mgmt/step3").await,
        (StatusCode::OK, "mgmt:/mgmt/step3".to_owned())
    );

    ing2_stop.cancel();
    ing2_task.await.unwrap().unwrap();
    h3_stop.cancel();
    h3_health_task.await.unwrap().unwrap();
    backend_stop.cancel();
    file_backend.await.unwrap();
    mgmt_backend.await.unwrap();
    plat_backend.await.unwrap();
}

#[cfg(all(test, unix))]
#[test]
fn build_variant_embedded_and_volume_reserve_flag_optional() {
    assert!(!BUILD_VARIANT.is_empty());
    let parsed = Args::try_parse_from([
        "trove-nas",
        "--config",
        "/config/nas.json",
        "run",
        "--slot",
        "blue",
        "--volume-reserve-bytes",
        "1048576",
    ])
    .unwrap();
    let Command::Run {
        volume_reserve_bytes,
        ..
    } = parsed.command
    else {
        panic!("expected Run");
    };
    assert_eq!(volume_reserve_bytes, Some(1_048_576));
}

#[cfg(all(test, unix))]
#[test]
fn nas_run_health_listen_and_ingress_status_socket_cli_resolution() {
    use trove_host::nas_rollout::Command as RC;

    // 1. CLI parsing for `trove-nas run --health-listen` and loopback validation.
    let parsed_run = Args::try_parse_from([
        "trove-nas",
        "--config",
        "/config/nas.json",
        "run",
        "--slot",
        "green",
        "--standby",
        "--health-listen",
        "127.0.0.1:18788",
    ])
    .unwrap();
    let Command::Run { health_listen, .. } = parsed_run.command else {
        panic!("expected Run");
    };
    assert_eq!(health_listen, Some("127.0.0.1:18788".parse().unwrap()));

    assert!(
        Args::try_parse_from([
            "trove-nas",
            "--config",
            "/config/nas.json",
            "run",
            "--slot",
            "green",
            "--health-listen",
            "0.0.0.0:18788",
        ])
        .is_err(),
        "non-loopback --health-listen on run must be rejected"
    );

    // Resolution precedence: CLI > TROVE_NAS_HEALTH_LISTEN > config.health_listen.
    let cfg_addr: SocketAddr = "127.0.0.1:8788".parse().unwrap();
    let cli_addr: SocketAddr = "127.0.0.1:18788".parse().unwrap();
    assert_eq!(
        resolve_nas_health_listen(Some(cli_addr), Some("127.0.0.1:28788"), cfg_addr).unwrap(),
        cli_addr
    );
    assert_eq!(
        resolve_nas_health_listen(None, Some("127.0.0.1:28788"), cfg_addr).unwrap(),
        "127.0.0.1:28788".parse::<SocketAddr>().unwrap()
    );
    assert_eq!(
        resolve_nas_health_listen(None, None, cfg_addr).unwrap(),
        cfg_addr
    );
    assert!(resolve_nas_health_listen(None, Some("0.0.0.0:18788"), cfg_addr).is_err());
    assert!(resolve_nas_health_listen(None, Some("not-an-addr"), cfg_addr).is_err());

    // 2. `rollout ingress-status --socket <path>` resolves to exact per-instance or shared socket.
    let priv_sock = "/slots/ingress-instance-01941234-5678-7abc-def0-123456789abc.sock";
    let parsed_status = parse_rollout(&["ingress-status", "--socket", priv_sock]).unwrap();
    let Command::Rollout {
        socket,
        slots_dir,
        command,
    } = parsed_status.command
    else {
        panic!("expected Rollout");
    };
    assert!(matches!(
        &command,
        RC::IngressStatus {
            control_socket: Some(p)
        } if p.as_path() == Path::new(priv_sock)
    ));
    let (resolved_cmd, resolved_path) = resolve_rollout_command(
        Path::new("/volume/library"),
        socket,
        slots_dir,
        command,
        &Pid1Hints::default(),
    );
    assert_eq!(resolved_path, PathBuf::from(priv_sock));
    assert!(matches!(
        resolved_cmd,
        RC::IngressStatus {
            control_socket: Some(p)
        } if p.as_path() == Path::new(priv_sock)
    ));
}
