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
    runtime::{NasHost, RollingOptions},
    std::{
        collections::BTreeMap,
        path::{Path, PathBuf},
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
const DEFAULT_DRAIN_GRACE_SECS: u64 = 30;
#[cfg(unix)]
const DEFAULT_HOLD_MS: u64 = 5_000;

#[cfg(unix)]
#[derive(Parser)]
#[command(about = "Trove NAS PG/CAS role; private file configuration only")]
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
    },
    /// Run the decoupled UDS supervisor spawning and reaping detached transfer workers.
    #[command(name = "worker-supervisor")]
    WorkerSupervisor {
        #[arg(long)]
        socket: PathBuf,
    },
    /// Execute a single detached transfer worker from a persisted JSON spec file.
    #[command(name = "transfer-worker")]
    TransferWorker {
        #[arg(long)]
        spec_file: PathBuf,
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
            let resolved = supervisor_socket
                .or(socket)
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
                    let default_sock = resolved_slots.join("worker-supervisor.sock");
                    let next_sock = resolved_slots.join("worker-supervisor-next.sock");
                    if default_sock.exists() {
                        default_sock
                    } else if next_sock.exists() {
                        next_sock
                    } else {
                        default_sock
                    }
                });
            (
                RolloutCmd::WorkerSupervisorDrain {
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

    // `transfer-worker` reads its full configuration from `--spec-file` and does not need `--config`.
    if let Command::TransferWorker { spec_file } = args.command {
        let spec = tokio::task::spawn_blocking(move || TransferSpec::read_from_file(&spec_file))
            .await?
            .map_err(|e| Error::Connect(Arc::new(connectrpc::ConnectError::invalid_argument(e.to_string()))))?;
        TransferWorker::run(spec)
            .await
            .map_err(|e| Error::Connect(Arc::new(connectrpc::ConnectError::unavailable(e.to_string()))))?;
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
            return Ok(());
        }
        Command::Ingress {
            slots_dir,
            analyzer_sockets_dir,
            client_sockets_dir,
            handoff_receive,
            initial_slot,
            drain_grace_secs,
        } => {
            return run_ingress(
                config,
                slots_dir,
                analyzer_sockets_dir,
                client_sockets_dir,
                handoff_receive,
                initial_slot,
                Duration::from_secs(drain_grace_secs.max(1)),
                signals,
            )
            .await;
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
            return Ok(());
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
            return Error::combine(result, host.close().await);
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
        } => {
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
                let resolved_slots_dir = slots_dir.unwrap_or_else(|| {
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
                let resolved_supervisor = worker_supervisor_socket.or_else(|| {
                    std::env::var("TROVE_NAS_WORKER_SUPERVISOR_SOCKET")
                        .ok()
                        .map(|s| s.trim().to_owned())
                        .filter(|s| !s.is_empty())
                        .map(PathBuf::from)
                });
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
            return Error::combine(result, host.close().await);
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
    mut signals: weft_host::Signals,
) -> Result<()> {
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

    let health_listener = tokio::net::TcpListener::bind(config.health_listen)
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
        Command::WorkerSupervisor { socket } if socket == PathBuf::from("/slots/worker-supervisor.sock")
    ));

    // transfer-worker (both with and without --config!)
    let tw1 = Args::try_parse_from([
        "trove-nas",
        "--config",
        "/config/nas.json",
        "transfer-worker",
        "--spec-file",
        "/volume/library/transfers/t1.spec.json",
    ])
    .unwrap();
    assert!(matches!(
        tw1.command,
        Command::TransferWorker { spec_file } if spec_file == PathBuf::from("/volume/library/transfers/t1.spec.json")
    ));
    let tw2 = Args::try_parse_from([
        "trove-nas",
        "transfer-worker",
        "--spec-file",
        "/volume/library/transfers/t2.spec.json",
    ])
    .unwrap();
    assert!(tw2.config.is_none());
    assert!(matches!(
        tw2.command,
        Command::TransferWorker { spec_file } if spec_file == PathBuf::from("/volume/library/transfers/t2.spec.json")
    ));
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
        } if p == PathBuf::from("/slots/ingress-handoff.sock")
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
        } if socket == PathBuf::from("/slots/worker-supervisor-next.sock")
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
        } if p == PathBuf::from("/slots/worker-supervisor-abc123.sock")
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
        } if p == PathBuf::from("/slots/worker-supervisor-abc123.sock")
    ));
}
