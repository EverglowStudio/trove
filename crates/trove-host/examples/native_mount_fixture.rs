//! Central GUI acceptance driver. This holds a real mount; it does not perform
//! GUI actions, manufacture callbacks, or decide whether acceptance has passed.
#![forbid(unsafe_code)]

#[cfg(target_os = "macos")]
#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> std::process::ExitCode {
    fixture::main().await
}

#[cfg(not(target_os = "macos"))]
fn main() -> std::process::ExitCode {
    eprintln!("native_mount_fixture requires macOS and the installed production FSKit extension");
    std::process::ExitCode::FAILURE
}

#[cfg(target_os = "macos")]
mod fixture {
    use clap::{Parser, Subcommand};
    use serde_json::{Value, json};
    use std::{
        fs::File,
        io::{Read, Write},
        path::{Path, PathBuf},
        process::ExitCode,
        sync::Arc,
        time::Duration,
    };
    use trove_host::{Config, Error, Result, TroveHost};
    use weft_storage::items::{ItemContentKind, ItemMutation, ItemSpaceKey};

    const VOLUME_NAME: &str = "Trove P18 GUI";
    const RAW_BYTES: u64 = 64 * 1024 * 1024 * 1024;

    #[derive(Parser)]
    #[command(about = "Hold a real Trove mount for central manual GUI acceptance")]
    struct Args {
        /// Absolute library path; its canonical parent must already exist.
        #[arg(long)]
        library_root: PathBuf,
        /// Existing empty canonical mount directory outside the library.
        #[arg(long)]
        mount_path: PathBuf,
        /// New evidence JSON outside library/mount; never overwrite an earlier run.
        #[arg(long)]
        info_output: PathBuf,
        #[command(subcommand)]
        mode: Mode,
    }

    #[derive(Subcommand)]
    enum Mode {
        /// Explicitly create a new library, root Folder Item and mount domain.
        Initialize {
            #[arg(long)]
            workspace_id: String,
        },
        /// Strictly reopen the exact library/path/domain from prior mounted info.
        Reopen {
            #[arg(long)]
            info_input: PathBuf,
        },
    }

    struct Domain {
        workspace_id: String,
        root_item_id: String,
        mount_id: String,
    }

    pub async fn main() -> ExitCode {
        let result = run(Args::parse()).await;
        report("exit", &result);
        if result.is_ok() {
            ExitCode::SUCCESS
        } else {
            ExitCode::FAILURE
        }
    }

    async fn run(args: Args) -> Result<()> {
        // Register both signals before opening a host. During bounded startup
        // they stay queued; a cancelled mount observer still has an owned join.
        let mut interrupt =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?;
        let mut terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        validate_paths(&args)?;
        let previous = match &args.mode {
            Mode::Initialize { .. } => None,
            Mode::Reopen { info_input } => Some(read_domain(info_input, &args)?),
        };
        let mut executable_hash = blake3::Hasher::new();
        executable_hash.update_reader(File::open(std::env::current_exe()?)?)?;
        let source = json!({
            "fixture": "crates/trove-host/examples/native_mount_fixture.rs",
            "package_version": env!("CARGO_PKG_VERSION"),
            "fixture_source_blake3": blake3::hash(include_bytes!("native_mount_fixture.rs")).to_hex().to_string(),
            "cargo_lock_blake3": blake3::hash(include_bytes!("../../../Cargo.lock")).to_hex().to_string(),
            "executable_blake3": executable_hash.finalize().to_hex().to_string(),
            "effective_uid": nix::unistd::geteuid().as_raw(),
            "effective_gid": nix::unistd::getegid().as_raw(),
        });
        let config = Config {
            files: weft_file_host::Config {
                data_root: args.library_root.clone(),
                log_filter: "info".into(),
                ingest: weft_ingest::Config {
                    provider_capacity: Default::default(),
                    lease_ms: 30_000,
                    call_timeout: Duration::from_secs(3600),
                    max_staging_bytes: RAW_BYTES,
                },
            },
            routes: None,
        };
        let initialize = matches!(&args.mode, Mode::Initialize { .. });
        let host = if initialize {
            TroveHost::initialize(config).await?
        } else {
            TroveHost::open(config).await?
        };
        let operation = async {
            host.files().logging().install_global().map_err(|error| {
                weft_file_host::Error::LoggingInit(Arc::new(error))
            })?;
            let domain = match (&args.mode, previous) {
                (Mode::Initialize { workspace_id }, _) => initialize_domain(&host, workspace_id).await?,
                (Mode::Reopen { .. }, Some(domain)) => domain,
                _ => return Err(Error::Invalid("fixture reopen identity required")),
            };
            let options = trove_host::mount::Config {
                workspace_id: domain.workspace_id.clone(),
                root_item_id: domain.root_item_id.clone(),
                mount_id: domain.mount_id.clone(),
                path: args.mount_path.clone(),
                volume_name: VOLUME_NAME.into(),
                uid: nix::unistd::geteuid().as_raw(),
                gid: nix::unistd::getegid().as_raw(),
                max_realized_entries: 1_000_000,
                cache: trove_host::mount::CacheLimits {
                    disk_bytes: 2 * 1024 * 1024 * 1024,
                    resident_bytes: 8 * 1024 * 1024,
                    blocks: 8192,
                },
                writeback: trove_host::mount::WritebackLimits {
                    max_dirty_bytes: RAW_BYTES,
                    max_sessions: 128,
                    max_operations_per_session: 1_000_000,
                },
                remote: None,
            };
            let endpoints = host.listen()?;
            let mounted = tokio::select! {
                biased;
                _ = interrupt.recv() => return Err(Error::MountCancelled),
                _ = terminate.recv() => return Err(Error::MountCancelled),
                mounted = async {
                    if initialize { host.initialize_mount(options).await }
                    else { host.open_mount(options).await }
                } => mounted?,
            };
            // Mounted contains only the public Bootstrap session. Private mount
            // resources and credentials are never obtained or serialized here.
            let info = json!({
                "library_root": host.files().root(),
                "mount_path": mounted.path,
                "space": { "app_id": "trove", "workspace_id": domain.workspace_id },
                "root_item_id": domain.root_item_id,
                "mount_id": mounted.info.session.mount_id,
                "mount_session_id": mounted.info.session.session_id,
                "platform_socket": endpoints.platform,
                "management_socket": endpoints.management,
                "source": source,
            });
            write_info(&args.info_output, &info)?;
            writeln!(std::io::stdout().lock(), "{info}")?;
            eprintln!("[native-mount-fixture] mounted; awaiting SIGINT/SIGTERM or host failure");
            tokio::select! {
                _ = interrupt.recv() => { eprintln!("[native-mount-fixture] SIGINT"); Ok(()) },
                _ = terminate.recv() => { eprintln!("[native-mount-fixture] SIGTERM"); Ok(()) },
                stopped = host.wait_stopped() => stopped.and(Err(Error::Invalid("host stopped before shutdown signal"))),
            }
        }.await;
        report("operation", &operation);
        // Neither an operation error nor the first close error skips the next
        // owned close or the read-only OS table check. No manual unmount/kill.
        eprintln!("[native-mount-fixture] close.begin");
        let closed = host.close().await;
        report("close", &closed);
        let repeated = host.close().await;
        report("repeated_close", &repeated);
        let released = verify_released(args.mount_path).await;
        report("mount_table_released", &released);
        Error::combine(
            Error::combine(Error::combine(operation, closed), repeated),
            released,
        )
    }

    async fn initialize_domain(host: &TroveHost, workspace_id: &str) -> Result<Domain> {
        let space = ItemSpaceKey {
            app_id: "trove".into(),
            workspace_id: workspace_id.into(),
        };
        let created = host
            .files()
            .platform()
            .item_mutate(
                &space,
                &uuid::Uuid::now_v7().to_string(),
                None,
                &[ItemMutation::Create {
                    temp_id: "root".into(),
                    kind: ItemContentKind::Metadata,
                    types: vec![weft_core::items::DIRECTORY_TYPE.into()],
                    title: VOLUME_NAME.into(),
                    properties: Default::default(),
                    file: None,
                }],
            )
            .await
            .map_err(std::io::Error::other)?;
        Ok(Domain {
            workspace_id: workspace_id.into(),
            root_item_id: created
                .created_items
                .get("root")
                .cloned()
                .ok_or(Error::Invalid("root Item creation returned no identity"))?,
            mount_id: uuid::Uuid::now_v7().to_string(),
        })
    }

    fn read_domain(path: &Path, args: &Args) -> Result<Domain> {
        // Info is a small identity record, never a database or native secret.
        let info: Value = serde_json::from_reader(File::open(path)?.take(64 * 1024))
            .map_err(std::io::Error::other)?;
        if field(&info, "/space/app_id")? != "trove"
            || Path::new(field(&info, "/library_root")?) != args.library_root
            || Path::new(field(&info, "/mount_path")?) != args.mount_path
            || info
                .pointer("/source/effective_uid")
                .and_then(Value::as_u64)
                != Some(u64::from(nix::unistd::geteuid().as_raw()))
            || info
                .pointer("/source/effective_gid")
                .and_then(Value::as_u64)
                != Some(u64::from(nix::unistd::getegid().as_raw()))
        {
            return Err(Error::Invalid(
                "reopen requires the same Trove library, mount path and uid/gid",
            ));
        }
        Ok(Domain {
            workspace_id: field(&info, "/space/workspace_id")?.into(),
            root_item_id: field(&info, "/root_item_id")?.into(),
            mount_id: field(&info, "/mount_id")?.into(),
        })
    }

    fn field<'a>(info: &'a Value, pointer: &str) -> Result<&'a str> {
        info.pointer(pointer)
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .ok_or(Error::Invalid("incomplete fixture info"))
    }

    fn validate_paths(args: &Args) -> Result<()> {
        for path in [&args.library_root, &args.mount_path, &args.info_output] {
            let parent = path
                .parent()
                .ok_or(Error::Invalid("path parent required"))?;
            if !path.is_absolute()
                || path
                    .to_str()
                    .is_none_or(|text| text.contains(['\0', '\n', '\r']))
                || std::fs::canonicalize(parent)? != parent
                || path.file_name().is_none()
            {
                return Err(Error::Invalid(
                    "absolute UTF-8 path with canonical existing parent required",
                ));
            }
        }
        if std::fs::canonicalize(&args.mount_path)? != args.mount_path
            || args.info_output.starts_with(&args.mount_path)
            || args.info_output.starts_with(&args.library_root)
        {
            return Err(Error::Invalid(
                "canonical mount and external evidence paths required",
            ));
        }
        match std::fs::symlink_metadata(&args.info_output) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(error.into()),
            Ok(_) => Err(Error::Invalid("info output already exists")),
        }
    }

    fn write_info(path: &Path, info: &Value) -> Result<()> {
        let parent = path
            .parent()
            .ok_or(Error::Invalid("info parent required"))?;
        let mut file = tempfile::NamedTempFile::new_in(parent)?;
        writeln!(file, "{info}")?;
        file.as_file().sync_all()?;
        file.persist_noclobber(path).map_err(|error| error.error)?;
        File::open(parent)?.sync_all()?;
        Ok(())
    }

    async fn verify_released(path: PathBuf) -> Result<()> {
        tokio::task::spawn_blocking(move || {
            let output = std::process::Command::new("/sbin/mount")
                .env("LC_ALL", "C")
                .output()?;
            if !output.status.success() {
                return Err(Error::MountCommand {
                    operation: "fixture mount-table",
                    code: output.status.code(),
                });
            }
            let table = String::from_utf8(output.stdout)
                .map_err(|_| Error::Invalid("OS mount table is not UTF-8"))?;
            for line in table.lines() {
                let (location, _) = line
                    .rsplit_once(" (")
                    .ok_or(Error::Invalid("unrecognized OS mount table"))?;
                let (_, mount_path) = location
                    .split_once(" on ")
                    .ok_or(Error::Invalid("unrecognized OS mount table"))?;
                if Path::new(mount_path).starts_with(&path) {
                    return Err(Error::Invalid(
                        "OS mount remains at or below the fixture path",
                    ));
                }
            }
            Ok(())
        })
        .await?
    }

    fn report(stage: &str, result: &Result<()>) {
        // The product's typed errors omit the private resource URL and token.
        // Keep nested operation/cleanup errors visible instead of reporting PASS.
        let _ = writeln!(
            std::io::stderr().lock(),
            "[native-mount-fixture] {stage}: {result:?}"
        );
    }
}
