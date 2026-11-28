mod audit;
mod disk;
mod input;
mod observe;
mod probe;
mod seed;
#[cfg(test)]
mod tests;

use clap::{Parser, Subcommand};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    path::{Path, PathBuf},
    process::ExitCode,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};
use trove_host::{Config, TroveHost};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;
fn check(condition: bool, message: &str) -> Result<()> {
    if condition {
        Ok(())
    } else {
        Err(message.to_owned().into())
    }
}

#[derive(Parser)]
#[command(about = "Library scale real Trove metadata: one seed, probe or raw-audit process")]
struct Args {
    #[arg(long)]
    library_root: PathBuf,
    /// New directory for seed, the same existing directory for subsequent processes.
    #[arg(long)]
    evidence_root: PathBuf,
    #[command(subcommand)]
    mode: Mode,
}
#[derive(Subcommand)]
enum Mode {
    Seed {
        #[arg(long)]
        fixtures: PathBuf,
        #[arg(long, default_value = "p21-rooted-million")]
        workspace_id: String,
        #[arg(long, conflicts_with = "smoke")]
        limit: Option<u64>,
        /// Same frozen corpus, first 10100 rows; correctness only, never a scale sample.
        #[arg(long)]
        smoke: bool,
    },
    Probe,
    RawAudit,
}
impl Mode {
    fn label(&self) -> &'static str {
        match self {
            Self::Seed { .. } => "seed",
            Self::Probe => "probe",
            Self::RawAudit => "raw-audit",
        }
    }
}

struct Stop {
    cancelled: Arc<AtomicBool>,
    task: tokio::task::JoinHandle<()>,
}
impl Stop {
    fn install() -> Result<Self> {
        let mut interrupt =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?;
        let mut terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        let cancelled = Arc::new(AtomicBool::new(false));
        let flag = cancelled.clone();
        let task = tokio::spawn(async move {
            tokio::select! { _ = interrupt.recv() => {}, _ = terminate.recv() => {} }
            flag.store(true, Ordering::Release);
        });
        Ok(Self { cancelled, task })
    }
    fn check(&self) -> Result<()> {
        check(
            !self.cancelled.load(Ordering::Acquire),
            "signal cancellation requested; committed partial data retained",
        )
    }
    async fn finish(self) {
        self.task.abort();
        let _ = self.task.await;
    }
}

fn absolute_slot(path: &Path) -> Result<PathBuf> {
    check(
        path.is_absolute(),
        "paths must be absolute with existing canonical parents",
    )?;
    let name = path.file_name().ok_or("path filename")?;
    let parent = path.parent().ok_or("path parent")?.canonicalize()?;
    let normalized = parent.join(name);
    check(
        normalized == path,
        "path parent must be canonical (on macOS /tmp is /private/tmp)",
    )?;
    Ok(normalized)
}
fn absent(path: &Path) -> Result<()> {
    match std::fs::symlink_metadata(path) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
        Ok(_) => Err("new path already exists; no overwrite, repair or resume".into()),
    }
}
fn config(root: &Path) -> Config {
    Config {
        files: weft_file_host::Config {
            data_root: root.to_owned(),
            log_filter: "info".into(),
            ingest: weft_ingest::Config {
                provider_capacity: Default::default(),
                lease_ms: 30_000,
                call_timeout: Duration::from_secs(3600),
                max_staging_bytes: 64 * 1024 * 1024 * 1024,
            },
        },
        routes: None,
    }
}

fn source() -> Result<Value> {
    let files: &[(&str, &[u8])] = &[
        ("library_scale.rs", include_bytes!("../library_scale.rs")),
        ("mod.rs", include_bytes!("mod.rs")),
        ("input.rs", include_bytes!("input.rs")),
        ("disk.rs", include_bytes!("disk.rs")),
        ("observe.rs", include_bytes!("observe.rs")),
        ("seed.rs", include_bytes!("seed.rs")),
        ("probe.rs", include_bytes!("probe.rs")),
        ("audit.rs", include_bytes!("audit.rs")),
    ];
    let hashes: std::collections::BTreeMap<_, _> = files
        .iter()
        .map(|(p, b)| (*p, format!("{:x}", Sha256::digest(b))))
        .collect();
    Ok(json!({
        "package_version":env!("CARGO_PKG_VERSION"), "driver_sources_sha256":hashes,
        "compiled_cargo_lock_sha256":format!("{:x}",Sha256::digest(include_bytes!("../../../../Cargo.lock"))),
        "compiled_workspace_manifest_sha256":format!("{:x}",Sha256::digest(include_bytes!("../../../../Cargo.toml"))),
        "compiled_host_manifest_sha256":format!("{:x}",Sha256::digest(include_bytes!("../../Cargo.toml"))),
        "executable_sha256":disk::sha256(&std::env::current_exe()?)?,
        "build_provenance":"Central runner must retain compiler-artifact/build record, actual source revisions/dirty, features and toolchain. Compiled lock hashes alone do not identify dependency source overrides."
    }))
}

fn load_seed(args: &Args, source: &Value) -> Result<observe::Seed> {
    let report: Value = disk::read_json(&args.evidence_root.join("seed.json"))?;
    check(
        report["status"] == "complete",
        "successful seed and both owned closes required",
    )?;
    let seed: observe::Seed = serde_json::from_value(report["result"]["seed"].clone())?;
    check(
        seed.schema == 1 && seed.library_root == args.library_root && &seed.source == source,
        "seed root/schema/compiled source mismatch",
    )?;
    for (name, expected) in &seed.sidecar_sha256 {
        check(!name.contains('/') && !name.contains('\\'), "sidecar name")?;
        check(
            disk::sha256(&args.evidence_root.join(name))? == *expected,
            "sidecar SHA mismatch",
        )?;
    }
    Ok(seed)
}

pub async fn main() -> ExitCode {
    match run(Args::parse()).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("Library scale: {error}");
            ExitCode::FAILURE
        }
    }
}

async fn run(args: Args) -> Result<()> {
    observe::frozen_limits()?;
    absolute_slot(&args.library_root)?;
    absolute_slot(&args.evidence_root)?;
    check(
        !args.library_root.starts_with(&args.evidence_root)
            && !args.evidence_root.starts_with(&args.library_root),
        "library/evidence roots must be disjoint",
    )?;
    if let Mode::Seed {
        fixtures,
        limit,
        smoke,
        ..
    } = &args.mode
    {
        check(
            *smoke || limit.is_some_and(|n| [10_000, 100_000, 1_000_000].contains(&n)),
            "seed needs --limit 10000/100000/1000000 or --smoke",
        )?;
        let fixtures = fixtures.canonicalize()?;
        check(
            !args.library_root.starts_with(&fixtures)
                && !fixtures.starts_with(&args.library_root)
                && !args.evidence_root.starts_with(&fixtures),
            "fixture paths must be separate",
        )?;
        input::manifest(&fixtures)?;
        absent(&args.library_root)?;
        absent(&args.evidence_root)?;
        std::fs::create_dir(&args.evidence_root)?;
    } else {
        check(
            args.evidence_root.canonicalize()? == args.evidence_root,
            "existing evidence directory",
        )?;
        // A missing library is rejected by TroveHost::open; there is no initialize fallback.
    }
    let label = args.mode.label();
    let _claim = disk::fresh(&args.evidence_root.join(format!("{label}.claim")))?;
    let identity = source()?;
    let prior = if matches!(args.mode, Mode::Seed { .. }) {
        None
    } else {
        Some(load_seed(&args, &identity)?)
    };
    let stop = Stop::install()?;
    let opened_at = Instant::now();
    let opened = if matches!(args.mode, Mode::Seed { .. }) {
        TroveHost::initialize(config(&args.library_root)).await
    } else {
        TroveHost::open(config(&args.library_root)).await
    };
    let open_ms = observe::ms(opened_at);
    let host = match opened {
        Ok(host) => host,
        Err(error) => {
            let report = json!({"phase":label,"status":"failed","source":identity,"open_ms":open_ms,"first_error":error.to_string(),"close":"startup cleanup owned by TroveHost"});
            let written =
                disk::write_json(&args.evidence_root.join(format!("{label}.json")), &report);
            stop.finish().await;
            if let Err(write) = written {
                eprintln!("report write failed: {write}");
            }
            return Err(error.into());
        }
    };
    let started = Instant::now();
    // Do not select/drop a submitted operation on a signal. Observe cancellation at
    // bounded driver boundaries, then await the same host's real cleanup twice.
    let operation: Result<Value> = async {
        host.files().logging().install_global()?;
        stop.check()?;
        match (&args.mode, prior) {
            (Mode::Seed { .. }, _) => seed::run(&host, &args, &identity, &stop, opened_at).await,
            (Mode::Probe, Some(seed)) => probe::run(&host, &args, &seed, &stop).await,
            (Mode::RawAudit, Some(seed)) => audit::run(&host, &args, &seed, &stop).await,
            _ => Err("phase/seed mismatch".into()),
        }
    }
    .await;
    let operation_ms = observe::ms(started);
    let close_at = Instant::now();
    let close = host.close().await;
    let close_ms = observe::ms(close_at);
    let repeated_at = Instant::now();
    let repeated = host.close().await;
    let repeated_close_ms = observe::ms(repeated_at);
    let signal = stop.check();
    stop.finish().await;
    let bytes = observe::database_bytes(&args.library_root);
    let logging = host.files().logging();
    let log_counts = logging.counts();
    let log_status = format!("{:?}", logging.observer().status());
    let errors: Vec<String> = [
        operation.as_ref().err().map(ToString::to_string),
        close.as_ref().err().map(ToString::to_string),
        repeated.as_ref().err().map(ToString::to_string),
        signal.err().map(|e| e.to_string()),
        bytes.as_ref().err().map(ToString::to_string),
    ]
    .into_iter()
    .flatten()
    .collect();
    let report = json!({
        "schema":1,"phase":label,"status":if errors.is_empty(){"complete"}else{"failed"},
        "pid":std::process::id(),"invocation":uuid::Uuid::now_v7().to_string(),"source":identity,
        "open_ms":open_ms,"operation_ms":operation_ms,"close_ms":close_ms,"repeated_close_ms":repeated_close_ms,
        "close_error":close.err().map(|e|e.to_string()),"repeated_close_error":repeated.err().map(|e|e.to_string()),
        "first_error":errors.first(),"errors_in_order":errors,"result":operation.ok(),
        "closed_database_bytes":bytes.ok(),"limits":{"staging_bytes":64u64*1024*1024*1024,"cache_docs":8,"cache_encoded_bytes":64u64*1024*1024,"candidate_docs":8,"candidate_encoded_bytes":64u64*1024*1024,"page":128,"mutations":1024},
        "logging_after_owned_close":{"status":log_status,"dropped":log_counts.dropped,"oversized":log_counts.oversized,"io_errors":log_counts.io_errors,"boundary":"These are logging attempt/loss counts, not business receipts or the mixed-load lifecycle workset."},
        "limitations":observe::limitations()
    });
    let written = disk::write_json(&args.evidence_root.join(format!("{label}.json")), &report);
    if let Some(error) = errors.first() {
        if let Err(write) = written {
            eprintln!("report write also failed: {write}");
        }
        return Err(error.clone().into());
    }
    written?;
    println!(
        "{}",
        json!({"phase":label,"status":"complete","report":args.evidence_root.join(format!("{label}.json"))})
    );
    Ok(())
}
