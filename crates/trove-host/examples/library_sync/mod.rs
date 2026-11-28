mod audit;
mod bodies;
mod commands;
mod evidence;
mod io;
mod network;
mod scenario;
#[cfg(test)]
mod tests;

use clap::{Parser, ValueEnum};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    path::{Path, PathBuf},
    process::ExitCode,
    sync::Arc,
    time::{Duration, Instant},
};
use trove_host::{Config, TroveHost};
use weft_core::{CancellationToken, client::Client, service::Owner};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

fn check(condition: bool, message: &str) -> Result<()> {
    if condition {
        Ok(())
    } else {
        Err(message.to_owned().into())
    }
}
fn ms(at: Instant) -> f64 {
    at.elapsed().as_secs_f64() * 1000.0
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, ValueEnum)]
#[serde(rename_all = "kebab-case")]
enum Role {
    Source,
    TargetInitial,
    TargetResume,
    TargetOfflineReopen,
    TargetFinalReopen,
}

impl Role {
    fn label(self) -> &'static str {
        match self {
            Self::Source => "source",
            Self::TargetInitial => "target-initial",
            Self::TargetResume => "target-resume",
            Self::TargetOfflineReopen => "target-offline-reopen",
            Self::TargetFinalReopen => "target-final-reopen",
        }
    }
}

#[derive(Parser)]
#[command(about = "Library scale 原百万库的生产 synchronization driver；仅由中央队列运行")]
struct Args {
    #[arg(long, value_enum)]
    role: Role,
    #[arg(long)]
    source_root: PathBuf,
    #[arg(long)]
    target_root: PathBuf,
    #[arg(long)]
    old_evidence_root: PathBuf,
    #[arg(long)]
    fixtures: PathBuf,
    #[arg(long)]
    evidence_root: PathBuf,
    #[arg(long)]
    token_file: PathBuf,
    #[arg(long)]
    run_id: String,
    /// Operator cancellation bound, explicitly supplied; not a performance threshold.
    #[arg(long)]
    max_wait_seconds: u64,
}

struct Stop {
    token: CancellationToken,
    task: Option<tokio::task::JoinHandle<()>>,
}
impl Stop {
    fn install() -> Result<Self> {
        let mut interrupt =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?;
        let mut terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        let token = CancellationToken::new();
        let cancelled = token.clone();
        let task = tokio::spawn(async move {
            tokio::select! { _ = interrupt.recv() => {}, _ = terminate.recv() => {} }
            cancelled.cancel();
        });
        Ok(Self {
            token,
            task: Some(task),
        })
    }
    fn check(&self) -> Result<()> {
        check(
            !self.token.is_cancelled(),
            "signal cancellation; partial evidence retained",
        )
    }
    async fn finish(mut self) {
        if let Some(task) = self.task.take() {
            task.abort();
            let _ = task.await;
        }
    }
    #[cfg(test)]
    fn quiet() -> Self {
        Self {
            token: CancellationToken::new(),
            task: None,
        }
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
        ("library_sync.rs", include_bytes!("../library_sync.rs")),
        ("mod.rs", include_bytes!("mod.rs")),
        ("io.rs", include_bytes!("io.rs")),
        ("evidence.rs", include_bytes!("evidence.rs")),
        ("audit.rs", include_bytes!("audit.rs")),
        ("bodies.rs", include_bytes!("bodies.rs")),
        ("network.rs", include_bytes!("network.rs")),
        ("scenario.rs", include_bytes!("scenario.rs")),
        ("commands.rs", include_bytes!("commands.rs")),
    ];
    let hashes: std::collections::BTreeMap<_, _> =
        files.iter().map(|(p, b)| (*p, io::sha256(b))).collect();
    Ok(json!({"driver_sources_sha256":hashes,
        "compiled_cargo_lock_sha256":io::sha256(include_bytes!("../../../../Cargo.lock")),
        "compiled_workspace_manifest_sha256":io::sha256(include_bytes!("../../../../Cargo.toml")),
        "compiled_host_manifest_sha256":io::sha256(include_bytes!("../../Cargo.toml")),
        "executable_sha256":io::file_hash(&std::env::current_exe()?)?,
        "boundary":"New execution identity; never copied from the metadata sample. Central must bind the resolved source closure and actual compiler artifact."}))
}

#[derive(Serialize, Deserialize)]
struct Binding {
    run_id: String,
    source_root: PathBuf,
    target_root: PathBuf,
    corpus_sha256: String,
    epoch: String,
    peer_id: u64,
    url: String,
}

struct Session {
    args: Args,
    owner: Arc<Owner>,
    client: Client,
    corpus: evidence::Corpus,
    token: String,
    url: String,
    service: Option<network::Service>,
    stage: &'static str,
    organization_started: Instant,
    body_started: Instant,
    full_checked: bool,
}

impl Session {
    fn expected(&self, offline: bool) -> Result<scenario::Snapshot> {
        io::read(
            &self.args.evidence_root.join(if offline {
                "offline.json"
            } else {
                "prepared.json"
            }),
            1024 * 1024,
        )
    }
    fn limit(&self) -> Duration {
        Duration::from_secs(self.args.max_wait_seconds)
    }
    fn path(&self, name: &str) -> PathBuf {
        self.args.evidence_root.join(name)
    }

    async fn setup(&mut self, stop: &Stop) -> Result<Value> {
        stop.check()?;
        if self.args.role == Role::Source {
            audit::original(&self.owner, &self.corpus).await?;
            io::write(&self.path("corpus.json"), &self.corpus)?;
            let service = network::Service::open(self.owner.clone(), &self.token, true).await?;
            self.url = service.url.clone();
            self.service = Some(service);
            io::write(
                &self.path("transport.json"),
                &json!({"url":self.url, "run_id":self.args.run_id}),
            )?;
            self.stage = "source-original";
        } else {
            let state = self.client.item_state(evidence::space()).await?;
            if self.args.role == Role::TargetInitial {
                check(
                    state.item_count == 0
                        && state.edge_count == 0
                        && state.pending == 0
                        && state.head == 0
                        && state.change_head == 0
                        && state.applied_version.is_empty(),
                    "initialized target was not empty",
                )?;
                io::write(
                    &self.path("target-binding.json"),
                    &Binding {
                        run_id: self.args.run_id.clone(),
                        source_root: self.args.source_root.clone(),
                        target_root: self.args.target_root.clone(),
                        corpus_sha256: io::file_hash(&self.path("corpus.json"))?,
                        epoch: state.epoch,
                        peer_id: state.peer_id,
                        url: self.url.clone(),
                    },
                )?;
                self.stage = "target-new";
            } else {
                let binding: Binding = io::read(&self.path("target-binding.json"), 16 * 1024)?;
                check(
                    binding.run_id == self.args.run_id
                        && binding.source_root == self.args.source_root
                        && binding.target_root == self.args.target_root
                        && binding.corpus_sha256 == io::file_hash(&self.path("corpus.json"))?
                        && binding.epoch == state.epoch
                        && binding.peer_id == state.peer_id
                        && binding.url == self.url,
                    "reopened target root/epoch/peer/transport binding",
                )?;
                if self.args.role == Role::TargetResume {
                    self.stage = "target-resuming";
                    check(
                        scenario::peer(&self.client, &self.args.run_id).await? != "Disabled",
                        "persisted enabled pairing did not restore",
                    )?;
                } else {
                    let final_reopen = self.args.role == Role::TargetFinalReopen;
                    let saved: scenario::Snapshot = io::read(
                        &self.path(if final_reopen {
                            "settled-target.json"
                        } else {
                            "disabled-target.json"
                        }),
                        1024 * 1024,
                    )?;
                    self.verify_target(&saved, final_reopen).await?;
                    let enabled = if final_reopen {
                        scenario::peer(&self.client, &self.args.run_id).await? != "Disabled"
                    } else {
                        scenario::persisted_pair(&self.owner, &self.url, &self.args.run_id)
                            .await?
                            .enabled
                    };
                    check(
                        enabled == final_reopen,
                        "persisted pairing enabled state changed on reopen",
                    )?;
                    self.stage = if final_reopen {
                        "target-final"
                    } else {
                        "target-disabled-reopened"
                    };
                }
            }
        }
        Ok(
            json!({"state":self.client.item_state(evidence::space()).await?,
            "role":self.args.role,"stage":self.stage,"url":self.url,
            "old_data_report_hashes":self.corpus.report_hashes}),
        )
    }

    async fn verify_target(&self, saved: &scenario::Snapshot, offline: bool) -> Result<()> {
        check(
            self.client.item_state(evidence::space()).await? == saved.state,
            "target local state/cursor changed while disabled or across final reopen",
        )?;
        check(
            audit::witnesses(&self.owner, &self.corpus).await? == saved.witnesses,
            "persisted target witnesses changed",
        )?;
        let expected = self.expected(offline)?;
        bodies::verify(&self.client, &self.corpus.recipes, &expected.bodies, true).await?;
        Ok(())
    }
}

pub async fn main() -> ExitCode {
    match run(Args::parse()).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("Library scale synchronization: {error}");
            ExitCode::FAILURE
        }
    }
}

async fn run(args: Args) -> Result<()> {
    audit::limits()?;
    check(
        uuid::Uuid::parse_str(&args.run_id)?
            .hyphenated()
            .to_string()
            == args.run_id
            && args.max_wait_seconds > 0,
        "run ID/wait limit",
    )?;
    for path in [
        &args.source_root,
        &args.target_root,
        &args.old_evidence_root,
        &args.fixtures,
        &args.evidence_root,
        &args.token_file,
    ] {
        io::slot(path)?;
    }
    for (a, b) in [
        (&args.source_root, &args.target_root),
        (&args.source_root, &args.evidence_root),
        (&args.target_root, &args.evidence_root),
        (&args.old_evidence_root, &args.evidence_root),
        (&args.fixtures, &args.evidence_root),
        (&args.fixtures, &args.target_root),
    ] {
        io::disjoint(a, b)?;
    }
    check(
        args.evidence_root.canonicalize()? == args.evidence_root,
        "new evidence canonical root",
    )?;
    if args.role == Role::TargetInitial {
        io::absent(&args.target_root)?;
    }
    let label = args.role.label();
    let _claim = io::fresh(&args.evidence_root.join(format!("{label}.claim")))?;
    let validation_at = Instant::now();
    let corpus = if args.role == Role::Source {
        evidence::load(&args)?
    } else {
        let corpus: evidence::Corpus =
            io::read(&args.evidence_root.join("corpus.json"), 2 * 1024 * 1024)?;
        check(
            corpus.run_id == args.run_id
                && corpus.source_root == args.source_root
                && corpus.target_root == args.target_root
                && corpus.fixtures == args.fixtures
                && corpus.old_evidence_root == args.old_evidence_root,
            "run/corpus binding",
        )?;
        corpus
    };
    let evidence_validation_ms = ms(validation_at);
    let identity = source()?;
    let token: String = io::read(&args.token_file, 1024)?;
    check(
        token.len() >= 32 && token.len() <= 128,
        "private token length",
    )?;
    let url = if args.role == Role::Source {
        String::new()
    } else {
        let value: Value = io::read(&args.evidence_root.join("transport.json"), 4096)?;
        check(value["run_id"] == args.run_id, "transport run binding")?;
        value["url"].as_str().ok_or("transport URL")?.into()
    };
    let stop = Stop::install()?;
    let opened_at = Instant::now();
    let root = if args.role == Role::Source {
        &args.source_root
    } else {
        &args.target_root
    };
    let opened = if args.role == Role::TargetInitial {
        TroveHost::initialize(config(root)).await
    } else {
        TroveHost::open(config(root)).await
    };
    let open_ms = ms(opened_at);
    let host = match opened {
        Ok(host) => host,
        Err(error) => {
            let written = io::write(
                &args.evidence_root.join(format!("{label}.json")),
                &json!({
                "schema":1,"role":args.role,"pid":std::process::id(),"status":"failed",
                "source":identity,"open_ms":open_ms,"first_error":error.to_string(),
                "cleanup":"startup cleanup owned by TroveHost"}),
            );
            stop.finish().await;
            if let Err(report_error) = written {
                return Err(format!("open: {error}; report write: {report_error}").into());
            }
            return Err(error.into());
        }
    };
    let owner = host.files().owner();
    let client = Client::direct(owner.clone());
    let mut session = Session {
        args,
        owner,
        client,
        corpus,
        token,
        url,
        service: None,
        stage: "starting",
        organization_started: opened_at,
        body_started: opened_at,
        full_checked: false,
    };
    let operation: Result<Value> = async {
        host.files().logging().install_global()?;
        let startup = session.setup(&stop).await?;
        io::write(
            &session.path(&format!("{label}.ready.json")),
            &json!({
            "schema":1,"role":session.args.role,"pid":std::process::id(),"source":identity,
            "open_ms":open_ms,"evidence_validation_ms":evidence_validation_ms,"startup":startup}),
        )?;
        commands::serve(&mut session, &stop).await
    }
    .await;
    let mut errors: Vec<String> = operation
        .as_ref()
        .err()
        .map(ToString::to_string)
        .into_iter()
        .collect();
    let close_at = Instant::now();
    session.client.close().await;
    // Both transport tasks are signalled together, then actually joined, before
    // closing their borrowed Owner. Target owns its restored pair via Host.close.
    let metrics = session.service.as_ref().map(|s| s.metrics.clone());
    if let Some(service) = session.service.take() {
        errors.extend(service.close().await);
    }
    if let Err(error) = host.close().await {
        errors.push(error.to_string());
    }
    let close_ms = ms(close_at);
    let repeated_at = Instant::now();
    if let Err(error) = host.close().await {
        errors.push(error.to_string());
    }
    let repeated_close_ms = ms(repeated_at);
    let active_watches = session
        .owner
        .stats
        .watches
        .load(std::sync::atomic::Ordering::Relaxed);
    if active_watches != 0 {
        errors.push("Owner watches remain after close".into());
    }
    if let Err(error) = stop.check() {
        errors.push(error.to_string());
    }
    stop.finish().await;
    let report = json!({"schema":1,"role":session.args.role,"pid":std::process::id(),
        "status":if errors.is_empty(){"complete"}else{"failed"},"source":identity,
        "old_data_report_hashes":session.corpus.report_hashes,"open_ms":open_ms,
        "evidence_validation_ms":evidence_validation_ms,"operation":operation.ok(),
        "close_ms":close_ms,"repeated_close_ms":repeated_close_ms,
        "first_error":errors.first(),"errors_in_order":errors,"active_watches_after_close":active_watches,
        "network_after_owned_join":metrics.map(|m|m.snapshot()),
        "boundary":"Library scale synchronization finite body/organization workset only. No NAS/ingest/CAS ingest, mixed load or full Library scale acceptance. External wait4 reports this process alone. No cloud product deadline or inferred p95."});
    if let Err(report_error) = io::write(&session.path(&format!("{label}.json")), &report) {
        return Err(format!(
            "ordered operation/cleanup errors: {errors:?}; report write: {report_error}"
        )
        .into());
    }
    check(
        errors.is_empty(),
        "driver operation or owned cleanup failed; see ordered report",
    )
}
