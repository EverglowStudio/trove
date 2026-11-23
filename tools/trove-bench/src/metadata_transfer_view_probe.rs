//! Explicit product reads over a completed raw-transfer replica. Original current-format
//! source/journal rows supply the oracle; its SQL10 library is never opened.
//! No importer engine, mutation, refresh, mount, or private-value logging is used.
#![forbid(unsafe_code)]

#[path = "metadata_import/frozen.rs"]
#[allow(dead_code)]
mod frozen;
#[path = "metadata_import/journal.rs"]
#[allow(dead_code)]
mod journal;
#[path = "metadata_view_probe/oracle.rs"]
mod oracle;
#[path = "metadata_view_probe/probe.rs"]
mod probe;
#[path = "metadata_import/progress.rs"]
#[allow(dead_code)]
mod progress;
#[path = "metadata_transfer_view_probe/published.rs"]
mod published;
#[path = "metadata_import/source.rs"]
#[allow(dead_code)]
mod source;
#[path = "metadata_transfer_view_probe/transfer.rs"]
mod transfer;

use clap::Parser;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs::{self, File},
    io::Write,
    path::{Path, PathBuf},
    process::ExitCode,
    sync::Arc,
};
use tokio_util::sync::CancellationToken;
use trove_core::library::views::{self, RetainedView, RetainedViewPlan, ViewPlan, Views};
use trove_core::library::{ItemSpaceState, Library};
use weft_core::{
    items::{ItemReadVersion, RetainedItemInput},
    service::Owner,
};
use weft_storage::sea_orm::{
    ConnectionTrait,
    sea_query::{Alias, Expr, ExprTrait, Query},
};

#[derive(Clone, Copy, Debug)]
pub(crate) struct Failure(pub &'static str);
pub(crate) type Result<T> = std::result::Result<T, Failure>;

fn digest(value: &impl Serialize) -> Result<String> {
    let bytes = serde_json::to_vec(value).map_err(|_| Failure("encoding"))?;
    Ok(source::hex(&Sha256::digest(bytes)))
}

#[derive(Parser)]
#[command(
    name = "metadata_transfer_view_probe",
    about = "用原始来源 oracle 核验完整同步副本的产品视图"
)]
struct Args {
    #[arg(
        long,
        help = "原始当前格式导入绝对目录；只读 marker/journal，不打开其库"
    )]
    import_root: PathBuf,
    #[arg(long, help = "同一冻结源 SQLite 的绝对路径")]
    source: PathBuf,
    #[arg(
        long,
        help = "主确认的成功、正常关闭 metadata_import 原生 JSON 回执绝对路径"
    )]
    import_report: PathBuf,
    #[arg(long, help = "成功原生导入回执的 SHA-256")]
    import_report_sha256: String,
    #[arg(long, help = "实际完整 raw transfer 且全部正常关闭的回执")]
    transfer_report: PathBuf,
    #[arg(long, help = "该实际 transfer 回执的 SHA-256")]
    transfer_sha256: String,
    #[arg(long, value_enum, help = "独立进程读点")]
    read_point: ReadPoint,
    #[arg(long, default_value_t = 1, help = "本 CP3 固定1，无正式性能采样")]
    samples: u32,
    #[arg(long, default_value_t = 0, help = "本 CP3 固定0")]
    warmup: u32,
}

#[derive(Clone, Copy, clap::ValueEnum)]
enum ReadPoint {
    Current,
    Retained,
}

struct Budget {
    deadline: tokio::time::Instant,
    cancelled: CancellationToken,
}

impl Budget {
    fn check(&self) -> Result<()> {
        if self.cancelled.is_cancelled() {
            return Err(Failure("cancelled"));
        }
        if tokio::time::Instant::now() >= self.deadline {
            return Err(Failure("operation_deadline"));
        }
        Ok(())
    }

    // Only read futures are cancellable. Acquisition/open and cleanup are
    // awaited to completion so an accepted token/Owner can never be lost.
    async fn read<T>(&self, work: impl std::future::Future<Output = Result<T>>) -> Result<T> {
        self.check()?;
        tokio::select! {
            _ = self.cancelled.cancelled() => Err(Failure("cancelled")),
            result = tokio::time::timeout_at(self.deadline, work) =>
                result.map_err(|_| Failure("operation_deadline"))?,
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Marker {
    format: String,
    source_id: String,
    workspace_id: String,
    schema_items: Option<u64>,
}

#[derive(Default)]
struct Resources {
    source: Option<source::Source>,
    journal: Option<journal::Journal>,
    owner: Option<Arc<Owner>>,
    lock: Option<File>,
    marker: Option<Vec<u8>>,
    initial: Option<ItemSpaceState>,
    workspace: Option<String>,
    journal_snapshot: Option<String>,
    journal_guard: Option<frozen::Frozen>,
    source_guard: Option<frozen::Frozen>,
    retained: Option<RetainedItemInput>,
}

fn outcome(result: Result<()>) -> Value {
    match result {
        Ok(()) => json!({"status":"passed"}),
        Err(error) => json!({"status":"failed", "error":error.0}),
    }
}

impl Resources {
    async fn close(&mut self) -> BTreeMap<&'static str, Value> {
        let mut close = BTreeMap::new();
        if let Some(owner) = self.owner.take() {
            // The Owner actor serializes this release behind any accepted
            // read, including a read whose awaiting future was cancelled.
            if let Some(input) = self.retained.take() {
                let result = owner
                    .storage(move |store| {
                        Box::pin(async move {
                            store.item_release_retained(&input).await.map_err(|_| {
                                weft_core::ConnectError::failed_precondition(
                                    "retained release failed",
                                )
                            })
                        })
                    })
                    .await
                    .map_err(|_| Failure("retained_release"));
                close.insert("retained", outcome(result));
            }
            let result = owner.close().await.map_err(|_| Failure("owner_close"));
            close.insert("owner", outcome(result));
            // Owner's completed signal is populated only after Store::close.
            // An error cannot isolate which shutdown component failed.
            close.insert(
                "store",
                if result.is_ok() {
                    json!({"status":"passed", "evidence":"Owner.close awaited Store.close"})
                } else {
                    json!({"status":"unknown", "reason":"owner_close_failed"})
                },
            );
        }
        if let Some(journal) = self.journal.take() {
            close.insert(
                "journal",
                outcome(
                    journal
                        .connection
                        .close()
                        .await
                        .map_err(|_| Failure("journal_close")),
                ),
            );
        }
        if let Some(mut source) = self.source.take() {
            if let Some(tx) = source.transaction.take() {
                close.insert(
                    "source_transaction",
                    outcome(tx.rollback().await.map_err(|_| Failure("source_rollback"))),
                );
            }
            close.insert(
                "source",
                outcome(
                    source
                        .connection
                        .close()
                        .await
                        .map_err(|_| Failure("source_close")),
                ),
            );
        }
        if let Some(guard) = self.journal_guard.take() {
            close.insert(
                "journal_unchanged",
                outcome(guard.check().map_err(|_| Failure("journal_changed"))),
            );
        }
        if let Some(guard) = self.source_guard.take() {
            close.insert("source_unchanged", outcome(guard.check()));
        }
        if let Some(lock) = self.lock.take() {
            close.insert(
                "lock",
                outcome(lock.unlock().map_err(|_| Failure("lock_close"))),
            );
        }
        close
    }

    async fn unchanged(&self, args: &Args, report: &mut Value) -> Result<()> {
        if let Some(before) = &self.marker {
            if &read_bounded(&args.import_root.join("metadata-import.json"), 4096)? != before {
                return Err(Failure("marker_changed"));
            }
        }
        transfer::pinned(&args.import_report, &args.import_report_sha256)?;
        transfer::pinned(&args.transfer_report, &args.transfer_sha256)?;
        if let Some(source) = &self.source {
            source.evidence()?;
        }
        if let Some(guard) = &self.journal_guard {
            guard.check().map_err(|_| Failure("journal_changed"))?;
        }
        if let (Some(journal), Some(before)) = (&self.journal, &self.journal_snapshot) {
            if &journal_stamp(journal).await? != before {
                return Err(Failure("journal_changed"));
            }
        }
        if let (Some(owner), Some(workspace), Some(before)) =
            (&self.owner, &self.workspace, &self.initial)
        {
            let after = Library::local(owner.clone(), workspace.clone())
                .state()
                .await
                .map_err(|_| Failure("final_state"))?;
            report["state_after"] = json!(after);
            report["same_state"] = json!(&after == before);
            if &after != before {
                return Err(Failure("input_version_changed"));
            }
        }
        Ok(())
    }
}

fn regular(path: &Path) -> Result<()> {
    if !path.is_absolute() {
        return Err(Failure("absolute_path_required"));
    }
    let meta = fs::symlink_metadata(path).map_err(|_| Failure("input_missing"))?;
    if !meta.is_file() || meta.file_type().is_symlink() {
        return Err(Failure("input_not_regular"));
    }
    Ok(())
}

fn read_bounded(path: &Path, max: u64) -> Result<Vec<u8>> {
    regular(path)?;
    if fs::metadata(path)
        .map_err(|_| Failure("input_metadata"))?
        .len()
        > max
    {
        return Err(Failure("input_capacity"));
    }
    let bytes = fs::read(path).map_err(|_| Failure("input_read"))?;
    if bytes.len() as u64 > max {
        return Err(Failure("input_capacity"));
    }
    Ok(bytes)
}

fn completed(report: &Value, marker: &Marker) -> Result<()> {
    if report["schema_version"] != 1
        || report["suite"] != "metadata_import"
        || report["phase"] != "import"
        || report["status"] != "passed"
        || report["operation"]["ok"] != true
        || report["result"]["source_id"] != marker.source_id
        || report["result"]["workspace_id"] != marker.workspace_id
        || report["result"]["audit"]["schema_items"].as_u64() != marker.schema_items
        || report["result"]["coverage"] != "full"
        || !report["result"]["limit"].is_null()
    {
        return Err(Failure("import_report_not_completed"));
    }
    for name in [
        "store_open_attempted",
        "store_opened",
        "store_closed",
        "source_opened",
        "source_closed",
        "source_transaction_closed",
        "journal_opened",
        "journal_closed",
        "lock_released",
    ] {
        if report["resources"][name] != true {
            return Err(Failure("import_report_not_closed"));
        }
    }
    for name in ["owner", "journal", "source_transaction", "source", "lock"] {
        if report["cleanup"][name]["ok"] != true {
            return Err(Failure("import_report_cleanup"));
        }
    }
    Ok(())
}

async fn journal_stamp(journal: &journal::Journal) -> Result<String> {
    let query = Query::select()
        .columns([
            Alias::new("scope_id"),
            Alias::new("phase"),
            Alias::new("source_table"),
            Alias::new("payload"),
        ])
        .from(Alias::new("import_progress"))
        .order_by(
            Alias::new("scope_id"),
            weft_storage::sea_orm::sea_query::Order::Asc,
        )
        .order_by(
            Alias::new("phase"),
            weft_storage::sea_orm::sea_query::Order::Asc,
        )
        .order_by(
            Alias::new("source_table"),
            weft_storage::sea_orm::sea_query::Order::Asc,
        )
        .limit(4097)
        .to_owned();
    let rows = journal
        .connection
        .query_all(&query)
        .await
        .map_err(|_| Failure("journal_read"))?;
    if rows.len() > 4096 {
        return Err(Failure("journal_capacity"));
    }
    let rows = rows
        .iter()
        .map(|row| {
            Ok((
                row.try_get::<String>("", "scope_id")
                    .map_err(|_| Failure("journal_read"))?,
                row.try_get::<i64>("", "phase")
                    .map_err(|_| Failure("journal_read"))?,
                row.try_get::<String>("", "source_table")
                    .map_err(|_| Failure("journal_read"))?,
                row.try_get::<String>("", "payload")
                    .map_err(|_| Failure("journal_read"))?,
            ))
        })
        .collect::<Result<Vec<_>>>()?;
    digest(&(rows, journal.counts().await?))
}

async fn execute(
    args: &Args,
    resources: &mut Resources,
    report: &mut Value,
    budget: &Budget,
) -> Result<()> {
    if (args.samples, args.warmup) != (1, 0) {
        return Err(Failure("sampling_contract"));
    }
    budget.check()?;
    let binding = transfer::admit(args)?;
    let expected = ItemReadVersion::from(&binding.state);
    // This value is the frozen transfer receipt, never a target DB observation.
    resources.initial = Some(binding.state.clone());
    resources.workspace = Some(binding.state.key.workspace_id.clone());
    report["input"] = binding.summary;
    let root =
        fs::symlink_metadata(&args.import_root).map_err(|_| Failure("import_root_missing"))?;
    if !args.import_root.is_absolute() || !root.is_dir() || root.file_type().is_symlink() {
        return Err(Failure("import_root_path"));
    }
    let marker_bytes = read_bounded(&args.import_root.join("metadata-import.json"), 4096)?;
    let marker: Marker = serde_json::from_slice(&marker_bytes).map_err(|_| Failure("marker"))?;
    if marker.format != progress::FORMAT
        || marker.schema_items.is_none()
        || marker.source_id != marker.workspace_id
        || marker.workspace_id != binding.state.key.workspace_id
    {
        return Err(Failure("marker_identity"));
    }
    let imported = transfer::pinned(&args.import_report, &args.import_report_sha256)?;
    completed(&imported, &marker)?;
    for name in ["import.lock", "import.sqlite"] {
        regular(&args.import_root.join(name))?;
    }
    let lock =
        File::open(args.import_root.join("import.lock")).map_err(|_| Failure("import_lock"))?;
    lock.try_lock().map_err(|_| Failure("import_busy"))?;
    resources.lock = Some(lock);
    resources.marker = Some(marker_bytes);
    regular(&args.source)?;
    resources.source_guard = Some(frozen::Frozen::open(&args.source)?);
    resources.source = Some(source::Source::open(&args.source).await?);
    let source = resources.source.as_mut().ok_or(Failure("source_open"))?;
    budget.read(source.inspect(&args.source)).await?;
    let evidence = source.evidence()?;
    if source.source_id != marker.source_id || imported["result"]["source_evidence"] != evidence {
        return Err(Failure("source_import_binding"));
    }
    let mut journal_guard = frozen::Frozen::open(&args.import_root.join("import.sqlite"))?;
    let journal_evidence = journal_guard.evidence()?;
    resources.journal_guard = Some(journal_guard);
    budget.check()?;
    resources.journal = Some(journal::Journal::new(
        source::connect(&args.import_root.join("import.sqlite"), true).await?,
    ));
    let journal = resources.journal.as_ref().ok_or(Failure("journal_open"))?;
    if budget.read(journal.next_pending()).await?.is_some() {
        return Err(Failure("source_pending_import"));
    }
    let scope = progress::Scope {
        source_id: marker.source_id.clone(),
        source_evidence: evidence.clone(),
        space: binding.state.key.clone(),
        mapping_version: progress::MAPPING_VERSION,
        limit: None,
    };
    let identity = Query::select()
        .column(Alias::new("identity"))
        .from(Alias::new("import_identity"))
        .and_where(Expr::col(Alias::new("singleton")).eq(1))
        .to_owned();
    let actual: String = budget
        .read(async {
            journal
                .connection
                .query_one(&identity)
                .await
                .map_err(|_| Failure("journal_identity"))?
                .ok_or(Failure("journal_identity"))?
                .try_get("", "identity")
                .map_err(|_| Failure("journal_identity"))
        })
        .await?;
    if actual != scope.identity()? {
        return Err(Failure("source_journal_binding"));
    }
    let watermarks = budget.read(journal.scope_progress(&scope, false)).await?;
    if watermarks.len() != source::TABLES.len() * 2 || watermarks.values().any(|p| !p.done) {
        return Err(Failure("source_partial_import"));
    }
    for p in watermarks.values() {
        if p.seen != *source.counts.get(&p.table).ok_or(Failure("source_count"))? {
            return Err(Failure("source_scope_count"));
        }
    }
    resources.journal_snapshot = Some(budget.read(journal_stamp(journal)).await?);
    let (entities, edges) = budget.read(journal.counts()).await?;
    if binding.state.item_count != entities + marker.schema_items.unwrap_or(0)
        || binding.state.edge_count != edges
        || imported["result"]["audit"]["items"].as_u64() != Some(binding.state.item_count)
        || imported["result"]["audit"]["edges"].as_u64() != Some(binding.state.edge_count)
    {
        return Err(Failure("transfer_import_audit_binding"));
    }
    report["input"]["source_evidence"] = json!(evidence);
    report["input"]["journal_evidence"] = json!(journal_evidence);
    report["input"]["scope_sha256"] = json!(scope.id()?);
    report["input"]["marker_sha256"] = json!(source::hex(&Sha256::digest(
        resources.marker.as_ref().ok_or(Failure("marker"))?
    )));
    // Derive both independent oracles before opening the target Library.
    let oracle = budget.read(oracle::load_raw(source, journal)).await?;
    if oracle
        .counts
        .get("excluded_unmapped_sources")
        .copied()
        .unwrap_or(0)
        != 0
    {
        return Err(Failure("full_import_missing_source_mapping"));
    }
    let published_oracle = budget.read(published::load(source, journal)).await?;
    report["oracle_counts"] = json!(oracle.counts);
    budget.check()?;
    let owner = Owner::open_existing(&source::sqlite_url(&binding.database, "rw")?)
        .await
        .map_err(|_| Failure("owner_open"))?;
    resources.owner = Some(owner.clone());
    budget.check()?;
    let library = Library::local(owner.clone(), marker.workspace_id);
    let actual = budget
        .read(async { library.state().await.map_err(|_| Failure("initial_state")) })
        .await?;
    report["state_before"] = json!(actual);
    if actual != binding.state {
        return Err(Failure("transfer_target_state_mismatch"));
    }
    let registry = views::presets::registry().map_err(|_| Failure("view_registry"))?;
    let provider_specs = probe::provider_specs(&oracle);
    let native_definition = views::presets::native_with_providers(&provider_specs);
    let native_plan = ViewPlan::new(native_definition.clone(), &registry, &binding.state)
        .map_err(|_| Failure("native_plan"))?;
    let published_definition = views::saved::published_works::definition(views::ViewRef {
        id: "trove:cp3-published-works".into(),
        version: 1,
    });
    let published_plan = ViewPlan::new(published_definition.clone(), &registry, &binding.state)
        .map_err(|_| Failure("published_plan"))?;
    report["plans"] = json!({"native_sha256":probe::canonical_digest(&native_plan)?,
        "published_sha256":probe::canonical_digest(&published_plan)?, "saved_view_write":"not_executed"});
    report["view_lifetime"] = json!({"reader":"opened", "generation":"transfer_receipt"});
    match args.read_point {
        ReadPoint::Current => {
            report["readpoint"] =
                json!({"kind":"current", "retained_pin":"not_acquired", "version":expected});
            let native = library
                .views_with_providers(&provider_specs)
                .map_err(|_| Failure("views"))?;
            let source_read = probe::SourceRead::Current(weft_core::client::Client::direct(owner));
            budget
                .read(probe::run_with(
                    &native,
                    &source_read,
                    &expected,
                    &oracle,
                    args.samples,
                    args.warmup,
                    report,
                ))
                .await?;
            let published = Views::new(&library, registry, vec![published_definition])
                .map_err(|_| Failure("published_views"))?;
            budget
                .read(published::run(
                    &published,
                    &published_plan,
                    &published_oracle,
                    report,
                ))
                .await?;
        }
        ReadPoint::Retained => {
            budget.check()?;
            let space = binding.state.key.clone();
            // Do not cancel this accepted write before its token is recorded.
            let input = owner
                .storage(move |store| {
                    Box::pin(async move {
                        store
                            .item_retain_current(&space, "metadata-transfer-view-probe")
                            .await
                            .map_err(|_| {
                                weft_core::ConnectError::failed_precondition(
                                    "retained acquire failed",
                                )
                            })
                    })
                })
                .await
                .map_err(|_| Failure("retained_acquire"))?;
            resources.retained = Some(input.clone());
            report["readpoint"] = json!({"kind":"retained", "retained_pin":"acquired", "input":input,
                "matches_transfer":input.version == expected && input.space == binding.state.key});
            if input.version != expected || input.space != binding.state.key {
                return Err(Failure("retained_input_mismatch"));
            }
            budget.check()?;
            let native = RetainedView::new(
                owner.clone(),
                RetainedViewPlan::new(native_plan, input.clone())
                    .map_err(|_| Failure("retained_native_plan"))?,
            )
            .map_err(|_| Failure("retained_native"))?;
            let source_read = probe::SourceRead::Retained {
                owner: owner.clone(),
                input: input.clone(),
            };
            budget
                .read(probe::run_with(
                    &native.views().map_err(|_| Failure("retained_views"))?,
                    &source_read,
                    &expected,
                    &oracle,
                    args.samples,
                    args.warmup,
                    report,
                ))
                .await?;
            let published = RetainedView::new(
                owner,
                RetainedViewPlan::new(published_plan.clone(), input)
                    .map_err(|_| Failure("retained_published_plan"))?,
            )
            .map_err(|_| Failure("retained_published"))?;
            budget
                .read(published::run(
                    &published
                        .views()
                        .map_err(|_| Failure("retained_published_views"))?,
                    &published_plan,
                    &published_oracle,
                    report,
                ))
                .await?;
        }
    }
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    let args = match Args::try_parse() {
        Ok(args) => args,
        Err(error) => {
            if matches!(
                error.kind(),
                clap::error::ErrorKind::DisplayHelp | clap::error::ErrorKind::DisplayVersion
            ) {
                eprint!("{error}");
                return ExitCode::SUCCESS;
            }
            eprintln!("metadata transfer view probe: invalid arguments; use --help");
            return ExitCode::from(2);
        }
    };
    let cancelled = CancellationToken::new();
    let signal = cancelled.clone();
    let listener = tokio::spawn(async move {
        let mut terminate =
            match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
                Ok(terminate) => terminate,
                Err(_) => {
                    signal.cancel();
                    return;
                }
            };
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {},
            _ = terminate.recv() => {},
        }
        signal.cancel();
    });
    let budget = Budget {
        deadline: tokio::time::Instant::now() + std::time::Duration::from_secs(1800),
        cancelled,
    };
    let mut resources = Resources::default();
    let mut report = json!({"schema_version":1, "suite":"metadata_transfer_view_probe", "samples":args.samples,
        "warmup":args.warmup, "operation_budget_seconds":1800, "outer_supervisor_budget_seconds":7200,
        "timing_boundary":"native public calls only; published correctness untimed", "formal_performance":"not_executed", "cases":[],
        "published":{"status":"not_started"}, "historical_full_N1":"unchanged_failed", "saved_view_write":"not_executed"});
    let operation = execute(&args, &mut resources, &mut report, &budget).await;
    report["view_lifetime"]["reader"] = json!("dropped_when_execute_returned");
    // Stability and cleanup have their own results. Neither failure discards the
    // operation failure, and all accepted reads drain before token release.
    let unchanged = resources.unchanged(&args, &mut report).await;
    let close = resources.close().await;
    listener.abort();
    let _ = listener.await;
    let ok =
        operation.is_ok() && unchanged.is_ok() && close.values().all(|v| v["status"] == "passed");
    report["operation"] = outcome(operation);
    report["unchanged"] = outcome(unchanged);
    if report["readpoint"]["kind"] == "retained" {
        report["readpoint"]["retained_release"] = close
            .get("retained")
            .cloned()
            .unwrap_or_else(|| json!({"status":"not_acquired"}));
    }
    report["cleanup"] = json!(close);
    report["status"] = json!(if ok { "passed" } else { "failed" });
    let mut stdout = std::io::stdout().lock();
    if serde_json::to_writer(&mut stdout, &report).is_err()
        || writeln!(stdout).is_err()
        || stdout.flush().is_err()
    {
        eprintln!("metadata transfer view probe: receipt output failed");
        return ExitCode::FAILURE;
    }
    if ok {
        ExitCode::SUCCESS
    } else {
        eprintln!(
            "metadata transfer view probe: operation, stability or close failed; see receipt"
        );
        ExitCode::FAILURE
    }
}
