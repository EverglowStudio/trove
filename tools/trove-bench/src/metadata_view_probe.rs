//! Read-only interaction evidence for an explicitly completed current-format metadata import.
//! No importer engine, mutation, refresh, mount, or private-value logging is used.
#![forbid(unsafe_code)]

#[path = "metadata_import/frozen.rs"]
#[allow(dead_code)]
mod frozen;
#[path = "metadata_import/historical.rs"]
#[allow(dead_code)]
mod historical;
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
#[path = "metadata_import/source.rs"]
#[allow(dead_code)]
mod source;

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
use trove_core::library::{ItemSpaceState, Library};
use weft_core::{items::ItemReadVersion, service::Owner};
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
    name = "metadata_view_probe",
    about = "只读核验已完成导入的新格式库的真实视图交互"
)]
struct Args {
    #[arg(long, help = "已正常关闭的当前格式目标绝对目录")]
    data_root: PathBuf,
    #[arg(long, help = "同一冻结源 SQLite 的绝对路径")]
    source: PathBuf,
    #[arg(
        long,
        help = "主确认的成功、正常关闭 metadata_import 原生 JSON 回执绝对路径"
    )]
    import_report: PathBuf,
    #[arg(long, default_value_t = 100, help = "正式100；单次验证1（无分位数）")]
    samples: u32,
    #[arg(long, default_value_t = 5, help = "正式5；单次验证0")]
    warmup: u32,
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

    async fn unchanged(&self, args: &Args) -> Result<()> {
        if let Some(before) = &self.marker
            && &read_bounded(&args.data_root.join("metadata-import.json"), 4096)? != before
        {
            return Err(Failure("marker_changed"));
        }
        if let Some(source) = &self.source {
            source.evidence()?;
        }
        if let Some(guard) = &self.journal_guard {
            guard.check().map_err(|_| Failure("journal_changed"))?;
        }
        if let (Some(journal), Some(before)) = (&self.journal, &self.journal_snapshot)
            && &journal_stamp(journal).await? != before
        {
            return Err(Failure("journal_changed"));
        }
        if let (Some(owner), Some(workspace), Some(before)) =
            (&self.owner, &self.workspace, &self.initial)
        {
            let after = Library::local(owner.clone(), workspace.clone())
                .state()
                .await
                .map_err(|_| Failure("final_state"))?;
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
        || !matches!(
            report["result"]["coverage"].as_str(),
            Some("full" | "limited")
        )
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

async fn execute(args: &Args, resources: &mut Resources, report: &mut Value) -> Result<()> {
    if !matches!((args.samples, args.warmup), (100, 5) | (1, 0)) {
        return Err(Failure("sampling_contract"));
    }
    let root = fs::symlink_metadata(&args.data_root).map_err(|_| Failure("target_missing"))?;
    if !args.data_root.is_absolute() || !root.is_dir() || root.file_type().is_symlink() {
        return Err(Failure("target_path"));
    }
    let marker_bytes = read_bounded(&args.data_root.join("metadata-import.json"), 4096)?;
    let marker: Marker = serde_json::from_slice(&marker_bytes).map_err(|_| Failure("marker"))?;
    if marker.format != progress::FORMAT
        || marker.schema_items.is_none()
        || marker.source_id != marker.workspace_id
    {
        return Err(Failure("marker_identity"));
    }
    let import_bytes = read_bounded(&args.import_report, 4 * 1024 * 1024)?;
    let imported: Value =
        serde_json::from_slice(&import_bytes).map_err(|_| Failure("import_report"))?;
    completed(&imported, &marker)?;
    for name in ["import.lock", "import.sqlite", "library.sqlite"] {
        regular(&args.data_root.join(name))?;
    }
    let lock =
        File::open(args.data_root.join("import.lock")).map_err(|_| Failure("target_lock"))?;
    lock.try_lock().map_err(|_| Failure("target_busy"))?;
    resources.lock = Some(lock);
    resources.marker = Some(marker_bytes);
    regular(&args.source)?;
    resources.source_guard = Some(frozen::Frozen::open(&args.source)?);
    resources.source = Some(source::Source::open(&args.source).await?);
    let source = resources.source.as_mut().ok_or(Failure("source_open"))?;
    source.inspect(&args.source).await?;
    let evidence = source.evidence()?;
    if source.source_id != marker.source_id || imported["result"]["source_evidence"] != evidence {
        return Err(Failure("source_import_binding"));
    }
    let mut journal_guard = frozen::Frozen::open(&args.data_root.join("import.sqlite"))?;
    let journal_evidence = journal_guard.evidence()?;
    resources.journal_guard = Some(journal_guard);
    resources.journal = Some(journal::Journal::new(
        source::connect(&args.data_root.join("import.sqlite"), true).await?,
    ));
    let journal = resources.journal.as_ref().ok_or(Failure("journal_open"))?;
    if journal.next_pending().await?.is_some() {
        return Err(Failure("target_pending_import"));
    }
    let scope = progress::Scope {
        source_id: marker.source_id.clone(),
        source_evidence: evidence.clone(),
        space: trove_core::library::ItemSpaceKey {
            app_id: "trove".into(),
            workspace_id: marker.workspace_id.clone(),
        },
        mapping_version: progress::MAPPING_VERSION,
        limit: imported["result"]["limit"].as_u64(),
    };
    let identity = Query::select()
        .column(Alias::new("identity"))
        .from(Alias::new("import_identity"))
        .and_where(Expr::col(Alias::new("singleton")).eq(1))
        .to_owned();
    let actual: String = journal
        .connection
        .query_one(&identity)
        .await
        .map_err(|_| Failure("journal_identity"))?
        .ok_or(Failure("journal_identity"))?
        .try_get("", "identity")
        .map_err(|_| Failure("journal_identity"))?;
    if actual != scope.identity()? {
        return Err(Failure("target_source_binding"));
    }
    // Read-only scope verification. No missing watermark is initialized.
    let watermarks = journal.scope_progress(&scope, false).await?;
    if watermarks.len() != source::TABLES.len() * 2 || watermarks.values().any(|p| !p.done) {
        return Err(Failure("target_partial_import"));
    }
    for p in watermarks.values() {
        let total = *source.counts.get(&p.table).ok_or(Failure("source_count"))?;
        if p.seen
            != scope
                .limit
                .map_or(total, |limit| std::cmp::min(limit, total))
        {
            return Err(Failure("target_scope_count"));
        }
    }
    resources.journal_snapshot = Some(journal_stamp(journal).await?);
    // Public State performs idle recovery under the lifecycle no-op write fence.
    // Use the existing-database mode it requires; no mutation API is called, and
    // the import binding, final state and source/journal checks remain mandatory.
    let owner = Owner::open_existing(&source::sqlite_url(
        &args.data_root.join("library.sqlite"),
        "rw",
    )?)
    .await
    .map_err(|_| Failure("owner_open"))?;
    resources.owner = Some(owner.clone());
    resources.workspace = Some(marker.workspace_id.clone());
    let library = Library::local(owner, marker.workspace_id);
    let initial = library
        .state()
        .await
        .map_err(|_| Failure("initial_state"))?;
    let (entities, edges) = journal.counts().await?;
    if initial.pending != 0
        || initial.item_count != entities + marker.schema_items.unwrap_or(0)
        || initial.edge_count != edges
        || imported["result"]["audit"]["items"].as_u64() != Some(initial.item_count)
        || imported["result"]["audit"]["edges"].as_u64() != Some(initial.edge_count)
    {
        return Err(Failure("target_import_audit_binding"));
    }
    let expected = ItemReadVersion::from(&initial);
    resources.initial = Some(initial);
    report["input"] = json!({"import_report_sha256":source::hex(&Sha256::digest(&import_bytes)),
        "marker_sha256":source::hex(&Sha256::digest(resources.marker.as_ref().ok_or(Failure("marker"))?)),
        "source_evidence":evidence, "journal_evidence":journal_evidence, "scope_sha256":scope.id()?, "expected":expected,
        "target_binding":"source identity/evidence + completed journal scope + exact item/edge audit",
        "coverage":imported["result"]["coverage"]});
    let oracle = oracle::load(source, journal, Some(&library)).await?;
    if scope.limit.is_none()
        && oracle
            .counts
            .get("excluded_unmapped_sources")
            .copied()
            .unwrap_or(0)
            != 0
    {
        return Err(Failure("full_import_missing_source_mapping"));
    }
    report["oracle_counts"] = json!(oracle.counts);
    let specs = probe::provider_specs(&oracle);
    let views = library
        .views_with_providers(&specs)
        .map_err(|_| Failure("views"))?;
    report["view_lifetime"] = json!({"reader":"opened", "generation":"expected_current_version"});
    report["readpoint"] = json!({"kind":"current", "version":expected});
    let client = weft_core::client::Client::direct(
        resources
            .owner
            .as_ref()
            .ok_or(Failure("owner_open"))?
            .clone(),
    );
    let result = probe::run_with(
        &views,
        &client,
        &expected,
        &oracle,
        args.samples,
        args.warmup,
        report,
    )
    .await;
    report["view_lifetime"] =
        json!({"reader":"dropped_at_run_return","generation":"expected_current_version"});
    result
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
            eprintln!("metadata view probe: invalid arguments; use --help");
            return ExitCode::from(2);
        }
    };
    let mut resources = Resources::default();
    let mut report = json!({"schema_version":1, "suite":"metadata_view_probe", "samples":args.samples, "warmup":args.warmup,
        "cache_boundary":"opened connection; no OS cache cold claim", "timing_boundary":"public call only",
        "readpoint":{"kind":"current", "version":null}, "views_complete_explain":"unknown", "actual_scan_counts":"unknown", "peak_rss":"unknown", "storage_bytes":"unknown", "cases":[]});
    let operation = tokio::select! {
        result = execute(&args, &mut resources, &mut report) => result,
        _ = tokio::signal::ctrl_c() => Err(Failure("cancelled")),
    };
    if report["view_lifetime"]["reader"] == "opened" {
        report["view_lifetime"]["reader"] = json!("dropped_when_probe_future_ended");
    }
    let unchanged = resources.unchanged(&args).await;
    let close = resources.close().await;
    let ok =
        operation.is_ok() && unchanged.is_ok() && close.values().all(|v| v["status"] == "passed");
    report["operation"] = outcome(operation);
    report["unchanged"] = outcome(unchanged);
    report["cleanup"] = json!(close);
    report["status"] = json!(if ok { "passed" } else { "failed" });
    let mut stdout = std::io::stdout().lock();
    if serde_json::to_writer(&mut stdout, &report).is_err()
        || writeln!(stdout).is_err()
        || stdout.flush().is_err()
    {
        eprintln!("metadata view probe: receipt output failed");
        return ExitCode::FAILURE;
    }
    if ok {
        ExitCode::SUCCESS
    } else {
        eprintln!("metadata view probe: operation, stability or close failed; see receipt");
        ExitCode::FAILURE
    }
}
