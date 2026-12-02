//! Import file-store metadata and optionally verify adopted bytes for journaled Files.
//!
//! CLI: inspect|import|audit|reopen --source PATH [--data-root PATH]
//!      [--page-size 64] [--batch-size 1024] [--limit N]. Limit applies independently to each source table.
//! Stdout is one redacted JSON receipt; help and generic diagnostics use stderr.
//! Candidate PostgreSQL imports require an explicit private descriptor and source-bound journal.
//! Only mark-ready opens the supplied CAS and records local availability.
#![forbid(unsafe_code)]

#[path = "metadata_import/apply_timing.rs"]
mod apply_timing;
#[path = "metadata_import/candidate.rs"]
mod candidate;
#[path = "metadata_import/engine.rs"]
mod engine;
#[path = "metadata_import/frozen.rs"]
mod frozen;
#[path = "metadata_import/historical.rs"]
mod historical;
#[path = "metadata_import/journal.rs"]
mod journal;
#[path = "metadata_import/mapping.rs"]
mod mapping;
#[path = "metadata_import/progress.rs"]
mod progress;
#[path = "metadata_import/ready.rs"]
mod ready;
#[path = "metadata_import/source.rs"]
mod source;
#[path = "metadata_import/source_records.rs"]
mod source_records;

use clap::{Parser, Subcommand};
use progress::FORMAT;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::{self, File, OpenOptions},
    io::Write,
    os::unix::fs::{DirBuilderExt, OpenOptionsExt},
    path::{Path, PathBuf},
    process::ExitCode,
    sync::Arc,
    time::Instant,
};
use trove_core::library::{ItemMutationResult, Library};
use weft_core::{items::schema::SchemaSet, service::Owner};

#[derive(Clone, Copy, Debug)]
struct Failure(&'static str);
type Result<T> = std::result::Result<T, Failure>;

fn digest(value: &impl Serialize) -> Result<String> {
    struct Sha256Writer(Sha256);
    impl Write for Sha256Writer {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.update(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut writer = std::io::BufWriter::new(Sha256Writer(Sha256::new()));
    serde_json::to_writer(&mut writer, value).map_err(|_| Failure("encoding"))?;
    let inner = writer.into_inner().map_err(|_| Failure("encoding"))?;
    Ok(source::hex(&inner.0.finalize()))
}

#[derive(Parser)]
#[command(
    name = "metadata_import",
    about = "检查、导入和核验 file-store 内容元数据"
)]
struct Args {
    #[command(subcommand)]
    command: Command,
    #[arg(long, global = true, help = "只读源 SQLite；不读取文件正文或 CAS")]
    source: Option<PathBuf>,
    #[arg(long, global = true, help = "本导入器专用的新目录；inspect 不需要")]
    data_root: Option<PathBuf>,
    #[arg(
        long,
        global = true,
        value_name = "FILE",
        help = "私有 PG 候选清单，含专用 URL 文件路径、已有 workspace 和冻结来源的原件对照"
    )]
    candidate_postgres: Option<PathBuf>,
    #[arg(long, global = true, default_value_t = 64, value_parser = clap::value_parser!(u32).range(1..=128), help = "每页记录数，范围 1..128")]
    page_size: u32,
    #[arg(long, global = true, default_value_t = 1024, value_parser = parse_batch_size, help = "每命令 mutation 目标数：1..1024，默认1024；仍受完整命令字节上限约束")]
    batch_size: usize,
    #[arg(long, global = true, value_parser = clap::value_parser!(u64).range(1..), help = "每张表的稳定键前 N 行；仅用于有限范围验证")]
    limit: Option<u64>,
    #[arg(long, global = true, help = "启用固定类别apply计时；计时包含采集开销")]
    apply_timing: bool,
}

#[derive(Subcommand, Serialize)]
#[serde(rename_all = "snake_case")]
enum Command {
    #[command(about = "一致只读事务内检查 schema 和计数")]
    Inspect,
    #[command(about = "创建独立库，或继续本导入器已有的导入")]
    Import,
    #[command(about = "严格打开已有库，核对计数和双向关系抽样")]
    Audit,
    #[command(about = "在新进程严格重开已有库，执行同一核验")]
    Reopen,
    #[command(about = "按 cas_adopt 的 JSONL 回执校验已有 CAS 字节，并标记原 journal 指定的 File")]
    MarkReady(#[serde(skip)] ready::Options),
}

#[derive(Default, Serialize)]
struct TableReport {
    source_total: u64,
    selected: u64,
    rows_resumed: u64,
    entities_resumed: u64,
    edges_resumed: u64,
    entities_created: u64,
    entities_reused: u64,
    edges_created: u64,
    edges_reused: u64,
    skipped_endpoints: u64,
    /// Assertion rows without the exact source-owned path proof; not File liveness.
    source_path_unproven: u64,
    entities_sampled: u64,
    edges_sampled: u64,
}

#[derive(Serialize)]
struct Outcome {
    ok: bool,
    error: Option<&'static str>,
}

impl Outcome {
    fn from_result(result: Result<()>) -> Self {
        match result {
            Ok(()) => Self {
                ok: true,
                error: None,
            },
            Err(error) => Self {
                ok: false,
                error: Some(error.0),
            },
        }
    }
}

#[derive(Serialize)]
struct Audit {
    items: u64,
    edges: u64,
    schema_items: u64,
    ready_files: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    ready_files_before: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    candidate_baseline: Option<candidate::Baseline>,
    #[serde(skip_serializing_if = "Option::is_none")]
    bound_items: Option<u64>,
}

#[derive(Serialize)]
struct Report {
    #[serde(skip_serializing_if = "Option::is_none")]
    ready: Option<ready::Summary>,
    source_id: Option<String>,
    source_evidence: Option<String>,
    workspace_id: Option<String>,
    page_size: u32,
    batch_size: usize,
    limit: Option<u64>,
    coverage: &'static str,
    #[serde(skip)]
    operation: Outcome,
    #[serde(skip)]
    close: BTreeMap<&'static str, Outcome>,
    tables: BTreeMap<String, TableReport>,
    metrics: engine::Metrics,
    audit: Option<Audit>,
    schema: Option<BTreeMap<String, Vec<source::Column>>>,
}

#[derive(Serialize)]
struct ResourceReport {
    store_open_attempted: bool,
    store_opened: Option<bool>,
    store_closed: bool,
    source_opened: bool,
    source_closed: bool,
    source_transaction_closed: bool,
    journal_opened: bool,
    journal_closed: bool,
    lock_released: bool,
}

#[derive(Serialize)]
struct Receipt<'a> {
    schema_version: u32,
    suite: &'static str,
    phase: &'a Command,
    status: &'static str,
    resources: ResourceReport,
    operation: &'a Outcome,
    cleanup: &'a BTreeMap<&'static str, Outcome>,
    result: &'a Report,
    apply_timing: serde_json::Value,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Marker {
    format: String,
    source_id: String,
    workspace_id: String,
    schema_items: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    candidate: Option<candidate::Target>,
}

const MARKER: &str = "metadata-import.json";

fn parse_batch_size(value: &str) -> std::result::Result<usize, String> {
    value
        .parse::<usize>()
        .ok()
        .filter(|size| (1..=1024).contains(size))
        .ok_or_else(|| "batch size must be in 1..=1024".into())
}

#[derive(Default)]
struct Resources {
    source: Option<source::Source>,
    journal: Option<journal::Journal>,
    owner: Option<Arc<Owner>>,
    lock: Option<File>,
    store_open_attempted: bool,
}

impl Resources {
    async fn close(&mut self, report: &mut Report) {
        let cleanup_start = Instant::now();
        if let Some(owner) = self.owner.take() {
            let owner_start = Instant::now();
            let closed = owner.close().await;
            report.metrics.owner_close_seconds = owner_start.elapsed().as_secs_f64();
            report.close.insert(
                "owner",
                Outcome::from_result(closed.map_err(|_| Failure("owner_close"))),
            );
        }
        if let Some(journal) = self.journal.take() {
            report.close.insert(
                "journal",
                Outcome::from_result(
                    journal
                        .connection
                        .close()
                        .await
                        .map_err(|_| Failure("journal_close")),
                ),
            );
        }
        if let Some(mut source) = self.source.take() {
            if let Some(transaction) = source.transaction.take() {
                report.close.insert(
                    "source_transaction",
                    Outcome::from_result(
                        transaction
                            .rollback()
                            .await
                            .map_err(|_| Failure("source_rollback")),
                    ),
                );
            }
            report.close.insert(
                "source",
                Outcome::from_result(
                    source
                        .connection
                        .close()
                        .await
                        .map_err(|_| Failure("source_close")),
                ),
            );
        }
        if let Some(lock) = self.lock.take() {
            report.close.insert(
                "lock",
                Outcome::from_result(lock.unlock().map_err(|_| Failure("lock_close"))),
            );
        }
        report.metrics.cleanup_seconds = cleanup_start.elapsed().as_secs_f64();
    }
}

fn regular(path: &Path) -> Result<()> {
    let metadata = fs::symlink_metadata(path).map_err(|_| Failure("path"))?;
    if !metadata.is_file() || metadata.file_type().is_symlink() {
        return Err(Failure("path"));
    }
    Ok(())
}

fn create_file(path: &Path) -> Result<File> {
    OpenOptions::new()
        .write(true)
        .read(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .map_err(|_| Failure("destination_create"))
}

fn write_marker(root: &Path, marker: &Marker, initial: bool) -> Result<()> {
    let path = root.join(if initial {
        MARKER
    } else {
        "metadata-import.next.json"
    });
    let mut file = if initial {
        create_file(&path)?
    } else {
        match fs::symlink_metadata(&path) {
            Ok(_) => regular(&path)?,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(_) => return Err(Failure("destination_marker")),
        }
        OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(&path)
            .map_err(|_| Failure("destination_marker"))?
    };
    serde_json::to_writer(&mut file, marker).map_err(|_| Failure("destination_marker"))?;
    file.sync_all().map_err(|_| Failure("destination_marker"))?;
    if !initial {
        fs::rename(path, root.join(MARKER)).map_err(|_| Failure("destination_marker"))?;
    }
    File::open(root)
        .and_then(|file| file.sync_all())
        .map_err(|_| Failure("destination_marker"))
}

fn destination(
    args: &Args,
    resources: &mut Resources,
    source_id: &str,
    source_check: Result<()>,
    candidate: Option<&candidate::Candidate>,
) -> Result<(PathBuf, Marker, bool)> {
    let input = args
        .data_root
        .as_ref()
        .ok_or(Failure("data_root_required"))?;
    if !input.is_absolute() {
        return Err(Failure("path"));
    }
    let parent = input
        .parent()
        .ok_or(Failure("path"))?
        .canonicalize()
        .map_err(|_| Failure("path"))?;
    let root = parent.join(input.file_name().ok_or(Failure("path"))?);
    let existing = match fs::symlink_metadata(&root) {
        Ok(metadata) => {
            if !metadata.is_dir() || metadata.file_type().is_symlink() {
                return Err(Failure("destination_not_owned"));
            }
            // Check ownership before touching a lock, SQLite file or any mounted library.
            regular(&root.join(MARKER)).map_err(|_| Failure("destination_not_owned"))?;
            let marker = read_marker(&root, args, candidate)?;
            for name in ["import.sqlite", "import.lock"] {
                regular(&root.join(name))?;
            }
            if candidate.is_none() {
                regular(&root.join("library.sqlite"))?;
            }
            Some(marker)
        }
        Err(error)
            if error.kind() == std::io::ErrorKind::NotFound
                && matches!(args.command, Command::Import) =>
        {
            source_check?;
            fs::DirBuilder::new()
                .mode(0o700)
                .create(&root)
                .map_err(|_| Failure("destination_create"))?;
            None
        }
        _ => return Err(Failure("destination_missing")),
    };
    let lock = if existing.is_some() {
        OpenOptions::new()
            .read(true)
            .write(true)
            .open(root.join("import.lock"))
            .map_err(|_| Failure("destination_lock"))?
    } else {
        create_file(&root.join("import.lock"))?
    };
    lock.try_lock().map_err(|_| Failure("destination_busy"))?;
    resources.lock = Some(lock);
    if existing.is_some() {
        // A previous holder may have completed initialization before we acquired the lock.
        let marker = read_marker(&root, args, candidate)?;
        return Ok((root, marker, false));
    }
    if candidate.is_none() {
        create_file(&root.join("library.sqlite"))?;
    }
    create_file(&root.join("import.sqlite"))?;
    let marker = Marker {
        format: FORMAT.into(),
        source_id: source_id.into(),
        workspace_id: candidate
            .map_or(source_id, |pg| &pg.config.workspace_id)
            .into(),
        schema_items: None,
        candidate: candidate.map(candidate::Candidate::target),
    };
    write_marker(&root, &marker, true)?;
    Ok((root, marker, true))
}

fn read_marker(
    root: &Path,
    args: &Args,
    candidate: Option<&candidate::Candidate>,
) -> Result<Marker> {
    let bytes = fs::read(root.join(MARKER)).map_err(|_| Failure("destination_marker"))?;
    let marker: Marker =
        serde_json::from_slice(&bytes).map_err(|_| Failure("destination_marker"))?;
    if marker.format != FORMAT {
        return Err(Failure("destination_format"));
    }
    match (marker.candidate.as_ref(), candidate) {
        (None, None) if marker.workspace_id == marker.source_id => {}
        (Some(target), Some(pg))
            if target.binding_digest == pg.binding_digest
                && marker.workspace_id == pg.config.workspace_id
                && marker.source_id == pg.config.source_id
                && marker.schema_items.is_some() == target.baseline.is_some() => {}
        _ => return Err(Failure("destination_identity")),
    }
    if marker.schema_items.is_none() && !matches!(args.command, Command::Import) {
        return Err(Failure("destination_incomplete"));
    }
    Ok(marker)
}

async fn directory_schema_receipt(library: &Library) -> Result<ItemMutationResult> {
    let failure = Failure("directory_initialize");
    let command = SchemaSet::directories()
        .command(library.space())
        .map_err(|_| failure)?;
    // Catalog initialization commits this command separately. Its replay returns
    // the original Item IDs without applying the schema again.
    let receipt = library
        .apply(
            command.command_id,
            command.expected_version,
            command.mutations,
        )
        .await
        .map_err(|_| failure)?;
    if !receipt.receipt.duplicate {
        return Err(failure);
    }
    Ok(receipt)
}

fn confirm_schema_items(
    item_ids: &mut BTreeSet<String>,
    result: &ItemMutationResult,
    failure: Failure,
) -> Result<()> {
    if !result.receipt.durable
        || !result.receipt.applied
        || result.created_items.is_empty()
        || !result.created_edges.is_empty()
    {
        return Err(failure);
    }
    item_ids.extend(result.created_items.values().cloned());
    Ok(())
}

/// Catalog may install declarations in multiple commands. Read the actual schema
/// Items, including commands whose created UUIDs are not in its final receipt.
async fn schema_item_ids(library: &Library) -> Result<BTreeSet<String>> {
    use weft_core::items::{
        ItemFilter, ItemPredicate, ItemQuery, ItemQueryScope, PROPERTY_SCHEMA_TYPE,
        RELATION_SCHEMA_TYPE, TYPE_SCHEMA_TYPE,
    };
    let query = ItemQuery {
        scope: ItemQueryScope::All,
        order: vec![],
        predicate: ItemPredicate::Or {
            predicates: [TYPE_SCHEMA_TYPE, PROPERTY_SCHEMA_TYPE, RELATION_SCHEMA_TYPE]
                .into_iter()
                .map(|ty| {
                    ItemFilter {
                        types: vec![ty.into()],
                        properties: vec![],
                    }
                    .into()
                })
                .collect(),
        },
    };
    let mut ids = BTreeSet::new();
    let mut after = String::new();
    loop {
        let page = library
            .query(query.clone(), after.clone(), 128)
            .await
            .map_err(|_| Failure("schema_audit"))?;
        ids.extend(page.entries.into_iter().map(|entry| entry.item.id));
        if !page.has_more {
            return Ok(ids);
        }
        if page.through == after {
            return Err(Failure("schema_audit"));
        }
        after = page.through;
    }
}

async fn initialize_schema(library: &Library) -> Result<u64> {
    let mut item_ids = BTreeSet::new();
    let catalog_failure = Failure("catalog_initialize");
    let catalog = library
        .catalog()
        .initialize()
        .await
        .map_err(|_| catalog_failure)?;
    confirm_schema_items(&mut item_ids, &catalog, catalog_failure)?;
    let directory = directory_schema_receipt(library).await?;
    confirm_schema_items(&mut item_ids, &directory, Failure("directory_initialize"))?;
    #[cfg(test)]
    engine::tests::initialization_tests::checkpoint(
        engine::tests::initialization_tests::Checkpoint::CatalogInitialized,
    )?;
    let assertion = source_records::initialize(library).await?;
    confirm_schema_items(&mut item_ids, &assertion, Failure("assertion_initialize"))?;
    #[cfg(test)]
    engine::tests::initialization_tests::checkpoint(
        engine::tests::initialization_tests::Checkpoint::SchemaInitialized,
    )?;
    let installed = schema_item_ids(library).await?;
    if !item_ids.is_subset(&installed) {
        return Err(Failure("schema_audit"));
    }
    Ok(installed.len() as u64)
}

async fn execute(
    args: &Args,
    resources: &mut Resources,
    report: &mut Report,
    cancel: &tokio_util::sync::CancellationToken,
) -> Result<()> {
    let started = Instant::now();
    let result = execute_operation(args, resources, report, cancel).await;
    report.metrics.operation_seconds = started.elapsed().as_secs_f64();
    result
}

async fn execute_operation(
    args: &Args,
    resources: &mut Resources,
    report: &mut Report,
    cancel: &tokio_util::sync::CancellationToken,
) -> Result<()> {
    let source_input = args.source.as_ref().ok_or(Failure("source_required"))?;
    if !source_input.is_absolute() {
        return Err(Failure("path"));
    }
    regular(source_input)?;
    let source_path = source_input.canonicalize().map_err(|_| Failure("path"))?;
    resources.source = Some(source::Source::open(&source_path).await?);
    #[cfg(test)]
    engine::tests::frozen_open_tests::after_source_open(&source_path);
    let source = resources.source.as_mut().ok_or(Failure("source_open"))?;
    // Existing destinations replay their original pending payloads even when the
    // newly supplied source fails inspection. A new destination still requires it.
    let source_check = source.inspect(&source_path).await;
    let source_id = source.source_id.clone();
    report.source_id = Some(source_id.clone());
    report.source_evidence = source.evidence().ok();
    report.workspace_id = Some(source_id.clone());
    report.tables = source
        .counts
        .iter()
        .map(|(name, count)| {
            (
                name.clone(),
                TableReport {
                    source_total: *count,
                    ..Default::default()
                },
            )
        })
        .collect();
    if matches!(args.command, Command::Inspect) {
        if args.candidate_postgres.is_some() {
            return Err(Failure("inspect_source_only"));
        }
        source_check?;
        report.schema = Some(std::mem::take(&mut source.schema));
        return Ok(());
    }
    if cancel.is_cancelled() {
        return Err(Failure("cancelled"));
    }
    let candidate = args
        .candidate_postgres
        .as_deref()
        .map(candidate::Candidate::read)
        .transpose()?;
    if matches!(args.command, Command::MarkReady(_)) && candidate.is_none() {
        return Err(Failure("candidate_required"));
    }
    if let Some(pg) = &candidate {
        source_check?;
        pg.check_source(source)?;
    }
    let (root, mut marker, _created) = destination(
        args,
        resources,
        &source_id,
        source_check,
        candidate.as_ref(),
    )?;
    report.workspace_id = Some(marker.workspace_id.clone());
    #[cfg(test)]
    if _created {
        engine::tests::initialization_tests::checkpoint(
            engine::tests::initialization_tests::Checkpoint::DestinationCreated,
        )?;
    }
    let write = matches!(args.command, Command::Import);
    let schema_complete = marker.schema_items;
    if schema_complete.is_none() {
        source_check?;
        if marker.source_id != source_id {
            return Err(Failure("source_changed"));
        }
    }
    resources.journal = Some(journal::Journal::new(
        source::connect(&root.join("import.sqlite"), !write).await?,
    ));
    let journal = resources.journal.as_ref().ok_or(Failure("journal_open"))?;
    if schema_complete.is_none() {
        journal.initialize().await?;
    }
    let url = match &candidate {
        Some(pg) => candidate::database_url(&pg.config.database_url_file)?,
        None => source::sqlite_url(&root.join("library.sqlite"), "rw")?,
    };
    resources.store_open_attempted = true;
    resources.owner = Some(
        if candidate.is_some() || schema_complete.is_some() {
            Owner::open_existing(&url).await
        } else {
            Owner::open(&url).await
        }
        .map_err(|_| Failure("owner_open"))?,
    );
    let owner = resources.owner.as_ref().ok_or(Failure("owner_open"))?;
    let library = Library::local(owner.clone(), marker.workspace_id.clone());
    let engine = engine::Engine {
        candidate: candidate.as_ref(),
        source: resources.source.as_ref().ok_or(Failure("source_open"))?,
        journal,
        library: &library,
        page_size: args.page_size,
        batch_target: args.batch_size,
        limit: args.limit,
        write,
        cancel,
    };
    if let Some(pg) = &candidate {
        let state = pg.existing_state(owner, &library).await?;
        let target = marker
            .candidate
            .as_mut()
            .ok_or(Failure("destination_identity"))?;
        if state.pending != 0
            || target
                .epoch
                .as_ref()
                .is_some_and(|epoch| epoch != &state.epoch)
        {
            return Err(Failure("candidate_workspace"));
        }
        let intent = pg.journal_intent(&state, target)?;
        let claimed = owner
            .item_replay_intent(intent.clone())
            .await
            .map_err(|_| Failure("candidate_journal_conflict"))?
            .is_some();
        if !claimed && schema_complete.is_some() {
            return Err(Failure("candidate_journal_conflict"));
        }
        if let Command::MarkReady(options) = &args.command {
            if target.epoch.as_ref() != Some(&state.epoch) || state.key != library.space() {
                return Err(Failure("candidate_workspace"));
            }
            journal.require_identity(&engine.scope()?).await?;
            return ready::run(
                options,
                &engine,
                owner,
                report.ready.get_or_insert_with(Default::default),
            )
            .await;
        }
        pg.verify(
            &library,
            resources.source.as_ref().ok_or(Failure("source_open"))?,
            schema_complete.is_none(),
            owner,
        )
        .await?;
        if target.epoch.is_none() {
            target.epoch = Some(state.epoch.clone());
            write_marker(&root, &marker, false)?;
        }
        if !claimed {
            candidate::Candidate::claim(owner, &state, intent).await?;
        }
        pg.frontier.replace(Some(state.applied_version));
    } else {
        owner
            .storage(|store| {
                Box::pin(async move {
                    store
                        .set_sqlite_cache_kib(131_072)
                        .await
                        .map_err(|_| weft_core::ConnectError::internal("sqlite cache"))
                })
            })
            .await
            .map_err(|_| Failure("owner_open"))?;
    }
    // A separate byte-adoption pass can legitimately verify Files between runs.
    let ready_before = if candidate.is_some() {
        Some(ready_files(owner, library.space()).await?)
    } else {
        None
    };
    let mut schema_items = if let Some(schema_items) = schema_complete {
        schema_items
    } else {
        let schema_items = initialize_schema(&library).await?;
        if let (Some(pg), Some(target)) = (&candidate, &mut marker.candidate) {
            let state = library.state().await.map_err(|_| Failure("state_audit"))?;
            target.baseline = Some(candidate::Baseline {
                items: state.item_count,
                edges: state.edge_count,
                ready_files: ready_before.ok_or(Failure("availability_audit"))?,
            });
            pg.frontier.replace(Some(state.applied_version));
        }
        marker.schema_items = Some(schema_items);
        write_marker(&root, &marker, false)?;
        schema_items
    };
    engine.recover(&mut report.metrics.recovery).await?;
    source_check?;
    if write && schema_complete.is_some() {
        // A partial import may predate the two alias properties. Finish any
        // original pending command before changing its workspace frontier.
        let error = Failure("historical_alias_schema");
        let receipt = library
            .saved_views()
            .initialize_historical_flat_aliases()
            .await
            .map_err(|_| error)?;
        let mut aliases = BTreeSet::new();
        confirm_schema_items(&mut aliases, &receipt, error)?;
        let installed = schema_item_ids(&library).await?;
        let added = (installed.len() as u64)
            .checked_sub(schema_items)
            .ok_or(error)?;
        if !aliases.is_subset(&installed) || (added != 0 && added != aliases.len() as u64) {
            return Err(error);
        }
        if added != 0 {
            schema_items += added;
            marker.schema_items = Some(schema_items);
            if let (Some(pg), Some(target)) = (&candidate, &mut marker.candidate) {
                let baseline = target
                    .baseline
                    .as_mut()
                    .ok_or(Failure("candidate_journal_conflict"))?;
                baseline.items += added;
                let state = library.state().await.map_err(|_| Failure("state_audit"))?;
                pg.frontier.replace(Some(state.applied_version));
            }
            write_marker(&root, &marker, false)?;
        }
    }
    engine
        .run_recovered(&mut report.tables, &mut report.metrics)
        .await?;
    let state = library.state().await.map_err(|_| Failure("state_audit"))?;
    let (entities, edges) = journal.counts().await?;
    let baseline = marker.candidate.as_ref().and_then(|target| target.baseline);
    let bound_items = if let Some(pg) = &candidate {
        let mut recorded = 0;
        for group in pg.keys().chunks(256) {
            recorded += journal.get_many(group).await?.len() as u64;
        }
        Some(recorded)
    } else {
        None
    };
    report.audit = Some(Audit {
        items: state.item_count,
        edges: state.edge_count,
        schema_items,
        ready_files: None,
        ready_files_before: ready_before,
        candidate_baseline: baseline,
        bound_items,
    });
    let baseline = baseline.unwrap_or(candidate::Baseline {
        items: schema_items,
        edges: 0,
        ready_files: 0,
    });
    if state.pending != 0
        || baseline.items + entities != state.item_count + bound_items.unwrap_or(0)
        || state.edge_count != baseline.edges + edges
    {
        return Err(Failure("count_audit"));
    }
    if args.limit.is_none() {
        let selected_entities: u64 = report
            .tables
            .values()
            .map(|table| table.entities_created + table.entities_reused + table.entities_resumed)
            .sum();
        let selected_edges: u64 = report
            .tables
            .values()
            .map(|table| table.edges_created + table.edges_reused + table.edges_resumed)
            .sum();
        if selected_entities != entities || selected_edges != edges {
            return Err(Failure("source_changed"));
        }
    }
    let ready_files = ready_files(owner, library.space()).await?;
    if let Some(audit) = &mut report.audit {
        audit.ready_files = Some(ready_files);
    }
    if ready_files != ready_before.unwrap_or(0) {
        return Err(Failure("unexpected_ready_files"));
    }
    let issues = library
        .schema_issues(String::new(), 1)
        .await
        .map_err(|_| Failure("schema_audit"))?;
    if !issues.entries.is_empty() || issues.has_more {
        return Err(Failure("schema_audit"));
    }
    Ok(())
}

async fn ready_files(owner: &Owner, space: trove_core::library::ItemSpaceKey) -> Result<u64> {
    owner
        .storage(move |store| {
            Box::pin(async move {
                let mut after = String::new();
                let mut ready = 0_u64;
                loop {
                    let page = store
                        .item_local_files(&space, &after, 128)
                        .await
                        .map_err(|_| {
                            weft_core::ConnectError::internal("availability audit failed")
                        })?;
                    ready += page
                        .entries
                        .iter()
                        .filter(|entry| entry.status == weft_storage::items::LocalFileStatus::Ready)
                        .count() as u64;
                    if !page.has_more {
                        break;
                    }
                    if page.through == after {
                        return Err(weft_core::ConnectError::internal(
                            "availability cursor did not advance",
                        ));
                    }
                    after = page.through;
                }
                Ok(ready)
            })
        })
        .await
        .map_err(|_| Failure("availability_audit"))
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
            eprintln!("metadata import: invalid arguments; use --help");
            return ExitCode::from(2);
        }
    };
    if args.source.is_none()
        || (!matches!(args.command, Command::Inspect) && args.data_root.is_none())
    {
        eprintln!("metadata import: required option missing; use --help");
        return ExitCode::from(2);
    }
    let timing = args.apply_timing.then(apply_timing::Collector::default);
    if let Some(collector) = &timing
        && tracing::subscriber::set_global_default(collector.subscriber()).is_err()
    {
        eprintln!("metadata import: timing subscriber setup failed");
        return ExitCode::FAILURE;
    }
    let mut report = Report {
        ready: None,
        source_id: None,
        source_evidence: None,
        workspace_id: None,
        page_size: args.page_size,
        batch_size: args.batch_size,
        limit: args.limit,
        coverage: if args.limit.is_some() {
            "limited"
        } else {
            "full"
        },
        operation: Outcome {
            ok: false,
            error: Some("not_started"),
        },
        close: BTreeMap::new(),
        tables: BTreeMap::new(),
        metrics: engine::Metrics::default(),
        audit: None,
        schema: None,
    };
    let cancel = tokio_util::sync::CancellationToken::new();
    let cancelled = cancel.clone();
    let signal = match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
        Ok(mut terminate) => Some(tokio::spawn(async move {
            tokio::select! { _ = tokio::signal::ctrl_c() => {}, _ = terminate.recv() => {} }
            cancelled.cancel();
        })),
        Err(_) => None,
    };
    let mut resources = Resources::default();
    let operation = if signal.is_some() {
        execute(&args, &mut resources, &mut report, &cancel).await
    } else {
        Err(Failure("signal_setup"))
    };
    report.operation = Outcome::from_result(operation);
    let store_opened = if resources.owner.is_some() {
        Some(true)
    } else if resources.store_open_attempted {
        None
    } else {
        Some(false)
    };
    let mut resource_report = ResourceReport {
        store_open_attempted: resources.store_open_attempted,
        store_opened,
        store_closed: !resources.store_open_attempted,
        source_opened: resources.source.is_some(),
        source_closed: false,
        source_transaction_closed: false,
        journal_opened: resources.journal.is_some(),
        journal_closed: false,
        lock_released: false,
    };
    resources.close(&mut report).await;
    if let Some(signal) = signal {
        signal.abort();
        let _ = signal.await;
    }
    let ok = report.operation.ok && report.close.values().all(|close| close.ok);
    if !ok {
        eprintln!("metadata import: operation or close failed; see structured receipt");
    }
    let closed = |name| report.close.get(name).is_none_or(|outcome| outcome.ok);
    if store_opened == Some(true) {
        resource_report.store_closed = closed("owner");
    }
    resource_report.source_closed = closed("source");
    resource_report.source_transaction_closed = closed("source_transaction");
    resource_report.journal_closed = closed("journal");
    resource_report.lock_released = closed("lock");
    let receipt = Receipt {
        schema_version: 1,
        suite: "metadata_import",
        phase: &args.command,
        status: if ok { "passed" } else { "failed" },
        resources: resource_report,
        operation: &report.operation,
        cleanup: &report.close,
        result: &report,
        apply_timing: apply_timing::report(timing.as_ref()),
    };
    let mut stdout = std::io::stdout().lock();
    if serde_json::to_writer(&mut stdout, &receipt).is_err()
        || writeln!(stdout).is_err()
        || stdout.flush().is_err()
    {
        eprintln!("metadata import: receipt output failed");
        return ExitCode::FAILURE;
    }
    if ok {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}
