//! Offline Stash metadata import and same-instance product query measurements.
#![cfg(unix)]
#![forbid(unsafe_code)]

#[path = "stash_import/bytes.rs"]
mod bytes;
#[path = "stash_import/explain.rs"]
mod explain;
#[path = "stash_import/gallery.rs"]
mod gallery;
#[path = "stash_import/metadata.rs"]
mod metadata;
#[path = "stash_import/query.rs"]
mod query;
#[path = "stash_import/source.rs"]
mod source;
#[path = "stash_import/source_tree.rs"]
mod source_tree;
#[path = "stash_import/target.rs"]
mod target;
#[cfg(test)]
#[path = "stash_import/tests.rs"]
mod tests;
#[path = "stash_import/views.rs"]
mod views;

use clap::{Parser, Subcommand};
use serde::Serialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap, io::Write, path::PathBuf, process::ExitCode, sync::Arc, time::Instant,
};
use trove_core::library::Library;
use trove_host::TroveHost;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Failure(pub &'static str);
pub type Result<T> = std::result::Result<T, Failure>;

#[derive(Parser)]
#[command(
    about = "只读导入离线 Stash schema45 快照，审计并测量正式 Rust 查询",
    disable_version_flag = true
)]
struct Args {
    #[command(subcommand)]
    command: Command,
    #[arg(
        long,
        global = true,
        help = "离线 SQLite 快照的绝对路径；拒绝 WAL/SHM/journal"
    )]
    source: Option<PathBuf>,
    #[arg(
        long,
        global = true,
        help = "隔离 Trove host 数据根；import 首次创建，其他命令严格重开"
    )]
    data_root: Option<PathBuf>,
}

#[derive(Subcommand)]
enum Command {
    #[command(about = "检查 schema、源快照摘要及导入范围计数")]
    Inspect,
    #[command(about = "导入全部视频及非视频非空评分；重复执行复用稳定命令")]
    Import,
    #[command(about = "在现有本机副本的指定 workspace 中导入快照")]
    ImportInto {
        #[arg(long, help = "已同步的 Trove ItemSpace workspace_id")]
        workspace_id: String,
        #[arg(long, help = "接收导入的副本 Owner 节点标识")]
        owner_id: String,
        #[arg(long, help = "当前宿主使用的独立 CAS 目录")]
        cas_root: Option<PathBuf>,
    },
    #[command(about = "显式接管已闭态 SQL13 裸库，初始化产品表并严格重开")]
    Adopt {
        #[arg(long, help = "原库已有的 Trove ItemSpace workspace_id")]
        workspace_id: String,
        #[arg(long, help = "明确绑定的现有 CAS 绝对目录")]
        cas_root: PathBuf,
    },
    #[command(about = "核对全部已导入元数据、评分和文件来源")]
    Audit,
    #[command(about = "补全图库空白标题、索引视图原文件名并审计；保留非空标题，不导入字节")]
    RepairTitles,
    #[command(about = "完整审计、正常关闭、严格重开后再次审计")]
    Reopen,
    #[command(about = "显式映射源文件，经正式 Management/provider 导入 CAS 并读回核验")]
    Bytes(bytes::Options),
    #[command(about = "显式选择图库；原ZIP与实际解压图片经真实provider导入CAS")]
    GalleryBytes(gallery::Options),
    #[command(about = "为已完成的视频导入补录原始树；不读取或传输文件字节")]
    SourceTree(bytes::ExistingOptions),
    #[command(about = "保存本快照有评分作品视图与挂载 root；不启动挂载")]
    SavedView(views::Options),
    #[command(about = "保存真实首屏与 count 执行计划到新建私有 JSON；不运行采样")]
    Explain {
        #[arg(
            long,
            default_value_t = 26_819_649,
            help = "与 benchmark 一致的随机种子"
        )]
        seed: u64,
        #[arg(long, default_value_t = 40, value_parser = clap::value_parser!(u32).range(1..=128), help = "与 benchmark 一致的每页条数")]
        page_size: u32,
        #[arg(long, help = "新建计划 JSON 的绝对路径；权限0600，拒绝覆盖")]
        output: PathBuf,
    },
    #[command(about = "测量同实例 Library 页面、评分 hydration、精确 count；不含 HTTP")]
    Benchmark {
        #[arg(long, default_value_t = 26_819_649, help = "固定随机种子")]
        seed: u64,
        #[arg(long, default_value_t = 40, value_parser = clap::value_parser!(u32).range(1..=128), help = "每页条数")]
        page_size: u32,
        #[arg(long, default_value_t = 100, value_parser = clap::value_parser!(u32).range(1..=1000), help = "正式样本数；少于100不报告P95")]
        samples: u32,
        #[arg(long, default_value_t = 5, value_parser = clap::value_parser!(u32).range(0..=100), help = "独立预热次数")]
        warmup: u32,
        #[arg(long, help = "可选的外部预期视频成员数；不符则失败")]
        expect_video_members: Option<u64>,
    },
}

impl Command {
    fn label(&self) -> &'static str {
        match self {
            Self::Inspect => "inspect",
            Self::Import => "import",
            Self::ImportInto { .. } => "import_into",
            Self::Adopt { .. } => "adopt",
            Self::Audit => "audit",
            Self::RepairTitles => "repair-titles",
            Self::Reopen => "reopen",
            Self::Bytes(_) => "bytes",
            Self::GalleryBytes(_) => "gallery-bytes",
            Self::SourceTree(_) => "source-tree",
            Self::SavedView(_) => "saved-view",
            Self::Explain { .. } => "explain",
            Self::Benchmark { .. } => "benchmark",
        }
    }
}

#[derive(Serialize)]
struct Outcome {
    ok: bool,
    error: Option<&'static str>,
}
impl Outcome {
    fn from_result<T>(result: &Result<T>) -> Self {
        Self {
            ok: result.is_ok(),
            error: result.as_ref().err().map(|e| e.0),
        }
    }
}

#[derive(Default)]
struct Resources {
    source: Option<source::Source>,
    host: Option<Arc<TroveHost>>,
    operation_failure: Option<Failure>,
}

impl Resources {
    async fn close(&mut self) -> BTreeMap<&'static str, Outcome> {
        let mut outcomes = BTreeMap::new();
        if let Some(host) = self.host.take() {
            let result = host.close().await.map_err(|_| Failure("host_close"));
            outcomes.insert("host", Outcome::from_result(&result));
        }
        if let Some(source) = self.source.take() {
            for (name, result) in source.close().await {
                outcomes.insert(name, Outcome::from_result(&result));
            }
        }
        outcomes
    }
}

fn digest(value: &impl Serialize) -> Result<String> {
    let bytes = serde_json::to_vec(value).map_err(|_| Failure("encode"))?;
    Ok(hex(&Sha256::digest(bytes)))
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn elapsed_ns(start: Instant) -> u64 {
    u64::try_from(start.elapsed().as_nanos()).unwrap_or(u64::MAX)
}

async fn execute(args: &Args, resources: &mut Resources) -> Result<Value> {
    resources.source =
        Some(source::Source::open(args.source.as_ref().ok_or(Failure("source_required"))?).await?);
    let source = resources.source.as_mut().ok_or(Failure("source_open"))?;
    let stats = source.inspect().await?;
    if matches!(args.command, Command::Inspect) {
        return Ok(json!({"snapshot_sha256": source.snapshot(), "schema":45, "source":stats}));
    }
    let root = args
        .data_root
        .as_ref()
        .ok_or(Failure("data_root_required"))?;
    if let Command::Adopt {
        workspace_id,
        cas_root,
    } = &args.command
    {
        let (host, marker) = target::adopt(root, source, workspace_id, cas_root).await?;
        resources.host = Some(host.clone());
        let library = Library::local(host.files().owner(), &marker.workspace);
        let state = library.state().await.map_err(|_| Failure("adopt_state"))?;
        return Ok(json!({"snapshot_sha256":source.snapshot(), "source":stats,
            "adopted":true, "strictly_reopened":true, "items":state.item_count,
            "edges":state.edge_count, "workspace_binding_sha256":digest(&marker.workspace)?}));
    }
    let (host, marker) = match &args.command {
        Command::ImportInto {
            workspace_id,
            owner_id,
            cas_root,
        } => {
            target::bind_replica(root, source, workspace_id, owner_id, cas_root.as_deref()).await?
        }
        _ => metadata::open_target(root, source, matches!(args.command, Command::Import)).await?,
    };
    resources.host = Some(host.clone());
    let library = Library::local(host.files().owner(), &marker.workspace);
    let imported = if matches!(args.command, Command::Import | Command::ImportInto { .. }) {
        Some(metadata::import(source, &library).await?)
    } else {
        None
    };
    // The explicit repair must precede the resolved-title audit. It only opens
    // an existing, fingerprint-bound target and shares import's final step.
    let mut query_index_seconds = None;
    let mut name_index_seconds = None;
    let titles = if matches!(args.command, Command::RepairTitles) {
        let started = Instant::now();
        metadata::check_receipt(&library.catalog().initialize().await.map_err(|error| {
            match error.code {
                weft_core::ErrorCode::ResourceExhausted => Failure("catalog_name_indexes_capacity"),
                weft_core::ErrorCode::FailedPrecondition => {
                    Failure("catalog_name_indexes_precondition")
                }
                weft_core::ErrorCode::InvalidArgument => Failure("catalog_name_indexes_invalid"),
                _ => Failure("catalog_name_indexes"),
            }
        })?)?;
        name_index_seconds = Some(started.elapsed().as_secs_f64());
        let started = Instant::now();
        target::prepare_query_indexes(&host).await?;
        query_index_seconds = Some(started.elapsed().as_secs_f64());
        Some(metadata::repair_titles(source, &library).await?)
    } else {
        None
    };
    let audit = metadata::audit(source, &library, &host.files().owner()).await?;
    let mut result = json!({"snapshot_sha256":source.snapshot(), "source":stats, "import":imported, "query_index_seconds":query_index_seconds, "name_index_seconds":name_index_seconds, "titles":titles, "audit":audit.report});
    match &args.command {
        Command::GalleryBytes(options) => {
            let report = gallery::run(source, &host, &library, options).await?;
            if !report.complete {
                resources.operation_failure = Some(Failure("gallery_incomplete"));
            }
            result["gallery"] = serde_json::to_value(report).map_err(|_| Failure("encode"))?;
            let after = metadata::audit(source, &library, &host.files().owner()).await?;
            if after.report != audit.report || after.video_ratings != audit.video_ratings {
                return Err(Failure("cas_work_metadata_changed"));
            }
            result["work_metadata_unchanged"] = json!(true);
        }
        Command::SourceTree(options) => {
            result["source_tree"] = serde_json::to_value(
                bytes::record_existing(source, &host, &library, options).await?,
            )
            .map_err(|_| Failure("encode"))?;
        }
        Command::SavedView(options) => {
            result["saved_view"] =
                serde_json::to_value(views::run(source, &host, &library, options).await?)
                    .map_err(|_| Failure("encode"))?;
        }
        Command::Bytes(options) => {
            let bytes = bytes::run(source, &host, &library, options).await?;
            let after = metadata::audit(source, &library, &host.files().owner()).await?;
            if after.report != audit.report || after.video_ratings != audit.video_ratings {
                return Err(Failure("cas_work_metadata_changed"));
            }
            result["bytes"] = serde_json::to_value(bytes).map_err(|_| Failure("encode"))?;
            result["work_metadata_unchanged"] = json!(true);
        }
        Command::Explain {
            seed,
            page_size,
            output,
        } => {
            result["explain"] = explain::run(
                source.snapshot(),
                &library,
                &host.files().owner(),
                *seed,
                *page_size,
                output,
            )
            .await?;
        }
        Command::Benchmark {
            seed,
            page_size,
            samples,
            warmup,
            expect_video_members,
        } => {
            if expect_video_members.is_some_and(|count| count != audit.video_ratings.len() as u64) {
                return Err(Failure("expected_video_members"));
            }
            result["benchmark"] = serde_json::to_value(
                query::benchmark(
                    &library,
                    &host.files().owner(),
                    &audit.video_ratings,
                    query::Options {
                        seed: *seed,
                        page_size: *page_size,
                        samples: *samples,
                        warmup: *warmup,
                    },
                )
                .await?,
            )
            .map_err(|_| Failure("encode"))?;
        }
        Command::Reopen => {
            drop(library);
            host.close().await.map_err(|_| Failure("reopen_close"))?;
            resources.host = None;
            drop(host);
            let (reopened, _) = metadata::open_target(root, source, false).await?;
            resources.host = Some(reopened.clone());
            let library = Library::local(reopened.files().owner(), &marker.workspace);
            let second = metadata::audit(source, &library, &reopened.files().owner()).await?;
            if audit.report != second.report || audit.video_ratings != second.video_ratings {
                return Err(Failure("reopen_changed"));
            }
            result["reopened"] = json!(true);
        }
        _ => {}
    }
    Ok(result)
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> ExitCode {
    let args = match Args::try_parse() {
        Ok(args) => args,
        Err(error) if matches!(error.kind(), clap::error::ErrorKind::DisplayHelp) => {
            eprint!("{error}");
            return ExitCode::SUCCESS;
        }
        Err(error) => {
            eprintln!("参数无效（{}）；请使用 --help", error.kind());
            return ExitCode::from(2);
        }
    };
    let started = Instant::now();
    let mut resources = Resources::default();
    let result = execute(&args, &mut resources).await;
    let mut operation = Outcome::from_result(&result);
    if operation.ok
        && let Some(error) = resources.operation_failure.take()
    {
        operation = Outcome {
            ok: false,
            error: Some(error.0),
        };
    }
    let cleanup = resources.close().await;
    let ok = operation.ok && cleanup.values().all(|outcome| outcome.ok);
    let receipt = json!({
        "suite":"stash_import", "format":2, "command":args.command.label(),
        "status":if ok {"passed"} else {"failed"}, "operation":operation,
        "cleanup":cleanup, "elapsed_ns":elapsed_ns(started), "result":result.ok(),
    });
    if !ok {
        eprintln!("操作或关闭失败；固定诊断见 JSON 回执");
    }
    let mut stdout = std::io::stdout().lock();
    if serde_json::to_writer(&mut stdout, &receipt).is_err()
        || writeln!(stdout).is_err()
        || stdout.flush().is_err()
    {
        eprintln!("回执输出失败");
        return ExitCode::FAILURE;
    }
    if ok {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}
