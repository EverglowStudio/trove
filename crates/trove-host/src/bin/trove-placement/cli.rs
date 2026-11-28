use clap::{Args, Parser, Subcommand, ValueEnum};
use std::{
    io::{self, Write},
    path::PathBuf,
};
use trove_host::execution_placement::control::{
    ExecutionIdentity, Finished, PlacementClient, PlacementScope, RunOptions, api,
};
use trove_management::{
    api as common,
    placement::{PlacementIntent, PlacementKey, Processing},
};
use weft_core::client::Client;

#[derive(Parser)]
#[command(
    name = "trove-placement",
    about = "在明确授权的执行节点提交、运行、查询或取消原 placement 命令"
)]
struct Cli {
    /// Existing host socket; use the same CLI inside a NAS container.
    #[arg(long, help = "现有宿主 Unix socket")]
    socket: PathBuf,
    #[arg(long, help = "必须匹配宿主的实际执行节点 ID")]
    execution_node: String,
    #[arg(long, help = "明确授权的 workspace")]
    workspace: String,
    #[arg(long, help = "原始命令 UUID；恢复时复用，不能换 ID")]
    command_id: String,
    #[command(subcommand)]
    command: Command,
}
#[derive(Subcommand)]
enum Command {
    #[command(about = "冻结精确 Source revision、文件版本、处理方式与保存集合")]
    Submit(Box<Submit>),
    #[command(about = "运行并等待原 owned 任务；断开观察者不取消")]
    Run(Run),
    #[command(about = "读取持久状态；不是运行完成或新保留验证 ACK")]
    Get,
    #[command(about = "明确取消原命令并等待其 owned 收尾")]
    CancelAndWait,
}
#[derive(Args)]
struct Submit {
    #[arg(long)]
    source_id: String,
    #[arg(long)]
    expected_source_revision: u64,
    #[arg(long)]
    association_id: Option<String>,
    #[arg(long)]
    artifact: String,
    #[arg(long)]
    max_file_bytes: u64,
    #[arg(long)]
    target_id: String,
    #[arg(long)]
    target_name: String,
    #[arg(long)]
    target_version: String,
    #[arg(long)]
    target_size: u64,
    #[arg(
        long,
        required = true,
        help = "保存节点，可重复；1 至 8 个不同的授权节点"
    )]
    save_node: Vec<String>,
    #[arg(
        long,
        help = "MP4 stream-copy 的实际流索引，可重复且须严格递增；省略保留原格式"
    )]
    stream: Vec<u32>,
}
#[derive(Args)]
struct Run {
    #[arg(long, conflicts_with = "account", required_unless_present = "account")]
    anonymous: bool,
    #[arg(
        long,
        conflicts_with = "anonymous",
        required_unless_present = "anonymous"
    )]
    account: Option<String>,
    #[arg(long, value_enum, help = "原 Management 的显式选路")]
    route: Route,
    #[arg(long, help = "node/pool 路由引用；direct/local 禁止此项")]
    route_id: Option<String>,
}
#[derive(Clone, ValueEnum)]
enum Route {
    Direct,
    Local,
    Node,
    Pool,
}

pub async fn run() -> Result<(), String> {
    let cli = Cli::parse();
    let scope = PlacementScope {
        execution_node_id: cli.execution_node,
        space: weft_storage::items::ItemSpaceKey {
            app_id: "trove".into(),
            workspace_id: cli.workspace,
        },
    };
    scope.validate().map_err(|_| "无效执行节点或 workspace")?;
    let key = PlacementKey {
        execution_node_id: scope.execution_node_id.clone(),
        job: weft_ingest::jobs::JobKey {
            namespace: "trove".into(),
            command_id: cli.command_id,
        },
    };
    key.validate().map_err(|_| "无效原始命令 ID")?;
    let path = cli.socket.to_str().ok_or("socket 路径必须是 UTF-8")?;
    let client = Client::unix(path).map_err(|_| "无法创建 placement 连接")?;
    let result = execute(&client, scope, key, cli.command).await;
    // A remote Client close drains this local transport; its bool is not a
    // remote business join. This binary never owns the remote Management.
    client.close().await;
    result
}
async fn execute(
    client: &Client,
    scope: PlacementScope,
    key: PlacementKey,
    command: Command,
) -> Result<(), String> {
    let placement = PlacementClient::new(client.clone(), scope).map_err(|e| e.to_string())?;
    match command {
        Command::Submit(s) => {
            let intent = PlacementIntent {
                key,
                source_id: s.source_id,
                expected_source_revision: s.expected_source_revision,
                association_id: s.association_id,
                artifact: s.artifact,
                max_file_bytes: s.max_file_bytes,
                expected_root: weft_ingest::jobs::SourceTarget {
                    public_metadata: Vec::new(),
                    id: s.target_id,
                    name: s.target_name,
                    version: s.target_version,
                    size: Some(s.target_size),
                    directory: false,
                },
                save_node_ids: s.save_node,
                processing: if s.stream.is_empty() {
                    Processing::Original
                } else {
                    Processing::Mp4StreamCopy { streams: s.stream }
                },
            };
            let snapshot = placement.submit(intent).await.map_err(|e| e.to_string())?;
            output(&api::PlacementSnapshot::try_from(snapshot).map_err(|_| "无效 placement 结果")?)
        }
        Command::Run(r) => {
            let selection = match (r.route, r.route_id) {
                (Route::Direct, None) => common::route_choice::Selection::Direct(true),
                (Route::Local, None) => common::route_choice::Selection::Local(true),
                (Route::Node, Some(id)) => common::route_choice::Selection::Node(id),
                (Route::Pool, Some(id)) => common::route_choice::Selection::Pool(id),
                _ => return Err("node/pool 需要 --route-id；direct/local 禁止 --route-id".into()),
            };
            let identity = match (r.anonymous, r.account) {
                (true, None) => ExecutionIdentity::Anonymous,
                (false, Some(id)) => ExecutionIdentity::Account(id),
                _ => return Err("必须明确选择 --anonymous 或 --account".into()),
            };
            finish(
                placement
                    .run(
                        &key,
                        RunOptions {
                            identity,
                            route: common::RouteChoice {
                                selection: Some(selection),
                                ..Default::default()
                            },
                        },
                    )
                    .await
                    .map_err(|e| e.to_string())?,
            )
        }
        Command::Get => output(
            &api::Snapshot::try_from(placement.get(&key).await.map_err(|e| e.to_string())?)
                .map_err(|_| "无效 placement 查询结果")?,
        ),
        Command::CancelAndWait => finish(
            placement
                .cancel_and_wait(&key)
                .await
                .map_err(|e| e.to_string())?,
        ),
    }
}
fn finish(value: Finished) -> Result<(), String> {
    output(&api::Finished::try_from(value.clone()).map_err(|_| "无效 placement 完成结果")?)?;
    // Preserve the typed failure on stdout and return failure to shell callers.
    value.into_result().map(|_| ()).map_err(|e| e.to_string())
}
fn output(value: &impl serde::Serialize) -> Result<(), String> {
    let mut stdout = io::stdout().lock();
    serde_json::to_writer(&mut stdout, value).map_err(|_| "无法写入结果")?;
    writeln!(stdout).map_err(|_| "无法写入结果".into())
}
