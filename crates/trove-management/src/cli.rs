use clap::{Args, Parser, Subcommand};
use std::{
    io::{self, Read, Write},
    path::PathBuf,
    process::ExitCode,
};
use trove_management::{api::*, rpc};

#[derive(Parser)]
#[command(
    name = "trove",
    about = "通过类型化 Connect 管理 Trove；JSON 结果写 stdout"
)]
struct Cli {
    #[arg(long, help = "宿主私有 Unix socket；凭据仅通过 stdin 输入")]
    socket: PathBuf,
    #[command(subcommand)]
    command: Command,
}
#[derive(Subcommand)]
enum Command {
    #[command(about = "从 stdin 读取 Mutation JSON，按命令 ID 和预期版本提交")]
    Mutate,
    Get {
        kind: String,
        id: String,
    },
    Lookup {
        kind: String,
        provider: String,
        remote_id: String,
        #[arg(long, default_value = "")]
        workspace: String,
    },
    List(ListArgs),
    Changes {
        #[arg(long, default_value_t = 0)]
        after: u64,
        #[arg(long, default_value_t = 64)]
        limit: u32,
    },
    #[command(subcommand)]
    Credential(CredentialCommand),
    #[command(subcommand)]
    Job(JobCommand),
    #[command(subcommand)]
    Plugin(PluginCommand),
    #[command(subcommand)]
    Routes(RouteCommand),
    #[command(subcommand)]
    Logs(LogCommand),
    #[command(about = "stdin 读取 ResolveLocal JSON，调用真实本地插件固定来源身份")]
    ResolveLocal,
}
#[derive(Args)]
struct ListArgs {
    kind: String,
    #[arg(long, default_value = "")]
    after: String,
    #[arg(long, default_value_t = 64)]
    limit: u32,
    #[arg(long, default_value = "")]
    workspace: String,
    #[arg(long, default_value = "")]
    provider: String,
    #[arg(long, default_value = "")]
    subscription: String,
    #[arg(long, default_value = "")]
    source: String,
}
#[derive(Subcommand)]
enum CredentialCommand {
    #[command(about = "stdin 读取账号 context JSON（不含 route）；仅保存本节点")]
    Put {
        account_id: String,
    },
    Delete {
        account_id: String,
    },
    Status {
        account_id: String,
    },
}
#[derive(Subcommand)]
enum JobCommand {
    #[command(about = "stdin 读取 Submit JSON；只提交持久任务，不自动执行")]
    Submit,
    Start(StartArgs),
    Get {
        command_id: String,
    },
    Wait {
        command_id: String,
    },
    Cancel {
        command_id: String,
    },
    List {
        #[arg(long, default_value = "")]
        after: String,
        #[arg(long, default_value_t = 64)]
        limit: u32,
    },
    Mappings {
        command_id: String,
        #[arg(long, default_value = "")]
        after: String,
        #[arg(long, default_value_t = 64)]
        limit: u32,
    },
}
#[derive(Args)]
#[command(group(clap::ArgGroup::new("identity").required(true).args(["account", "anonymous"])))]
#[command(group(clap::ArgGroup::new("route").required(true).args(["local", "direct", "node", "pool"])))]
struct StartArgs {
    command_id: String,
    #[arg(long)]
    account: Option<String>,
    #[arg(long)]
    anonymous: bool,
    #[arg(long)]
    local: bool,
    #[arg(long)]
    direct: bool,
    #[arg(long)]
    node: Option<String>,
    #[arg(long)]
    pool: Option<String>,
    #[arg(long, help = "从 stdin 读取本次 context JSON；本地导入必须提供 root")]
    context_stdin: bool,
}
#[derive(Subcommand)]
enum PluginCommand {
    Register {
        plugin_id: String,
        artifact: String,
        executable: String,
    },
    Remove {
        plugin_id: String,
    },
    List,
}
#[derive(Subcommand)]
enum RouteCommand {
    List,
    Enable {
        node_id: String,
    },
    Disable {
        node_id: String,
    },
    #[command(about = "stdin 读取 RoutePool JSON")]
    PutPool,
    #[command(about = "stdin 读取 RouteImport JSON，订阅 URL 和内容均不放 argv")]
    Import,
}
#[derive(Subcommand)]
enum LogCommand {
    Status,
    Filter { filter: String },
}

#[derive(Debug)]
enum Failure {
    Local(&'static str),
    Remote(connectrpc::ConnectError),
}
impl From<connectrpc::ConnectError> for Failure {
    fn from(e: connectrpc::ConnectError) -> Self {
        Self::Remote(e)
    }
}
fn stdin_bytes(limit: usize) -> Result<Vec<u8>, Failure> {
    let mut bytes = Vec::new();
    io::stdin()
        .lock()
        .take(limit as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| Failure::Local("无法读取 stdin"))?;
    if bytes.len() > limit {
        return Err(Failure::Local("stdin 超出输入预算"));
    }
    Ok(bytes)
}
fn stdin_json<T: serde::de::DeserializeOwned>() -> Result<T, Failure> {
    serde_json::from_slice(&stdin_bytes(1024 * 1024)?)
        .map_err(|_| Failure::Local("stdin 必须为对应命令的 JSON"))
}
fn output(value: &impl serde::Serialize) -> Result<(), Failure> {
    let mut stdout = io::stdout().lock();
    serde_json::to_writer(&mut stdout, value).map_err(|_| Failure::Local("无法输出 JSON"))?;
    writeln!(stdout).map_err(|_| Failure::Local("无法输出结果"))
}
pub async fn main() -> ExitCode {
    let cli = Cli::parse();
    match run(cli).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(Failure::Local(message)) => {
            eprintln!("{message}");
            ExitCode::FAILURE
        }
        Err(Failure::Remote(error)) => {
            // Trust only a canonical ErrorId in the server's failure envelope.
            // Network text and provider errors are never echoed to the terminal.
            let id = error
                .message
                .as_deref()
                .unwrap_or_default()
                .split("error_id=")
                .nth(1)
                .and_then(|s| uuid::Uuid::parse_str(s.trim()).ok());
            match id {
                Some(id) => eprintln!("操作失败；error_id={id}"),
                None => eprintln!("连接或协议失败；code={:?}", error.code),
            }
            ExitCode::FAILURE
        }
    }
}
async fn run(cli: Cli) -> Result<(), Failure> {
    let client = rpc::connect(cli.socket).await?;
    macro_rules! call {
        ($method:ident, $request:expr) => {
            output(&client.$method($request).await?.into_owned())
        };
    }
    match cli.command {
        Command::Lookup {
            kind,
            provider,
            remote_id,
            workspace,
        } => call!(
            lookup_remote,
            RemoteKey {
                kind,
                provider,
                remote_id,
                workspace_id: workspace,
                ..Default::default()
            }
        ),
        Command::Mutate => call!(mutate, stdin_json::<Mutation>()?),
        Command::Get { kind, id } => call!(
            get,
            Key {
                kind,
                id,
                ..Default::default()
            }
        ),
        Command::List(r) => call!(
            list,
            Page {
                kind: r.kind,
                after: r.after,
                limit: r.limit,
                workspace_id: r.workspace,
                provider: r.provider,
                subscription_id: r.subscription,
                source_id: r.source,
                ..Default::default()
            }
        ),
        Command::Changes { after, limit } => call!(
            read_changes,
            ChangesRequest {
                after,
                limit,
                ..Default::default()
            }
        ),
        Command::ResolveLocal => call!(resolve_local_source, stdin_json::<ResolveLocal>()?),
        Command::Credential(CredentialCommand::Put { account_id }) => call!(
            put_credential,
            CredentialWrite {
                account_id,
                context_json: stdin_bytes(64 * 1024)?,
                ..Default::default()
            }
        ),
        Command::Credential(CredentialCommand::Delete { account_id }) => call!(
            delete_credential,
            AccountKey {
                account_id,
                ..Default::default()
            }
        ),
        Command::Credential(CredentialCommand::Status { account_id }) => call!(
            credential_state,
            AccountKey {
                account_id,
                ..Default::default()
            }
        ),
        Command::Job(JobCommand::Submit) => call!(submit_job, stdin_json::<Submit>()?),
        Command::Job(JobCommand::Get { command_id }) => call!(
            get_job,
            JobKey {
                command_id,
                ..Default::default()
            }
        ),
        Command::Job(JobCommand::Wait { command_id }) => call!(
            wait_job,
            JobKey {
                command_id,
                ..Default::default()
            }
        ),
        Command::Job(JobCommand::Cancel { command_id }) => call!(
            cancel_job,
            JobKey {
                command_id,
                ..Default::default()
            }
        ),
        Command::Job(JobCommand::List { after, limit }) => call!(
            list_jobs,
            JobPage {
                after,
                limit,
                ..Default::default()
            }
        ),
        Command::Job(JobCommand::Mappings {
            command_id,
            after,
            limit,
        }) => call!(
            list_mappings,
            MappingPage {
                command_id,
                after,
                limit,
                ..Default::default()
            }
        ),
        Command::Job(JobCommand::Start(r)) => {
            let selection = if r.local {
                route_choice::Selection::Local(true)
            } else if r.direct {
                route_choice::Selection::Direct(true)
            } else if let Some(node) = r.node {
                route_choice::Selection::Node(node)
            } else {
                route_choice::Selection::Pool(r.pool.ok_or(Failure::Local("必须选择线路"))?)
            };
            let request = Start {
                command_id: r.command_id.clone(),
                account_id: r.account,
                anonymous: r.anonymous,
                route: Some(RouteChoice {
                    selection: Some(selection),
                    ..Default::default()
                })
                .into(),
                context_json: if r.context_stdin {
                    stdin_bytes(64 * 1024)?
                } else {
                    Vec::new()
                },
                ..Default::default()
            };
            tokio::select! {
                result = client.start_job(request) => output(&result?.into_owned()),
                signal = tokio::signal::ctrl_c() => {
                    signal.map_err(|_| Failure::Local("无法监听中断"))?;
                    let _ = client.cancel_job(JobKey { command_id:r.command_id, ..Default::default() }).await?;
                    Err(Failure::Local("已取消并等待收尾"))
                }
            }
        }
        Command::Plugin(PluginCommand::Register {
            plugin_id,
            artifact,
            executable,
        }) => call!(
            register_plugin,
            PluginRegistration {
                plugin_id,
                artifact,
                executable,
                ..Default::default()
            }
        ),
        Command::Plugin(PluginCommand::Remove { plugin_id }) => call!(
            remove_plugin,
            PluginKey {
                plugin_id,
                ..Default::default()
            }
        ),
        Command::Plugin(PluginCommand::List) => call!(list_plugins, Empty::default()),
        Command::Routes(RouteCommand::List) => call!(list_routes, Empty::default()),
        Command::Routes(RouteCommand::Enable { node_id }) => call!(
            enable_route,
            RouteEnable {
                node_id,
                enabled: true,
                ..Default::default()
            }
        ),
        Command::Routes(RouteCommand::Disable { node_id }) => call!(
            enable_route,
            RouteEnable {
                node_id,
                enabled: false,
                ..Default::default()
            }
        ),
        Command::Routes(RouteCommand::PutPool) => call!(put_route_pool, stdin_json::<RoutePool>()?),
        Command::Routes(RouteCommand::Import) => call!(import_routes, stdin_json::<RouteImport>()?),
        Command::Logs(LogCommand::Status) => call!(get_log_status, Empty::default()),
        Command::Logs(LogCommand::Filter { filter }) => call!(
            set_log_filter,
            LogFilter {
                filter,
                ..Default::default()
            }
        ),
    }
}
