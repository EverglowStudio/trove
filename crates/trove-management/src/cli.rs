use clap::{Args, Parser, Subcommand};
use std::{
    io::{self, Read, Write},
    path::PathBuf,
    process::ExitCode,
};
use trove_management::{api::*, rpc};
#[path = "cli/browser_credentials.rs"]
mod browser_credentials;
#[path = "cli/progress.rs"]
mod progress;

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
    #[command(subcommand)]
    Query(QueryCommand),
    #[command(subcommand)]
    Session(SessionCommand),
    #[command(subcommand)]
    Operation(ExternalCommand),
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
    Scan(ScanCommand),
    #[command(subcommand)]
    Plugin(PluginCommand),
    #[command(subcommand)]
    Routes(RouteCommand),
    #[command(subcommand)]
    Logs(LogCommand),
    #[command(about = "stdin 读取 ResolveLocal JSON，调用真实本地插件固定来源身份")]
    ResolveLocal,
}
#[derive(Subcommand)]
enum QueryCommand {
    #[command(about = "stdin 读取 AccountResolve；用本地 Ready 账户只读解析目标")]
    Resolve {
        #[arg(
            long,
            required = true,
            help = "从 stdin 读取类型化查询，不接受凭据或附加 context"
        )]
        stdin: bool,
    },
    #[command(about = "取消原账户查询并等待调用和线路收尾")]
    Cancel { command_id: String },
}
#[derive(Subcommand)]
enum SessionCommand {
    #[command(about = "stdin 读取类型化 SessionInspect；只观察已配置账号，不刷新或报价")]
    Inspect,
    #[command(about = "取消原 Session 命令并等待调用和线路收尾")]
    Cancel { command_id: String },
}
#[derive(Subcommand)]
enum ExternalCommand {
    #[command(about = "Read typed ExternalSelect from stdin; selection grants no payment consent")]
    Select,
    #[command(about = "Read typed ExternalQuote from stdin; never dispatch automatically")]
    Quote,
    #[command(about = "Read typed ExternalConfirm from stdin; persist exact-request consent")]
    Confirm,
    #[command(about = "Read typed ExternalDispatch from stdin; one fenced dispatch")]
    Dispatch,
    Get {
        operation_id: String,
    },
    List {
        source_id: String,
        #[arg(long)]
        after: Option<String>,
        #[arg(long, default_value_t = 64)]
        limit: u32,
    },
    #[command(about = "Read typed ExternalCancel from stdin and await owned drain")]
    Cancel,
    #[command(about = "Read typed ExternalInspect from stdin for the original reference")]
    Inspect,
    #[command(about = "Read typed ExternalPublish from stdin; pin the Ready version in P12")]
    Publish,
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
    #[command(
        subcommand,
        about = "配置已授权 profile/tab 的自动采集；保存与同步不代表网站认证"
    )]
    Watch(BrowserWatchCommand),
    #[command(subcommand, about = "可信本地账户共享配置；能力材料只经私有文件/stdin")]
    Private(PrivateCredentialCommand),
    #[command(about = "通过原生浏览器连接更新所选 Provider 账号登录；无需连接码")]
    Browser {
        account_id: String,
        #[arg(long, help = "已加载 Trove 扩展的精确 chrome-extension://ID 来源")]
        extension_origin: String,
        #[arg(long, help = "当前授权站点的精确 HTTPS 页面 URL")]
        page_url: String,
        #[arg(long, help = "已授权的浏览器 profile UUID")]
        browser_id: String,
        #[arg(long, help = "该 profile 中精确的当前 tab ID")]
        tab_id: u64,
        #[arg(long, help = "既有 native host 私有 socket 目录")]
        native_directory: Option<PathBuf>,
    },
    #[command(about = "启动手动 popup 登录接收；连接码只写入新建私有文件")]
    BrowserManual {
        account_id: String,
        #[arg(long, help = "用户已加载扩展的精确 chrome-extension://ID 来源")]
        extension_origin: String,
        #[arg(long, value_parser = browser_credentials::connection_path, help = "新建连接码文件的绝对路径；不覆盖已有文件")]
        connection_file: PathBuf,
    },
    #[command(about = "只读返回所选账号、本管理节点和精确账号/凭据版本；不创建授权")]
    PrepareBrowser {
        account_id: String,
    },
    #[command(about = "stdin 读取类型化浏览器凭据更新 JSON；保存材料，不验证登录身份")]
    RefreshBrowser,
    #[command(about = "stdin 读取账号 context JSON（不含 route）；保存同库私有投影")]
    Put {
        account_id: String,
        #[arg(long)]
        expected_revision: u64,
        #[arg(long, help = "本次命令的固定 UUID；重试使用同一值")]
        command_id: String,
    },
    #[command(about = "stdin 读取选定的完整 context；仅显式解决 Conflict")]
    Resolve {
        account_id: String,
        #[arg(long)]
        expected_revision: u64,
        #[arg(long)]
        command_id: String,
    },
    #[command(about = "stdin 读取新 context；仅显式恢复 Deleted")]
    Restore {
        account_id: String,
        #[arg(long)]
        expected_revision: u64,
        #[arg(long)]
        command_id: String,
    },
    Delete {
        account_id: String,
        #[arg(long)]
        expected_revision: u64,
        #[arg(long)]
        command_id: String,
    },
    Status {
        account_id: String,
    },
}
#[derive(Subcommand)]
enum BrowserWatchCommand {
    #[command(about = "stdin 读取绑定与 expected_revision；enabled=false 停用，秘密不写入配置")]
    Put,
    #[command(about = "读取全部本地绑定及凭据保存/同步状态；网站认证始终另列")]
    Status,
    #[command(about = "只读当前 Host 的监听状态；不连接浏览器、不采集；未观测原因明确为 unknown")]
    LiveStatus,
}
#[derive(Subcommand)]
enum PrivateCredentialCommand {
    #[command(about = "读取 GrantRequest；能力输出到新建的 0600 文件，不输出到终端")]
    Issue {
        #[arg(long)]
        input: Option<PathBuf>,
        #[arg(long)]
        output: PathBuf,
    },
    #[command(about = "读取完整 AcceptBinding；同一事务接纳 UUID/身份并开始 Bootstrap")]
    Accept {
        #[arg(long)]
        input: Option<PathBuf>,
    },
    Revoke {
        grant_id: String,
    },
}
#[derive(Subcommand)]
enum JobCommand {
    #[command(about = "stdin 读取 Submit JSON；只提交持久任务，不自动执行")]
    Submit,
    Start(StartArgs),
    #[command(about = "观察当前执行；阶段写 stderr、最终 Job JSON 写 stdout；中断只停止观察")]
    Observe {
        command_id: String,
    },
    #[command(about = "读取一次当前 JobProgress JSON；不等待任务完成或改变执行")]
    Progress {
        command_id: String,
    },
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
    #[arg(long, requires_all = ["anonymous", "media_id"], conflicts_with_all = ["context_stdin", "account", "local"],
        help = "Read one ephemeral Capture v1 from private stdin; never retry an unknown Start")]
    capture_stdin: bool,
    #[arg(
        long,
        requires = "capture_stdin",
        help = "Canonical identity of the Capture's only media"
    )]
    media_id: Option<String>,
}
#[derive(Subcommand)]
enum PluginCommand {
    Register {
        plugin_id: String,
        artifact: String,
        executable: String,
        #[arg(
            long,
            help = "从 stdin 读取至多 64 KiB 的环境变量字符串映射 JSON；不继承父环境"
        )]
        env_stdin: bool,
        #[arg(
            long,
            value_name = "FILE",
            help = "读取有界浏览器凭据声明 JSON，并绑定本次 provider/artifact"
        )]
        browser_credentials: Option<PathBuf>,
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
#[derive(Subcommand)]
enum ScanCommand {
    #[command(about = "stdin 读取 ScanPrepare；仅观察到 Prepared")]
    Prepare,
    #[command(about = "stdin 读取 ScanCommit；完成原 P12 发布后提交 head")]
    Commit,
    Get {
        command_id: String,
    },
    #[command(about = "只读查询 Scan 原发布 intent 和实际 Job；目标摘要需显式分页")]
    Publication {
        command_id: String,
        record_ordinal: u64,
        #[arg(long)]
        targets: bool,
        #[arg(long, requires = "targets", default_value = "")]
        after: String,
        #[arg(long, requires = "targets", default_value_t = 128, value_parser = clap::value_parser!(u32).range(1..=128))]
        limit: u32,
    },
    Wait {
        command_id: String,
    },
    Cancel {
        command_id: String,
    },
    #[command(about = "显式归档已消费明细；保留原命令结果和当前 head")]
    Archive {
        command_id: String,
    },
    List {
        scope_id: String,
        #[arg(long)]
        after: Option<String>,
        #[arg(long, default_value_t = 128)]
        limit: u32,
    },
    Checkpoint {
        scope_id: String,
    },
    #[command(about = "stdin 读取 ScanCheckpointRead；同事务检查固定 revision 与分页材料")]
    Entries,
    Objects {
        source_id: String,
        publication_scope: String,
        #[arg(long, default_value = "")]
        after: String,
        #[arg(long, default_value_t = 128)]
        limit: u32,
    },
}

#[derive(Debug)]
enum Failure {
    Browser(trove_management::browser_credentials::Error),
    Local(&'static str),
    Remote(connectrpc::ConnectError),
    Cleanup {
        cause: Box<Failure>,
        cleanup: Box<Failure>,
    },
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
fn private_input(path: Option<&std::path::Path>) -> Result<Vec<u8>, Failure> {
    use std::os::unix::fs::PermissionsExt;
    let Some(path) = path else {
        return stdin_bytes(64 * 1024);
    };
    let file = std::fs::File::open(path).map_err(|_| Failure::Local("无法读取私有输入文件"))?;
    let metadata = file
        .metadata()
        .map_err(|_| Failure::Local("无法检查私有输入文件"))?;
    if !metadata.is_file() || metadata.permissions().mode() & 0o077 != 0 {
        return Err(Failure::Local("私有输入必须是仅当前用户可访问的普通文件"));
    }
    let mut bytes = Vec::new();
    file.take(64 * 1024 + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| Failure::Local("无法读取私有输入文件"))?;
    if bytes.len() > 64 * 1024 {
        return Err(Failure::Local("私有输入超出预算"));
    }
    Ok(bytes)
}
fn stdin_json<T: serde::de::DeserializeOwned>() -> Result<T, Failure> {
    serde_json::from_slice(&stdin_bytes(1024 * 1024)?)
        .map_err(|_| Failure::Local("stdin 必须为对应命令的 JSON"))
}
fn declaration_file(path: &std::path::Path, limit: usize) -> Result<Vec<u8>, Failure> {
    let mut bytes = Vec::new();
    std::fs::File::open(path)
        .map_err(|_| Failure::Local("无法打开浏览器凭据声明文件"))?
        .take(limit as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| Failure::Local("无法读取浏览器凭据声明文件"))?;
    if bytes.is_empty() || bytes.len() > limit {
        return Err(Failure::Local("浏览器凭据声明为空或超出输入预算"));
    }
    Ok(bytes)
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
        Err(error) => {
            report_failure(&error);
            ExitCode::FAILURE
        }
    }
}
fn report_failure(error: &Failure) {
    match error {
        Failure::Browser(error) => browser_credentials::report(error),
        Failure::Cleanup { cause, cleanup } => {
            eprintln!("primary:");
            report_failure(cause);
            eprintln!("cleanup:");
            report_failure(cleanup);
        }
        Failure::Local(message) => {
            eprintln!("{message}");
        }
        Failure::Remote(error) => {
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
        Command::Query(QueryCommand::Resolve { stdin: _ }) => {
            let request = stdin_json::<AccountResolve>()?;
            let command_id = request.command_id.clone();
            tokio::select! {
                result = client.resolve_account(request) => output(&result?.into_owned()),
                signal = tokio::signal::ctrl_c() => {
                    signal.map_err(|_| Failure::Local("无法监听中断"))?;
                    let _ = client.cancel_account_query(AccountQueryId {
                        command_id,
                        ..Default::default()
                    }).await?;
                    Err(Failure::Local("已取消并等待收尾"))
                }
            }
        }
        Command::Query(QueryCommand::Cancel { command_id }) => call!(
            cancel_account_query,
            AccountQueryId {
                command_id,
                ..Default::default()
            }
        ),
        Command::Session(SessionCommand::Inspect) => {
            call!(inspect_session, stdin_json::<SessionInspect>()?)
        }
        Command::Session(SessionCommand::Cancel { command_id }) => call!(
            cancel_session,
            SessionId {
                command_id,
                ..Default::default()
            }
        ),
        Command::Scan(ScanCommand::Prepare) => {
            let request = stdin_json::<ScanPrepare>()?;
            let command_id = request.command_id.clone();
            tokio::select! { result=client.prepare_scan(request)=>output(&result?.into_owned()),
                signal=tokio::signal::ctrl_c()=>{signal.map_err(|_|Failure::Local("无法监听中断"))?;
                    let _=client.cancel_scan(ScanId {command_id,..Default::default()}).await?;Err(Failure::Local("已取消并等待收尾")) }
            }
        }
        Command::Scan(ScanCommand::Commit) => {
            let request = stdin_json::<ScanCommit>()?;
            let command_id = request.command_id.clone();
            tokio::select! { result=client.commit_scan(request)=>output(&result?.into_owned()),
                signal=tokio::signal::ctrl_c()=>{signal.map_err(|_|Failure::Local("无法监听中断"))?;
                    let _=client.cancel_scan(ScanId {command_id,..Default::default()}).await?;Err(Failure::Local("已取消并等待收尾")) }
            }
        }
        Command::Scan(ScanCommand::Get { command_id }) => call!(
            get_scan,
            ScanId {
                command_id,
                ..Default::default()
            }
        ),
        Command::Scan(ScanCommand::Publication {
            command_id,
            record_ordinal,
            targets,
            after,
            limit,
        }) => call!(
            get_scan_publication,
            ScanPublicationQuery {
                command_id,
                record_ordinal,
                targets: targets
                    .then_some(ScanPublicationTargetPage {
                        after,
                        limit,
                        ..Default::default()
                    })
                    .into(),
                ..Default::default()
            }
        ),
        Command::Scan(ScanCommand::Wait { command_id }) => call!(
            wait_scan,
            ScanId {
                command_id,
                ..Default::default()
            }
        ),
        Command::Scan(ScanCommand::Cancel { command_id }) => call!(
            cancel_scan,
            ScanId {
                command_id,
                ..Default::default()
            }
        ),
        Command::Scan(ScanCommand::Archive { command_id }) => call!(
            archive_scan,
            ScanId {
                command_id,
                ..Default::default()
            }
        ),
        Command::Scan(ScanCommand::List {
            scope_id,
            after,
            limit,
        }) => call!(
            list_scans,
            ScanPage {
                scope_id,
                after,
                limit,
                ..Default::default()
            }
        ),
        Command::Scan(ScanCommand::Checkpoint { scope_id }) => call!(
            get_checkpoint,
            ScanCheckpointKey {
                scope_id,
                ..Default::default()
            }
        ),
        Command::Scan(ScanCommand::Entries) => {
            call!(read_checkpoint_entries, stdin_json::<ScanCheckpointRead>()?)
        }
        Command::Scan(ScanCommand::Objects {
            source_id,
            publication_scope,
            after,
            limit,
        }) => call!(
            list_source_objects,
            ScanSourceObjectPage {
                source_id,
                publication_scope,
                after,
                limit,
                ..Default::default()
            }
        ),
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
        Command::Operation(ExternalCommand::Select) => {
            call!(select_operation, stdin_json::<ExternalSelect>()?)
        }
        Command::Operation(ExternalCommand::Quote) => {
            call!(quote_operation, stdin_json::<ExternalQuote>()?)
        }
        Command::Operation(ExternalCommand::Confirm) => {
            call!(confirm_operation, stdin_json::<ExternalConfirm>()?)
        }
        Command::Operation(ExternalCommand::Dispatch) => {
            call!(dispatch_operation, stdin_json::<ExternalDispatch>()?)
        }
        Command::Operation(ExternalCommand::Cancel) => {
            call!(cancel_operation, stdin_json::<ExternalCancel>()?)
        }
        Command::Operation(ExternalCommand::Inspect) => {
            call!(inspect_operation, stdin_json::<ExternalInspect>()?)
        }
        Command::Operation(ExternalCommand::Publish) => {
            call!(publish_operation, stdin_json::<ExternalPublish>()?)
        }
        Command::Operation(ExternalCommand::Get { operation_id }) => call!(
            get_operation,
            ExternalId {
                operation_id,
                ..Default::default()
            }
        ),
        Command::Operation(ExternalCommand::List {
            source_id,
            after,
            limit,
        }) => call!(
            list_operations,
            ExternalPage {
                source_id,
                after,
                limit,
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
        Command::Credential(CredentialCommand::Watch(BrowserWatchCommand::Put)) => {
            let binding = client
                .put_browser_watch_binding(stdin_json::<PutBrowserWatchBindingRequest>()?)
                .await?
                .into_owned();
            output(&serde_json::json!({
                "event": "browser_watch_configured",
                "binding": binding,
                "site_authentication": "unverified"
            }))
        }
        Command::Credential(CredentialCommand::Watch(BrowserWatchCommand::LiveStatus)) => {
            call!(get_browser_watch_live_status, Empty::default())
        }
        Command::Credential(CredentialCommand::Watch(BrowserWatchCommand::Status)) => {
            let configured = client
                .list_browser_watch_bindings(Empty::default())
                .await?
                .into_owned();
            let mut bindings = Vec::with_capacity(configured.bindings.len());
            for binding in configured.bindings {
                let credential = client
                    .credential_state(AccountKey {
                        account_id: binding.binding.account_id.clone(),
                        ..Default::default()
                    })
                    .await?
                    .into_owned();
                bindings.push(serde_json::json!({
                    "binding": binding,
                    "saved": credential.present,
                    "credential": credential,
                    "site_authentication": "unverified"
                }));
            }
            output(
                &serde_json::json!({"event": "browser_watch_configuration_status", "bindings": bindings}),
            )
        }
        Command::Credential(CredentialCommand::Browser {
            account_id,
            extension_origin,
            page_url,
            browser_id,
            tab_id,
            native_directory,
        }) => {
            let directory = match native_directory {
                Some(directory) => directory,
                None => trove_browser_helper::native::default_directory().map_err(|error| {
                    Failure::Browser(trove_management::browser_credentials::Error::Native(error))
                })?,
            };
            browser_credentials::run(
                client,
                trove_management::browser_credentials::NativeConfig {
                    account_id,
                    extension_origin,
                    directory,
                    page_url,
                    selected: trove_browser_helper::native::Selection { browser_id, tab_id },
                },
            )
            .await
        }
        Command::Credential(CredentialCommand::BrowserManual {
            account_id,
            extension_origin,
            connection_file,
        }) => {
            browser_credentials::run_manual(client, account_id, extension_origin, connection_file)
                .await
        }
        Command::Credential(CredentialCommand::PrepareBrowser { account_id }) => call!(
            prepare_browser_credential,
            AccountKey {
                account_id,
                ..Default::default()
            }
        ),
        Command::Credential(CredentialCommand::RefreshBrowser) => call!(
            refresh_browser_credential,
            stdin_json::<RefreshBrowserCredentialRequest>()?
        ),
        Command::Credential(CredentialCommand::Put {
            account_id,
            expected_revision,
            command_id,
        }) => call!(
            put_credential,
            CredentialWrite {
                account_id,
                expected_revision,
                command_id,
                context_json: stdin_bytes(64 * 1024)?,
                ..Default::default()
            }
        ),
        Command::Credential(CredentialCommand::Resolve {
            account_id,
            expected_revision,
            command_id,
        }) => call!(
            resolve_credential,
            CredentialWrite {
                account_id,
                expected_revision,
                command_id,
                context_json: stdin_bytes(64 * 1024)?,
                ..Default::default()
            }
        ),
        Command::Credential(CredentialCommand::Restore {
            account_id,
            expected_revision,
            command_id,
        }) => call!(
            restore_credential,
            CredentialWrite {
                account_id,
                expected_revision,
                command_id,
                context_json: stdin_bytes(64 * 1024)?,
                ..Default::default()
            }
        ),
        Command::Credential(CredentialCommand::Delete {
            account_id,
            expected_revision,
            command_id,
        }) => call!(
            delete_credential,
            CredentialDelete {
                account_id,
                expected_revision,
                command_id,
                ..Default::default()
            }
        ),
        Command::Credential(CredentialCommand::Private(PrivateCredentialCommand::Issue {
            input,
            output: path,
        })) => {
            use std::os::unix::fs::OpenOptionsExt;
            // Reserve the private destination before issuing a capability.
            let mut file = std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(path)
                .map_err(|_| Failure::Local("无法新建私有能力文件"))?;
            let response = client
                .issue_private_grant(PrivateAccountInput {
                    private_json: private_input(input.as_deref())?,
                    ..Default::default()
                })
                .await?
                .into_owned();
            if response.private_json.len() > 64 * 1024 {
                return Err(Failure::Local("能力响应超出预算"));
            }
            let _: trove_management::account_private::GrantReceipt =
                serde_json::from_slice(&response.private_json)
                    .map_err(|_| Failure::Local("能力响应无效"))?;
            file.write_all(&response.private_json)
                .and_then(|_| file.sync_all())
                .map_err(|_| Failure::Local("无法保存私有能力文件"))?;
            Ok(())
        }
        Command::Credential(CredentialCommand::Private(PrivateCredentialCommand::Accept {
            input,
        })) => {
            let response = client
                .accept_private_binding(PrivateAccountInput {
                    private_json: private_input(input.as_deref())?,
                    ..Default::default()
                })
                .await?
                .into_owned();
            if response.private_json.len() > 64 * 1024 {
                return Err(Failure::Local("接纳响应超出预算"));
            }
            let receipt: trove_management::account_private::BindingReceipt =
                serde_json::from_slice(&response.private_json)
                    .map_err(|_| Failure::Local("接纳响应无效"))?;
            output(&receipt)
        }
        Command::Credential(CredentialCommand::Private(PrivateCredentialCommand::Revoke {
            grant_id,
        })) => call!(
            revoke_private_grant,
            PrivateGrantKey {
                grant_id,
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
        Command::Job(JobCommand::Observe { command_id }) => {
            progress::observe(&client, command_id).await
        }
        Command::Job(JobCommand::Progress { command_id }) => call!(
            get_job_progress,
            JobKey {
                command_id,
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
                captured_file: if r.capture_stdin {
                    Some(CapturedFileInput {
                        capture_v1_json: stdin_bytes(64 * 1024)?,
                        media_id: r
                            .media_id
                            .ok_or(Failure::Local("Capture requires --media-id"))?,
                        ..Default::default()
                    })
                } else {
                    None
                }
                .into(),
                ..Default::default()
            };
            if r.capture_stdin {
                return start_capture(&client, request).await;
            }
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
            env_stdin,
            browser_credentials,
        }) => call!(
            register_plugin,
            PluginRegistration {
                plugin_id,
                artifact,
                executable,
                env: if env_stdin {
                    serde_json::from_slice(&stdin_bytes(64 * 1024)?)
                        .map_err(|_| Failure::Local("stdin 必须为环境变量字符串映射 JSON"))?
                } else {
                    Default::default()
                },
                browser_credentials_json: browser_credentials
                    .as_deref()
                    .map(|path| declaration_file(
                        path,
                        trove_browser_contract::rules::MAX_RULE_BYTES
                    ))
                    .transpose()?
                    .unwrap_or_default(),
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

async fn start_capture(client: &rpc::UnixClient, request: Start) -> Result<(), Failure> {
    let command_id = request.command_id.clone();
    let running = client.start_job(request);
    tokio::pin!(running);
    tokio::select! {
        result = &mut running => output(&result?.into_owned()),
        signal = tokio::signal::ctrl_c() => {
            // Keep the original Start observer until completion even when the
            // explicit cancellation RPC fails. Neither response is replayed.
            let cancelled = client.cancel_job(JobKey { command_id, ..Default::default() }).await;
            let finished = running.await;
            let primary = finished.map(|_| ()).map_err(Failure::from);
            let cleanup = cancelled.map(|_| ()).map_err(Failure::from);
            match (primary, cleanup) {
                (Err(cause), Err(cleanup)) => Err(Failure::Cleanup { cause: Box::new(cause), cleanup: Box::new(cleanup) }),
                (Err(error), Ok(())) | (Ok(()), Err(error)) => Err(error),
                (Ok(()), Ok(())) => {
                    signal.map_err(|_| Failure::Local("Cannot observe interruption"))?;
                    Err(Failure::Local("Cancelled and joined the original capture execution"))
                }
            }
        }
    }
}

#[cfg(test)]
mod credential_arguments {
    use super::*;

    #[test]
    fn account_query_requires_typed_stdin_and_cancels_the_original_command() {
        let args = ["trove", "--socket", "/fixture.sock", "query", "resolve"];
        assert!(Cli::try_parse_from(args).is_err());
        assert!(matches!(
            Cli::try_parse_from(args.into_iter().chain(["--stdin"]))
                .unwrap()
                .command,
            Command::Query(QueryCommand::Resolve { stdin: true })
        ));
        for forbidden in ["--context-json", "--credential", "--anonymous"] {
            assert!(Cli::try_parse_from(args.into_iter().chain(["--stdin", forbidden])).is_err());
        }
        let id = "34ab8900-9d8b-48d2-b0cb-40b7b2173ac1";
        assert!(matches!(
            Cli::try_parse_from(["trove", "--socket", "/fixture.sock", "query", "cancel", id])
                .unwrap()
                .command,
            Command::Query(QueryCommand::Cancel { command_id }) if command_id == id
        ));
        let json = serde_json::json!({
            "commandId": id,
            "accountId": "a6afbb6a-6d3b-497c-9f8a-01c421f70d3b",
            "providerId": "trove.session",
            "expectedArtifact": "fixture-artifact",
            "target": "task:8827891",
            "route": {"direct": true}
        });
        for (name, value) in [
            ("contextJson", serde_json::json!("e30=")),
            ("credentials", serde_json::json!({"token": "override"})),
            ("anonymous", serde_json::json!(true)),
        ] {
            let mut rejected = json.clone();
            rejected[name] = value;
            assert!(serde_json::from_value::<AccountResolve>(rejected).is_err());
        }
        let input: AccountResolve = serde_json::from_value(json).unwrap();
        let input = trove_management::query::ResolveAccount::try_from(input).unwrap();
        assert_eq!(input.target, "task:8827891");
        assert_eq!(input.command_id.to_string(), id);
    }

    #[test]
    fn job_progress_requires_only_one_job_id() {
        let base = ["trove", "--socket", "/fixture.sock", "job", "progress"];
        assert!(Cli::try_parse_from(base).is_err());
        assert!(matches!(
            Cli::try_parse_from(base.into_iter().chain(["command"]))
                .unwrap()
                .command,
            Command::Job(JobCommand::Progress { command_id }) if command_id == "command"
        ));
        for extra in [
            vec!["another"],
            vec!["--account", "account"],
            vec!["--watch"],
        ] {
            assert!(Cli::try_parse_from(base.into_iter().chain(["command"]).chain(extra)).is_err());
        }
    }

    #[test]
    fn browser_watch_live_status_is_a_separate_read_without_capture_arguments() {
        let args = ["trove", "--socket", "/fixture.sock", "credential", "watch"];
        assert!(matches!(
            Cli::try_parse_from(args.into_iter().chain(["live-status"]))
                .unwrap()
                .command,
            Command::Credential(CredentialCommand::Watch(BrowserWatchCommand::LiveStatus))
        ));
        assert!(matches!(
            Cli::try_parse_from(args.into_iter().chain(["status"]))
                .unwrap()
                .command,
            Command::Credential(CredentialCommand::Watch(BrowserWatchCommand::Status))
        ));
        for flag in [
            "--browser-id",
            "--tab-id",
            "--cookie",
            "--capture",
            "--native-directory",
        ] {
            assert!(
                Cli::try_parse_from(args.into_iter().chain(["live-status", flag, "synthetic"]))
                    .is_err()
            );
        }
    }

    #[test]
    fn scan_publication_arguments_require_explicit_bounded_targets() {
        let base = [
            "trove",
            "--socket",
            "/fixture.sock",
            "scan",
            "publication",
            "command",
            "0",
        ];
        assert!(matches!(
            Cli::try_parse_from(base).unwrap().command,
            Command::Scan(ScanCommand::Publication {
                targets: false,
                limit: 128,
                record_ordinal: 0,
                ..
            })
        ));
        let cli = Cli::try_parse_from(base.into_iter().chain([
            "--targets",
            "--after",
            "key",
            "--limit",
            "1",
        ]))
        .unwrap();
        assert!(matches!(cli.command,
            Command::Scan(ScanCommand::Publication { targets: true, after, limit: 1, .. }) if after == "key"));
        assert!(Cli::try_parse_from(base.into_iter().chain(["--targets"])).is_ok());
        for flags in [
            vec!["--after", "key"],
            vec!["--limit", "1"],
            vec!["--targets", "--limit", "0"],
            vec!["--targets", "--limit", "129"],
        ] {
            assert!(Cli::try_parse_from(base.into_iter().chain(flags)).is_err());
        }
    }

    #[test]
    fn plugin_registration_environment_uses_only_explicit_stdin() {
        let args = [
            "trove",
            "--socket",
            "/fixture.sock",
            "plugin",
            "register",
            "management-fixture",
            "v1",
            "/fixture-plugin",
        ];
        assert!(matches!(
            Cli::try_parse_from(args).unwrap().command,
            Command::Plugin(PluginCommand::Register {
                env_stdin: false,
                ..
            })
        ));
        assert!(matches!(
            Cli::try_parse_from(args.into_iter().chain(["--env-stdin"]))
                .unwrap()
                .command,
            Command::Plugin(PluginCommand::Register {
                env_stdin: true,
                ..
            })
        ));
        assert!(Cli::try_parse_from(args.into_iter().chain(["--env", "KEY=value"])).is_err());
        assert!(Cli::try_parse_from(args.into_iter().chain(["--env-stdin", "KEY=value"])).is_err());
        assert!(matches!(
            Cli::try_parse_from(args.into_iter().chain(["--browser-credentials", "/declaration.json"]))
                .unwrap()
                .command,
            Command::Plugin(PluginCommand::Register {
                browser_credentials: Some(path),
                ..
            }) if path == std::path::Path::new("/declaration.json")
        ));
        assert!(Cli::try_parse_from(args.into_iter().chain(["--browser-credentials"])).is_err());
    }

    #[test]
    fn browser_declaration_file_rejects_empty_and_over_budget_inputs() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("declaration.json");
        std::fs::write(&path, b"{}").unwrap();
        assert_eq!(declaration_file(&path, 2).unwrap(), b"{}");
        assert!(declaration_file(&path, 1).is_err());
        std::fs::write(&path, b"").unwrap();
        assert!(declaration_file(&path, 2).is_err());
    }

    #[test]
    fn browser_refresh_takes_only_typed_stdin_and_no_secret_arguments() {
        let prepare = [
            "trove",
            "--socket",
            "/fixture.sock",
            "credential",
            "prepare-browser",
        ];
        assert!(Cli::try_parse_from(prepare).is_err());
        assert!(matches!(
            Cli::try_parse_from(prepare.into_iter().chain(["account"])).unwrap().command,
            Command::Credential(CredentialCommand::PrepareBrowser { account_id }) if account_id == "account"
        ));
        let args = [
            "trove",
            "--socket",
            "/fixture.sock",
            "credential",
            "refresh-browser",
        ];
        assert!(matches!(
            Cli::try_parse_from(args).unwrap().command,
            Command::Credential(CredentialCommand::RefreshBrowser)
        ));
        for extra in ["account", "--cookie", "--user-agent", "--expected-revision"] {
            assert!(Cli::try_parse_from(args.into_iter().chain([extra, "synthetic"])).is_err());
        }
        let refresh = serde_json::json!({
            "version": 1, "request_id": "00000000-0000-4000-8000-000000000002",
            "session_id": "00000000-0000-4000-8000-000000000003",
            "provider": "trove.new-json-site", "origin": "https://new-json-site.invalid",
            "rule_ref": {"provider":"trove.new-json-site", "artifact":"v1", "declaration_digest":"a".repeat(64)},
            "captured_at_ms": 1000, "expires_at_ms": 2000,
            "materials": [
                {"id":"cookie","value":{"kind":"text","value":"auth_token=synthetic"}},
                {"id":"user_agent","value":{"kind":"text","value":"fixture"}}
            ]
        });
        let original = RefreshBrowserCredentialRequest {
            account_id: "00000000-0000-4000-8000-000000000001".into(),
            expected_node_id: "owner-fixture".into(),
            expected_account_revision: 1,
            expected_credential_revision: 0,
            refresh_json: serde_json::to_vec(&refresh).unwrap(),
            ..Default::default()
        };
        let request: RefreshBrowserCredentialRequest =
            serde_json::from_slice(&serde_json::to_vec(&original).unwrap()).unwrap();
        assert_eq!(request, original);
        assert_eq!(request.expected_account_revision, 1);
        assert_eq!(request.expected_credential_revision, 0);
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&request.refresh_json).unwrap(),
            refresh
        );
    }

    #[test]
    fn native_browser_sign_in_requires_explicit_profile_tab_and_page_without_secret_flags() {
        let args = [
            "trove",
            "--socket",
            "/fixture.sock",
            "credential",
            "browser",
            "account",
            "--extension-origin",
            "chrome-extension://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "--page-url",
            "https://provider.example/home",
            "--browser-id",
            "10000000-0000-4000-8000-000000000001",
            "--tab-id",
            "7",
        ];
        let parsed = Cli::try_parse_from(args).unwrap();
        assert!(matches!(
            parsed.command,
            Command::Credential(CredentialCommand::Browser {
                tab_id: 7,
                native_directory: None,
                ..
            })
        ));
        for flag in ["--page-url", "--browser-id", "--tab-id"] {
            let index = args.iter().position(|item| *item == flag).unwrap();
            let missing: Vec<_> = args
                .iter()
                .enumerate()
                .filter_map(|(i, value)| (i != index && i != index + 1).then_some(*value))
                .collect();
            assert!(Cli::try_parse_from(missing).is_err());
        }
        for extra in ["--cookie", "--user-agent", "--context-stdin", "--token"] {
            assert!(Cli::try_parse_from(args.into_iter().chain([extra, "synthetic"])).is_err());
        }
        for (provider, cookie) in [
            ("trove.beta", "BETA_SESS=synthetic"),
            ("trove.gamma", "session_id=synthetic"),
        ] {
            let envelope = serde_json::json!({
                "version":1, "request_id":"00000000-0000-4000-8000-000000000002",
                "session_id":"00000000-0000-4000-8000-000000000003", "provider":provider,
                "origin":"https://fixture.invalid", "captured_at_ms":1000, "expires_at_ms":2000,
                "rule_ref":{"provider":provider,"artifact":"v1","declaration_digest":"a".repeat(64)},
                "materials":[
                    {"id":"cookie","value":{"kind":"text","value":cookie}},
                    {"id":"user_agent","value":{"kind":"text","value":"fixture"}}
                ]
            });
            let input = RefreshBrowserCredentialRequest {
                account_id: "00000000-0000-4000-8000-000000000001".into(),
                expected_node_id: "owner-fixture".into(),
                expected_account_revision: 1,
                refresh_json: serde_json::to_vec(&envelope).unwrap(),
                ..Default::default()
            };
            let request: RefreshBrowserCredentialRequest =
                serde_json::from_slice(&serde_json::to_vec(&input).unwrap()).unwrap();
            assert_eq!(request, input);
            let received: serde_json::Value =
                serde_json::from_slice(&request.refresh_json).unwrap();
            assert_eq!(received["provider"], provider);
            assert_eq!(received["materials"][0]["value"]["value"], cookie);
            assert_eq!(received["materials"][1]["value"]["value"], "fixture");
        }
    }

    #[test]
    fn manual_browser_requires_absolute_new_file_and_only_public_arguments() {
        let args = [
            "trove",
            "--socket",
            "/fixture.sock",
            "credential",
            "browser-manual",
            "account",
            "--extension-origin",
            "chrome-extension://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "--connection-file",
            "/private/new-connection",
        ];
        assert!(matches!(
            Cli::try_parse_from(args).unwrap().command,
            Command::Credential(CredentialCommand::BrowserManual {
                account_id,
                connection_file,
                ..
            }) if account_id == "account" && connection_file == std::path::Path::new("/private/new-connection")
        ));
        for flag in ["--extension-origin", "--connection-file"] {
            let index = args.iter().position(|item| *item == flag).unwrap();
            let missing: Vec<_> = args
                .iter()
                .enumerate()
                .filter_map(|(i, value)| (i != index && i != index + 1).then_some(*value))
                .collect();
            assert!(Cli::try_parse_from(missing).is_err());
        }
        let mut relative = args;
        relative[9] = "relative-connection";
        assert!(Cli::try_parse_from(relative).is_err());
        for flag in [
            "--token",
            "--cookie",
            "--context-stdin",
            "--page-url",
            "--browser-id",
            "--tab-id",
            "--native-directory",
            "--listen",
        ] {
            assert!(Cli::try_parse_from(args.into_iter().chain([flag, "synthetic"])).is_err());
        }
    }

    #[test]
    fn capture_stdin_has_one_identity_and_no_context_or_local_fallback() {
        let base = [
            "trove",
            "--socket",
            "/fixture.sock",
            "job",
            "start",
            "command",
        ];
        let good = [
            "--anonymous",
            "--direct",
            "--capture-stdin",
            "--media-id",
            "media-id",
        ];
        assert!(Cli::try_parse_from(base.into_iter().chain(good)).is_ok());
        for bad in [
            vec![
                "--anonymous",
                "--local",
                "--capture-stdin",
                "--media-id",
                "id",
            ],
            vec!["--anonymous", "--direct", "--capture-stdin"],
            vec!["--anonymous", "--direct", "--media-id", "id"],
            vec![
                "--account",
                "account",
                "--direct",
                "--capture-stdin",
                "--media-id",
                "id",
            ],
            vec![
                "--anonymous",
                "--direct",
                "--capture-stdin",
                "--media-id",
                "id",
                "--context-stdin",
            ],
        ] {
            assert!(Cli::try_parse_from(base.into_iter().chain(bad)).is_err());
        }
        assert!(
            Cli::try_parse_from(base.into_iter().chain([
                "--anonymous",
                "--local",
                "--context-stdin"
            ]))
            .is_ok()
        );
    }

    #[test]
    fn writes_require_explicit_expected_revision() {
        for command in ["put", "delete", "resolve", "restore"] {
            let args = [
                "trove",
                "--socket",
                "/fixture.sock",
                "credential",
                command,
                "account",
            ];
            assert!(Cli::try_parse_from(args).is_err());
            let cli = Cli::try_parse_from(args.into_iter().chain([
                "--expected-revision",
                "0",
                "--command-id",
                "00000000-0000-4000-8000-000000000001",
            ]))
            .unwrap();
            assert!(matches!(
                cli.command,
                Command::Credential(CredentialCommand::Put {
                    expected_revision: 0,
                    ..
                }) | Command::Credential(CredentialCommand::Delete {
                    expected_revision: 0,
                    ..
                }) | Command::Credential(CredentialCommand::Resolve {
                    expected_revision: 0,
                    ..
                }) | Command::Credential(CredentialCommand::Restore {
                    expected_revision: 0,
                    ..
                })
            ));
        }
        assert!(
            Cli::try_parse_from([
                "trove",
                "--socket",
                "/fixture.sock",
                "credential",
                "status",
                "account"
            ])
            .is_ok()
        );
    }
}
