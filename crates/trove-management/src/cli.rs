use clap::{Args, Parser, Subcommand};
use connectrpc::{client::ClientTransport, http_body::Body};
use std::{
    future::Future,
    io::{self, Read, Write},
    path::PathBuf,
    process::ExitCode,
};
use trove_management::{api::*, rpc};
#[path = "cli/browser_credentials.rs"]
mod browser_credentials;
#[path = "cli/catalog.rs"]
mod catalog;
#[path = "cli/connection.rs"]
mod connection;
#[path = "cli/enrich.rs"]
mod enrich;
#[path = "cli/inventory_read.rs"]
mod inventory_read;
#[path = "cli/media_feed.rs"]
mod media_feed;
#[path = "cli/operations.rs"]
mod operations;
#[path = "cli/private_pull.rs"]
mod private_pull;
#[path = "cli/progress.rs"]
mod progress;
#[path = "cli/recently_deleted.rs"]
mod recently_deleted;
#[path = "cli/replies.rs"]
mod replies;
#[path = "cli/similar_media.rs"]
mod similar_media;
#[path = "cli/subscriptions.rs"]
mod subscriptions;

const RECORD_KINDS: [&str; 3] = ["account", "source", "subscription-provider-route"];

#[derive(Parser)]
#[command(
    name = "trove",
    about = "通过类型化 Connect 管理 Trove；JSON 结果写 stdout"
)]
struct Cli {
    #[command(flatten)]
    connection: connection::Connection,
    #[command(subcommand)]
    command: Command,
}

impl Cli {
    fn try_parse_from<I, T>(args: I) -> Result<Self, clap::Error>
    where
        I: IntoIterator<Item = T>,
        T: Into<std::ffi::OsString> + Clone,
    {
        use clap::{CommandFactory, error::ErrorKind};
        // Reject a misplaced private URL before clap can quote it in a usage error.
        let args: Vec<std::ffi::OsString> = args.into_iter().map(Into::into).collect();
        if let Some(index) = args.windows(2).position(|pair| {
            pair[0] == "routes" && (pair[1] == "subscribe" || pair[1] == "refresh")
        }) && args[index + 2..]
            .iter()
            .any(|value| value.to_string_lossy().contains("://"))
        {
            return Err(Self::command().error(
                ErrorKind::InvalidValue,
                "route subscription URLs are accepted only on stdin",
            ));
        }
        let feed = args.iter().any(|arg| arg == "media-feed");
        let cli = <Self as Parser>::try_parse_from(args).map_err(|error| {
            if feed && error.use_stderr() {
                return Self::command().error(error.kind(), "media-feed 仅接受 --stdin");
            }
            error
        })?;
        let sync = matches!(
            cli.command,
            Command::Credential(CredentialCommand::Private(
                PrivateCredentialCommand::Sync { .. }
            ))
        );
        if sync && cli.connection.specified() {
            return Err(Self::command().error(
                ErrorKind::ArgumentConflict,
                "private sync reads its local management_socket from private input",
            ));
        }
        let inventory_read = matches!(&cli.command, Command::AccountInventoryRead(_));
        if inventory_read && cli.connection.specified() {
            return Err(Self::command().error(
                ErrorKind::ArgumentConflict,
                "account-inventory-read connects to the private --issuer endpoint",
            ));
        }
        if cli.connection.socket.is_none()
            && cli.connection.specified()
            && (matches!(&cli.command, Command::Catalog(args) if !args.remote_readable())
                || matches!(
                    &cli.command,
                    Command::AccountInventory { .. }
                        | Command::MediaFeed { .. }
                        | Command::Maintenance { .. }
                ))
        {
            return Err(
                Self::command().error(ErrorKind::ArgumentConflict, connection::LOCAL_ONLY_MESSAGE)
            );
        }
        let library_only = matches!(&cli.command, Command::Catalog(args) if args.is_search());
        cli.connection.validate(library_only).map_err(|message| {
            Self::command().error(ErrorKind::MissingRequiredArgument, message)
        })?;
        let profile_command = matches!(cli.command, Command::Profile(_));
        if profile_command && cli.connection.specified() {
            return Err(Self::command().error(
                ErrorKind::ArgumentConflict,
                "profile list/check reads its named configuration",
            ));
        }
        if !sync && !profile_command && !inventory_read && !cli.connection.specified() {
            return Err(Self::command().error(
                ErrorKind::MissingRequiredArgument,
                "one of --socket, --remote or --profile is required",
            ));
        }
        Ok(cli)
    }
}

#[derive(Subcommand)]
enum Command {
    #[command(about = "从 stdin 读取节点维护编排、触发、取消或报告命令；使用本机管理 socket")]
    Maintenance {
        #[arg(long, required = true)]
        stdin: bool,
    },
    #[command(subcommand, about = "列出或验证本机的远程连接配置")]
    Profile(connection::ProfileCommand),
    #[command(about = "分页读取订阅、凭据、负载、线路与存储摘要")]
    StatusDigest(operations::DigestArgs),
    #[command(subcommand, about = "管理 Catalog 订阅、回填窗口与节点运行记录")]
    Subscription(subscriptions::SubscriptionCommand),
    #[command(about = "从 stdin 读取账号清单、对账或套餐级命令；使用本机管理 socket")]
    AccountInventory {
        #[arg(long, required = true, help = "读取包含 command_id 和 action 的 JSON")]
        stdin: bool,
    },
    #[command(about = "从 stdin 读取 RSS 单集导入授权或日历刷新命令；使用本机管理 socket")]
    MediaFeed {
        #[arg(long, required = true)]
        stdin: bool,
    },
    #[command(about = "在 NAS 的私有账号端点分页读取获授权的账号清单")]
    AccountInventoryRead(inventory_read::Args),
    #[command(about = "公开人物、站点身份、作品和标签；复用 Library 的平台 Connect")]
    Catalog(catalog::CatalogArgs),
    #[command(
        about = "4 阶段可断点续传元信息补全工作流（scan/fetch/preview/resolve/apply/status/cancel）"
    )]
    Enrich(enrich::EnrichArgs),
    #[command(subcommand, about = "管理库中的最近删除")]
    RecentlyDeleted(recently_deleted::Command),
    #[command(about = "检查、原子收敛、撤销、忽略或清理相似媒体")]
    SimilarMedia(similar_media::SimilarMediaArgs),
    #[command(subcommand)]
    Query(QueryCommand),
    #[command(subcommand)]
    Session(SessionCommand),
    #[command(subcommand)]
    Operation(ExternalCommand),
    #[command(about = "从 stdin 读取 Mutation JSON，按命令 ID 和预期版本提交")]
    Mutate,
    Get {
        #[arg(value_parser = RECORD_KINDS)]
        kind: String,
        id: String,
    },
    Lookup {
        #[arg(value_parser = RECORD_KINDS)]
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
#[derive(Subcommand)]
enum QueryCommand {
    #[command(about = "stdin 读取 PageMetadataQuery；按指定线路只读查询页面元数据")]
    Page {
        #[arg(
            long,
            required = true,
            help = "从 stdin 读取类型化查询，不接受账户、凭据、headers 或 context"
        )]
        stdin: bool,
    },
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
    #[command(
        about = "Read typed ExternalPublish from stdin; pin the Ready version for durable ingest"
    )]
    Publish,
}
#[derive(Args)]
struct ListArgs {
    #[arg(value_parser = RECORD_KINDS)]
    kind: String,
    #[arg(long, default_value = "")]
    after: String,
    #[arg(long, default_value_t = 64)]
    limit: u32,
    #[arg(long, default_value = "")]
    workspace: String,
    #[arg(long, default_value = "")]
    provider: String,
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
    #[command(about = "从签发端读取所选账号和接收成员的 credentials 持久确认")]
    AckStatus {
        #[arg(long)]
        input: Option<PathBuf>,
    },
    #[command(about = "从目的机的真实本地 Management 拉取已接纳的 credentials；默认读取私有 stdin")]
    Sync {
        #[arg(long)]
        input: Option<PathBuf>,
        #[arg(long)]
        watch: bool,
    },
    #[command(about = "撤销目的端的单向账号接纳；从私有 stdin 读取关系及修订")]
    RevokePull {
        #[arg(long)]
        input: Option<PathBuf>,
    },
    #[command(about = "读取 GrantRequest；能力输出到新建的 0600 文件，不输出到终端")]
    Issue {
        #[arg(long)]
        input: Option<PathBuf>,
        #[arg(long)]
        output: PathBuf,
    },
    #[command(about = "读取本地接纳配置，在同一事务登记账号、关系并开始 Bootstrap")]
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
    #[command(about = "从 stdin 读取 Submit JSON，默认立即启动；start=false 可延后启动")]
    Submit,
    Start(StartArgs),
    #[command(about = "重试失败的非订阅任务；若插件版本已更新则自动在同源上用新版插件启动新任务")]
    Retry(RetryArgs),
    #[command(about = "补投影已下载但尚未写入 Catalog 的目标（零重新下载）")]
    RepairProjections {
        #[arg(long, value_name = "COMMAND_ID")]
        command_id: Option<String>,
    },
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
    #[command(about = "暂停任务并保留进度，手动启动后恢复")]
    Pause {
        command_id: String,
    },
    #[command(about = "按原 command_id 恢复已暂停的任务并保留已下载进度")]
    Resume {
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
        #[arg(
            long,
            value_name = "pending|queued|running|paused|completed|cancelled|failed"
        )]
        state: Option<String>,
        #[arg(long, value_name = "PROVIDER_ID")]
        provider: Option<String>,
        #[arg(long)]
        newest_first: bool,
        #[arg(long, value_name = "capture|subscription|source|non_subscription")]
        origin: Option<String>,
    },
    #[command(about = "按过滤条件分页查看作业目标明细（至多 128 条）")]
    Targets {
        command_id: String,
        #[arg(
            long,
            default_value = "all",
            value_parser = operations::job_target_filter,
            value_name = "active|failed|all"
        )]
        filter: JobTargetFilter,
        #[arg(long, default_value_t = 50, value_parser = clap::value_parser!(u32).range(0..=128))]
        limit: u32,
        #[arg(long, default_value = "")]
        after: String,
    },
    #[command(about = "分页查看作业逐件脱敏结果及保留范围")]
    Results {
        command_id: String,
        #[arg(long, default_value = "")]
        after: String,
        #[arg(long, default_value_t = 64, value_parser = clap::value_parser!(u32).range(1..=128))]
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
#[derive(Args)]
#[command(group(clap::ArgGroup::new("route").required(false).args(["local", "direct", "node", "pool"])))]
struct RetryArgs {
    command_id: String,
    #[arg(long)]
    local: bool,
    #[arg(long)]
    direct: bool,
    #[arg(long)]
    node: Option<String>,
    #[arg(long)]
    pool: Option<String>,
    #[arg(long, help = "接纳后立即返回 Job JSON，不等待执行结束")]
    return_on_admission: bool,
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
    #[command(about = "读取工作区内由本节点执行的订阅提供方线路")]
    Provider {
        provider: String,
        #[arg(long)]
        workspace: Option<String>,
    },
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
    #[command(about = "Read one private HTTPS URL from stdin and fetch it on this host")]
    Subscribe {
        subscription_id: String,
        #[arg(long, default_value_t = 19001, value_parser = clap::value_parser!(u16).range(1..))]
        first_port: u16,
        #[command(flatten)]
        via: RouteFetchArgs,
    },
    #[command(about = "Fetch the stored URL again on this host")]
    Refresh {
        subscription_id: String,
        #[command(flatten)]
        via: RouteFetchArgs,
    },
}
#[derive(Args)]
#[group(required = true, multiple = false)]
struct RouteFetchArgs {
    #[arg(long)]
    direct: bool,
    #[arg(long)]
    node: Option<String>,
}
impl RouteFetchArgs {
    fn choice(self) -> RouteChoice {
        RouteChoice {
            selection: Some(match self.node {
                Some(node) => route_choice::Selection::Node(node),
                None => route_choice::Selection::Direct(self.direct),
            }),
            ..Default::default()
        }
    }
}

fn route_url(bytes: Vec<u8>) -> Result<String, Failure> {
    const INVALID: Failure = Failure::Local("expected one HTTPS subscription URL on stdin");
    let mut url = String::from_utf8(bytes).map_err(|_| INVALID)?;
    if url.ends_with('\n') {
        url.pop();
        if url.ends_with('\r') {
            url.pop();
        }
    }
    if !url.starts_with("https://") || url.len() > 8192 || url.chars().any(char::is_whitespace) {
        return Err(INVALID);
    }
    Ok(url)
}

#[derive(Subcommand)]
enum LogCommand {
    Status,
    Filter {
        filter: String,
    },
    #[command(about = "按条件分页读取宿主日志")]
    Query {
        #[command(flatten)]
        filters: operations::LogArgs,
        #[arg(long, default_value_t = 32, value_parser = clap::value_parser!(u32).range(0..=128))]
        limit: u32,
        #[arg(
            long,
            help = "返回最近 limit 条匹配日志（时间升序）；不可与 --after 同时使用"
        )]
        tail: bool,
    },
    #[command(about = "跟随符合条件的宿主日志，每行输出一个 JSON 事件，Ctrl-C 结束")]
    Tail(operations::LogArgs),
}
#[derive(Debug)]
enum Failure {
    Sync(private_pull::Problem),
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
    use rustix::fs::{Mode, OFlags, open};
    let file = std::fs::File::from(
        open(
            path,
            OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NONBLOCK,
            Mode::empty(),
        )
        .map_err(|_| Failure::Local("无法读取私有输入文件"))?,
    );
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

fn decode_page_query(bytes: &[u8]) -> Result<PageMetadataQuery, Failure> {
    // Generated protobuf JSON accepts unknown fields. Keep this stdin boundary
    // strict, including the route, before constructing the typed wire request.
    #[derive(serde::Deserialize)]
    #[serde(rename_all = "camelCase", deny_unknown_fields)]
    struct Input {
        #[serde(alias = "command_id")]
        command_id: String,
        #[serde(alias = "provider_id")]
        provider_id: String,
        #[serde(alias = "expected_artifact")]
        expected_artifact: String,
        url: String,
        route: Route,
    }
    #[derive(serde::Deserialize)]
    #[serde(rename_all = "camelCase", deny_unknown_fields)]
    enum Route {
        Direct(bool),
        Node(String),
        Pool(String),
    }
    let input: Input = serde_json::from_slice(bytes)
        .map_err(|_| Failure::Local("stdin 必须为严格的 PageMetadataQuery JSON"))?;
    let selection = match input.route {
        Route::Direct(value) => route_choice::Selection::Direct(value),
        Route::Node(value) => route_choice::Selection::Node(value),
        Route::Pool(value) => route_choice::Selection::Pool(value),
    };
    let request = PageMetadataQuery {
        command_id: input.command_id,
        provider_id: input.provider_id,
        expected_artifact: input.expected_artifact,
        url: input.url,
        route: Some(RouteChoice {
            selection: Some(selection),
            ..Default::default()
        })
        .into(),
        ..Default::default()
    };
    trove_management::query::PageMetadataQuery::try_from(request.clone())
        .map_err(|_| Failure::Local("页面查询的命令 ID、Provider、制品、URL 或线路无效"))?;
    Ok(request)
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
    let cli = Cli::try_parse_from(std::env::args_os()).unwrap_or_else(|error| error.exit());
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
        Failure::Sync(problem) => problem.report(),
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
                Some(id) => eprintln!("操作失败；error_id={id} code={}", error.code.as_str()),
                None => eprintln!("连接或协议失败；code={:?}", error.code),
            }
        }
    }
}
fn workspace(value: Option<String>, default: Option<String>) -> Result<String, Failure> {
    value
        .or(default)
        .filter(|v| !v.is_empty())
        .ok_or(Failure::Local(
            "缺少 --workspace 或 profile.default_workspace",
        ))
}

async fn run(mut cli: Cli) -> Result<(), Failure> {
    if let Command::Profile(command) = cli.command {
        return cli.connection.profile_command(command).await;
    }
    let workspace = cli.connection.resolve()?;
    match cli.command {
        Command::Credential(CredentialCommand::Private(PrivateCredentialCommand::Sync {
            input,
            watch,
        })) => private_pull::run(input.as_deref(), watch)
            .await
            .map_err(Failure::Sync),
        Command::Catalog(args) => catalog::run(&cli.connection, args, workspace).await,
        Command::MediaFeed { .. } => media_feed::run(cli.connection.local_socket()?).await,
        Command::AccountInventoryRead(args) => inventory_read::run(args).await,
        Command::Credential(CredentialCommand::Browser {
            account_id,
            extension_origin,
            page_url,
            browser_id,
            tab_id,
            native_directory,
        }) => {
            let client = rpc::connect(cli.connection.local_socket()?).await?;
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
            let client = rpc::connect(cli.connection.local_socket()?).await?;
            browser_credentials::run_manual(client, account_id, extension_origin, connection_file)
                .await
        }
        command => {
            if let Some(socket) = cli.connection.socket.as_deref() {
                return run_management(rpc::connect(socket).await?, command, workspace).await;
            }
            if matches!(
                command,
                Command::Credential(CredentialCommand::Private(_) | CredentialCommand::Watch(_))
            ) {
                return Err(connection::LOCAL_ONLY);
            }
            let (library, client) = cli.connection.remote_clients()?;
            let result = run_management(client, command, workspace).await;
            library.close().await;
            result
        }
    }
}

async fn run_management<T>(
    client: ManagementServiceClient<T>,
    command: Command,
    workspace: Option<String>,
) -> Result<(), Failure>
where
    T: ClientTransport<ResponseBody: Body<Error: std::fmt::Display> + Unpin>,
{
    macro_rules! call {
        ($method:ident, $request:expr) => {
            output(&client.$method($request).await?.into_owned())
        };
        ($method:ident, $request:expr, $validate:path) => {{
            let reply = client.$method($request).await?.into_owned();
            $validate(&reply)?;
            output(&reply)
        }};
    }
    match command {
        Command::StatusDigest(args) => {
            if args.active {
                operations::active_digest(&client, args, workspace).await
            } else {
                call!(get_status_digest, args.into())
            }
        }
        Command::Subscription(command) => subscriptions::run(&client, command, workspace).await,
        Command::Enrich(args) => enrich::run(&client, args, workspace).await,
        Command::RecentlyDeleted(command) => {
            recently_deleted::run(&client, command, workspace).await
        }
        Command::SimilarMedia(args) => similar_media::run(&client, args, workspace).await,
        Command::Maintenance { stdin: _ } => {
            let reply = client
                .maintenance(MaintenanceInput {
                    json: stdin_bytes(trove_management::maintenance::MAX_REQUEST_BYTES)?,
                    ..Default::default()
                })
                .await?
                .into_owned();
            let result: trove_management::maintenance::Reply =
                serde_json::from_slice(&reply.json).map_err(|_| Failure::Local("维护回执无效"))?;
            output(&result)
        }
        Command::AccountInventory { stdin: _ } => {
            let private_json = stdin_bytes(512 * 1024)?;
            let command: trove_management::account_inventory::Command =
                serde_json::from_slice(&private_json)
                    .map_err(|_| Failure::Local("账号清单请求格式无效"))?;
            command
                .action
                .validate_page_size()
                .map_err(Failure::Local)?;
            let reply = client
                .account_inventory(PrivateAccountInput {
                    private_json,
                    ..Default::default()
                })
                .await?
                .into_owned();
            let result: trove_management::account_inventory::Reply =
                serde_json::from_slice(&reply.private_json)
                    .map_err(|_| Failure::Local("账号清单回执无效"))?;
            output(&result)
        }
        Command::Logs(LogCommand::Query {
            filters,
            limit,
            tail,
        }) => {
            let (filter, after) = filters.into_filter_and_cursor();
            call!(
                query_logs,
                QueryLogsRequest {
                    filter: Some(filter).into(),
                    after,
                    limit,
                    tail,
                    ..Default::default()
                }
            )
        }
        Command::Logs(LogCommand::Tail(filters)) => operations::tail(&client, filters).await,
        Command::Catalog(_)
        | Command::MediaFeed { .. }
        | Command::AccountInventoryRead(_)
        | Command::Profile(_)
        | Command::Credential(
            CredentialCommand::Browser { .. } | CredentialCommand::BrowserManual { .. },
        ) => Err(connection::LOCAL_ONLY),
        Command::Query(QueryCommand::Page { stdin: _ }) => {
            let request = decode_page_query(&stdin_bytes(1024 * 1024)?)?;
            let command_id = request.command_id.clone();
            let result = await_page_query(
                client.query_page_metadata(request),
                || async {
                    client
                        .cancel_page_metadata_query(PageMetadataQueryId {
                            command_id: command_id.clone(),
                            ..Default::default()
                        })
                        .await
                        .map(|_| ())
                },
                tokio::signal::ctrl_c(),
            )
            .await?;
            output(&result.into_owned())
        }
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
            },
            replies::record
        ),
        Command::Operation(ExternalCommand::Select) => {
            let request = stdin_json::<ExternalSelect>()?;
            replies::binding(&request.execution.binding)?;
            call!(select_operation, request, replies::operation)
        }
        Command::Operation(ExternalCommand::Quote) => {
            call!(
                quote_operation,
                stdin_json::<ExternalQuote>()?,
                replies::operation
            )
        }
        Command::Operation(ExternalCommand::Confirm) => {
            call!(
                confirm_operation,
                stdin_json::<ExternalConfirm>()?,
                replies::operation
            )
        }
        Command::Operation(ExternalCommand::Dispatch) => {
            call!(
                dispatch_operation,
                stdin_json::<ExternalDispatch>()?,
                replies::operation
            )
        }
        Command::Operation(ExternalCommand::Cancel) => {
            call!(
                cancel_operation,
                stdin_json::<ExternalCancel>()?,
                replies::operation
            )
        }
        Command::Operation(ExternalCommand::Inspect) => {
            call!(
                inspect_operation,
                stdin_json::<ExternalInspect>()?,
                replies::operation
            )
        }
        Command::Operation(ExternalCommand::Publish) => {
            call!(
                publish_operation,
                stdin_json::<ExternalPublish>()?,
                replies::operation
            )
        }
        Command::Operation(ExternalCommand::Get { operation_id }) => call!(
            get_operation,
            ExternalId {
                operation_id,
                ..Default::default()
            },
            replies::operation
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
            },
            replies::operations
        ),
        Command::Mutate => call!(mutate, stdin_json::<Mutation>()?, replies::receipt),
        Command::Get { kind, id } => call!(
            get,
            Key {
                kind,
                id,
                ..Default::default()
            },
            replies::record
        ),
        Command::List(r) => call!(
            list,
            Page {
                kind: r.kind,
                after: r.after,
                limit: r.limit,
                workspace_id: r.workspace,
                provider: r.provider,
                ..Default::default()
            },
            replies::records
        ),
        Command::Changes { after, limit } => call!(
            read_changes,
            ChangesRequest {
                after,
                limit,
                ..Default::default()
            },
            replies::changes
        ),
        Command::ResolveLocal => call!(
            resolve_local_source,
            stdin_json::<ResolveLocal>()?,
            replies::receipt
        ),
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
        Command::Credential(CredentialCommand::Private(PrivateCredentialCommand::Sync {
            ..
        })) => {
            unreachable!("private sync uses the receiver's local socket")
        }
        Command::Credential(CredentialCommand::Private(PrivateCredentialCommand::RevokePull {
            input,
        })) => {
            let reply = client
                .revoke_private_pull(PrivateAccountInput {
                    private_json: private_input(input.as_deref())?,
                    ..Default::default()
                })
                .await?
                .into_owned();
            let revision: u64 = serde_json::from_slice(&reply.private_json)
                .map_err(|_| Failure::Local("撤销回执无效"))?;
            output(&serde_json::json!({"binding_revision":revision}))
        }
        Command::Credential(CredentialCommand::Private(PrivateCredentialCommand::AckStatus {
            input,
        })) => {
            let bytes =
                private_input(input.as_deref().filter(|p| *p != std::path::Path::new("-")))?;
            let request = serde_json::from_slice(&bytes)
                .map_err(|_| Failure::Sync(private_pull::Problem::InvalidInput))?;
            let reply = client
                .private_ack_status(PrivateAccountInput {
                    private_json: bytes,
                    ..Default::default()
                })
                .await
                .map_err(|e| Failure::Sync(private_pull::Problem::rpc(e)))?
                .into_owned();
            let receipt = private_pull::issuer_receipt(&reply.private_json, &request)
                .map_err(Failure::Sync)?;
            output(&receipt)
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
        Command::Job(JobCommand::Pause { command_id }) => call!(
            pause_job,
            JobKey {
                command_id,
                ..Default::default()
            }
        ),
        Command::Job(JobCommand::Resume { command_id }) => call!(
            resume_job,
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
        Command::Job(JobCommand::List {
            after,
            limit,
            state,
            provider,
            newest_first,
            origin,
        }) => call!(
            list_jobs,
            JobPage {
                after,
                limit,
                state,
                provider_id: provider,
                newest_first,
                origin,
                ..Default::default()
            }
        ),
        Command::Job(JobCommand::Targets {
            command_id,
            filter,
            limit,
            after,
        }) => call!(
            list_job_targets,
            ListJobTargetsRequest {
                command_id,
                after_target_key: after,
                limit,
                filter: filter.into(),
                ..Default::default()
            }
        ),
        Command::Job(JobCommand::Results {
            command_id,
            after,
            limit,
        }) => call!(
            list_job_results,
            MappingPage {
                command_id,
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
        Command::Job(JobCommand::RepairProjections { command_id }) => call!(
            repair_projections,
            RepairProjectionsRequest {
                command_id,
                ..Default::default()
            }
        ),
        Command::Job(JobCommand::Retry(r)) => {
            let selection = if r.local {
                Some(route_choice::Selection::Local(true))
            } else if r.direct {
                Some(route_choice::Selection::Direct(true))
            } else if let Some(node) = r.node {
                Some(route_choice::Selection::Node(node))
            } else {
                r.pool.map(route_choice::Selection::Pool)
            };
            let request = RetryJobRequest {
                command_id: r.command_id,
                route: selection
                    .map(|selection| RouteChoice {
                        selection: Some(selection),
                        ..Default::default()
                    })
                    .into(),
                return_on_admission: r.return_on_admission,
                ..Default::default()
            };
            call!(retry_job, request)
        }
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
        Command::Routes(RouteCommand::Provider {
            provider,
            workspace: selected_workspace,
        }) => call!(
            lookup_remote,
            RemoteKey {
                kind: "subscription-provider-route".into(),
                workspace_id: self::workspace(selected_workspace, workspace)?,
                remote_id: provider.clone(),
                provider,
                ..Default::default()
            },
            replies::record
        ),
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
        Command::Routes(RouteCommand::Subscribe {
            subscription_id,
            first_port,
            via,
        }) => call!(
            subscribe_routes,
            RouteSubscribe {
                subscription_id,
                first_port: first_port.into(),
                route: Some(via.choice()).into(),
                url: route_url(stdin_bytes(8192 + 2)?)?,
                ..Default::default()
            }
        ),
        Command::Routes(RouteCommand::Refresh {
            subscription_id,
            via,
        }) => call!(
            refresh_routes,
            RouteRefresh {
                subscription_id,
                route: Some(via.choice()).into(),
                ..Default::default()
            }
        ),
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

async fn await_page_query<T, C>(
    query: impl Future<Output = Result<T, connectrpc::ConnectError>>,
    mut cancel: impl FnMut() -> C,
    interrupted: impl Future<Output = io::Result<()>>,
) -> Result<T, Failure>
where
    C: Future<Output = Result<(), connectrpc::ConnectError>>,
{
    tokio::pin!(query);
    let signal = tokio::select! {
        biased;
        result = &mut query => return result.map_err(Failure::from),
        signal = interrupted => signal,
    };
    let (finished, cancelled) = loop {
        let cancelling = cancel();
        tokio::pin!(cancelling);
        tokio::select! {
            biased;
            result = &mut query => break (result, cancelling.await),
            result = &mut cancelling => {
                if matches!(&result, Err(error) if error.code == connectrpc::ErrorCode::NotFound) {
                    // Unary send/admission is asynchronous. A cancel can arrive
                    // first; keep polling the original request and retry only
                    // this admission miss, never replaying the query itself.
                    tokio::select! {
                        biased;
                        result = &mut query => break (result, Ok(())),
                        _ = tokio::time::sleep(std::time::Duration::from_millis(10)) => {},
                    }
                } else {
                    break (query.as_mut().await, result);
                }
            }
        }
    };
    // Neither RPC is abandoned, including when cancellation fails. NotFound is
    // harmless only now that the original request has actually completed.
    let cancelled = match cancelled {
        Err(error) if error.code == connectrpc::ErrorCode::NotFound => Ok(()),
        result => result,
    };
    match (finished, cancelled) {
        // Cancel returns the original Completion, so its failure may be the
        // same provider/cancellation error rather than a second cleanup error.
        (Err(cause), Err(cancelled)) if same_query_failure(&cause, &cancelled) => {
            Err(Failure::Remote(cause))
        }
        (Err(cause), Err(cleanup)) => Err(Failure::Cleanup {
            cause: Box::new(Failure::Remote(cause)),
            cleanup: Box::new(Failure::Remote(cleanup)),
        }),
        (Err(error), Ok(())) | (Ok(_), Err(error)) => Err(Failure::Remote(error)),
        (Ok(_), Ok(())) => {
            signal.map_err(|_| Failure::Local("无法监听中断"))?;
            Err(Failure::Local("已取消并等待原页面查询收尾"))
        }
    }
}

fn same_query_failure(
    cause: &connectrpc::ConnectError,
    cancelled: &connectrpc::ConnectError,
) -> bool {
    cause.code == cancelled.code
        && cause.message == cancelled.message
        && cause.details.len() == cancelled.details.len()
        && cause
            .details
            .iter()
            .zip(&cancelled.details)
            .all(|(a, b)| a.type_url == b.type_url && a.value == b.value && a.debug == b.debug)
}

async fn start_capture<T>(
    client: &ManagementServiceClient<T>,
    request: Start,
) -> Result<(), Failure>
where
    T: ClientTransport<ResponseBody: Body<Error: std::fmt::Display>>,
{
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
mod page_query_tests {
    use super::*;
    use std::{cell::Cell, future, time::Duration};
    use tokio::sync::oneshot;

    fn payload() -> serde_json::Value {
        serde_json::json!({
            "commandId": "34ab8900-9d8b-48d2-b0cb-40b7b2173ac1",
            "providerId": "trove.web",
            "expectedArtifact": "fixture-artifact",
            "url": "https://example.com/article",
            "route": {"direct": true}
        })
    }

    fn decode(value: &serde_json::Value) -> Result<PageMetadataQuery, Failure> {
        decode_page_query(&serde_json::to_vec(value).unwrap())
    }

    #[test]
    fn page_requires_typed_stdin_without_account_or_context_arguments() {
        let args = ["trove", "--socket", "/fixture.sock", "query", "page"];
        assert!(Cli::try_parse_from(args).is_err());
        assert!(matches!(
            Cli::try_parse_from(args.into_iter().chain(["--stdin"]))
                .unwrap()
                .command,
            Command::Query(QueryCommand::Page { stdin: true })
        ));
        for forbidden in [
            "--account",
            "--account-id",
            "--context",
            "--context-json",
            "--headers",
            "--credential",
            "--anonymous",
            "https://example.com/article",
        ] {
            assert!(Cli::try_parse_from(args.into_iter().chain(["--stdin", forbidden])).is_err());
        }
    }

    #[test]
    fn page_stdin_accepts_proto_field_names_and_explicit_network_routes() {
        let request = decode(&payload()).unwrap();
        assert_eq!(request.command_id, payload()["commandId"].as_str().unwrap());
        assert_eq!(request.provider_id, "trove.web");
        assert_eq!(request.expected_artifact, "fixture-artifact");
        assert_eq!(request.url, "https://example.com/article");
        assert!(matches!(
            request.route.into_option().unwrap().selection,
            Some(route_choice::Selection::Direct(true))
        ));
        let snake = serde_json::json!({
            "command_id": "34ab8900-9d8b-48d2-b0cb-40b7b2173ac1",
            "provider_id": "trove.web",
            "expected_artifact": "fixture-artifact",
            "url": "https://example.com/article",
            "route": {"node": "node-1"}
        });
        assert!(matches!(
            decode(&snake).unwrap().route.into_option().unwrap().selection,
            Some(route_choice::Selection::Node(id)) if id == "node-1"
        ));
        let mut pool = payload();
        pool["route"] = serde_json::json!({"pool": "pool-1"});
        assert!(matches!(
            decode(&pool).unwrap().route.into_option().unwrap().selection,
            Some(route_choice::Selection::Pool(id)) if id == "pool-1"
        ));
    }

    #[test]
    fn actual_page_stdin_decoder_rejects_unknown_and_invalid_fields() {
        for field in [
            "context",
            "contextJson",
            "context_json",
            "headers",
            "account",
            "accountId",
            "account_id",
            "credentials",
            "unknown",
        ] {
            let mut input = payload();
            input[field] = serde_json::json!({"fixture": "rejected"});
            assert!(decode(&input).is_err(), "accepted top-level {field}");
            let mut input = payload();
            input["route"][field] = serde_json::json!({"fixture": "rejected"});
            assert!(decode(&input).is_err(), "accepted route {field}");
        }
        for field in [
            "commandId",
            "providerId",
            "expectedArtifact",
            "url",
            "route",
        ] {
            let mut input = payload();
            input.as_object_mut().unwrap().remove(field);
            assert!(decode(&input).is_err(), "accepted missing {field}");
        }
        for route in [
            serde_json::json!({}),
            serde_json::json!({"local": true}),
            serde_json::json!({"direct": false}),
            serde_json::json!({"direct": true, "node": "node-1"}),
            serde_json::json!({"node": ""}),
            serde_json::json!({"pool": 1}),
        ] {
            let mut input = payload();
            input["route"] = route;
            assert!(decode(&input).is_err());
        }
        for (field, value) in [("commandId", "invalid-id"), ("url", "file:///fixture")] {
            let mut input = payload();
            input[field] = serde_json::json!(value);
            assert!(decode(&input).is_err());
        }
        let mut duplicate = payload();
        duplicate["command_id"] = duplicate["commandId"].clone();
        assert!(decode(&duplicate).is_err());
        assert!(decode_page_query(b"{}").is_err());
        assert!(decode_page_query(b"not json").is_err());
    }

    #[tokio::test]
    async fn page_completion_wins_a_simultaneous_interrupt() {
        let cancellations = Cell::new(0);
        let result = await_page_query(
            future::ready(Ok("receipt")),
            || {
                cancellations.set(cancellations.get() + 1);
                future::ready(Ok(()))
            },
            future::ready(Ok(())),
        )
        .await
        .unwrap();
        assert_eq!(result, "receipt");
        assert_eq!(cancellations.get(), 0);
    }

    #[tokio::test]
    async fn page_interrupt_waits_for_original_query_and_in_flight_cancel() {
        for query_finishes_first in [true, false] {
            let (query_release, query_wait) = oneshot::channel();
            let (cancel_release, cancel_wait) = oneshot::channel();
            let mut cancel_wait = Some(cancel_wait);
            let query_joined = Cell::new(false);
            let cancel_joined = Cell::new(false);
            let running = await_page_query(
                async {
                    query_wait.await.unwrap();
                    query_joined.set(true);
                    Ok(())
                },
                || {
                    let wait = cancel_wait.take().expect("one cancellation");
                    let joined = &cancel_joined;
                    async move {
                        wait.await.unwrap();
                        joined.set(true);
                        Ok(())
                    }
                },
                future::ready(Ok(())),
            );
            tokio::pin!(running);
            assert!(futures::poll!(&mut running).is_pending());
            if query_finishes_first {
                query_release.send(()).unwrap();
                assert!(futures::poll!(&mut running).is_pending());
                assert!(query_joined.get());
                assert!(!cancel_joined.get());
                cancel_release.send(()).unwrap();
            } else {
                cancel_release.send(()).unwrap();
                assert!(futures::poll!(&mut running).is_pending());
                assert!(cancel_joined.get());
                assert!(!query_joined.get());
                query_release.send(()).unwrap();
            }
            assert!(matches!(
                tokio::time::timeout(Duration::from_secs(1), running)
                    .await
                    .unwrap(),
                Err(Failure::Local("已取消并等待原页面查询收尾"))
            ));
            assert!(query_joined.get() && cancel_joined.get());
        }
    }

    #[tokio::test]
    async fn page_interrupt_before_admission_retries_only_cancel_and_joins_canceled_query() {
        let (admit, admitted_wait) = oneshot::channel();
        let (release, finished_wait) = oneshot::channel();
        let (cancelled, cancelled_wait) = oneshot::channel();
        let mut cancelled = Some(cancelled);
        let admitted = Cell::new(false);
        let joined = Cell::new(false);
        let starts = Cell::new(0);
        let attempts = Cell::new(0);
        let running = await_page_query(
            async {
                starts.set(starts.get() + 1);
                admitted_wait.await.unwrap();
                admitted.set(true);
                finished_wait.await.unwrap();
                joined.set(true);
                Err::<(), _>(connectrpc::ConnectError::canceled("original query"))
            },
            || {
                attempts.set(attempts.get() + 1);
                future::ready(if admitted.get() {
                    cancelled.take().unwrap().send(()).unwrap();
                    Err(connectrpc::ConnectError::canceled("original query"))
                } else {
                    Err(connectrpc::ConnectError::not_found("not admitted"))
                })
            },
            future::ready(Ok(())),
        );
        tokio::pin!(running);
        assert!(futures::poll!(&mut running).is_pending());
        assert!(!admitted.get());
        assert!(attempts.get() >= 1);
        admit.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(1), async {
            tokio::select! {
                result = &mut running => panic!("query completed before drain: {result:?}"),
                result = cancelled_wait => result.unwrap(),
            }
        })
        .await
        .unwrap();
        assert!(attempts.get() >= 2);
        assert_eq!(starts.get(), 1);
        assert!(!joined.get());
        release.send(()).unwrap();
        let error = tokio::time::timeout(Duration::from_secs(1), running)
            .await
            .unwrap()
            .unwrap_err();
        assert!(matches!(error, Failure::Remote(error)
            if error.code == connectrpc::ErrorCode::Canceled));
        assert!(joined.get());
    }

    #[tokio::test]
    async fn page_cancel_errors_wait_and_preserve_original_provider_details() {
        for independent_cancel_failure in [false, true] {
            let original: connectrpc::ConnectError = serde_json::from_value(serde_json::json!({
                "code": "permission_denied",
                "message": "HTTP403",
                "details": [{"type": "fixture.ProviderError", "value": "CAc"}]
            }))
            .unwrap();
            let expected = serde_json::to_value(&original).unwrap();
            let mut cancel_error = original.clone();
            if independent_cancel_failure {
                // Even matching code/message cannot erase different details.
                cancel_error.details[0].value = Some("CAg".into());
            }
            let expected_cancel = serde_json::to_value(&cancel_error).unwrap();
            let (release, wait) = oneshot::channel();
            let joined = Cell::new(false);
            let running = await_page_query(
                async {
                    wait.await.unwrap();
                    joined.set(true);
                    Err::<(), _>(original)
                },
                || future::ready(Err(cancel_error.clone())),
                future::ready(Ok(())),
            );
            tokio::pin!(running);
            assert!(futures::poll!(&mut running).is_pending());
            assert!(!joined.get());
            release.send(()).unwrap();
            let error = tokio::time::timeout(Duration::from_secs(1), running)
                .await
                .unwrap()
                .unwrap_err();
            assert!(joined.get());
            let original_error = match error {
                Failure::Cleanup { cause, cleanup } if independent_cancel_failure => {
                    let Failure::Remote(cleanup) = *cleanup else {
                        panic!("lost cancellation failure");
                    };
                    assert_eq!(serde_json::to_value(cleanup).unwrap(), expected_cancel);
                    *cause
                }
                error if !independent_cancel_failure => error,
                error => panic!("lost independent cancellation failure: {error:?}"),
            };
            let Failure::Remote(original) = original_error else {
                panic!("lost original provider failure");
            };
            assert_eq!(serde_json::to_value(original).unwrap(), expected);
        }
    }

    #[tokio::test]
    async fn page_not_found_cancel_finishes_when_original_query_is_rejected() {
        let (release, wait) = oneshot::channel();
        let mut release = Some(release);
        let result = await_page_query(
            async {
                wait.await.unwrap();
                Err::<(), _>(connectrpc::ConnectError::invalid_argument("rejected query"))
            },
            || {
                release
                    .take()
                    .expect("no retry after completion")
                    .send(())
                    .unwrap();
                future::ready(Err(connectrpc::ConnectError::not_found("not admitted")))
            },
            future::ready(Ok(())),
        );
        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(1), result).await.unwrap(),
            Err(Failure::Remote(error)) if error.code == connectrpc::ErrorCode::InvalidArgument
        ));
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
            "https://www.gamma.example/home",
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

    #[test]
    fn catalog_management_subcommands_parse_locally_and_remotely() {
        let local = ["--socket", "/fixture-management.sock"];
        let remote = [
            "--remote",
            "https://nas.example",
            "--library-token-file",
            "/tmp/lib.tok",
            "--management-token-file",
            "/tmp/mgmt.tok",
        ];

        for conn in [local.as_slice(), remote.as_slice()] {
            // promote
            assert!(
                Cli::try_parse_from(["trove"].into_iter().chain(conn.iter().copied()).chain([
                    "catalog",
                    "--workspace",
                    "ws-a",
                    "promote",
                    "01900000-0000-7000-8000-000000000001",
                    "--provider",
                    "trove.provider-a",
                    "--external-id",
                    "work:42",
                    "--artifact-map",
                    r#"{"01900000-0000-7000-8000-000000000002":"media:42"}"#,
                    "--account",
                    "acct-1",
                    "--dry-run",
                ]))
                .is_ok()
            );

            // patch-ext single + batch
            assert!(
                Cli::try_parse_from(["trove"].into_iter().chain(conn.iter().copied()).chain([
                    "catalog",
                    "--workspace",
                    "ws-a",
                    "patch-ext",
                    "01900000-0000-7000-8000-000000000001",
                    "--set",
                    "k1=v1",
                    "--set",
                    "n=42",
                    "--unset",
                    "old_key",
                    "--expected-version",
                    "{}",
                    "--lock-fields",
                    "--dry-run",
                ]))
                .is_ok()
            );
            assert!(
                Cli::try_parse_from(["trove"].into_iter().chain(conn.iter().copied()).chain([
                    "catalog",
                    "--workspace",
                    "ws-a",
                    "patch-ext",
                    "--json",
                    "-",
                    "--dry-run",
                ]))
                .is_ok()
            );

            // apply-enrichment single + batch
            assert!(
                Cli::try_parse_from(["trove"].into_iter().chain(conn.iter().copied()).chain([
                    "catalog",
                    "--workspace",
                    "ws-a",
                    "apply-enrichment",
                    "01900000-0000-7000-8000-000000000001",
                    "--from-json",
                    "/tmp/patch.json",
                    "--body-file",
                    "/tmp/body.md",
                    "--lock-fields",
                    "--dry-run",
                ]))
                .is_ok()
            );
            assert!(
                Cli::try_parse_from(["trove"].into_iter().chain(conn.iter().copied()).chain([
                    "catalog",
                    "--workspace",
                    "ws-a",
                    "apply-enrichment",
                    "--from-json",
                    "-",
                ]))
                .is_ok()
            );

            // person link / unlink / merge
            assert!(
                Cli::try_parse_from(["trove"].into_iter().chain(conn.iter().copied()).chain([
                    "catalog",
                    "--workspace",
                    "ws-a",
                    "person",
                    "link",
                    "01900000-0000-7000-8000-000000000010",
                    "01900000-0000-7000-8000-000000000011",
                    "--source",
                    "operator:audit",
                    "--confirmed",
                    "--confidence",
                    "0.95",
                ]))
                .is_ok()
            );
            assert!(
                Cli::try_parse_from(["trove"].into_iter().chain(conn.iter().copied()).chain([
                    "catalog",
                    "--workspace",
                    "ws-a",
                    "person",
                    "unlink",
                    "01900000-0000-7000-8000-000000000010",
                    "01900000-0000-7000-8000-000000000011",
                ]))
                .is_ok()
            );
            assert!(
                Cli::try_parse_from(["trove"].into_iter().chain(conn.iter().copied()).chain([
                    "catalog",
                    "--workspace",
                    "ws-a",
                    "person",
                    "merge",
                    "01900000-0000-7000-8000-000000000010",
                    "01900000-0000-7000-8000-000000000012",
                ]))
                .is_ok()
            );

            // tag alias / unalias / parent / unparent / conflicts
            assert!(
                Cli::try_parse_from(["trove"].into_iter().chain(conn.iter().copied()).chain([
                    "catalog",
                    "--workspace",
                    "ws-a",
                    "tag",
                    "alias",
                    "01900000-0000-7000-8000-000000000020",
                    "01900000-0000-7000-8000-000000000021",
                    "--confirmed",
                ]))
                .is_ok()
            );
            assert!(
                Cli::try_parse_from(["trove"].into_iter().chain(conn.iter().copied()).chain([
                    "catalog",
                    "--workspace",
                    "ws-a",
                    "tag",
                    "unalias",
                    "01900000-0000-7000-8000-000000000020",
                    "--canonical",
                    "01900000-0000-7000-8000-000000000021",
                ]))
                .is_ok()
            );
            assert!(
                Cli::try_parse_from(["trove"].into_iter().chain(conn.iter().copied()).chain([
                    "catalog",
                    "--workspace",
                    "ws-a",
                    "tag",
                    "parent",
                    "01900000-0000-7000-8000-000000000022",
                    "01900000-0000-7000-8000-000000000023",
                    "--confirmed",
                ]))
                .is_ok()
            );
            assert!(
                Cli::try_parse_from(["trove"].into_iter().chain(conn.iter().copied()).chain([
                    "catalog",
                    "--workspace",
                    "ws-a",
                    "tag",
                    "unparent",
                    "01900000-0000-7000-8000-000000000022",
                    "01900000-0000-7000-8000-000000000023",
                ]))
                .is_ok()
            );
            assert!(
                Cli::try_parse_from(["trove"].into_iter().chain(conn.iter().copied()).chain([
                    "catalog",
                    "--workspace",
                    "ws-a",
                    "tag",
                    "conflicts"
                ]))
                .is_ok()
            );
        }

        // Reject legacy-shell injection flags on catalog promote (policy is strictly host-owned).
        assert!(
            Cli::try_parse_from([
                "trove",
                "--socket",
                "/fixture.sock",
                "catalog",
                "--workspace",
                "ws-a",
                "promote",
                "01900000-0000-7000-8000-000000000001",
                "--provider",
                "trove.provider-a",
                "--external-id",
                "work:1",
                "--legacy-import-shell",
                "arbitrary",
            ])
            .is_err()
        );
    }

    #[test]
    fn enrich_subcommands_parse_locally_and_remotely_with_strict_helpers() {
        let local = ["--socket", "/fixture-management.sock"];
        let remote = [
            "--remote",
            "https://nas.example",
            "--library-token-file",
            "/tmp/lib.tok",
            "--management-token-file",
            "/tmp/mgmt.tok",
        ];
        let run_id = "01900000-0000-7000-8000-000000000099";

        for conn in [local.as_slice(), remote.as_slice()] {
            assert!(
                Cli::try_parse_from(["trove"].into_iter().chain(conn.iter().copied()).chain([
                    "enrich",
                    "scan",
                    "--workspace",
                    "ws-a",
                    "--provider",
                    "local",
                    "--provider",
                    "trove.provider-a",
                    "--work-id",
                    "01900000-0000-7000-8000-000000000001",
                    "--limit",
                    "50",
                    "--from-sidecars",
                    "--from-archives",
                ]))
                .is_ok()
            );
            assert!(
                Cli::try_parse_from(["trove"].into_iter().chain(conn.iter().copied()).chain([
                    "enrich",
                    "fetch",
                    run_id,
                    "--provider",
                    "trove.provider-a",
                    "--account",
                    "trove.provider-a=01900000-0000-7000-8000-000000000050",
                    "--max-queries",
                    "25",
                    "--direct",
                ]))
                .is_ok()
            );
            assert!(
                Cli::try_parse_from(["trove"].into_iter().chain(conn.iter().copied()).chain([
                    "enrich",
                    "preview",
                    run_id,
                    "--accept",
                    "medium",
                    "--only-conflicts",
                    "--resolve",
                    "01900000-0000-7000-8000-000000000001:title=reject",
                ]))
                .is_ok()
            );
            assert!(
                Cli::try_parse_from(["trove"].into_iter().chain(conn.iter().copied()).chain([
                    "enrich",
                    "resolve",
                    run_id,
                    "01900000-0000-7000-8000-000000000001",
                    "summary",
                    "apply",
                ]))
                .is_ok()
            );
            assert!(
                Cli::try_parse_from(["trove"].into_iter().chain(conn.iter().copied()).chain([
                    "enrich",
                    "apply",
                    run_id,
                    "--dry-run",
                    "--accept",
                    "strong",
                    "--pure-meta-only",
                    "--resume",
                ]))
                .is_ok()
            );
            assert!(
                Cli::try_parse_from(
                    ["trove"]
                        .into_iter()
                        .chain(conn.iter().copied())
                        .chain(["enrich", "status", run_id])
                )
                .is_ok()
            );
            assert!(
                Cli::try_parse_from(
                    ["trove"]
                        .into_iter()
                        .chain(conn.iter().copied())
                        .chain(["enrich", "cancel", run_id])
                )
                .is_ok()
            );
        }

        // Verify strict helper parsing.
        let accounts = enrich::parse_account_bindings(&[
            "trove.provider-a=acct-1".into(),
            "trove.provider-b=acct-2@7".into(),
        ])
        .unwrap();
        assert_eq!(accounts.len(), 2);
        assert_eq!(accounts[0].credential_revision, 0);
        assert_eq!(accounts[1].credential_revision, 7);
        assert!(enrich::parse_account_bindings(&["missing-equals".into()]).is_err());
        assert!(enrich::parse_account_bindings(&["=acct".into()]).is_err());
        assert!(enrich::parse_account_bindings(&["prov=acct@bad".into()]).is_err());

        let resolved = enrich::parse_resolve_specs(&[
            "01900000-0000-7000-8000-000000000001:ext.code=apply".into(),
            "01900000-0000-7000-8000-000000000002:title=reject".into(),
            "01900000-0000-7000-8000-000000000003:summary=skip".into(),
        ])
        .unwrap();
        assert_eq!(resolved.len(), 3);
        assert_eq!(resolved[0].1, "ext.code");
        assert!(enrich::parse_resolve_specs(&["bad-spec".into()]).is_err());
        assert!(enrich::parse_resolve_specs(&["id:field=unknown".into()]).is_err());
    }
}

#[cfg(test)]
mod route_subscription_tests {
    use super::*;

    #[test]
    fn route_fetch_requires_one_explicit_egress_and_a_private_line() {
        for verb in ["subscribe", "refresh"] {
            let base = [
                "trove",
                "--socket",
                "/fixture.sock",
                "routes",
                verb,
                "alpha",
            ];
            let parse =
                |args: &[&str]| Cli::try_parse_from(base.into_iter().chain(args.iter().copied()));
            assert!(parse(&[]).is_err());
            assert!(parse(&["--direct", "--node", "alpha"]).is_err());
            assert!(parse(&["--pool", "pool"]).is_err());
            assert!(parse(&["--url", "synthetic", "--direct"]).is_err());
            let error = parse(&["--direct", "https://feed.invalid/synthetic-marker"])
                .err()
                .unwrap();
            assert!(!error.to_string().contains("synthetic-marker"));
            assert!(parse(&["--direct"]).is_ok());
            assert!(parse(&["--node", "existing"]).is_ok());
        }
        assert!(
            matches!(route_url(b"https://feed.invalid/\r\n".to_vec()), Ok(value) if value == "https://feed.invalid/")
        );
        for bad in [
            vec![],
            vec![0xff],
            b"https://feed.invalid/\nextra".to_vec(),
            vec![0; 8193],
        ] {
            assert!(route_url(bad).is_err());
        }
    }
}
