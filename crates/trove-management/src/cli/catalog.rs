use super::{Failure, output, stdin_bytes, stdin_json};
use clap::{Args, Subcommand};
use std::path::PathBuf;
use trove_core::library::{
    ItemMutation, ItemQuery, ItemRef, Library,
    catalog::{Assertion, ExternalId, Record},
    views::{ProviderViewSpec, ViewLookupRequest, ViewPageRequest, ViewRef},
};
use trove_management::{api::Empty, provider_views_from_plugins, rpc};
use weft_core::client::Client;

#[derive(Args)]
pub(super) struct CatalogArgs {
    #[arg(long, help = "库的 workspace ID")]
    workspace: String,
    #[arg(long, help = "可选 management.sock 路径，用于发现已注册插件的视图定义")]
    management_socket: Option<PathBuf>,
    #[command(subcommand)]
    command: CatalogCommand,
}

#[derive(Args)]
struct Page {
    #[arg(long, default_value = "")]
    after: String,
    #[arg(long, default_value_t = 64, value_parser = clap::value_parser!(u32).range(1..=128))]
    limit: u32,
}

#[derive(Subcommand)]
enum CatalogCommand {
    #[command(about = "列出版本化的内置派生视图定义")]
    Views,
    #[command(about = "打开视图并返回稳定根 key 和当前 generation")]
    ViewOpen {
        view_id: String,
        #[arg(long, default_value_t = 1)]
        version: u32,
    },
    #[command(about = "stdin 读取严格 ViewPageRequest；返回有界同代目录页")]
    ViewPage,
    #[command(about = "stdin 读取严格 ViewLookupRequest；同计划校验名称与 generation")]
    ViewLookup,
    #[command(about = "幂等安装普通图元数据形式的 catalog schema")]
    Init,
    #[command(about = "stdin 读取严格 Record JSON；type_id 使用已注册业务类型")]
    Create {
        #[arg(long)]
        command_id: String,
    },
    #[command(about = "stdin 读取 relation/source/target/assertion；每个来源保留独立关系")]
    Link {
        #[arg(long)]
        command_id: String,
    },
    Get {
        item_id: String,
    },
    Lookup {
        namespace: String,
        value: String,
        #[arg(long)]
        type_id: Option<String>,
        #[command(flatten)]
        page: Page,
    },
    #[command(about = "按人物或公开站点身份查询唯一作品；角色在SQL分页前筛选")]
    AuthorWorks {
        author_id: String,
        #[arg(long)]
        role: Option<String>,
        #[command(flatten)]
        page: Page,
    },
    #[command(about = "按指定标签查询唯一作品；不自动展开子标签或别名")]
    TagWorks {
        tag_id: String,
        #[command(flatten)]
        page: Page,
    },
    #[command(about = "stdin 读取 scope/predicate/order；组合布尔条件与有序键查询唯一作品")]
    Works {
        #[command(flatten)]
        page: Page,
    },
    #[command(
        about = "stdin 读取 scope/predicate/order；Children/Parents 用 ScopeEdge 筛选逐边断言"
    )]
    Query {
        #[command(flatten)]
        page: Page,
    },
    #[command(about = "分页读取合并后的 schema 修复线索；原始图事实仍然可查询")]
    Issues {
        #[command(flatten)]
        page: Page,
    },
    Delete {
        item_id: String,
        #[arg(long)]
        command_id: String,
    },
    Restore {
        item_id: String,
        #[arg(long)]
        command_id: String,
    },
    Unlink {
        edge_id: String,
        #[arg(long)]
        command_id: String,
    },
    RestoreEdge {
        edge_id: String,
        #[arg(long)]
        command_id: String,
    },
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Link {
    relation: String,
    source: String,
    target: String,
    assertion: Assertion,
}

fn stdin_query() -> Result<ItemQuery, Failure> {
    serde_json::from_slice(&stdin_bytes(4 * 1024 * 1024)?)
        .map_err(|_| Failure::Local("stdin 必须为包含 scope/predicate/order 的严格 ItemQuery JSON"))
}

pub(super) async fn run(socket: PathBuf, args: CatalogArgs) -> Result<(), Failure> {
    let socket_str = socket
        .to_str()
        .ok_or(Failure::Local("socket 路径必须是 UTF-8"))?;
    let client = Client::unix(socket_str)?;
    let library = Library::new(client.clone(), args.workspace);
    let result = execute(
        &socket,
        args.management_socket.as_deref(),
        &library,
        args.command,
    )
    .await;
    // This client owns local admission and calls, not the daemon's lifetime.
    client.close().await;
    result
}

async fn query_provider_views(socket: PathBuf) -> Result<Vec<ProviderViewSpec>, Failure> {
    let client = rpc::connect(socket).await?;
    match client.list_plugins(Empty::default()).await {
        Ok(plugins) => provider_views_from_plugins(&plugins.into_owned())
            .map_err(|_| Failure::Local("已注册插件的 manifest metadata 无效")),
        Err(error) => Err(error.into()),
    }
}

async fn provider_views(
    socket: &PathBuf,
    management_socket: Option<&std::path::Path>,
) -> Result<Vec<ProviderViewSpec>, Failure> {
    if let Some(explicit) = management_socket {
        return query_provider_views(explicit.to_path_buf()).await;
    }
    let client = rpc::connect(socket.clone()).await?;
    match client.list_plugins(Empty::default()).await {
        Ok(plugins) => provider_views_from_plugins(&plugins.into_owned())
            .map_err(|_| Failure::Local("已注册插件的 manifest metadata 无效")),
        Err(error) if error.code == connectrpc::ErrorCode::Unimplemented => {
            if let Some(sibling) = socket
                .parent()
                .map(|dir| dir.join("management.sock"))
                .filter(|path| path != socket && path.exists())
            {
                query_provider_views(sibling).await
            } else {
                Ok(Vec::new())
            }
        }
        Err(error) => Err(error.into()),
    }
}

async fn execute(
    socket: &PathBuf,
    management_socket: Option<&std::path::Path>,
    library: &Library,
    command: CatalogCommand,
) -> Result<(), Failure> {
    let catalog = library.catalog();
    match command {
        CatalogCommand::Views => {
            let specs = provider_views(socket, management_socket).await?;
            output(&library.views_with_providers(&specs)?.definitions())
        }
        CatalogCommand::ViewOpen { view_id, version } => {
            let specs = provider_views(socket, management_socket).await?;
            output(
                &library
                    .views_with_providers(&specs)?
                    .open(&ViewRef {
                        id: view_id,
                        version,
                    })
                    .await?,
            )
        }
        CatalogCommand::ViewPage => {
            let specs = provider_views(socket, management_socket).await?;
            let request: ViewPageRequest =
                serde_json::from_slice(&stdin_bytes(4 * 1024 * 1024)?)
                    .map_err(|_| Failure::Local("stdin 必须为严格 ViewPageRequest JSON"))?;
            output(&library.views_with_providers(&specs)?.page(request).await?)
        }
        CatalogCommand::ViewLookup => {
            let specs = provider_views(socket, management_socket).await?;
            let request: ViewLookupRequest = serde_json::from_slice(&stdin_bytes(4 * 1024 * 1024)?)
                .map_err(|_| Failure::Local("stdin 必须为严格 ViewLookupRequest JSON"))?;
            output(
                &library
                    .views_with_providers(&specs)?
                    .lookup(request)
                    .await?,
            )
        }
        CatalogCommand::Init => output(&catalog.initialize().await?),
        CatalogCommand::Create { command_id } => {
            output(&catalog.create(command_id, stdin_json::<Record>()?).await?)
        }
        CatalogCommand::Link { command_id } => {
            let input = stdin_json::<Link>()?;
            output(
                &catalog
                    .link(
                        command_id,
                        input.relation,
                        input.source,
                        input.target,
                        input.assertion,
                    )
                    .await?,
            )
        }
        CatalogCommand::Get { item_id } => output(&catalog.get(item_id).await?),
        CatalogCommand::Lookup {
            namespace,
            value,
            type_id,
            page,
        } => output(
            &catalog
                .lookup(
                    type_id,
                    ExternalId { namespace, value },
                    page.after,
                    page.limit,
                )
                .await?,
        ),
        CatalogCommand::AuthorWorks {
            author_id,
            role,
            page,
        } => output(
            &catalog
                .works_by_author(author_id, role, page.after, page.limit)
                .await?,
        ),
        CatalogCommand::TagWorks { tag_id, page } => {
            output(&catalog.works_by_tag(tag_id, page.after, page.limit).await?)
        }
        CatalogCommand::Works { page } => output(
            &catalog
                .works(stdin_query()?, page.after, page.limit)
                .await?,
        ),
        CatalogCommand::Query { page } => output(
            &library
                .query(stdin_query()?, page.after, page.limit)
                .await?,
        ),
        CatalogCommand::Issues { page } => {
            output(&library.schema_issues(page.after, page.limit).await?)
        }
        CatalogCommand::Delete {
            item_id,
            command_id,
        } => output(
            &library
                .apply(
                    command_id,
                    None,
                    vec![ItemMutation::Delete {
                        item: ItemRef::Id(item_id),
                    }],
                )
                .await?,
        ),
        CatalogCommand::Restore {
            item_id,
            command_id,
        } => output(
            &library
                .apply(
                    command_id,
                    None,
                    vec![ItemMutation::Restore {
                        item: ItemRef::Id(item_id),
                    }],
                )
                .await?,
        ),
        CatalogCommand::Unlink {
            edge_id,
            command_id,
        } => output(
            &library
                .apply(command_id, None, vec![ItemMutation::Unlink { edge_id }])
                .await?,
        ),
        CatalogCommand::RestoreEdge {
            edge_id,
            command_id,
        } => output(
            &library
                .apply(
                    command_id,
                    None,
                    vec![ItemMutation::RestoreEdge { edge_id }],
                )
                .await?,
        ),
    }
}
