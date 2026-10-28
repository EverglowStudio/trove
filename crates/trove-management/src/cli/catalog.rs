use super::{Failure, output, stdin_bytes, stdin_json};
use clap::{Args, Subcommand};
use std::path::PathBuf;
use trove_core::library::{
    ItemMutation, ItemRef, Library,
    catalog::{Assertion, ExternalId, Record},
};
use weft_core::{client::Client, items::ItemQuery};

#[derive(Args)]
pub(super) struct CatalogArgs {
    #[arg(long, help = "库的 workspace ID")]
    workspace: String,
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
    #[command(about = "幂等安装普通图元数据形式的 catalog schema")]
    Init,
    #[command(about = "stdin 读取严格 Record JSON；type_id 为人物、公开身份、作品或标签")]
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
    #[command(about = "stdin 读取严格 ItemQuery，组合范围、属性、关系与排序查询唯一作品")]
    Works {
        #[command(flatten)]
        page: Page,
    },
    #[command(about = "stdin 读取严格 ItemQuery；Children/Parents 读取逐边断言")]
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
        .map_err(|_| Failure::Local("stdin 必须为完整的 ItemQuery JSON"))
}

pub(super) async fn run(socket: PathBuf, args: CatalogArgs) -> Result<(), Failure> {
    let socket = socket
        .to_str()
        .ok_or(Failure::Local("socket 路径必须是 UTF-8"))?;
    let client = Client::unix(socket)?;
    let library = Library::new(client.clone(), args.workspace);
    let result = execute(&library, args.command).await;
    // This client owns local admission and calls, not the daemon's lifetime.
    client.close().await;
    result
}

async fn execute(library: &Library, command: CatalogCommand) -> Result<(), Failure> {
    let catalog = library.catalog();
    match command {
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
