use super::{Failure, connection::Connection, output, stdin_bytes, stdin_json};
use clap::{Args, Subcommand};
use connectrpc::{client::ClientTransport, http_body::Body};
use std::path::{Path, PathBuf};
use trove_core::library::{
    ItemMutation, ItemQuery, ItemRef, Library,
    catalog::{Assertion, ExternalId, Record},
    views::{
        ProviderViewSpec, ViewDefinition, ViewLookupRequest, ViewPageRequest, ViewRef, ViewSpec,
    },
};
use trove_management::{
    api::{CatalogRelationsRequest, Empty, ManagementServiceClient},
    provider_views_from_plugins, rpc,
};
use weft_core::client::Client;
use weft_core::transport::Transport;

#[path = "catalog/management.rs"]
mod management;
#[path = "catalog/search.rs"]
mod search;

#[derive(Args)]
pub(super) struct CatalogArgs {
    #[arg(long, global = true, help = "库的 workspace ID")]
    workspace: Option<String>,
    #[arg(
        long,
        global = true,
        help = "可选 management.sock 路径，用于发现已注册插件的视图定义或管理型 Catalog RPC"
    )]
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
    Stats {
        #[arg(long, visible_alias = "limit", default_value_t = 10_000, value_parser = clap::value_parser!(u32).range(1..))]
        max_items: u32,
    },
    #[command(about = "打开视图并返回稳定根 key 和当前 generation")]
    ViewOpen {
        view_id: String,
        #[arg(long)]
        version: Option<u32>,
    },
    #[command(about = "保存内置视图及已注册的来源声明，返回可用于挂载的 View Item")]
    ViewSave {
        view_id: String,
        #[arg(long)]
        version: Option<u32>,
        #[arg(long)]
        command_id: String,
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
    Search(search::SearchArgs),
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
    #[command(about = "stdin 读取 ItemQueryPageRequest，按页读取作品属性和总数")]
    WorksPage,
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
    #[command(about = "将未定型来源作品受控晋升至规范 Provider 身份（支持 --dry-run）")]
    Promote {
        work_id: String,
        #[arg(long)]
        provider: String,
        #[arg(long = "external-id")]
        external_id: String,
        #[arg(long = "artifact-map", value_name = "JSON")]
        artifact_map: Option<String>,
        #[arg(long)]
        account: Option<String>,
        #[arg(long)]
        title: Option<String>,
        #[arg(long = "patch-json", value_name = "FILE")]
        patch_json: Option<PathBuf>,
        #[arg(long)]
        dry_run: bool,
    },
    #[command(about = "按子键修补 trove:ext（支持单作品与 --json 批量 JSONL/stdin）")]
    PatchExt {
        item_id: Option<String>,
        #[arg(long = "set", value_name = "KEY=VALUE")]
        set: Vec<String>,
        #[arg(long = "unset", value_name = "KEY")]
        unset: Vec<String>,
        #[arg(long = "json", visible_alias = "from-json", value_name = "FILE|-")]
        json: Option<PathBuf>,
        #[arg(long = "expected-version", value_name = "JSON")]
        expected_version: Option<String>,
        #[arg(long = "lock-fields")]
        lock_fields: bool,
        #[arg(long)]
        dry_run: bool,
    },
    #[command(about = "应用结构化元数据补全补丁（支持单作品与 --from-json 批量 JSONL/stdin）")]
    ApplyEnrichment {
        work_id: Option<String>,
        #[arg(long = "from-json", value_name = "FILE|-")]
        from_json: PathBuf,
        #[arg(long = "body-file", value_name = "FILE")]
        body_file: Option<PathBuf>,
        #[arg(long = "lock-fields")]
        lock_fields: bool,
        #[arg(long = "force-locked")]
        force_locked: bool,
        #[arg(long = "expected-version", value_name = "JSON")]
        expected_version: Option<String>,
        #[arg(long = "expected-body-version", value_name = "JSON")]
        expected_body_version: Option<String>,
        #[arg(long)]
        dry_run: bool,
    },
    #[command(subcommand, about = "管理跨站人物身份关联与合并")]
    Person(management::PersonCommand),
    #[command(subcommand, about = "管理标签同义词、层级关系与多副本冲突诊断")]
    Tag(management::TagCommand),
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

impl CatalogArgs {
    pub(super) fn is_search(&self) -> bool {
        matches!(self.command, CatalogCommand::Search(_))
    }

    pub(super) fn uses_management_rpc(&self) -> bool {
        matches!(
            self.command,
            CatalogCommand::Promote { .. }
                | CatalogCommand::PatchExt { .. }
                | CatalogCommand::ApplyEnrichment { .. }
                | CatalogCommand::Person(_)
                | CatalogCommand::Tag(_)
        )
    }

    pub(super) fn remote_readable(&self) -> bool {
        match self.command {
            CatalogCommand::Views
            | CatalogCommand::ViewOpen { .. }
            | CatalogCommand::ViewPage
            | CatalogCommand::ViewLookup
            | CatalogCommand::Get { .. }
            | CatalogCommand::Search(_)
            | CatalogCommand::Lookup { .. }
            | CatalogCommand::AuthorWorks { .. }
            | CatalogCommand::TagWorks { .. }
            | CatalogCommand::Works { .. }
            | CatalogCommand::WorksPage
            | CatalogCommand::Query { .. }
            | CatalogCommand::Issues { .. }
            | CatalogCommand::Stats { .. }
            | CatalogCommand::Promote { .. }
            | CatalogCommand::PatchExt { .. }
            | CatalogCommand::ApplyEnrichment { .. }
            | CatalogCommand::Person(_)
            | CatalogCommand::Tag(_) => true,
            CatalogCommand::Init
            | CatalogCommand::ViewSave { .. }
            | CatalogCommand::Create { .. }
            | CatalogCommand::Link { .. }
            | CatalogCommand::Delete { .. }
            | CatalogCommand::Restore { .. }
            | CatalogCommand::Unlink { .. }
            | CatalogCommand::RestoreEdge { .. } => false,
        }
    }
}

type ManagementClient = ManagementServiceClient<Transport>;

fn local_client(socket: &std::path::Path) -> Result<Client, Failure> {
    Ok(Client::unix(
        socket
            .to_str()
            .ok_or(Failure::Local("socket 路径必须是 UTF-8"))?,
    )?)
}

fn local_management(socket: &std::path::Path) -> Result<ManagementClient, Failure> {
    let (transport, config) = local_client(socket)?
        .connection()
        .ok_or(Failure::Local("management socket 无效"))?;
    Ok(ManagementServiceClient::new(
        transport,
        config
            .with_default_max_message_size(trove_management::rpc::MAX_CONTROL_BYTES * 2)
            .with_default_element_memory_limit(trove_management::rpc::MAX_CONTROL_BYTES * 4),
    ))
}

async fn management_read<T>(
    first: &ManagementClient,
    implicit_socket: Option<&Path>,
    read: impl AsyncFn(&ManagementClient) -> Result<T, connectrpc::ConnectError>,
) -> Result<Option<T>, Failure> {
    match (read(first).await, implicit_socket) {
        (Ok(value), _) => Ok(Some(value)),
        (Err(error), Some(socket)) if error.code == connectrpc::ErrorCode::Unimplemented => {
            let sibling = socket.parent().map(|dir| dir.join("management.sock"));
            match sibling.filter(|path| path != socket && path.exists()) {
                Some(path) => Ok(Some(read(&local_management(&path)?).await?)),
                None => Ok(None),
            }
        }
        (Err(error), _) => Err(error.into()),
    }
}

pub(super) async fn run(
    connection: &Connection,
    args: CatalogArgs,
    default: Option<String>,
) -> Result<(), Failure> {
    let uses_management = args.uses_management_rpc();
    let library_only = args.is_search();
    let workspace = super::workspace(args.workspace, default)?;
    if uses_management {
        if let Some(socket) = args
            .management_socket
            .as_deref()
            .or(connection.socket.as_deref())
        {
            let target = if args.management_socket.is_none()
                && socket.file_name() == Some(std::ffi::OsStr::new("platform.sock"))
            {
                let sibling = socket.with_file_name("management.sock");
                if sibling.exists() {
                    sibling
                } else {
                    socket.to_path_buf()
                }
            } else {
                socket.to_path_buf()
            };
            let client = rpc::connect(&target).await?;
            return execute_management(&client, &workspace, args.command).await;
        }
        let (library_client, management_client) = connection.remote_clients()?;
        let result = execute_management(&management_client, &workspace, args.command).await;
        library_client.close().await;
        return result;
    }
    let (client, management) = if let Some(socket) = &connection.socket {
        (local_client(socket)?, None)
    } else if library_only {
        (connection.remote_library()?, None)
    } else {
        let (client, management) = connection.remote_clients()?;
        (client, Some(management))
    };
    let library = Library::new(client.clone(), workspace);
    let result = async {
        let mut specs = Vec::new();
        if matches!(
            args.command,
            CatalogCommand::Views
                | CatalogCommand::ViewOpen { .. }
                | CatalogCommand::ViewSave { .. }
                | CatalogCommand::ViewPage
                | CatalogCommand::ViewLookup
                | CatalogCommand::Stats { .. }
        ) {
            let control = match management {
                Some(remote) => remote,
                None => local_management(
                    args.management_socket
                        .as_deref()
                        .unwrap_or(connection.local_socket()?),
                )?,
            };
            let implicit_socket = connection
                .socket
                .as_deref()
                .filter(|_| args.management_socket.is_none());
            if let CatalogCommand::Stats { max_items } = args.command {
                return stats(&client, &control, implicit_socket, &library, max_items).await;
            }
            let plugins = management_read(&control, implicit_socket, async |control| {
                Ok(control.list_plugins(Empty::default()).await?.into_owned())
            })
            .await?;
            if let Some(plugins) = plugins {
                specs = provider_views_from_plugins(&plugins)
                    .map_err(|_| Failure::Local("已注册插件的 manifest metadata 无效"))?;
            }
        }
        execute(&library, args.command, &specs).await
    }
    .await;
    client.close().await;
    result
}

async fn execute(
    library: &Library,
    command: CatalogCommand,
    specs: &[ProviderViewSpec],
) -> Result<(), Failure> {
    let catalog = library.catalog();
    match command {
        CatalogCommand::Views => output(&library.views_with_providers(specs)?.definitions()),
        CatalogCommand::ViewOpen { view_id, version } => {
            let views = library.views_with_providers(specs)?;
            let identity = builtin_identity(views.definitions(), view_id, version)?;
            output(&views.open(&identity).await?)
        }
        CatalogCommand::ViewSave {
            view_id,
            version,
            command_id,
        } => {
            let views = library.views_with_providers(specs)?;
            let identity = builtin_identity(views.definitions(), view_id, version)?;
            let store = library.view_store();
            store.initialize().await?;
            let plan = views.open(&identity).await?;
            let spec = ViewSpec::for_mount(
                plan.definition.identity.id.clone(),
                plan.definition,
                plan.matching,
                Vec::new(),
                true,
            );
            output(&store.create(command_id, None, spec, true).await?)
        }
        CatalogCommand::ViewPage => {
            let request: ViewPageRequest =
                serde_json::from_slice(&stdin_bytes(4 * 1024 * 1024)?)
                    .map_err(|_| Failure::Local("stdin 必须为严格 ViewPageRequest JSON"))?;
            output(&library.views_with_providers(specs)?.page(request).await?)
        }
        CatalogCommand::ViewLookup => {
            let request: ViewLookupRequest = serde_json::from_slice(&stdin_bytes(4 * 1024 * 1024)?)
                .map_err(|_| Failure::Local("stdin 必须为严格 ViewLookupRequest JSON"))?;
            output(&library.views_with_providers(specs)?.lookup(request).await?)
        }
        CatalogCommand::Stats { .. } => unreachable!(),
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
        CatalogCommand::Search(args) => search::run(&catalog, args).await,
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
        CatalogCommand::WorksPage => output(&catalog.works_page(stdin_json()?).await?),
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
        CatalogCommand::Promote { .. }
        | CatalogCommand::PatchExt { .. }
        | CatalogCommand::ApplyEnrichment { .. }
        | CatalogCommand::Person(_)
        | CatalogCommand::Tag(_) => unreachable!("management catalog commands routed separately"),
    }
}

async fn execute_management<T>(
    client: &ManagementServiceClient<T>,
    workspace_id: &str,
    command: CatalogCommand,
) -> Result<(), Failure>
where
    T: ClientTransport<ResponseBody: Body<Error: std::fmt::Display> + Unpin>,
{
    match command {
        CatalogCommand::Promote {
            work_id,
            provider,
            external_id,
            artifact_map,
            account,
            title,
            patch_json,
            dry_run,
        } => {
            management::run_promote(
                client,
                workspace_id,
                work_id,
                provider,
                external_id,
                artifact_map,
                account,
                title,
                patch_json,
                dry_run,
            )
            .await
        }
        CatalogCommand::PatchExt {
            item_id,
            set,
            unset,
            json,
            expected_version,
            lock_fields,
            dry_run,
        } => {
            management::run_patch_ext(
                client,
                workspace_id,
                item_id,
                set,
                unset,
                json,
                expected_version,
                lock_fields,
                dry_run,
            )
            .await
        }
        CatalogCommand::ApplyEnrichment {
            work_id,
            from_json,
            body_file,
            lock_fields,
            force_locked,
            expected_version,
            expected_body_version,
            dry_run,
        } => {
            management::run_apply_enrichment(
                client,
                workspace_id,
                work_id,
                from_json,
                body_file,
                lock_fields,
                force_locked,
                expected_version,
                expected_body_version,
                dry_run,
            )
            .await
        }
        CatalogCommand::Person(cmd) => management::run_person(client, workspace_id, cmd).await,
        CatalogCommand::Tag(cmd) => management::run_tag(client, workspace_id, cmd).await,
        _ => unreachable!("non-management catalog command"),
    }
}

fn builtin_identity(
    definitions: &[ViewDefinition],
    id: String,
    version: Option<u32>,
) -> Result<ViewRef, Failure> {
    if let Some(version) = version {
        return Ok(ViewRef { id, version });
    }
    definitions
        .iter()
        .find(|definition| definition.identity.id == id)
        .map(|definition| definition.identity.clone())
        .ok_or(Failure::Local("未知的内置视图"))
}

async fn stats(
    client: &Client,
    management: &ManagementClient,
    implicit_socket: Option<&Path>,
    library: &Library,
    max_items: u32,
) -> Result<(), Failure> {
    use std::collections::BTreeMap;
    use weft_core::items::*;
    let state = library.state().await?;
    let version = ItemReadVersion::from(&state);
    let mut by_type_id = BTreeMap::<String, u64>::new();
    let mut by_relation = BTreeMap::<String, u64>::new();
    let mut scanned = 0;
    let mut after = String::new();
    let complete = loop {
        let query = ItemQuery {
            scope: ItemQueryScope::All,
            predicate: Default::default(),
            order: Vec::new(),
        };
        let page = library
            .query(query.clone(), after, (max_items - scanned).min(64))
            .await?;
        scanned += page.entries.len() as u32;
        let mut ids = Vec::with_capacity(page.entries.len());
        for entry in page.entries {
            ids.push(entry.item.id);
            for ty in entry.item.types {
                *by_type_id.entry(ty).or_default() += 1;
            }
        }
        if !ids.is_empty() && state.edge_count > 0 {
            let scope = ItemSelectionScope {
                selection: ItemSelection::Query {
                    query: ItemQuery {
                        predicate: ItemPredicate::Ids { ids: ids.clone() },
                        ..query
                    },
                },
                groups: Vec::new(),
                unit_predicate: Default::default(),
                generation: "catalog-stats".into(),
            };
            let mut after_relation = String::new();
            loop {
                let relations = management_read(management, implicit_socket, async |control| {
                    Ok(control
                        .list_catalog_relations(CatalogRelationsRequest {
                            workspace: state.key.workspace_id.clone(),
                            after: after_relation.clone(),
                            source_item_ids: ids.clone(),
                            ..Default::default()
                        })
                        .await?
                        .into_owned())
                })
                .await?
                .ok_or(Failure::Local("关系名称发现需要 --management-socket"))?;
                for relation in relations.names {
                    let count = client
                        .item_selection_assertion_count(CountSelectionAssertions {
                            space: state.key.clone(),
                            request: ItemAssertionCountRequest {
                                selection: ItemAssertionSelection {
                                    scope: scope.clone(),
                                    steps: vec![DateRelationStep {
                                        relation: relation.clone(),
                                        direction: ItemRelationDirection::Outgoing,
                                        edge_predicate: Default::default(),
                                        target_predicate: Default::default(),
                                    }],
                                    groups: Vec::new(),
                                    dates: None,
                                    expected: version.clone(),
                                },
                                mode: DateCountMode::Exact,
                            },
                        })
                        .await?;
                    if count.value > 0 {
                        *by_relation.entry(relation).or_default() += count.value;
                    }
                }
                after_relation = relations.next;
                if after_relation.is_empty() {
                    break;
                }
            }
        }
        if !page.has_more || scanned == max_items {
            break !page.has_more;
        }
        after = page.through;
    };
    if ItemReadVersion::from(&library.state().await?) != version {
        return Err(Failure::Local("catalog 统计期间工作区已更改，请重新查询"));
    }
    output(
        &serde_json::json!({"workspace": state.key.workspace_id, "complete": complete,
        "scanned_items": scanned, "by_type_id": by_type_id, "by_relation": by_relation}),
    )
}
