use super::{Failure, output};
use clap::{Args, Subcommand, ValueEnum};
use connectrpc::{client::ClientTransport, http_body::Body};
use std::collections::BTreeMap;
use trove_management::api::*;

#[derive(Args)]
pub(super) struct EnrichArgs {
    #[arg(
        long,
        global = true,
        help = "库的 workspace ID（scan 时默认从 profile 读取）"
    )]
    workspace: Option<String>,
    #[command(subcommand)]
    command: EnrichCommand,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub(super) enum AcceptArg {
    Strong,
    Medium,
}

impl From<AcceptArg> for EnrichAcceptThreshold {
    fn from(value: AcceptArg) -> Self {
        match value {
            AcceptArg::Strong => Self::ENRICH_ACCEPT_THRESHOLD_STRONG,
            AcceptArg::Medium => Self::ENRICH_ACCEPT_THRESHOLD_MEDIUM,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub(super) enum ResolutionArg {
    Apply,
    Reject,
    Skip,
}

impl From<ResolutionArg> for EnrichManualResolution {
    fn from(value: ResolutionArg) -> Self {
        match value {
            ResolutionArg::Apply => Self::ENRICH_MANUAL_RESOLUTION_APPLY,
            ResolutionArg::Reject => Self::ENRICH_MANUAL_RESOLUTION_REJECT,
            ResolutionArg::Skip => Self::ENRICH_MANUAL_RESOLUTION_SKIP,
        }
    }
}

#[derive(Subcommand)]
pub(super) enum EnrichCommand {
    #[command(about = "阶段 1（纯离线 0 网络）：扫描作品、伴生侧车与归档内嵌元信息")]
    Scan {
        #[arg(long = "provider", value_name = "PROVIDER")]
        providers: Vec<String>,
        #[arg(long = "work-id", value_name = "UUID")]
        work_ids: Vec<String>,
        #[arg(long, value_parser = clap::value_parser!(u32).range(1..=100_000))]
        limit: Option<u32>,
        #[arg(long, help = "仅扫描或启用伴生侧车文件")]
        from_sidecars: bool,
        #[arg(long, help = "仅扫描或启用归档内嵌侧车")]
        from_archives: bool,
        #[arg(long, help = "将批次标记为纯元数据模式")]
        pure_meta_only: bool,
        #[arg(long = "resume", value_name = "RUN_ID")]
        resume_run_id: Option<String>,
    },
    #[command(about = "阶段 2（缓存优先抓取）：调用 MetadataLookup 插件批量拉取候选")]
    Fetch {
        run_id: String,
        #[arg(long = "provider", value_name = "PROVIDER")]
        providers: Vec<String>,
        #[arg(
            long = "account",
            value_name = "PROVIDER=ACCOUNT_ID[@REV]",
            help = "按提供方绑定已就绪账号（可选 @revision）"
        )]
        accounts: Vec<String>,
        #[arg(long = "field", value_name = "FIELD")]
        fields: Vec<String>,
        #[arg(long, value_parser = clap::value_parser!(u32).range(1..=100_000))]
        max_queries: Option<u32>,
        #[arg(long, value_parser = clap::value_parser!(u32).range(1..=8))]
        max_candidates: Option<u32>,
        #[arg(long)]
        max_response_bytes: Option<u32>,
        #[arg(long, help = "禁用高优先级官方标量短路")]
        no_short_circuit: bool,
        #[arg(long, help = "从上次中断或限流游标续跑")]
        resume: bool,
        #[arg(long, conflicts_with_all = ["node", "pool"], help = "显式使用直连线路")]
        direct: bool,
        #[arg(long, conflicts_with_all = ["direct", "pool"], value_name = "ROUTE_NODE")]
        node: Option<String>,
        #[arg(long, conflicts_with_all = ["direct", "node"], value_name = "ROUTE_POOL")]
        pool: Option<String>,
    },
    #[command(about = "阶段 3（离线评分与差异计划）：生成 Lane A/B 与冲突预览，并可附带人工裁决")]
    Preview {
        run_id: String,
        #[arg(long, value_enum, default_value_t = AcceptArg::Strong)]
        accept: AcceptArg,
        #[arg(long, help = "仅输出冲突作品与待裁决项")]
        only_conflicts: bool,
        #[arg(long, help = "仅结算 Lane A 纯元数据字段")]
        pure_meta_only: bool,
        #[arg(
            long = "resolve",
            value_name = "WORK_ID:FIELD=apply|reject|skip",
            help = "预览前记录逐字段人工裁决"
        )]
        resolutions: Vec<String>,
        #[arg(
            long = "account",
            value_name = "PROVIDER=ACCOUNT_ID[@REV]",
            help = "覆盖活动账号作用域过滤"
        )]
        accounts: Vec<String>,
    },
    #[command(about = "记录单条字段决策的人工裁决（apply|reject|skip）")]
    Resolve {
        run_id: String,
        work_id: String,
        field: String,
        #[arg(value_enum)]
        action: ResolutionArg,
        #[arg(long, value_name = "CANDIDATE_ID")]
        candidate: Option<String>,
    },
    #[command(about = "阶段 4（双通道提交）：按字节预算提交 Lane A/B 更新或受控晋升")]
    Apply {
        run_id: String,
        #[arg(long, help = "只预演不写入 CRDT")]
        dry_run: bool,
        #[arg(long, value_enum)]
        accept: Option<AcceptArg>,
        #[arg(long, help = "仅提交 Lane A 纯元数据字段")]
        pure_meta_only: bool,
        #[arg(long, help = "续推崩溃前已提交图变更但未完成正文的意图")]
        resume: bool,
        #[arg(
            long = "artifact-map",
            value_name = "WORK_ID=JSON",
            help = "多 Artifact 作品晋升的显式 artifact_id -> media_external_id 映射"
        )]
        artifact_maps: Vec<String>,
    },
    #[command(about = "查询补全批次当前状态与待续推意图数")]
    Status { run_id: String },
    #[command(about = "协作取消正在运行的补全批次")]
    Cancel { run_id: String },
}

pub(super) async fn run<T>(
    client: &ManagementServiceClient<T>,
    args: EnrichArgs,
    default_workspace: Option<String>,
) -> Result<(), Failure>
where
    T: ClientTransport<ResponseBody: Body<Error: std::fmt::Display> + Unpin>,
{
    match args.command {
        EnrichCommand::Scan {
            providers,
            work_ids,
            limit,
            from_sidecars,
            from_archives,
            pure_meta_only,
            resume_run_id,
        } => {
            let workspace_id = super::workspace(args.workspace, default_workspace)?;
            let (opt_sidecars, opt_archives) = match (from_sidecars, from_archives) {
                (false, false) => (None, None),
                (true, false) => (Some(true), None),
                (false, true) => (None, Some(true)),
                (true, true) => (Some(true), Some(true)),
            };
            let reply = client
                .enrich_scan(EnrichScanRequest {
                    workspace_id,
                    work_ids,
                    source_providers: providers,
                    limit,
                    pure_meta_only,
                    resume_run_id,
                    from_sidecars: opt_sidecars,
                    from_archives: opt_archives,
                    ..Default::default()
                })
                .await?
                .into_owned();
            output(&reply)
        }
        EnrichCommand::Fetch {
            run_id,
            providers,
            accounts,
            fields,
            max_queries,
            max_candidates,
            max_response_bytes,
            no_short_circuit,
            resume,
            direct,
            node,
            pool,
        } => {
            let accounts = parse_account_bindings(&accounts)?;
            let route = build_route_choice(direct, node, pool);
            let reply = client
                .enrich_fetch(EnrichFetchRequest {
                    run_id,
                    providers,
                    requested_fields: fields,
                    accounts,
                    max_candidates,
                    max_response_bytes,
                    short_circuit_settled_scalars: Some(!no_short_circuit),
                    max_queries,
                    resume,
                    route: route.into(),
                    ..Default::default()
                })
                .await?
                .into_owned();
            output(&reply)
        }
        EnrichCommand::Preview {
            run_id,
            accept,
            only_conflicts,
            pure_meta_only,
            resolutions,
            accounts,
        } => {
            let parsed_resolutions = parse_resolve_specs(&resolutions)?;
            let active_accounts = parse_account_bindings(&accounts)?;
            for (work_item_id, field_path, resolution) in parsed_resolutions {
                client
                    .enrich_resolve_decision(EnrichResolveDecisionRequest {
                        run_id: run_id.clone(),
                        work_item_id,
                        field_path,
                        resolution: resolution.into(),
                        candidate_id: None,
                        ..Default::default()
                    })
                    .await?;
            }
            let reply = client
                .enrich_preview(EnrichPreviewRequest {
                    run_id,
                    accept_threshold: EnrichAcceptThreshold::from(accept).into(),
                    pure_meta_only,
                    only_conflicts,
                    active_accounts,
                    ..Default::default()
                })
                .await?
                .into_owned();
            output(&reply)
        }
        EnrichCommand::Resolve {
            run_id,
            work_id,
            field,
            action,
            candidate,
        } => {
            let reply = client
                .enrich_resolve_decision(EnrichResolveDecisionRequest {
                    run_id,
                    work_item_id: work_id,
                    field_path: field,
                    resolution: EnrichManualResolution::from(action).into(),
                    candidate_id: candidate,
                    ..Default::default()
                })
                .await?
                .into_owned();
            output(&reply)
        }
        EnrichCommand::Apply {
            run_id,
            dry_run,
            accept,
            pure_meta_only,
            resume,
            artifact_maps,
        } => {
            let promotion_artifact_maps = parse_work_artifact_maps(&artifact_maps)?;
            let threshold = accept
                .map(EnrichAcceptThreshold::from)
                .unwrap_or(EnrichAcceptThreshold::ENRICH_ACCEPT_THRESHOLD_UNSPECIFIED);
            let reply = client
                .enrich_apply(EnrichApplyRequest {
                    run_id,
                    pure_meta_only,
                    resume,
                    dry_run,
                    accept_threshold: threshold.into(),
                    promotion_artifact_maps: promotion_artifact_maps.into_iter().collect(),
                    ..Default::default()
                })
                .await?
                .into_owned();
            output(&reply)
        }
        EnrichCommand::Status { run_id } => {
            let reply = client
                .enrich_status(EnrichStatusRequest {
                    run_id,
                    ..Default::default()
                })
                .await?
                .into_owned();
            output(&reply)
        }
        EnrichCommand::Cancel { run_id } => {
            let reply = client
                .enrich_cancel(EnrichCancelRequest {
                    run_id,
                    ..Default::default()
                })
                .await?
                .into_owned();
            output(&reply)
        }
    }
}

pub(super) fn parse_account_bindings(raw: &[String]) -> Result<Vec<EnrichAccountBinding>, Failure> {
    let mut out = Vec::with_capacity(raw.len());
    for entry in raw {
        let Some((provider, rhs)) = entry.split_once('=') else {
            return Err(Failure::Local(
                "--account 必须使用 provider=account_id 或 provider=account_id@revision 格式",
            ));
        };
        let provider = provider.trim();
        let rhs = rhs.trim();
        if provider.is_empty() || rhs.is_empty() {
            return Err(Failure::Local(
                "--account 的 provider 和 account_id 不能为空",
            ));
        }
        let (account_id, credential_revision) = match rhs.rsplit_once('@') {
            Some((acct, rev_str)) if !acct.is_empty() => {
                let rev: u64 = rev_str
                    .parse()
                    .map_err(|_| Failure::Local("--account 的 @revision 必须为非负整数"))?;
                (acct, rev)
            }
            _ => (rhs, 0),
        };
        out.push(EnrichAccountBinding {
            provider: provider.to_owned(),
            account_id: account_id.to_owned(),
            credential_revision,
            ..Default::default()
        });
    }
    Ok(out)
}

pub(super) fn parse_resolve_specs(
    raw: &[String],
) -> Result<Vec<(String, String, EnrichManualResolution)>, Failure> {
    let mut out = Vec::with_capacity(raw.len());
    for spec in raw {
        let Some((work_id, rest)) = spec.split_once(':') else {
            return Err(Failure::Local(
                "--resolve 必须使用 <work_id>:<field>=apply|reject|skip 格式",
            ));
        };
        let Some((field, action)) = rest.rsplit_once('=') else {
            return Err(Failure::Local(
                "--resolve 必须使用 <work_id>:<field>=apply|reject|skip 格式",
            ));
        };
        let work_id = work_id.trim();
        let field = field.trim();
        if work_id.is_empty() || field.is_empty() {
            return Err(Failure::Local("--resolve 的 work_id 和 field 不能为空"));
        }
        let resolution = match action.trim() {
            "apply" => EnrichManualResolution::ENRICH_MANUAL_RESOLUTION_APPLY,
            "reject" => EnrichManualResolution::ENRICH_MANUAL_RESOLUTION_REJECT,
            "skip" => EnrichManualResolution::ENRICH_MANUAL_RESOLUTION_SKIP,
            _ => {
                return Err(Failure::Local(
                    "--resolve 的动作仅支持 apply、reject 或 skip",
                ));
            }
        };
        out.push((work_id.to_owned(), field.to_owned(), resolution));
    }
    Ok(out)
}

fn parse_work_artifact_maps(
    raw: &[String],
) -> Result<BTreeMap<String, PromotionArtifactMap>, Failure> {
    let mut out = BTreeMap::new();
    for entry in raw {
        let Some((work_id, json_str)) = entry.split_once('=') else {
            return Err(Failure::Local(
                "--artifact-map 必须使用 <work_id>={\"<artifact_id>\":\"<media_ext>\"} 格式",
            ));
        };
        let work_id = work_id.trim();
        if work_id.is_empty() {
            return Err(Failure::Local("--artifact-map 缺少 work_id"));
        }
        let parsed: BTreeMap<String, String> = serde_json::from_str(json_str)
            .map_err(|_| Failure::Local("--artifact-map 值必须为字符串映射 JSON 对象"))?;
        out.insert(
            work_id.to_owned(),
            PromotionArtifactMap {
                artifact_to_media_external_id: parsed.into_iter().collect(),
                ..Default::default()
            },
        );
    }
    Ok(out)
}

fn build_route_choice(
    direct: bool,
    node: Option<String>,
    pool: Option<String>,
) -> Option<RouteChoice> {
    let selection = if direct {
        Some(route_choice::Selection::Direct(true))
    } else if let Some(id) = node {
        Some(route_choice::Selection::Node(id))
    } else {
        pool.map(route_choice::Selection::Pool)
    };
    selection.map(|sel| RouteChoice {
        selection: Some(sel),
        ..Default::default()
    })
}
