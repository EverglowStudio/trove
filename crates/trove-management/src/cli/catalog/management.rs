use super::super::{Failure, output, stdin_bytes};
use clap::Subcommand;
use connectrpc::{client::ClientTransport, http_body::Body};
use serde::Deserialize;
use serde_json::{Map, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    io::Read,
    path::{Path, PathBuf},
};
use trove_management::{
    api::*,
    enrichment::{EnrichmentAuthor, EnrichmentTag},
};
use weft_core::items::MAX_ITEM_BODY_BYTES;

const MAX_JSON_INPUT_BYTES: usize = 4 * 1024 * 1024;
const MAX_PATCH_FILE_BYTES: usize = 512 * 1024;

#[derive(Subcommand)]
pub(super) enum PersonCommand {
    #[command(about = "将 trove:person 关联至 trove:public_identity")]
    Link {
        person_id: String,
        identity_id: String,
        #[arg(long, default_value = "user:manual")]
        source: String,
        #[arg(long)]
        confirmed: bool,
        #[arg(long)]
        confidence: Option<f64>,
    },
    #[command(about = "解除 trove:person 与 trove:public_identity 之间的关联")]
    Unlink {
        person_id: String,
        identity_id: String,
        #[arg(long)]
        source: Option<String>,
    },
    #[command(about = "单事务将源人物合并至目标人物并软删源人物")]
    Merge {
        source_person_id: String,
        target_person_id: String,
    },
}

#[derive(Subcommand)]
pub(super) enum TagCommand {
    #[command(about = "添加或更新 trove:tag_alias（alias -> canonical）")]
    Alias {
        alias_tag_id: String,
        canonical_tag_id: String,
        #[arg(long, default_value = "user:manual")]
        source: String,
        #[arg(long)]
        confirmed: bool,
        #[arg(long)]
        confidence: Option<f64>,
    },
    #[command(about = "移除 trove:tag_alias 关系")]
    Unalias {
        alias_tag_id: String,
        #[arg(long)]
        canonical: Option<String>,
        #[arg(long)]
        source: Option<String>,
    },
    #[command(about = "添加或更新 trove:tag_parent（child -> parent）")]
    Parent {
        child_tag_id: String,
        parent_tag_id: String,
        #[arg(long, default_value = "user:manual")]
        source: String,
        #[arg(long)]
        confirmed: bool,
        #[arg(long)]
        confidence: Option<f64>,
    },
    #[command(about = "移除 trove:tag_parent 关系")]
    Unparent {
        child_tag_id: String,
        parent_tag_id: String,
        #[arg(long)]
        source: Option<String>,
    },
    #[command(about = "列出多副本 CRDT 合并后的标签同义词/环冲突诊断")]
    Conflicts,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PatchExtBatchRecord {
    #[serde(alias = "work_id")]
    item_id: String,
    #[serde(default, alias = "ext", alias = "ext_set")]
    set: Map<String, Value>,
    #[serde(default, alias = "ext_unset")]
    unset: Vec<String>,
    #[serde(default)]
    expected_version: Option<Value>,
    #[serde(default)]
    lock_fields: bool,
    #[serde(default)]
    dry_run: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ApplyEnrichmentInput {
    #[serde(default, alias = "item_id")]
    work_id: Option<String>,
    #[serde(default)]
    title: Option<String>,
    #[serde(default)]
    summary: Option<String>,
    #[serde(default)]
    body_text: Option<String>,
    #[serde(default)]
    retire_body: bool,
    #[serde(default)]
    body_format: Option<String>,
    #[serde(default)]
    published_ms: Option<i64>,
    #[serde(default)]
    published_at: Option<String>,
    #[serde(default)]
    source_url: Option<String>,
    #[serde(default)]
    source_host: Option<String>,
    #[serde(default)]
    is_paid: Option<bool>,
    #[serde(default)]
    visibility: Option<String>,
    #[serde(default)]
    rating100: Option<i64>,
    #[serde(default)]
    user_note: Option<String>,
    #[serde(default)]
    aliases: Vec<String>,
    #[serde(default, alias = "ext")]
    ext_set: Map<String, Value>,
    #[serde(default)]
    ext_unset: Vec<String>,
    #[serde(default)]
    lock_fields: Vec<String>,
    #[serde(default)]
    unlock_fields: Vec<String>,
    #[serde(default)]
    force_locked: bool,
    #[serde(default)]
    expected_graph_version: Option<Value>,
    #[serde(default)]
    expected_body_version: Option<Value>,
    #[serde(default)]
    assertion_provider: Option<String>,
    #[serde(default)]
    authors: Vec<EnrichmentAuthor>,
    #[serde(default)]
    tags: Vec<EnrichmentTag>,
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn run_promote<T>(
    client: &ManagementServiceClient<T>,
    workspace_id: &str,
    work_id: String,
    provider: String,
    external_id: String,
    artifact_map: Option<String>,
    account: Option<String>,
    title: Option<String>,
    patch_json: Option<PathBuf>,
    dry_run: bool,
) -> Result<(), Failure>
where
    T: ClientTransport<ResponseBody: Body<Error: std::fmt::Display> + Unpin>,
{
    let artifact_media_map: BTreeMap<String, String> = match artifact_map {
        Some(raw) => serde_json::from_str(&raw)
            .map_err(|_| Failure::Local("--artifact-map 必须为字符串映射 JSON 对象"))?,
        None => BTreeMap::new(),
    };
    let post_promotion_patch_json = match patch_json.as_deref() {
        Some(path) => Some(read_file_or_stdin(path, MAX_PATCH_FILE_BYTES)?),
        None => None,
    };
    let reply = client
        .promote_work(PromoteWorkRequest {
            workspace_id: workspace_id.to_owned(),
            source_work_id: work_id,
            provider,
            target_work_external_id: external_id,
            artifact_media_map: artifact_media_map.into_iter().collect(),
            work_title: title,
            account_scope: account,
            post_promotion_patch_json,
            dry_run,
            ..Default::default()
        })
        .await?
        .into_owned();
    output(&reply)?;
    if matches!(
        reply.outcome.as_known(),
        Some(
            WorkPromotionOutcomeKind::WORK_PROMOTION_OUTCOME_KIND_CONFLICT
                | WorkPromotionOutcomeKind::WORK_PROMOTION_OUTCOME_KIND_UNSPECIFIED
        ) | None
    ) {
        return Err(Failure::Local("作品晋升存在冲突，请检查输出报告"));
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn run_patch_ext<T>(
    client: &ManagementServiceClient<T>,
    workspace_id: &str,
    item_id: Option<String>,
    set_entries: Vec<String>,
    unset_keys: Vec<String>,
    json_path: Option<PathBuf>,
    expected_version: Option<String>,
    lock_fields: bool,
    dry_run: bool,
) -> Result<(), Failure>
where
    T: ClientTransport<ResponseBody: Body<Error: std::fmt::Display> + Unpin>,
{
    if let Some(item_id) = item_id {
        let mut ext_map = Map::new();
        if let Some(path) = json_path.as_deref() {
            let bytes = read_file_or_stdin(path, 64 * 1024)?;
            let parsed: Value = serde_json::from_slice(&bytes)
                .map_err(|_| Failure::Local("--json 必须为合法 JSON 对象"))?;
            let Value::Object(obj) = parsed else {
                return Err(Failure::Local("--json 必须为 JSON 对象"));
            };
            ext_map.extend(obj);
        }
        for pair in &set_entries {
            let (k, v) = parse_ext_kv(pair)?;
            ext_map.insert(k, v);
        }
        if ext_map.is_empty() && unset_keys.is_empty() {
            return Err(Failure::Local(
                "patch-ext 至少需要 --set、--unset 或 --json 之一",
            ));
        }
        let expected_graph_version_json = parse_version_arg(expected_version.as_deref())?;
        let lock_list = if lock_fields {
            collect_ext_lock_fields(&ext_map, &unset_keys)
        } else {
            Vec::new()
        };
        let ext_set_json = (!ext_map.is_empty())
            .then(|| serde_json::to_vec(&ext_map).map_err(|_| Failure::Local("无法编码 ext JSON")))
            .transpose()?;
        let reply = client
            .patch_catalog_metadata(PatchCatalogMetadataRequest {
                workspace_id: workspace_id.to_owned(),
                item_id,
                ext_set_json,
                ext_unset: unset_keys,
                lock_fields: lock_list,
                expected_graph_version_json,
                dry_run,
                ..Default::default()
            })
            .await?
            .into_owned();
        return output(&reply);
    }

    // Batch JSONL / JSON array mode: `item_id` omitted, `--json <file|->` required.
    let Some(path) = json_path.as_deref() else {
        return Err(Failure::Local(
            "缺少 <item-id>；批量模式必须提供 --json <file|->",
        ));
    };
    if !set_entries.is_empty() || !unset_keys.is_empty() || expected_version.is_some() {
        return Err(Failure::Local(
            "批量 --json 模式不能同时指定 --set、--unset 或 --expected-version",
        ));
    }
    let bytes = read_file_or_stdin(path, MAX_JSON_INPUT_BYTES)?;
    let records: Vec<PatchExtBatchRecord> = parse_single_array_or_jsonl(&bytes)?;
    let mut results = Vec::with_capacity(records.len());
    let mut changed_count = 0usize;
    for rec in records {
        if rec.set.is_empty() && rec.unset.is_empty() {
            return Err(Failure::Local("批量 patch-ext 条目缺少 set 或 unset 字段"));
        }
        let effective_lock = lock_fields || rec.lock_fields;
        let lock_list = if effective_lock {
            collect_ext_lock_fields(&rec.set, &rec.unset)
        } else {
            Vec::new()
        };
        let ext_set_json = (!rec.set.is_empty())
            .then(|| serde_json::to_vec(&rec.set).map_err(|_| Failure::Local("无法编码 ext JSON")))
            .transpose()?;
        let expected_graph_version_json = rec
            .expected_version
            .as_ref()
            .map(|v| serde_json::to_vec(v).map_err(|_| Failure::Local("无法编码版本 JSON")))
            .transpose()?;
        let reply = client
            .patch_catalog_metadata(PatchCatalogMetadataRequest {
                workspace_id: workspace_id.to_owned(),
                item_id: rec.item_id,
                ext_set_json,
                ext_unset: rec.unset,
                lock_fields: lock_list,
                expected_graph_version_json,
                dry_run: dry_run || rec.dry_run,
                ..Default::default()
            })
            .await?
            .into_owned();
        if reply.changed {
            changed_count += 1;
        }
        results.push(reply);
    }
    output(&serde_json::json!({
        "batch": true,
        "total": results.len(),
        "changed": changed_count,
        "results": results,
    }))
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn run_apply_enrichment<T>(
    client: &ManagementServiceClient<T>,
    workspace_id: &str,
    work_id: Option<String>,
    from_json: PathBuf,
    body_file: Option<PathBuf>,
    lock_fields: bool,
    force_locked: bool,
    expected_version: Option<String>,
    expected_body_version: Option<String>,
    dry_run: bool,
) -> Result<(), Failure>
where
    T: ClientTransport<ResponseBody: Body<Error: std::fmt::Display> + Unpin>,
{
    let bytes = read_file_or_stdin(&from_json, MAX_JSON_INPUT_BYTES)?;
    if let Some(work_id) = work_id {
        let mut input: ApplyEnrichmentInput = serde_json::from_slice(&bytes)
            .map_err(|_| Failure::Local("--from-json 必须为严格的元数据补丁 JSON 对象"))?;
        if let Some(embedded) = input.work_id.as_deref()
            && embedded != work_id
        {
            return Err(Failure::Local("JSON 中的 work_id 与命令行参数不一致"));
        }
        if let Some(body_path) = body_file.as_deref() {
            let body_bytes = read_file_or_stdin(body_path, MAX_ITEM_BODY_BYTES)?;
            let body_str = String::from_utf8(body_bytes)
                .map_err(|_| Failure::Local("--body-file 必须为有效 UTF-8 文本"))?;
            input.body_text = Some(body_str);
            input.retire_body = false;
        }
        let req = build_patch_request(
            workspace_id,
            work_id,
            input,
            lock_fields,
            force_locked,
            expected_version.as_deref(),
            expected_body_version.as_deref(),
            dry_run,
        )?;
        let reply = client.patch_catalog_metadata(req).await?.into_owned();
        return output(&reply);
    }

    // Batch JSONL / JSON array mode: `work_id` omitted, each JSON record supplies `work_id`.
    if body_file.is_some() || expected_version.is_some() || expected_body_version.is_some() {
        return Err(Failure::Local(
            "批量 apply-enrichment 模式不能指定全局 --body-file 或预期版本参数",
        ));
    }
    let inputs: Vec<ApplyEnrichmentInput> = parse_single_array_or_jsonl(&bytes)?;
    let mut results = Vec::with_capacity(inputs.len());
    let mut changed_count = 0usize;
    for input in inputs {
        let Some(target_work_id) = input.work_id.clone() else {
            return Err(Failure::Local(
                "批量 apply-enrichment 每条记录必须包含 work_id",
            ));
        };
        let req = build_patch_request(
            workspace_id,
            target_work_id,
            input,
            lock_fields,
            force_locked,
            None,
            None,
            dry_run,
        )?;
        let reply = client.patch_catalog_metadata(req).await?.into_owned();
        if reply.changed {
            changed_count += 1;
        }
        results.push(reply);
    }
    output(&serde_json::json!({
        "batch": true,
        "total": results.len(),
        "changed": changed_count,
        "results": results,
    }))
}

pub(super) async fn run_person<T>(
    client: &ManagementServiceClient<T>,
    workspace_id: &str,
    command: PersonCommand,
) -> Result<(), Failure>
where
    T: ClientTransport<ResponseBody: Body<Error: std::fmt::Display> + Unpin>,
{
    match command {
        PersonCommand::Link {
            person_id,
            identity_id,
            source,
            confirmed,
            confidence,
        } => {
            let reply = client
                .link_person_identity(LinkPersonIdentityRequest {
                    workspace_id: workspace_id.to_owned(),
                    person_id,
                    identity_id,
                    source,
                    confirmed,
                    confidence,
                    ..Default::default()
                })
                .await?
                .into_owned();
            output(&reply)
        }
        PersonCommand::Unlink {
            person_id,
            identity_id,
            source,
        } => {
            let reply = client
                .unlink_person_identity(UnlinkPersonIdentityRequest {
                    workspace_id: workspace_id.to_owned(),
                    person_id,
                    identity_id,
                    source,
                    ..Default::default()
                })
                .await?
                .into_owned();
            output(&reply)
        }
        PersonCommand::Merge {
            source_person_id,
            target_person_id,
        } => {
            let reply = client
                .merge_persons(MergePersonsRequest {
                    workspace_id: workspace_id.to_owned(),
                    source_person_id,
                    target_person_id,
                    ..Default::default()
                })
                .await?
                .into_owned();
            output(&reply)
        }
    }
}

pub(super) async fn run_tag<T>(
    client: &ManagementServiceClient<T>,
    workspace_id: &str,
    command: TagCommand,
) -> Result<(), Failure>
where
    T: ClientTransport<ResponseBody: Body<Error: std::fmt::Display> + Unpin>,
{
    match command {
        TagCommand::Alias {
            alias_tag_id,
            canonical_tag_id,
            source,
            confirmed,
            confidence,
        } => {
            let reply = client
                .set_tag_alias(SetTagAliasRequest {
                    workspace_id: workspace_id.to_owned(),
                    alias_tag_id,
                    canonical_tag_id,
                    source,
                    confirmed,
                    confidence,
                    ..Default::default()
                })
                .await?
                .into_owned();
            output(&reply)
        }
        TagCommand::Unalias {
            alias_tag_id,
            canonical,
            source,
        } => {
            let reply = client
                .remove_tag_alias(RemoveTagAliasRequest {
                    workspace_id: workspace_id.to_owned(),
                    alias_tag_id,
                    canonical_tag_id: canonical,
                    source,
                    ..Default::default()
                })
                .await?
                .into_owned();
            output(&reply)
        }
        TagCommand::Parent {
            child_tag_id,
            parent_tag_id,
            source,
            confirmed,
            confidence,
        } => {
            let reply = client
                .set_tag_parent(SetTagParentRequest {
                    workspace_id: workspace_id.to_owned(),
                    child_tag_id,
                    parent_tag_id,
                    source,
                    confirmed,
                    confidence,
                    ..Default::default()
                })
                .await?
                .into_owned();
            output(&reply)
        }
        TagCommand::Unparent {
            child_tag_id,
            parent_tag_id,
            source,
        } => {
            let reply = client
                .remove_tag_parent(RemoveTagParentRequest {
                    workspace_id: workspace_id.to_owned(),
                    child_tag_id,
                    parent_tag_id,
                    source,
                    ..Default::default()
                })
                .await?
                .into_owned();
            output(&reply)
        }
        TagCommand::Conflicts => {
            let reply = client
                .list_tag_taxonomy_conflicts(ListTagTaxonomyConflictsRequest {
                    workspace_id: workspace_id.to_owned(),
                    ..Default::default()
                })
                .await?
                .into_owned();
            output(&reply)
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn build_patch_request(
    workspace_id: &str,
    work_id: String,
    input: ApplyEnrichmentInput,
    lock_all_touched: bool,
    cli_force_locked: bool,
    cli_expected_version: Option<&str>,
    cli_expected_body_version: Option<&str>,
    dry_run: bool,
) -> Result<PatchCatalogMetadataRequest, Failure> {
    let mut locks: BTreeSet<String> = input.lock_fields.into_iter().collect();
    if lock_all_touched {
        if input.title.is_some() {
            locks.insert("title".into());
        }
        if input.summary.is_some() {
            locks.insert("summary".into());
        }
        if input.body_text.is_some() || input.retire_body {
            locks.insert("body".into());
        }
        if input.body_format.is_some() {
            locks.insert("body_format".into());
        }
        if input.published_ms.is_some() || input.published_at.is_some() {
            locks.insert("published_at".into());
        }
        if input.source_url.is_some() {
            locks.insert("source_url".into());
        }
        if input.source_host.is_some() {
            locks.insert("source_host".into());
        }
        if input.is_paid.is_some() {
            locks.insert("is_paid".into());
        }
        if input.visibility.is_some() {
            locks.insert("visibility".into());
        }
        if input.rating100.is_some() {
            locks.insert("rating100".into());
        }
        if input.user_note.is_some() {
            locks.insert("user_note".into());
        }
        if !input.aliases.is_empty() {
            locks.insert("aliases".into());
        }
        for key in collect_ext_lock_fields(&input.ext_set, &input.ext_unset) {
            locks.insert(key);
        }
        if !input.authors.is_empty() {
            locks.insert("authors".into());
        }
        if !input.tags.is_empty() {
            locks.insert("tags".into());
        }
    }

    let ext_set_json = (!input.ext_set.is_empty())
        .then(|| {
            serde_json::to_vec(&input.ext_set).map_err(|_| Failure::Local("无法编码 ext_set JSON"))
        })
        .transpose()?;
    let expected_graph_version_json = match cli_expected_version {
        Some(raw) => parse_version_arg(Some(raw))?,
        None => input
            .expected_graph_version
            .as_ref()
            .map(|v| serde_json::to_vec(v).map_err(|_| Failure::Local("无法编码预期图版本")))
            .transpose()?,
    };
    let expected_body_version_json = match cli_expected_body_version {
        Some(raw) => parse_version_arg(Some(raw))?,
        None => input
            .expected_body_version
            .as_ref()
            .map(|v| serde_json::to_vec(v).map_err(|_| Failure::Local("无法编码预期正文版本")))
            .transpose()?,
    };
    let authors = input
        .authors
        .into_iter()
        .map(|a| CatalogAuthorPatch {
            external_id: a.external_id,
            display_name: a.display_name,
            role: a.role,
            aliases: a.aliases,
            source_url: a.source_url,
            ..Default::default()
        })
        .collect();
    let tags = input
        .tags
        .into_iter()
        .map(|t| CatalogTagPatch {
            namespace: t.namespace,
            key: t.key,
            display_name: t.display_name,
            aliases: t.aliases,
            ..Default::default()
        })
        .collect();

    Ok(PatchCatalogMetadataRequest {
        workspace_id: workspace_id.to_owned(),
        item_id: work_id,
        title: input.title,
        summary: input.summary,
        body_text: input.body_text,
        retire_body: input.retire_body,
        body_format: input.body_format,
        published_ms: input.published_ms,
        published_at: input.published_at,
        source_url: input.source_url,
        source_host: input.source_host,
        is_paid: input.is_paid,
        visibility: input.visibility,
        rating100: input.rating100,
        user_note: input.user_note,
        aliases: input.aliases,
        ext_set_json,
        ext_unset: input.ext_unset,
        lock_fields: locks.into_iter().collect(),
        unlock_fields: input.unlock_fields,
        force_locked: cli_force_locked || input.force_locked,
        expected_graph_version_json,
        expected_body_version_json,
        dry_run,
        assertion_provider: input.assertion_provider,
        authors,
        tags,
        ..Default::default()
    })
}

fn parse_ext_kv(pair: &str) -> Result<(String, Value), Failure> {
    let Some((key, raw_val)) = pair.split_once('=') else {
        return Err(Failure::Local("--set 必须使用 key=value 格式"));
    };
    let key = key.trim();
    if key.is_empty() {
        return Err(Failure::Local("--set 的 key 不能为空"));
    }
    let val = serde_json::from_str::<Value>(raw_val)
        .unwrap_or_else(|_| Value::String(raw_val.to_owned()));
    Ok((key.to_owned(), val))
}

fn collect_ext_lock_fields(set: &Map<String, Value>, unset: &[String]) -> Vec<String> {
    let mut out = BTreeSet::new();
    for k in set.keys() {
        out.insert(format!("ext.{k}"));
    }
    for k in unset {
        out.insert(format!("ext.{k}"));
    }
    out.into_iter().collect()
}

fn parse_version_arg(raw: Option<&str>) -> Result<Option<Vec<u8>>, Failure> {
    let Some(text) = raw else {
        return Ok(None);
    };
    let val: Value =
        serde_json::from_str(text).map_err(|_| Failure::Local("预期版本参数必须为合法 JSON"))?;
    let bytes = serde_json::to_vec(&val).map_err(|_| Failure::Local("无法编码预期版本 JSON"))?;
    Ok(Some(bytes))
}

fn read_file_or_stdin(path: &Path, limit: usize) -> Result<Vec<u8>, Failure> {
    if path == Path::new("-") {
        return stdin_bytes(limit);
    }
    let mut bytes = Vec::new();
    std::fs::File::open(path)
        .map_err(|_| Failure::Local("无法打开输入文件"))?
        .take(limit as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| Failure::Local("无法读取输入文件"))?;
    if bytes.len() > limit {
        return Err(Failure::Local("输入文件超出预算"));
    }
    Ok(bytes)
}

fn parse_single_array_or_jsonl<T: serde::de::DeserializeOwned>(
    bytes: &[u8],
) -> Result<Vec<T>, Failure> {
    let text = std::str::from_utf8(bytes)
        .map_err(|_| Failure::Local("输入必须为 UTF-8 JSON 或 JSONL"))?
        .trim();
    if text.is_empty() {
        return Err(Failure::Local("输入 JSON 为空"));
    }
    if let Ok(single) = serde_json::from_str::<T>(text) {
        return Ok(vec![single]);
    }
    if text.starts_with('[') {
        let list: Vec<T> = serde_json::from_str(text)
            .map_err(|_| Failure::Local("输入 JSON 数组格式无效或含未知字段"))?;
        if list.is_empty() {
            return Err(Failure::Local("输入 JSON 数组为空"));
        }
        return Ok(list);
    }
    let mut out = Vec::new();
    for line in text.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let item: T = serde_json::from_str(trimmed)
            .map_err(|_| Failure::Local("JSONL 行格式无效或含未知字段"))?;
        out.push(item);
    }
    if out.is_empty() {
        return Err(Failure::Local("输入 JSONL 为空"));
    }
    Ok(out)
}
