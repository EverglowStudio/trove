use super::*;
use crate::{
    api::*,
    recently_deleted::{
        TrashScope, counts_as_member, now_ms, ownership::edge_variant_key,
        reclamation::ReclamationState,
    },
    store,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};
use trove_core::library::{
    Item, ItemContentKind, ItemEdge, ItemFile, ItemFilter, ItemMutation, ItemOrderTarget,
    ItemPredicate, ItemProperties, ItemPropertyFilter, ItemPropertyOperator, ItemQuery,
    ItemQueryScope, ItemRef, ItemScalar, Library,
    catalog::{
        ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, CATALOG_TYPE, CONFIRMED_PROPERTY,
        ChangeSummaryBatchPacker, ChangeSummaryBudgetLimits, EXTERNAL_ID_PROPERTY, ExternalId,
        MEDIA_SIMILARITY_SCHEMA_ID, MEDIA_SIMILARITY_SCHEMA_V2_ID,
        MEDIA_SIMILARITY_SCHEMA_V3_ID, Record, SIMILARITY_CANONICALIZE_NAMESPACE,
        SIMILARITY_CANONICALIZE_TYPE, SIMILARITY_CLUSTER_NAMESPACE, SIMILARITY_CLUSTER_TYPE,
        SIMILARITY_IGNORE_NAMESPACE, SIMILARITY_IGNORE_TYPE, SIMILARITY_MEMBER_RELATION,
        SOURCE_PROPERTY, WORK_ARTIFACT_RELATION, WORK_TYPE,
        facts::{
            DATE_FACTS, DEFAULT_VARIANT_KEY, DISPLAY_UNIT_REF, EXT_PROPERTY, IS_PREFERRED,
            MEDIA_CLARITY_FLAGS, MEDIA_CLARITY_GRADE, MEDIA_CLARITY_SCORE,
            MEDIA_EFFECTIVE_RESOLUTION, MEDIA_KIND, MEDIA_MIME, MEDIA_ROLE, PAGE_ORDINAL,
            PRESENTATION_FACTS, SIM_CLARITY_GRADE, SIM_CLARITY_SCORE, SIM_CLUSTER_KEY,
            SIM_CLUSTER_NUM, SIM_EFFECTIVE_RESOLUTION, SIM_IGNORE_SIGNATURE, SIM_IGNORED_AT_MS,
            SIM_MATCH_NOTE, SIM_MEDIA_KIND, SIM_MEMBER_COUNT, SIM_OVERLAP_MS, SIM_RANK,
            SIM_RECLAIMABLE_BYTES, SIM_SAVINGS_BAND, SIM_SIMILARITY_BPS, SIM_TIER, SIM_TIER_EXACT,
            SIM_CANONICALIZE_CREATED_AT_MS, SIM_CANONICALIZE_ID, SIM_CANONICALIZE_KEEP_FILE,
            SIM_CANONICALIZE_RECEIPT, SIM_CANONICALIZE_UNDONE, SOURCE_HOST, SOURCE_KEY,
            SOURCE_PROVIDER, SOURCE_URL, TimeField, VARIANT_KEY, sim_ignore_signature,
            sim_savings_band, validate_edge_properties,
        },
        media_similarity, media_similarity_v2, media_similarity_v3, record_mutation,
    },
    views::{
        DirectoryKey,
        presets::{SIMILAR_MEDIA_VIEW, SIMILAR_MEDIA_VIEW_VERSION},
    },
};
use unicode_normalization::UnicodeNormalization;
use weft_core::{
    ConnectError,
    items::{
        ItemPropertyMutation, ItemPropertyValue, PROPERTY_SCHEMA_TYPE, SCHEMA_DEFINITION_PROPERTY,
        TYPE_SCHEMA_TYPE, schema::SchemaSet,
    },
};

const CANONICALIZE_SOURCE: &str = "similar-media-canonicalize";
/// Leave 1 KiB headroom below Weft's 16 KiB `MAX_ITEM_PROPERTIES_BYTES` so Undo
/// can also record `undo_command_id` and counts without hitting the limit.
const MAX_RECEIPT_PROPERTIES_BYTES: usize = 15 * 1024;

pub(super) struct CanonicalizeParams {
    pub workspace_id: String,
    pub command_id: String,
    pub cluster_key: Option<String>,
    pub cluster_id: Option<String>,
    pub keep_rank: Option<i64>,
    pub keep_file_id: Option<String>,
    pub merge_ranks: Vec<i64>,
    pub merge_file_ids: Vec<String>,
    pub expected_keep_size: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum CanonicalizeStatus {
    Pending,
    Completed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredItemFile {
    hash: String,
    size: u64,
    media_type: String,
}

impl From<&ItemFile> for StoredItemFile {
    fn from(value: &ItemFile) -> Self {
        Self {
            hash: value.hash.clone(),
            size: value.size,
            media_type: value.media_type.clone(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PlannedRepoint {
    temp_id: String,
    artifact_id: String,
    edge_name: String,
    properties: ItemProperties,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PlannedTrash {
    delete_command_id: String,
    work_id: String,
    artifact_id: String,
    binding_id: String,
    file_id: String,
    file: StoredItemFile,
    origin_name: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ClusterSnapshot {
    dissolved: bool,
    removed_edge_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    original_member_count: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    original_reclaimable_bytes: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    original_savings_band: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    updated_member_count: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    updated_reclaimable_bytes: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    updated_savings_band: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct TrashedMemberRecord {
    trash_id: String,
    deletion_revision: u64,
    work_id: String,
    artifact_id: String,
    binding_id: String,
    file_id: String,
    cas_hash: String,
    file_size: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredCanonicalizeReceipt {
    status: CanonicalizeStatus,
    canonicalize_id: String,
    cluster_id: String,
    cluster_key: String,
    tier: String,
    keep_file_id: String,
    keep_cas_hash: String,
    losing_cas_hashes: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    planned_repoints: Vec<PlannedRepoint>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    planned_trashes: Vec<PlannedTrash>,
    #[serde(default)]
    added_rep_edge_ids: Vec<String>,
    #[serde(default)]
    trashed_members: Vec<TrashedMemberRecord>,
    reclaimable_bytes: u64,
    cluster_dissolved: bool,
    cluster_snapshot: ClusterSnapshot,
    request_digest: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    undo_command_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    undo_restored_members: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    undo_removed_repoints: Option<usize>,
}

impl StoredCanonicalizeReceipt {
    fn to_canonicalize_reply(&self) -> Reply {
        Reply::Canonicalize {
            canonicalize_id: self.canonicalize_id.clone(),
            cluster_key: self.cluster_key.clone(),
            keep_file_id: self.keep_file_id.clone(),
            repointed_artifacts: self.added_rep_edge_ids.len(),
            trashed_count: self.trashed_members.len(),
            losing_cas_count: self.losing_cas_hashes.len(),
            reclaimable_bytes: self.reclaimable_bytes,
            cluster_dissolved: self.cluster_dissolved,
            trash_ids: self
                .trashed_members
                .iter()
                .map(|m| m.trash_id.clone())
                .collect(),
        }
    }
}

enum CanonicalizeAction {
    AlreadyCompleted(Reply),
    Execute {
        receipt_item_id: String,
        pending: Box<StoredCanonicalizeReceipt>,
    },
}

#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum TestCanonicalizeStop {
    PendingReceipt,
    Repoints,
    FirstTrash,
    ClusterCleanup,
}

struct LoadedCluster {
    cluster_id: String,
    cluster_key: String,
    tier: String,
    media_kind: String,
    all_edges: Vec<ItemEdge>,
    members: Vec<LoadedClusterMember>,
}

struct LoadedClusterMember {
    info: ClusterMemberInfo,
    file_item: Item,
}

fn catalog_err(err: ConnectError) -> Error {
    Error::Catalog(Arc::new(err))
}

fn equal(property: &str, value: ItemScalar) -> ItemPropertyFilter {
    ItemPropertyFilter {
        path: vec![property.into()],
        operator: ItemPropertyOperator::Eq,
        value,
    }
}

fn validate_cluster_key(value: &str) -> Result<()> {
    store::text(value, 64)?;
    let digits = value
        .strip_prefix('G')
        .ok_or(Error::Invalid("cluster key must start with 'G'"))?;
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return Err(Error::Invalid("invalid cluster key format"));
    }
    Ok(())
}

fn derived_uuid(command_id: &str, scope: &str, key: &str) -> String {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"trove:sim-media:uuid:v1:");
    hasher.update(command_id.as_bytes());
    hasher.update(b":");
    hasher.update(scope.as_bytes());
    hasher.update(b":");
    hasher.update(key.as_bytes());
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&hasher.finalize().as_bytes()[..16]);
    bytes[6] = (bytes[6] & 0x0f) | 0x50;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    uuid::Uuid::from_bytes(bytes).to_string()
}

fn canonicalize_request_digest(params: &CanonicalizeParams) -> Result<String> {
    let mut merge_ranks = params.merge_ranks.clone();
    merge_ranks.sort_unstable();
    merge_ranks.dedup();
    let mut merge_file_ids = params.merge_file_ids.clone();
    merge_file_ids.sort();
    merge_file_ids.dedup();
    let payload = serde_json::to_vec(&(
        "canonicalize:v1",
        &params.workspace_id,
        &params.cluster_key,
        &params.cluster_id,
        &params.keep_rank,
        &params.keep_file_id,
        &merge_ranks,
        &merge_file_ids,
        &params.expected_keep_size,
    ))
    .map_err(|_| Error::Schema)?;
    Ok(blake3::hash(&payload).to_hex().to_string())
}

async fn query_schema_definition_names(
    library: &Library,
    schema_type: &str,
) -> Result<BTreeSet<String>> {
    let mut names = BTreeSet::new();
    let mut after = String::new();
    loop {
        let page = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::All,
                    predicate: ItemFilter {
                        types: vec![schema_type.into()],
                        properties: Vec::new(),
                    }
                    .into(),
                    order: Vec::new(),
                },
                after,
                128,
            )
            .await
            .map_err(catalog_err)?;
        for entry in &page.entries {
            if !entry.item.title.is_empty() {
                names.insert(entry.item.title.clone());
            } else if let Ok(item) = library.get(entry.item.id.clone()).await
                && let Some(name) = item
                    .properties
                    .get(SCHEMA_DEFINITION_PROPERTY)
                    .and_then(|v| v.get("name"))
                    .and_then(Value::as_str)
            {
                names.insert(name.to_owned());
            }
        }
        if !page.has_more || page.through.is_empty() {
            break;
        }
        after = page.through;
    }
    Ok(names)
}

async fn is_v1_schema_installed(library: &Library) -> Result<bool> {
    let types = query_schema_definition_names(library, TYPE_SCHEMA_TYPE).await?;
    Ok(types.contains(SIMILARITY_CLUSTER_TYPE))
}

async fn is_v2_schema_installed(library: &Library) -> Result<bool> {
    let props = query_schema_definition_names(library, PROPERTY_SCHEMA_TYPE).await?;
    Ok(props.contains(SIM_CLUSTER_NUM))
}

async fn is_v3_schema_installed(library: &Library) -> Result<bool> {
    let types = query_schema_definition_names(library, TYPE_SCHEMA_TYPE).await?;
    if !types.contains(SIMILARITY_IGNORE_TYPE) || !types.contains(SIMILARITY_CANONICALIZE_TYPE) {
        return Ok(false);
    }
    let props = query_schema_definition_names(library, PROPERTY_SCHEMA_TYPE).await?;
    Ok(props.contains(SIM_RECLAIMABLE_BYTES)
        && props.contains(SIM_SAVINGS_BAND)
        && props.contains(SIM_IGNORE_SIGNATURE)
        && props.contains(SIM_CANONICALIZE_ID)
        && props.contains(SIM_CANONICALIZE_RECEIPT))
}

async fn apply_schema_set_idempotent<F, Fut>(
    library: &Library,
    schema_id: &str,
    schema: SchemaSet,
    verify: F,
) -> Result<()>
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = Result<bool>>,
{
    let mutations = schema.mutations().map_err(catalog_err)?;
    match library.apply(schema_id.into(), None, mutations).await {
        Ok(result) if result.receipt.applied && result.receipt.durable => Ok(()),
        Ok(_) => Err(Error::Schema),
        Err(err)
            if matches!(
                err.code,
                connectrpc::ErrorCode::Aborted | connectrpc::ErrorCode::AlreadyExists
            ) =>
        {
            if verify().await? {
                Ok(())
            } else {
                Err(catalog_err(err))
            }
        }
        Err(err) => Err(catalog_err(err)),
    }
}

async fn ensure_similarity_schema_v3(library: &Library) -> Result<()> {
    if !is_v1_schema_installed(library).await? {
        apply_schema_set_idempotent(
            library,
            MEDIA_SIMILARITY_SCHEMA_ID,
            media_similarity(),
            || is_v1_schema_installed(library),
        )
        .await?;
    }
    if !is_v2_schema_installed(library).await? {
        apply_schema_set_idempotent(
            library,
            MEDIA_SIMILARITY_SCHEMA_V2_ID,
            media_similarity_v2(),
            || is_v2_schema_installed(library),
        )
        .await?;
    }
    if !is_v3_schema_installed(library).await? {
        apply_schema_set_idempotent(
            library,
            MEDIA_SIMILARITY_SCHEMA_V3_ID,
            media_similarity_v3(),
            || is_v3_schema_installed(library),
        )
        .await?;
    }
    Ok(())
}

async fn resolve_cluster_item(
    library: &Library,
    cluster_key: Option<&str>,
    cluster_id: Option<&str>,
) -> Result<Item> {
    if cluster_key.is_none() && cluster_id.is_none() {
        return Err(Error::Invalid("cluster_key or cluster_id required"));
    }
    if let Some(key) = cluster_key {
        validate_cluster_key(key)?;
    }
    if let Some(id) = cluster_id {
        store::uuid(id)?;
    }

    let item = if let Some(id) = cluster_id {
        let item = library.get(id.to_owned()).await.map_err(|err| {
            if err.code == connectrpc::ErrorCode::NotFound {
                Error::NotFound
            } else {
                catalog_err(err)
            }
        })?;
        if !item.summary.alive
            || !item
                .summary
                .types
                .iter()
                .any(|ty| ty == SIMILARITY_CLUSTER_TYPE)
        {
            return Err(Error::NotFound);
        }
        item
    } else {
        let key = cluster_key.expect("validated above");
        if !is_v1_schema_installed(library).await? {
            return Err(Error::NotFound);
        }
        let mut found_ids = BTreeSet::new();
        let page = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::All,
                    predicate: ItemFilter {
                        types: vec![SIMILARITY_CLUSTER_TYPE.into()],
                        properties: vec![equal(SIM_CLUSTER_KEY, ItemScalar::String(key.into()))],
                    }
                    .into(),
                    order: Vec::new(),
                },
                String::new(),
                8,
            )
            .await
            .map_err(catalog_err)?;
        for entry in page.entries {
            if entry.item.alive {
                found_ids.insert(entry.item.id);
            }
        }
        if found_ids.is_empty() {
            let ext = ExternalId {
                namespace: SIMILARITY_CLUSTER_NAMESPACE.into(),
                value: key.into(),
            };
            let ext_page = library
                .query(
                    ItemQuery {
                        scope: ItemQueryScope::All,
                        predicate: ItemFilter {
                            types: vec![CATALOG_TYPE.into(), SIMILARITY_CLUSTER_TYPE.into()],
                            properties: vec![equal(
                                EXTERNAL_ID_PROPERTY,
                                ItemScalar::String(ext.key().map_err(catalog_err)?),
                            )],
                        }
                        .into(),
                        order: Vec::new(),
                    },
                    String::new(),
                    8,
                )
                .await
                .map_err(catalog_err)?;
            for entry in ext_page.entries {
                if entry.item.alive {
                    found_ids.insert(entry.item.id);
                }
            }
        }
        match found_ids.len() {
            0 => return Err(Error::NotFound),
            1 => {
                let id = found_ids.into_iter().next().expect("checked len == 1");
                library.get(id).await.map_err(catalog_err)?
            }
            _ => return Err(Error::Conflict),
        }
    };

    if let Some(expected_key) = cluster_key {
        let actual_key = item
            .properties
            .get(SIM_CLUSTER_KEY)
            .and_then(Value::as_str)
            .unwrap_or(&item.summary.title);
        if actual_key != expected_key {
            return Err(Error::Conflict);
        }
    }
    Ok(item)
}

async fn list_live_edges_from(
    library: &Library,
    parent_id: &str,
    relation: &str,
) -> Result<Vec<(weft_core::items::ItemSummary, ItemEdge)>> {
    let mut out = Vec::new();
    let mut after = String::new();
    loop {
        let page = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Children {
                        parent: parent_id.to_owned(),
                        relation: relation.to_owned(),
                    },
                    predicate: ItemFilter::default().into(),
                    order: Vec::new(),
                },
                after,
                128,
            )
            .await
            .map_err(catalog_err)?;
        for entry in page.entries {
            if let Some(edge) = entry.edge
                && edge.alive
                && edge.visible
            {
                out.push((entry.item, edge));
            }
        }
        if !page.has_more || page.through.is_empty() {
            break;
        }
        after = page.through;
    }
    Ok(out)
}

async fn list_live_edges_to(
    library: &Library,
    child_id: &str,
    relation: &str,
) -> Result<Vec<(weft_core::items::ItemSummary, ItemEdge)>> {
    let mut out = Vec::new();
    let mut after = String::new();
    loop {
        let page = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Parents {
                        child: child_id.to_owned(),
                        relation: relation.to_owned(),
                    },
                    predicate: ItemFilter::default().into(),
                    order: Vec::new(),
                },
                after,
                128,
            )
            .await
            .map_err(catalog_err)?;
        for entry in page.entries {
            if let Some(edge) = entry.edge
                && edge.alive
                && edge.visible
            {
                out.push((entry.item, edge));
            }
        }
        if !page.has_more || page.through.is_empty() {
            break;
        }
        after = page.through;
    }
    Ok(out)
}

async fn live_file_owners(
    library: &Library,
    file_id: &str,
) -> Result<(Vec<String>, Vec<String>, Option<String>)> {
    let rep_parents = list_live_edges_to(library, file_id, ARTIFACT_FILE_RELATION).await?;
    let mut artifact_ids = BTreeSet::new();
    let mut work_ids = BTreeSet::new();
    let mut best_title: Option<String> = None;

    for (art_summary, rep_edge) in rep_parents {
        if !art_summary.alive || !art_summary.types.iter().any(|ty| ty == ARTIFACT_TYPE) {
            continue;
        }
        let artifact = library
            .get(art_summary.id.clone())
            .await
            .map_err(catalog_err)?;
        if !artifact.summary.alive || !counts_as_member(&artifact, &rep_edge) {
            continue;
        }
        let work_parents =
            list_live_edges_to(library, &artifact.summary.id, WORK_ARTIFACT_RELATION).await?;
        let mut has_live_work = false;
        for (work_summary, _) in work_parents {
            if work_summary.alive && work_summary.types.iter().any(|ty| ty == WORK_TYPE) {
                has_live_work = true;
                if best_title.is_none() && !work_summary.title.trim().is_empty() {
                    best_title = Some(work_summary.title.clone());
                }
                work_ids.insert(work_summary.id);
            }
        }
        if has_live_work {
            if best_title.is_none() && !artifact.summary.title.trim().is_empty() {
                best_title = Some(artifact.summary.title.clone());
            }
            artifact_ids.insert(artifact.summary.id);
        }
    }
    Ok((
        work_ids.into_iter().collect(),
        artifact_ids.into_iter().collect(),
        best_title,
    ))
}

async fn load_cluster(
    library: &Library,
    cluster_item: &Item,
) -> Result<LoadedCluster> {
    let cluster_key = cluster_item
        .properties
        .get(SIM_CLUSTER_KEY)
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .unwrap_or(&cluster_item.summary.title)
        .to_owned();
    let tier = cluster_item
        .properties
        .get(SIM_TIER)
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned();
    let media_kind = cluster_item
        .properties
        .get(SIM_MEDIA_KIND)
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_owned();

    let children =
        list_live_edges_from(library, &cluster_item.summary.id, SIMILARITY_MEMBER_RELATION).await?;
    let mut all_edges = Vec::with_capacity(children.len());
    let mut members = Vec::with_capacity(children.len());

    for (summary, edge) in children {
        all_edges.push(edge.clone());
        if !summary.alive || summary.kind != ItemContentKind::File {
            continue;
        }
        let file_item = match library.get(summary.id.clone()).await {
            Ok(item) => item,
            Err(err) if err.code == connectrpc::ErrorCode::NotFound => continue,
            Err(err) => return Err(catalog_err(err)),
        };
        if !file_item.summary.alive || file_item.summary.kind != ItemContentKind::File {
            continue;
        }
        let Some(item_file) = file_item.summary.file.clone() else {
            continue;
        };
        let rank = edge
            .properties
            .get(SIM_RANK)
            .and_then(Value::as_i64)
            .unwrap_or(0);
        let clarity_score = edge
            .properties
            .get(SIM_CLARITY_SCORE)
            .and_then(Value::as_i64)
            .or_else(|| {
                file_item
                    .properties
                    .get(MEDIA_CLARITY_SCORE)
                    .and_then(Value::as_i64)
            })
            .unwrap_or(0);
        let clarity_grade = edge
            .properties
            .get(SIM_CLARITY_GRADE)
            .and_then(Value::as_str)
            .or_else(|| {
                file_item
                    .properties
                    .get(MEDIA_CLARITY_GRADE)
                    .and_then(Value::as_str)
            })
            .unwrap_or("?")
            .to_owned();
        let clarity_flags = file_item
            .properties
            .get(MEDIA_CLARITY_FLAGS)
            .and_then(Value::as_i64)
            .unwrap_or(0);
        let effective_resolution = edge
            .properties
            .get(SIM_EFFECTIVE_RESOLUTION)
            .and_then(Value::as_i64)
            .or_else(|| {
                file_item
                    .properties
                    .get(MEDIA_EFFECTIVE_RESOLUTION)
                    .and_then(Value::as_i64)
            })
            .unwrap_or(0);
        let similarity_bps = edge
            .properties
            .get(SIM_SIMILARITY_BPS)
            .and_then(Value::as_i64)
            .unwrap_or(0);
        let overlap_ms = edge.properties.get(SIM_OVERLAP_MS).and_then(Value::as_i64);
        let match_note = edge
            .properties
            .get(SIM_MATCH_NOTE)
            .and_then(Value::as_str)
            .map(str::to_owned);

        let (work_ids, artifact_ids, owner_title) =
            live_file_owners(library, &file_item.summary.id).await?;
        let title = owner_title.unwrap_or_else(|| file_item.summary.title.clone());
        let work_count = work_ids.len();
        let artifact_count = artifact_ids.len();

        members.push(LoadedClusterMember {
            info: ClusterMemberInfo {
                file_id: file_item.summary.id.clone(),
                edge_id: edge.id,
                cas_hash: item_file.hash,
                file_size: item_file.size,
                media_type: item_file.media_type,
                rank,
                clarity_score,
                clarity_grade,
                clarity_flags,
                effective_resolution,
                similarity_bps,
                overlap_ms,
                match_note,
                title,
                work_count,
                artifact_count,
                work_ids,
                artifact_ids,
            },
            file_item,
        });
    }

    all_edges.sort_by(|a, b| a.id.cmp(&b.id));
    members.sort_by(|a, b| {
        a.info
            .rank
            .cmp(&b.info.rank)
            .then_with(|| a.info.file_id.cmp(&b.info.file_id))
    });

    Ok(LoadedCluster {
        cluster_id: cluster_item.summary.id.clone(),
        cluster_key,
        tier,
        media_kind,
        all_edges,
        members,
    })
}

fn compute_reclaimable_bytes<'a>(
    keep_cas_hash: Option<&str>,
    members: impl IntoIterator<Item = (&'a str, u64)>,
) -> u64 {
    let mut losing_cas = BTreeMap::<&str, u64>::new();
    for (hash, size) in members {
        if is_empty_media_file(size, hash) {
            continue;
        }
        if keep_cas_hash.is_some_and(|keep| keep == hash) {
            continue;
        }
        losing_cas.entry(hash).or_insert(size);
    }
    losing_cas.values().copied().fold(0u64, u64::saturating_add)
}

async fn find_alive_files_by_hash(library: &Library, cas_hash: &str) -> Result<Vec<Item>> {
    let mut file_ids = BTreeSet::new();
    let mut after = String::new();
    loop {
        let page = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::All,
                    predicate: ItemPredicate::FileHash {
                        value: cas_hash.to_owned(),
                        prefix: false,
                    },
                    order: Vec::new(),
                },
                after,
                128,
            )
            .await
            .map_err(catalog_err)?;
        for entry in &page.entries {
            if entry.item.alive
                && entry.item.kind == ItemContentKind::File
                && entry
                    .item
                    .file
                    .as_ref()
                    .is_some_and(|f| f.hash == cas_hash)
            {
                file_ids.insert(entry.item.id.clone());
            }
        }
        if !page.has_more || page.through.is_empty() {
            break;
        }
        after = page.through;
    }
    let mut items = Vec::with_capacity(file_ids.len());
    for id in file_ids {
        let item = library.get(id).await.map_err(catalog_err)?;
        if item.summary.alive
            && item.summary.kind == ItemContentKind::File
            && item
                .summary
                .file
                .as_ref()
                .is_some_and(|f| f.hash == cas_hash)
        {
            items.push(item);
        }
    }
    Ok(items)
}

fn choose_non_colliding_variant_key(
    old_binding: &ItemEdge,
    occupied: &BTreeSet<String>,
) -> String {
    let base = edge_variant_key(old_binding);
    let base = if base.trim().is_empty() {
        DEFAULT_VARIANT_KEY
    } else {
        base
    };
    if !occupied.contains(base) && base.len() <= 128 {
        return base.to_owned();
    }
    for n in 1u64..=10_000 {
        let suffix = if n == 1 {
            "-canonical".to_owned()
        } else {
            format!("-canonical-{n}")
        };
        let max_base = 128usize.saturating_sub(suffix.len());
        let end = base.floor_char_boundary(max_base.min(base.len()));
        let candidate = format!("{}{suffix}", &base[..end]);
        if !occupied.contains(&candidate) {
            return candidate;
        }
    }
    format!("canonical-{}", uuid::Uuid::now_v7())
}

fn build_repoint_edge_properties(
    old_binding: &ItemEdge,
    keep_file: &ItemFile,
    chosen_variant_key: &str,
) -> Result<ItemProperties> {
    let mut props = ItemProperties::new();
    for key in [
        MEDIA_KIND,
        MEDIA_ROLE,
        DISPLAY_UNIT_REF,
        PAGE_ORDINAL,
        IS_PREFERRED,
        SOURCE_PROVIDER,
        SOURCE_KEY,
        SOURCE_URL,
        SOURCE_HOST,
        DATE_FACTS,
        PRESENTATION_FACTS,
        EXT_PROPERTY,
    ] {
        if let Some(value) = old_binding.properties.get(key) {
            props.insert(key.into(), value.clone());
        }
    }
    for field in TimeField::ALL {
        for prop_key in [field.property(), field.civil_property()] {
            if let Some(value) = old_binding.properties.get(prop_key) {
                props.insert(prop_key.into(), value.clone());
            }
        }
    }
    if !keep_file.media_type.trim().is_empty() {
        props.insert(MEDIA_MIME.into(), keep_file.media_type.clone().into());
    } else if let Some(mime) = old_binding.properties.get(MEDIA_MIME) {
        props.insert(MEDIA_MIME.into(), mime.clone());
    }
    let source = old_binding
        .properties
        .get(SOURCE_PROPERTY)
        .and_then(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .unwrap_or(CANONICALIZE_SOURCE);
    props.insert(SOURCE_PROPERTY.into(), source.into());
    let confirmed = old_binding
        .properties
        .get(CONFIRMED_PROPERTY)
        .and_then(Value::as_bool)
        .unwrap_or(true);
    props.insert(CONFIRMED_PROPERTY.into(), confirmed.into());
    props.insert(VARIANT_KEY.into(), chosen_variant_key.into());
    validate_edge_properties(ARTIFACT_FILE_RELATION, &props).map_err(catalog_err)?;
    Ok(props)
}

fn sanitize_trash_origin_name(cluster_key: &str, raw: &str, file_id: &str) -> String {
    let cleaned: String = raw
        .trim()
        .chars()
        .map(|ch| {
            if matches!(ch, '/' | '\\' | '\0') || ch.is_control() {
                '_'
            } else {
                ch
            }
        })
        .collect::<String>()
        .nfc()
        .collect();
    let candidate = if cleaned.is_empty()
        || matches!(cleaned.as_str(), "." | "..")
        || cleaned.starts_with(".weft-publish-")
    {
        format!("{cluster_key}-{file_id}")
    } else {
        cleaned
    };
    let end = candidate.floor_char_boundary(255.min(candidate.len()));
    let truncated = candidate[..end].trim();
    if truncated.is_empty() || matches!(truncated, "." | "..") {
        format!("sim-{file_id}")
    } else {
        truncated.to_owned()
    }
}

async fn apply_packed_mutations(
    library: &Library,
    command_prefix: &str,
    units: Vec<Vec<ItemMutation>>,
) -> Result<BTreeMap<String, String>> {
    if units.is_empty() {
        return Ok(BTreeMap::new());
    }
    let mut packer: ChangeSummaryBatchPacker<()> =
        ChangeSummaryBatchPacker::new(ChangeSummaryBudgetLimits::default()).map_err(catalog_err)?;
    for unit in units {
        packer.push((), unit).map_err(catalog_err)?;
    }
    let mut created_edges = BTreeMap::new();
    for (idx, batch) in packer.finish().into_iter().enumerate() {
        let mutations = batch.flattened_mutations();
        let result = library
            .apply(format!("{command_prefix}:b{idx}"), None, mutations)
            .await
            .map_err(catalog_err)?;
        if !result.receipt.applied || !result.receipt.durable {
            return Err(Error::Schema);
        }
        created_edges.extend(result.created_edges);
    }
    Ok(created_edges)
}

async fn lookup_canonicalize_receipt_item(
    library: &Library,
    canonicalize_id: &str,
) -> Result<Option<Item>> {
    if !is_v3_schema_installed(library).await? {
        return Ok(None);
    }
    let ext = ExternalId {
        namespace: SIMILARITY_CANONICALIZE_NAMESPACE.into(),
        value: canonicalize_id.into(),
    };
    let page = library
        .query(
            ItemQuery {
                scope: ItemQueryScope::All,
                predicate: ItemFilter {
                    types: vec![CATALOG_TYPE.into(), SIMILARITY_CANONICALIZE_TYPE.into()],
                    properties: vec![equal(
                        EXTERNAL_ID_PROPERTY,
                        ItemScalar::String(ext.key().map_err(catalog_err)?),
                    )],
                }
                .into(),
                order: Vec::new(),
            },
            String::new(),
            4,
        )
        .await
        .map_err(catalog_err)?;
    if let Some(entry) = page.entries.into_iter().find(|e| e.item.alive) {
        return Ok(Some(library.get(entry.item.id).await.map_err(catalog_err)?));
    }
    let by_prop = library
        .query(
            ItemQuery {
                scope: ItemQueryScope::All,
                predicate: ItemFilter {
                    types: vec![SIMILARITY_CANONICALIZE_TYPE.into()],
                    properties: vec![equal(
                        SIM_CANONICALIZE_ID,
                        ItemScalar::String(canonicalize_id.into()),
                    )],
                }
                .into(),
                order: Vec::new(),
            },
            String::new(),
            4,
        )
        .await
        .map_err(catalog_err)?;
    if let Some(entry) = by_prop.entries.into_iter().find(|e| e.item.alive) {
        return Ok(Some(library.get(entry.item.id).await.map_err(catalog_err)?));
    }
    Ok(None)
}

async fn list_canonicalize_receipt_items(
    library: &Library,
    undone: Option<bool>,
) -> Result<Vec<Item>> {
    if !is_v3_schema_installed(library).await? {
        return Ok(Vec::new());
    }
    let mut properties = Vec::new();
    if let Some(undone) = undone {
        properties.push(equal(SIM_CANONICALIZE_UNDONE, ItemScalar::Bool(undone)));
    }
    let mut items = Vec::new();
    let mut after = String::new();
    loop {
        let page = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::All,
                    predicate: ItemFilter {
                        types: vec![SIMILARITY_CANONICALIZE_TYPE.into()],
                        properties: properties.clone(),
                    }
                    .into(),
                    order: Vec::new(),
                },
                after,
                128,
            )
            .await
            .map_err(catalog_err)?;
        for entry in &page.entries {
            if entry.item.alive {
                items.push(
                    library
                        .get(entry.item.id.clone())
                        .await
                        .map_err(catalog_err)?,
                );
            }
        }
        if !page.has_more || page.through.is_empty() {
            break;
        }
        after = page.through;
    }
    Ok(items)
}

fn decode_receipt_item(item: &Item) -> Result<(StoredCanonicalizeReceipt, bool, i64)> {
    let raw = item
        .properties
        .get(SIM_CANONICALIZE_RECEIPT)
        .ok_or(Error::Schema)?;
    let receipt: StoredCanonicalizeReceipt =
        serde_json::from_value(raw.clone()).map_err(|_| Error::Schema)?;
    let undone = item
        .properties
        .get(SIM_CANONICALIZE_UNDONE)
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let created_at_ms = item
        .properties
        .get(SIM_CANONICALIZE_CREATED_AT_MS)
        .and_then(Value::as_i64)
        .unwrap_or(0);
    Ok((receipt, undone, created_at_ms))
}

fn build_receipt_properties(
    receipt: &StoredCanonicalizeReceipt,
    undone: bool,
    created_at_ms: i64,
) -> Result<ItemProperties> {
    let reclaimable_i64 = i64::try_from(receipt.reclaimable_bytes).map_err(|_| Error::Capacity)?;
    let receipt_value = serde_json::to_value(receipt).map_err(|_| Error::Schema)?;
    let mut props = ItemProperties::new();
    props.insert(
        SIM_CANONICALIZE_ID.into(),
        receipt.canonicalize_id.clone().into(),
    );
    props.insert(SIM_CLUSTER_KEY.into(), receipt.cluster_key.clone().into());
    props.insert(
        SIM_CANONICALIZE_KEEP_FILE.into(),
        receipt.keep_file_id.clone().into(),
    );
    props.insert(SIM_RECLAIMABLE_BYTES.into(), reclaimable_i64.into());
    props.insert(SIM_CANONICALIZE_UNDONE.into(), undone.into());
    props.insert(SIM_CANONICALIZE_CREATED_AT_MS.into(), created_at_ms.into());
    props.insert(SIM_CANONICALIZE_RECEIPT.into(), receipt_value);
    Ok(props)
}

async fn dissolve_cluster(
    library: &Library,
    cluster_id: &str,
    edge_ids: &[String],
    command_prefix: &str,
) -> Result<()> {
    let mut units = Vec::with_capacity(edge_ids.len() + 1);
    for edge_id in edge_ids {
        units.push(vec![ItemMutation::Unlink {
            edge_id: edge_id.clone(),
        }]);
    }
    units.push(vec![ItemMutation::Delete {
        item: ItemRef::Id(cluster_id.to_owned()),
    }]);
    apply_packed_mutations(library, command_prefix, units).await?;
    Ok(())
}

async fn apply_canonicalize_repoints(
    library: &Library,
    pending: &StoredCanonicalizeReceipt,
) -> Result<Vec<String>> {
    let mut repoint_units = Vec::with_capacity(pending.planned_repoints.len());
    let mut repoint_temp_ids = Vec::with_capacity(pending.planned_repoints.len());
    for plan in &pending.planned_repoints {
        repoint_temp_ids.push(plan.temp_id.clone());
        repoint_units.push(vec![ItemMutation::Link {
            temp_id: plan.temp_id.clone(),
            parent: ItemRef::Id(plan.artifact_id.clone()),
            child: ItemRef::Id(pending.keep_file_id.clone()),
            relation: ARTIFACT_FILE_RELATION.into(),
            types: Vec::new(),
            name: plan.edge_name.clone(),
            properties: plan.properties.clone(),
            order: ItemOrderTarget::End,
        }]);
    }
    let created_repoint_edges = apply_packed_mutations(
        library,
        &format!("trove:sim-canonicalize:{}:repoint", pending.canonicalize_id),
        repoint_units,
    )
    .await?;
    let mut added_rep_edge_ids = Vec::with_capacity(repoint_temp_ids.len());
    for temp_id in repoint_temp_ids {
        let edge_id = created_repoint_edges
            .get(&temp_id)
            .cloned()
            .ok_or(Error::Schema)?;
        added_rep_edge_ids.push(edge_id);
    }
    Ok(added_rep_edge_ids)
}

async fn apply_canonicalize_cluster_cleanup(
    library: &Library,
    pending: &StoredCanonicalizeReceipt,
) -> Result<()> {
    let snapshot = &pending.cluster_snapshot;
    if snapshot.dissolved {
        dissolve_cluster(
            library,
            &pending.cluster_id,
            &snapshot.removed_edge_ids,
            &format!(
                "trove:sim-canonicalize:{}:dissolve",
                pending.canonicalize_id
            ),
        )
        .await?;
    } else {
        let updated_member_count = snapshot.updated_member_count.ok_or(Error::Schema)?;
        let updated_reclaimable_bytes =
            snapshot.updated_reclaimable_bytes.ok_or(Error::Schema)?;
        let updated_savings_band = snapshot
            .updated_savings_band
            .as_deref()
            .ok_or(Error::Schema)?;
        let mut units = Vec::with_capacity(snapshot.removed_edge_ids.len() + 1);
        for edge_id in &snapshot.removed_edge_ids {
            units.push(vec![ItemMutation::Unlink {
                edge_id: edge_id.clone(),
            }]);
        }
        units.push(vec![ItemMutation::EditProperties {
            item: ItemRef::Id(pending.cluster_id.clone()),
            mutations: vec![
                ItemPropertyMutation::MapSet {
                    path: Vec::new(),
                    key: SIM_MEMBER_COUNT.into(),
                    value: ItemPropertyValue::Json(Value::from(updated_member_count)),
                },
                ItemPropertyMutation::MapSet {
                    path: Vec::new(),
                    key: SIM_RECLAIMABLE_BYTES.into(),
                    value: ItemPropertyValue::Json(Value::from(updated_reclaimable_bytes)),
                },
                ItemPropertyMutation::MapSet {
                    path: Vec::new(),
                    key: SIM_SAVINGS_BAND.into(),
                    value: ItemPropertyValue::Json(Value::from(updated_savings_band)),
                },
            ],
        }]);
        apply_packed_mutations(
            library,
            &format!("trove:sim-canonicalize:{}:update", pending.canonicalize_id),
            units,
        )
        .await?;
    }
    Ok(())
}

async fn complete_canonicalize_receipt(
    library: &Library,
    receipt_item_id: &str,
    mut receipt: StoredCanonicalizeReceipt,
    added_rep_edge_ids: Vec<String>,
    trashed_members: Vec<TrashedMemberRecord>,
) -> Result<Reply> {
    receipt.status = CanonicalizeStatus::Completed;
    receipt.planned_repoints.clear();
    receipt.planned_trashes.clear();
    receipt.cluster_snapshot.updated_member_count = None;
    receipt.cluster_snapshot.updated_reclaimable_bytes = None;
    receipt.cluster_snapshot.updated_savings_band = None;
    receipt.added_rep_edge_ids = added_rep_edge_ids;
    receipt.trashed_members = trashed_members;

    let completed_val = serde_json::to_value(&receipt).map_err(|_| Error::Schema)?;
    let applied = library
        .apply(
            format!(
                "trove:sim-canonicalize:{}:complete",
                receipt.canonicalize_id
            ),
            None,
            vec![ItemMutation::EditProperties {
                item: ItemRef::Id(receipt_item_id.to_owned()),
                mutations: vec![ItemPropertyMutation::MapSet {
                    path: Vec::new(),
                    key: SIM_CANONICALIZE_RECEIPT.into(),
                    value: ItemPropertyValue::Atomic(completed_val),
                }],
            }],
        )
        .await
        .map_err(catalog_err)?;
    if !applied.receipt.applied || !applied.receipt.durable {
        return Err(Error::Schema);
    }
    Ok(receipt.to_canonicalize_reply())
}

async fn restore_cluster_from_snapshot(
    library: &Library,
    cluster_id: &str,
    snapshot: &ClusterSnapshot,
    command_prefix: &str,
) -> Result<()> {
    let mut units = Vec::with_capacity(snapshot.removed_edge_ids.len() + 2);
    // Restore the cluster item first so parent liveness holds before any edge restoration.
    units.push(vec![ItemMutation::Restore {
        item: ItemRef::Id(cluster_id.to_owned()),
    }]);
    for edge_id in &snapshot.removed_edge_ids {
        units.push(vec![ItemMutation::RestoreEdge {
            edge_id: edge_id.clone(),
        }]);
    }
    if !snapshot.dissolved {
        let mut prop_mutations = Vec::with_capacity(3);
        match snapshot.original_member_count {
            Some(v) => prop_mutations.push(ItemPropertyMutation::MapSet {
                path: Vec::new(),
                key: SIM_MEMBER_COUNT.into(),
                value: ItemPropertyValue::Json(Value::from(v)),
            }),
            None => prop_mutations.push(ItemPropertyMutation::MapDelete {
                path: Vec::new(),
                key: SIM_MEMBER_COUNT.into(),
            }),
        }
        match snapshot.original_reclaimable_bytes {
            Some(v) => prop_mutations.push(ItemPropertyMutation::MapSet {
                path: Vec::new(),
                key: SIM_RECLAIMABLE_BYTES.into(),
                value: ItemPropertyValue::Json(Value::from(v)),
            }),
            None => prop_mutations.push(ItemPropertyMutation::MapDelete {
                path: Vec::new(),
                key: SIM_RECLAIMABLE_BYTES.into(),
            }),
        }
        match snapshot.original_savings_band.as_deref() {
            Some(v) => prop_mutations.push(ItemPropertyMutation::MapSet {
                path: Vec::new(),
                key: SIM_SAVINGS_BAND.into(),
                value: ItemPropertyValue::Json(Value::from(v)),
            }),
            None => prop_mutations.push(ItemPropertyMutation::MapDelete {
                path: Vec::new(),
                key: SIM_SAVINGS_BAND.into(),
            }),
        }
        units.push(vec![ItemMutation::EditProperties {
            item: ItemRef::Id(cluster_id.to_owned()),
            mutations: prop_mutations,
        }]);
    }
    apply_packed_mutations(library, command_prefix, units).await?;
    Ok(())
}

impl Management {
    pub(super) async fn similar_media_inspect(
        &self,
        workspace_id: &str,
        cluster_key: Option<&str>,
        cluster_id: Option<&str>,
        rank: Option<i64>,
    ) -> Result<Reply> {
        store::text(workspace_id, 256)?;
        if let Some(r) = rank
            && r <= 0
        {
            return Err(Error::Invalid("rank must be positive"));
        }
        let library = self.store.library(workspace_id)?;
        let cluster_item = resolve_cluster_item(&library, cluster_key, cluster_id).await?;
        let loaded = load_cluster(&library, &cluster_item).await?;

        let selected = if let Some(target_rank) = rank {
            let member = loaded
                .members
                .iter()
                .find(|m| m.info.rank == target_rank)
                .ok_or(Error::NotFound)?;
            Some((member.info.rank, member.info.file_id.clone(), member.info.cas_hash.as_str()))
        } else {
            None
        };

        let keep_cas = selected
            .as_ref()
            .map(|(_, _, h)| *h)
            .or_else(|| loaded.members.first().map(|m| m.info.cas_hash.as_str()));
        let reclaimable_bytes = compute_reclaimable_bytes(
            keep_cas,
            loaded
                .members
                .iter()
                .map(|m| (m.info.cas_hash.as_str(), m.info.file_size)),
        );
        let distinct_cas_count = loaded
            .members
            .iter()
            .filter(|m| !is_empty_media_file(m.info.file_size, &m.info.cas_hash))
            .map(|m| m.info.cas_hash.as_str())
            .collect::<BTreeSet<_>>()
            .len();

        let (selected_rank, selected_file_id) = match selected {
            Some((r, fid, _)) => (Some(r), Some(fid)),
            None => (None, None),
        };

        Ok(Reply::Inspect {
            cluster_id: loaded.cluster_id,
            cluster_key: loaded.cluster_key,
            tier: loaded.tier,
            media_kind: loaded.media_kind,
            member_count: loaded.members.len(),
            distinct_cas_count,
            selected_rank,
            selected_file_id,
            reclaimable_bytes,
            savings_band: sim_savings_band(reclaimable_bytes).to_owned(),
            members: loaded.members.into_iter().map(|m| m.info).collect(),
        })
    }

    async fn prepare_or_load_canonicalize_receipt(
        &self,
        library: &Library,
        params: &CanonicalizeParams,
    ) -> Result<CanonicalizeAction> {
        store::text(&params.workspace_id, 256)?;
        store::uuid(&params.command_id)?;
        if params.keep_rank.is_none() && params.keep_file_id.is_none() {
            return Err(Error::Invalid("keep_rank or keep_file_id required"));
        }
        if let Some(r) = params.keep_rank
            && r <= 0
        {
            return Err(Error::Invalid("keep_rank must be positive"));
        }
        if let Some(id) = params.keep_file_id.as_deref() {
            store::uuid(id)?;
        }
        for &r in &params.merge_ranks {
            if r <= 0 {
                return Err(Error::Invalid("merge_ranks entries must be positive"));
            }
        }
        for id in &params.merge_file_ids {
            store::uuid(id)?;
        }

        let request_digest = canonicalize_request_digest(params)?;

        // Idempotent replay or crash-recovery resume via durable CRDT canonicalize receipt lookup.
        if let Some(existing_item) =
            lookup_canonicalize_receipt_item(library, &params.command_id).await?
        {
            let (stored, _, _) = decode_receipt_item(&existing_item)?;
            if stored.request_digest != request_digest {
                return Err(Error::Conflict);
            }
            return Ok(match stored.status {
                CanonicalizeStatus::Completed => {
                    CanonicalizeAction::AlreadyCompleted(stored.to_canonicalize_reply())
                }
                CanonicalizeStatus::Pending => CanonicalizeAction::Execute {
                    receipt_item_id: existing_item.summary.id,
                    pending: Box::new(stored),
                },
            });
        }

        ensure_similarity_schema_v3(library).await?;

        let cluster_item = resolve_cluster_item(
            library,
            params.cluster_key.as_deref(),
            params.cluster_id.as_deref(),
        )
        .await?;
        let loaded = load_cluster(library, &cluster_item).await?;

        // 1. Resolve and validate keep_file.
        let keep_member = match (params.keep_rank, params.keep_file_id.as_deref()) {
            (Some(r), Some(fid)) => {
                let by_rank = loaded
                    .members
                    .iter()
                    .find(|m| m.info.rank == r)
                    .ok_or(Error::NotFound)?;
                if by_rank.info.file_id != fid {
                    return Err(Error::Conflict);
                }
                by_rank
            }
            (Some(r), None) => loaded
                .members
                .iter()
                .find(|m| m.info.rank == r)
                .ok_or(Error::NotFound)?,
            (None, Some(fid)) => loaded
                .members
                .iter()
                .find(|m| m.info.file_id == fid)
                .ok_or(Error::NotFound)?,
            (None, None) => unreachable!("validated above"),
        };

        let keep_file_val = keep_member
            .file_item
            .summary
            .file
            .clone()
            .ok_or(Error::Invalid("keep item has no file payload"))?;
        if !keep_member.file_item.summary.alive
            || is_empty_media_file(keep_file_val.size, &keep_file_val.hash)
        {
            return Err(Error::Invalid("keep file must be alive and non-empty"));
        }
        // Reject soft-deleted or already-reclaimed keep files whose `trove:file` item remains
        // alive in CRDT after `recently_deleted::delete_member` hid all `Artifact -> File` edges.
        if keep_member.info.work_count == 0 || keep_member.info.artifact_count == 0 {
            return Err(Error::Conflict);
        }
        if let Some(expected_size) = params.expected_keep_size
            && keep_file_val.size != expected_size
        {
            return Err(Error::Evidence(
                "keep file size does not match expected path",
            ));
        }
        let keep_file_id = keep_member.info.file_id.clone();
        let keep_cas_hash = keep_file_val.hash.clone();

        // 2. Determine losing_cas_hashes strictly != keep_cas_hash.
        let mut losing_cas_sizes = BTreeMap::<String, u64>::new();
        if params.merge_ranks.is_empty() && params.merge_file_ids.is_empty() {
            for m in &loaded.members {
                if !is_empty_media_file(m.info.file_size, &m.info.cas_hash)
                    && m.info.cas_hash != keep_cas_hash
                {
                    losing_cas_sizes
                        .entry(m.info.cas_hash.clone())
                        .or_insert(m.info.file_size);
                }
            }
        } else {
            for &rank in &params.merge_ranks {
                let target = loaded
                    .members
                    .iter()
                    .find(|m| m.info.rank == rank)
                    .ok_or(Error::NotFound)?;
                if target.info.file_id == keep_file_id || target.info.cas_hash == keep_cas_hash {
                    return Err(Error::Invalid(
                        "cannot merge the keep file or a member sharing keep CAS hash",
                    ));
                }
                if !is_empty_media_file(target.info.file_size, &target.info.cas_hash) {
                    losing_cas_sizes
                        .entry(target.info.cas_hash.clone())
                        .or_insert(target.info.file_size);
                }
            }
            for fid in &params.merge_file_ids {
                let target = loaded
                    .members
                    .iter()
                    .find(|m| m.info.file_id == *fid)
                    .ok_or(Error::NotFound)?;
                if target.info.file_id == keep_file_id || target.info.cas_hash == keep_cas_hash {
                    return Err(Error::Invalid(
                        "cannot merge the keep file or a member sharing keep CAS hash",
                    ));
                }
                if !is_empty_media_file(target.info.file_size, &target.info.cas_hash) {
                    losing_cas_sizes
                        .entry(target.info.cas_hash.clone())
                        .or_insert(target.info.file_size);
                }
            }
        }

        if losing_cas_sizes.is_empty() {
            return Err(Error::Invalid(
                "no distinct non-empty losing CAS hashes to canonicalize",
            ));
        }

        // 3. Query ALL alive `trove:file` items across the workspace whose `file.hash` is
        // in `losing_cas_hashes`, so shared-CAS duplicates drop to 0 live references.
        let mut losing_files_by_id = BTreeMap::<String, Item>::new();
        for cas_hash in losing_cas_sizes.keys() {
            for item in find_alive_files_by_hash(library, cas_hash).await? {
                losing_files_by_id.insert(item.summary.id.clone(), item);
            }
        }

        // 4. Plan repoints and soft-deletes deterministically before mutating anything.
        let mut artifact_cache = BTreeMap::<String, Item>::new();
        let mut artifact_outgoing_cache =
            BTreeMap::<String, Vec<(weft_core::items::ItemSummary, ItemEdge)>>::new();
        let mut artifacts_with_keep = BTreeSet::<String>::new();
        let mut planned_repoints = Vec::<PlannedRepoint>::new();
        let mut planned_trashes = Vec::<PlannedTrash>::new();
        let mut seen_bindings = BTreeSet::<String>::new();

        for losing_file in losing_files_by_id.values() {
            let Some(losing_file_val) = losing_file.summary.file.clone() else {
                continue;
            };
            let mut incoming =
                list_live_edges_to(library, &losing_file.summary.id, ARTIFACT_FILE_RELATION)
                    .await?;
            incoming.sort_by(|a, b| a.0.id.cmp(&b.0.id).then_with(|| a.1.id.cmp(&b.1.id)));
            for (art_summary, binding) in incoming {
                if !art_summary.alive
                    || !art_summary.types.iter().any(|ty| ty == ARTIFACT_TYPE)
                    || !seen_bindings.insert(binding.id.clone())
                {
                    continue;
                }
                if !artifact_cache.contains_key(&art_summary.id) {
                    let full = library
                        .get(art_summary.id.clone())
                        .await
                        .map_err(catalog_err)?;
                    artifact_cache.insert(art_summary.id.clone(), full);
                }
                let artifact = artifact_cache
                    .get(&art_summary.id)
                    .expect("inserted immediately above");
                if !artifact.summary.alive {
                    continue;
                }

                let work_parents =
                    list_live_edges_to(library, &artifact.summary.id, WORK_ARTIFACT_RELATION)
                        .await?;
                let mut live_works = work_parents
                    .into_iter()
                    .filter(|(w, _)| w.alive && w.types.iter().any(|ty| ty == WORK_TYPE))
                    .collect::<Vec<_>>();
                live_works.sort_by(|a, b| a.0.id.cmp(&b.0.id));
                let Some((owning_work, _)) = live_works.first() else {
                    continue;
                };

                if !counts_as_member(artifact, &binding) {
                    return Err(Error::Conflict);
                }

                if !artifact_outgoing_cache.contains_key(&artifact.summary.id) {
                    let outgoing = list_live_edges_from(
                        library,
                        &artifact.summary.id,
                        ARTIFACT_FILE_RELATION,
                    )
                    .await?;
                    artifact_outgoing_cache.insert(artifact.summary.id.clone(), outgoing);
                }
                let outgoing = artifact_outgoing_cache
                    .get(&artifact.summary.id)
                    .expect("inserted immediately above");

                let already_has_keep = artifacts_with_keep.contains(&artifact.summary.id)
                    || outgoing.iter().any(|(target, edge)| {
                        edge.alive
                            && edge.visible
                            && target.alive
                            && counts_as_member(artifact, edge)
                            && (target.id == keep_file_id
                                || target
                                    .file
                                    .as_ref()
                                    .is_some_and(|f| f.hash == keep_cas_hash))
                    });

                if !already_has_keep {
                    let mut occupied_variants = BTreeSet::new();
                    for (target, edge) in outgoing {
                        if !edge.alive || !edge.visible {
                            continue;
                        }
                        let is_losing_target = target
                            .file
                            .as_ref()
                            .is_some_and(|f| losing_cas_sizes.contains_key(&f.hash));
                        if !is_losing_target {
                            occupied_variants.insert(edge_variant_key(edge).to_owned());
                        }
                    }
                    let chosen_variant =
                        choose_non_colliding_variant_key(&binding, &occupied_variants);
                    let props =
                        build_repoint_edge_properties(&binding, &keep_file_val, &chosen_variant)?;
                    let temp_id = format!("repoint-{}", planned_repoints.len());
                    planned_repoints.push(PlannedRepoint {
                        temp_id,
                        artifact_id: artifact.summary.id.clone(),
                        edge_name: binding.name.clone(),
                        properties: props,
                    });
                    artifacts_with_keep.insert(artifact.summary.id.clone());
                }

                let raw_name = if !owning_work.title.trim().is_empty() {
                    owning_work.title.as_str()
                } else if !artifact.summary.title.trim().is_empty() {
                    artifact.summary.title.as_str()
                } else {
                    losing_file.summary.title.as_str()
                };
                let origin_name = sanitize_trash_origin_name(
                    &loaded.cluster_key,
                    raw_name,
                    &losing_file.summary.id,
                );
                let delete_command_id = derived_uuid(
                    &params.command_id,
                    "delete",
                    &format!(
                        "{}:{}:{}",
                        artifact.summary.id, binding.id, losing_file.summary.id
                    ),
                );
                planned_trashes.push(PlannedTrash {
                    delete_command_id,
                    work_id: owning_work.id.clone(),
                    artifact_id: artifact.summary.id.clone(),
                    binding_id: binding.id.clone(),
                    file_id: losing_file.summary.id.clone(),
                    file: StoredItemFile::from(&losing_file_val),
                    origin_name,
                });
            }
        }

        if planned_trashes.is_empty() {
            return Err(Error::Conflict);
        }

        let actual_losing_cas_sizes: BTreeMap<String, u64> = planned_trashes
            .iter()
            .map(|t| (t.file.hash.clone(), t.file.size))
            .collect();
        let losing_cas_hashes: Vec<String> = actual_losing_cas_sizes.keys().cloned().collect();
        let reclaimable_bytes = actual_losing_cas_sizes
            .values()
            .copied()
            .fold(0u64, u64::saturating_add);

        // Snapshot cluster state BEFORE mutating so both Step 5 (idempotent resume) and Undo
        // (restoring dissolved/modified clusters) work strictly from durable receipt data.
        let original_member_count = cluster_item
            .properties
            .get(SIM_MEMBER_COUNT)
            .and_then(Value::as_i64);
        let original_reclaimable_bytes = cluster_item
            .properties
            .get(SIM_RECLAIMABLE_BYTES)
            .and_then(Value::as_i64);
        let original_savings_band = cluster_item
            .properties
            .get(SIM_SAVINGS_BAND)
            .and_then(Value::as_str)
            .map(str::to_owned);

        let remaining_members: Vec<&LoadedClusterMember> = loaded
            .members
            .iter()
            .filter(|m| !losing_cas_sizes.contains_key(&m.info.cas_hash))
            .collect();
        let remaining_distinct_cas: BTreeSet<&str> = remaining_members
            .iter()
            .filter(|m| {
                !is_empty_media_file(m.info.file_size, &m.info.cas_hash) && m.info.work_count > 0
            })
            .map(|m| m.info.cas_hash.as_str())
            .collect();

        let cluster_snapshot = if remaining_distinct_cas.len() < 2 {
            ClusterSnapshot {
                dissolved: true,
                removed_edge_ids: loaded.all_edges.iter().map(|e| e.id.clone()).collect(),
                original_member_count,
                original_reclaimable_bytes,
                original_savings_band,
                updated_member_count: None,
                updated_reclaimable_bytes: None,
                updated_savings_band: None,
            }
        } else {
            let mut merged_edge_ids: Vec<String> = loaded
                .members
                .iter()
                .filter(|m| losing_cas_sizes.contains_key(&m.info.cas_hash))
                .map(|m| m.info.edge_id.clone())
                .collect();
            merged_edge_ids.sort();
            let live_remaining: Vec<&LoadedClusterMember> = remaining_members
                .iter()
                .copied()
                .filter(|m| m.info.work_count > 0)
                .collect();
            let remaining_keep_cas = live_remaining.first().map(|m| m.info.cas_hash.as_str());
            let remaining_reclaimable = compute_reclaimable_bytes(
                remaining_keep_cas,
                live_remaining
                    .iter()
                    .map(|m| (m.info.cas_hash.as_str(), m.info.file_size)),
            );
            let remaining_reclaimable_i64 =
                i64::try_from(remaining_reclaimable).map_err(|_| Error::Capacity)?;
            let remaining_band = sim_savings_band(remaining_reclaimable);
            ClusterSnapshot {
                dissolved: false,
                removed_edge_ids: merged_edge_ids,
                original_member_count,
                original_reclaimable_bytes,
                original_savings_band,
                updated_member_count: Some(remaining_members.len() as i64),
                updated_reclaimable_bytes: Some(remaining_reclaimable_i64),
                updated_savings_band: Some(remaining_band.to_owned()),
            }
        };

        let pending_receipt = StoredCanonicalizeReceipt {
            status: CanonicalizeStatus::Pending,
            canonicalize_id: params.command_id.clone(),
            cluster_id: loaded.cluster_id,
            cluster_key: loaded.cluster_key,
            tier: loaded.tier,
            keep_file_id,
            keep_cas_hash,
            losing_cas_hashes,
            planned_repoints,
            planned_trashes,
            added_rep_edge_ids: Vec::new(),
            trashed_members: Vec::new(),
            reclaimable_bytes,
            cluster_dissolved: cluster_snapshot.dissolved,
            cluster_snapshot,
            request_digest,
            undo_command_id: None,
            undo_restored_members: None,
            undo_removed_repoints: None,
        };

        // Pre-check that BOTH the durable pending receipt AND the completed/undone receipt
        // fit within Weft's 16 KiB property budget BEFORE writing anything.
        let pending_check_props = build_receipt_properties(&pending_receipt, false, i64::MAX)?;
        let pending_bytes = serde_json::to_vec(&pending_check_props)
            .map_err(|_| Error::Schema)?
            .len();
        if pending_bytes > MAX_RECEIPT_PROPERTIES_BYTES {
            return Err(Error::Capacity);
        }
        let placeholder_uuid = "00000000-0000-0000-0000-000000000000".to_owned();
        let mut completed_snapshot = pending_receipt.cluster_snapshot.clone();
        completed_snapshot.updated_member_count = None;
        completed_snapshot.updated_reclaimable_bytes = None;
        completed_snapshot.updated_savings_band = None;
        let estimated_completed = StoredCanonicalizeReceipt {
            status: CanonicalizeStatus::Completed,
            canonicalize_id: pending_receipt.canonicalize_id.clone(),
            cluster_id: pending_receipt.cluster_id.clone(),
            cluster_key: pending_receipt.cluster_key.clone(),
            tier: pending_receipt.tier.clone(),
            keep_file_id: pending_receipt.keep_file_id.clone(),
            keep_cas_hash: pending_receipt.keep_cas_hash.clone(),
            losing_cas_hashes: pending_receipt.losing_cas_hashes.clone(),
            planned_repoints: Vec::new(),
            planned_trashes: Vec::new(),
            added_rep_edge_ids: vec![placeholder_uuid.clone(); pending_receipt.planned_repoints.len()],
            trashed_members: pending_receipt
                .planned_trashes
                .iter()
                .map(|t| TrashedMemberRecord {
                    trash_id: placeholder_uuid.clone(),
                    deletion_revision: i64::MAX as u64,
                    work_id: t.work_id.clone(),
                    artifact_id: t.artifact_id.clone(),
                    binding_id: t.binding_id.clone(),
                    file_id: t.file_id.clone(),
                    cas_hash: t.file.hash.clone(),
                    file_size: t.file.size,
                })
                .collect(),
            reclaimable_bytes: pending_receipt.reclaimable_bytes,
            cluster_dissolved: pending_receipt.cluster_dissolved,
            cluster_snapshot: completed_snapshot,
            request_digest: pending_receipt.request_digest.clone(),
            undo_command_id: Some(placeholder_uuid),
            undo_restored_members: Some(pending_receipt.planned_trashes.len()),
            undo_removed_repoints: Some(pending_receipt.planned_repoints.len()),
        };
        let estimated_completed_props =
            build_receipt_properties(&estimated_completed, true, i64::MAX)?;
        let estimated_completed_bytes = serde_json::to_vec(&estimated_completed_props)
            .map_err(|_| Error::Schema)?
            .len();
        if estimated_completed_bytes > MAX_RECEIPT_PROPERTIES_BYTES {
            return Err(Error::Capacity);
        }

        // Persist the durable CRDT pending receipt BEFORE any repoint or soft-delete mutations
        // so crashes/retries resume deterministically from this plan.
        let created_at_ms = now_ms()?;
        let pending_props = build_receipt_properties(&pending_receipt, false, created_at_ms)?;
        let create_receipt = record_mutation(
            "sim-canonicalize-receipt".into(),
            Record {
                type_id: SIMILARITY_CANONICALIZE_TYPE.into(),
                title: format!(
                    "canonicalize {} {}",
                    pending_receipt.cluster_key, pending_receipt.canonicalize_id
                ),
                external_id: Some(ExternalId {
                    namespace: SIMILARITY_CANONICALIZE_NAMESPACE.into(),
                    value: pending_receipt.canonicalize_id.clone(),
                }),
                properties: pending_props,
            },
        )
        .map_err(catalog_err)?;
        let applied = library
            .apply(
                format!("trove:sim-canonicalize:{}:pending", params.command_id),
                None,
                vec![
                    ItemMutation::InitialAtomicProperties {
                        keys: BTreeSet::from([SIM_CANONICALIZE_RECEIPT.into()]),
                    },
                    create_receipt,
                ],
            )
            .await
            .map_err(catalog_err)?;
        if !applied.receipt.applied || !applied.receipt.durable {
            return Err(Error::Schema);
        }
        let receipt_item_id = applied
            .created_items
            .get("sim-canonicalize-receipt")
            .cloned()
            .ok_or(Error::Schema)?;

        Ok(CanonicalizeAction::Execute {
            receipt_item_id,
            pending: Box::new(pending_receipt),
        })
    }

    async fn apply_canonicalize_trashes(
        &self,
        scope: &TrashScope,
        workspace_id: &str,
        pending: &StoredCanonicalizeReceipt,
        max_count: Option<usize>,
    ) -> Result<Vec<TrashedMemberRecord>> {
        let origin_parent_json = serde_json::to_vec(&DirectoryKey {
            library: scope.space(),
            view: SIMILAR_MEDIA_VIEW.into(),
            node: format!("similar_media:{}", pending.tier),
            groups: Vec::new(),
        })
        .map_err(|_| Error::Schema)?;

        let limit = max_count.unwrap_or(pending.planned_trashes.len());
        let mut trashed_members = Vec::with_capacity(limit.min(pending.planned_trashes.len()));
        for plan in pending.planned_trashes.iter().take(limit) {
            let receipt = self
                .delete_member(
                    scope,
                    TrashMemberRequest {
                        workspace_id: workspace_id.to_owned(),
                        command_id: plan.delete_command_id.clone(),
                        member: Some(TrashMember {
                            work_id: plan.work_id.clone(),
                            artifact_id: plan.artifact_id.clone(),
                            binding_id: plan.binding_id.clone(),
                            file_id: plan.file_id.clone(),
                            file: Some(PublicationFile {
                                hash: plan.file.hash.clone(),
                                size: plan.file.size,
                                media_type: plan.file.media_type.clone(),
                                ..Default::default()
                            })
                            .into(),
                            ..Default::default()
                        })
                        .into(),
                        origin: Some(TrashOrigin {
                            view_version: SIMILAR_MEDIA_VIEW_VERSION,
                            parent_json: origin_parent_json.clone(),
                            name: plan.origin_name.clone(),
                            ..Default::default()
                        })
                        .into(),
                        ..Default::default()
                    },
                )
                .await?;
            let key = receipt.key.into_option().ok_or(Error::Schema)?;
            trashed_members.push(TrashedMemberRecord {
                trash_id: key.trash_id,
                deletion_revision: key.deletion_revision,
                work_id: plan.work_id.clone(),
                artifact_id: plan.artifact_id.clone(),
                binding_id: plan.binding_id.clone(),
                file_id: plan.file_id.clone(),
                cas_hash: plan.file.hash.clone(),
                file_size: plan.file.size,
            });
        }
        Ok(trashed_members)
    }

    pub(super) async fn similar_media_canonicalize(
        &self,
        scope: &TrashScope,
        params: CanonicalizeParams,
    ) -> Result<Reply> {
        store::text(&params.workspace_id, 256)?;
        let library = self.store.library(&params.workspace_id)?;
        let (receipt_item_id, pending) = match self
            .prepare_or_load_canonicalize_receipt(&library, &params)
            .await?
        {
            CanonicalizeAction::AlreadyCompleted(reply) => return Ok(reply),
            CanonicalizeAction::Execute {
                receipt_item_id,
                pending,
            } => (receipt_item_id, *pending),
        };

        // 4a. Link Artifact -> keep_file_id FIRST so `has_live_sibling_binding == true`
        // inside `recently_deleted::delete_member`, keeping Artifact and Work alive/visible.
        let added_rep_edge_ids = apply_canonicalize_repoints(&library, &pending).await?;

        // 4b. Call existing `delete_member` for every losing `(work_id, artifact_id, binding_id, file_id)`.
        let trashed_members = self
            .apply_canonicalize_trashes(scope, &params.workspace_id, &pending, None)
            .await?;

        // 5. Cluster cleanup: dissolve if < 2 distinct CAS remain; else unlink merged members
        // and refresh SIM_RECLAIMABLE_BYTES / SIM_SAVINGS_BAND / SIM_MEMBER_COUNT.
        apply_canonicalize_cluster_cleanup(&library, &pending).await?;

        // 6. Finalize durable CRDT `trove:similarity_canonicalize_receipt` item in place.
        complete_canonicalize_receipt(
            &library,
            &receipt_item_id,
            pending,
            added_rep_edge_ids,
            trashed_members,
        )
        .await
    }

    #[cfg(test)]
    pub(super) async fn canonicalize_stopping_at(
        &self,
        scope: &TrashScope,
        params: CanonicalizeParams,
        stop: TestCanonicalizeStop,
    ) -> Result<()> {
        store::text(&params.workspace_id, 256)?;
        let library = self.store.library(&params.workspace_id)?;
        let (_receipt_item_id, pending) = match self
            .prepare_or_load_canonicalize_receipt(&library, &params)
            .await?
        {
            CanonicalizeAction::AlreadyCompleted(_) => return Ok(()),
            CanonicalizeAction::Execute {
                receipt_item_id,
                pending,
            } => (receipt_item_id, *pending),
        };
        if stop == TestCanonicalizeStop::PendingReceipt {
            return Ok(());
        }
        let _ = apply_canonicalize_repoints(&library, &pending).await?;
        if stop == TestCanonicalizeStop::Repoints {
            return Ok(());
        }
        if stop == TestCanonicalizeStop::FirstTrash {
            let _ = self
                .apply_canonicalize_trashes(scope, &params.workspace_id, &pending, Some(1))
                .await?;
            return Ok(());
        }
        let _ = self
            .apply_canonicalize_trashes(scope, &params.workspace_id, &pending, None)
            .await?;
        apply_canonicalize_cluster_cleanup(&library, &pending).await?;
        Ok(())
    }

    pub(super) async fn similar_media_undo(
        &self,
        scope: &TrashScope,
        workspace_id: &str,
        command_id: &str,
        canonicalize_id: Option<&str>,
    ) -> Result<Reply> {
        store::text(workspace_id, 256)?;
        store::uuid(command_id)?;
        if let Some(id) = canonicalize_id {
            store::uuid(id)?;
        }

        let library = self.store.library(workspace_id)?;

        let (receipt_item, mut stored, undone) = if let Some(target_id) = canonicalize_id {
            let item = lookup_canonicalize_receipt_item(&library, target_id)
                .await?
                .ok_or(Error::NotFound)?;
            let (stored, undone, _) = decode_receipt_item(&item)?;
            if stored.status != CanonicalizeStatus::Completed {
                return Err(Error::Conflict);
            }
            (item, stored, undone)
        } else {
            // Check idempotent replay first among already-undone receipts.
            let undone_items = list_canonicalize_receipt_items(&library, Some(true)).await?;
            for item in undone_items {
                let (stored, _, _) = decode_receipt_item(&item)?;
                if stored.undo_command_id.as_deref() == Some(command_id) {
                    return Ok(Reply::Undo {
                        canonicalize_id: stored.canonicalize_id,
                        cluster_key: stored.cluster_key,
                        restored_members: stored
                            .undo_restored_members
                            .unwrap_or(stored.trashed_members.len()),
                        removed_repoints: stored
                            .undo_removed_repoints
                            .unwrap_or(stored.added_rep_edge_ids.len()),
                    });
                }
            }
            let active_items = list_canonicalize_receipt_items(&library, Some(false)).await?;
            let mut candidates = Vec::with_capacity(active_items.len());
            for item in active_items {
                let (stored, undone, created_at_ms) = decode_receipt_item(&item)?;
                if !undone && stored.status == CanonicalizeStatus::Completed {
                    candidates.push((created_at_ms, stored.canonicalize_id.clone(), item, stored));
                }
            }
            candidates.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| b.1.cmp(&a.1)));
            let Some((_, _, item, stored)) = candidates.into_iter().next() else {
                return Err(Error::NotFound);
            };
            (item, stored, false)
        };

        if undone {
            if stored.undo_command_id.as_deref() == Some(command_id) {
                return Ok(Reply::Undo {
                    canonicalize_id: stored.canonicalize_id,
                    cluster_key: stored.cluster_key,
                    restored_members: stored
                        .undo_restored_members
                        .unwrap_or(stored.trashed_members.len()),
                    removed_repoints: stored
                        .undo_removed_repoints
                        .unwrap_or(stored.added_rep_edge_ids.len()),
                });
            }
            return Err(Error::Conflict);
        }

        // Fail closed BEFORE mutating anything if ANY trashed entry has already expired/purged.
        let expected_trash: Vec<(String, u64, String)> = stored
            .trashed_members
            .iter()
            .map(|m| {
                let restore_cmd_id = derived_uuid(command_id, "restore", &m.trash_id);
                (m.trash_id.clone(), m.deletion_revision, restore_cmd_id)
            })
            .collect();
        self.store
            .verify_trash_entries_recoverable(scope, &expected_trash, now_ms()?)
            .await?;

        // 1. Restore every trashed member FIRST (re-exposing original Artifact -> F_lose edges).
        let mut restored_members = 0usize;
        for (trash_id, deletion_revision, restore_cmd_id) in expected_trash {
            self.restore_member(
                scope,
                RestoreMemberRequest {
                    key: Some(RecentlyDeletedKey {
                        workspace_id: workspace_id.to_owned(),
                        trash_id,
                        deletion_revision,
                        ..Default::default()
                    })
                    .into(),
                    command_id: restore_cmd_id,
                    ..Default::default()
                },
            )
            .await?;
            restored_members += 1;
        }

        // 2. Remove all `added_rep_edge_ids` (`Artifact -> F_win`) deterministically so retries
        // replay identically through Weft command deduplication.
        let unlink_units: Vec<Vec<ItemMutation>> = stored
            .added_rep_edge_ids
            .iter()
            .map(|edge_id| {
                vec![ItemMutation::Unlink {
                    edge_id: edge_id.clone(),
                }]
            })
            .collect();
        let removed_repoints = unlink_units.len();
        apply_packed_mutations(
            &library,
            &format!("trove:sim-undo:{command_id}:unlink"),
            unlink_units,
        )
        .await?;

        // 3. Restore dissolved/modified cluster and its removed member edges so the undone
        // cluster immediately reappears in `similar-media`.
        restore_cluster_from_snapshot(
            &library,
            &stored.cluster_id,
            &stored.cluster_snapshot,
            &format!("trove:sim-undo:{command_id}:cluster"),
        )
        .await?;

        // 4. Mark receipt `SIM_CANONICALIZE_UNDONE = true` and record undo replay details.
        stored.undo_command_id = Some(command_id.to_owned());
        stored.undo_restored_members = Some(restored_members);
        stored.undo_removed_repoints = Some(removed_repoints);
        let updated_receipt_val = serde_json::to_value(&stored).map_err(|_| Error::Schema)?;
        let applied = library
            .apply(
                format!("trove:sim-undo:{command_id}:mark"),
                None,
                vec![ItemMutation::EditProperties {
                    item: ItemRef::Id(receipt_item.summary.id),
                    mutations: vec![
                        ItemPropertyMutation::MapSet {
                            path: Vec::new(),
                            key: SIM_CANONICALIZE_UNDONE.into(),
                            value: ItemPropertyValue::Json(Value::Bool(true)),
                        },
                        ItemPropertyMutation::MapSet {
                            path: Vec::new(),
                            key: SIM_CANONICALIZE_RECEIPT.into(),
                            value: ItemPropertyValue::Atomic(updated_receipt_val),
                        },
                    ],
                }],
            )
            .await
            .map_err(catalog_err)?;
        if !applied.receipt.applied || !applied.receipt.durable {
            return Err(Error::Schema);
        }

        Ok(Reply::Undo {
            canonicalize_id: stored.canonicalize_id,
            cluster_key: stored.cluster_key,
            restored_members,
            removed_repoints,
        })
    }

    pub(super) async fn similar_media_ignore(
        &self,
        workspace_id: &str,
        command_id: &str,
        cluster_key: Option<&str>,
        cluster_id: Option<&str>,
    ) -> Result<Reply> {
        store::text(workspace_id, 256)?;
        store::uuid(command_id)?;

        let library = self.store.library(workspace_id)?;
        ensure_similarity_schema_v3(&library).await?;

        let cluster_item = resolve_cluster_item(&library, cluster_key, cluster_id).await?;
        let loaded = load_cluster(&library, &cluster_item).await?;
        if loaded.tier.trim().is_empty() {
            return Err(Error::Schema);
        }

        let cas_hashes: Vec<&str> = loaded
            .members
            .iter()
            .filter(|m| {
                !is_empty_media_file(m.info.file_size, &m.info.cas_hash) && m.info.work_count > 0
            })
            .map(|m| m.info.cas_hash.as_str())
            .collect();
        if cas_hashes.is_empty() {
            return Err(Error::Conflict);
        }

        let ignore_signature = sim_ignore_signature(&loaded.tier, cas_hashes);
        let ext = ExternalId {
            namespace: SIMILARITY_IGNORE_NAMESPACE.into(),
            value: ignore_signature.clone(),
        };

        // Check whether an alive ignore marker for this exact signature already exists.
        let existing_ignore = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::All,
                    predicate: ItemFilter {
                        types: vec![CATALOG_TYPE.into(), SIMILARITY_IGNORE_TYPE.into()],
                        properties: vec![equal(
                            EXTERNAL_ID_PROPERTY,
                            ItemScalar::String(ext.key().map_err(catalog_err)?),
                        )],
                    }
                    .into(),
                    order: Vec::new(),
                },
                String::new(),
                4,
            )
            .await
            .map_err(catalog_err)?;

        if !existing_ignore.entries.iter().any(|e| e.item.alive) {
            let ignored_at_ms = now_ms()?;
            let mut props = ItemProperties::new();
            props.insert(SIM_TIER.into(), loaded.tier.clone().into());
            props.insert(SIM_CLUSTER_KEY.into(), loaded.cluster_key.clone().into());
            props.insert(SIM_IGNORE_SIGNATURE.into(), ignore_signature.clone().into());
            props.insert(SIM_IGNORED_AT_MS.into(), ignored_at_ms.into());
            let create_ignore = record_mutation(
                "sim-ignore".into(),
                Record {
                    type_id: SIMILARITY_IGNORE_TYPE.into(),
                    title: format!("ignore {} {}", loaded.tier, loaded.cluster_key),
                    external_id: Some(ext),
                    properties: props,
                },
            )
            .map_err(catalog_err)?;
            let applied = library
                .apply(
                    format!("trove:sim-ignore:{ignore_signature}:create"),
                    None,
                    vec![create_ignore],
                )
                .await
                .map_err(catalog_err)?;
            if !applied.receipt.applied || !applied.receipt.durable {
                return Err(Error::Schema);
            }
        }

        let edge_ids: Vec<String> = loaded.all_edges.iter().map(|e| e.id.clone()).collect();
        dissolve_cluster(
            &library,
            &loaded.cluster_id,
            &edge_ids,
            &format!("trove:sim-ignore:{command_id}:dissolve"),
        )
        .await?;

        Ok(Reply::Ignore {
            ignore_signature,
            cluster_key: loaded.cluster_key,
            tier: loaded.tier,
            cluster_dissolved: true,
        })
    }

    pub(super) async fn similar_media_purge_canonicalized(
        &self,
        workspace_id: &str,
        canonicalize_id: Option<&str>,
        dry_run: bool,
    ) -> Result<Reply> {
        store::text(workspace_id, 256)?;
        if let Some(id) = canonicalize_id {
            store::uuid(id)?;
        }

        let library = self.store.library(workspace_id)?;
        let receipts: Vec<StoredCanonicalizeReceipt> = if let Some(id) = canonicalize_id {
            let item = lookup_canonicalize_receipt_item(&library, id)
                .await?
                .ok_or(Error::NotFound)?;
            let (stored, undone, _) = decode_receipt_item(&item)?;
            if undone || stored.status != CanonicalizeStatus::Completed {
                return Err(Error::Conflict);
            }
            vec![stored]
        } else {
            let items = list_canonicalize_receipt_items(&library, Some(false)).await?;
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                let (stored, undone, _) = decode_receipt_item(&item)?;
                if !undone && stored.status == CanonicalizeStatus::Completed {
                    out.push(stored);
                }
            }
            out
        };

        let trash_ids: Vec<String> = receipts
            .iter()
            .flat_map(|r| r.trashed_members.iter().map(|m| m.trash_id.clone()))
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();

        if trash_ids.is_empty() {
            return Ok(Reply::PurgeCanonicalized {
                dry_run,
                expired_count: 0,
                reclaimed_count: 0,
                reclaimed_bytes: 0,
                retained_count: 0,
                already_absent_count: 0,
            });
        }

        if dry_run {
            let preview = self
                .store
                .preview_canonicalized_trash_purge(workspace_id, &trash_ids)
                .await?;
            return Ok(Reply::PurgeCanonicalized {
                dry_run: true,
                expired_count: preview.recoverable_count,
                reclaimed_count: preview.unsettled_count,
                reclaimed_bytes: preview.estimated_bytes,
                retained_count: 0,
                already_absent_count: 0,
            });
        }

        let files = self
            .store
            .maintenance_owner()?
            .files()
            .map_err(|_| Error::Schema)?
            .store();
        let now = now_ms()?;
        let expired_count = self
            .store
            .expire_canonicalized_trash_entries(workspace_id, &trash_ids, now)
            .await?;
        self.store
            .expire_reclamation_scope(workspace_id, now)
            .await?;

        let run_id = uuid::Uuid::now_v7();
        let candidates = self
            .store
            .reclamation_candidates_for_trash_ids(workspace_id, &trash_ids, now, run_id)
            .await?;

        let mut reclaimed_count = 0u64;
        let mut reclaimed_bytes = 0u64;
        let mut retained_count = 0u64;
        let mut already_absent_count = 0u64;

        for candidate in candidates {
            if self.stop.is_cancelled() {
                return Err(Error::Closed);
            }
            let receipt = Box::pin(self.store.reclaim_expired(
                &self.platform,
                files.clone(),
                candidate,
                weft_core::CancellationToken::new(),
                run_id,
            ))
            .await?;
            match receipt {
                Some(receipt) => match receipt.state {
                    ReclamationState::Released => {
                        reclaimed_count = reclaimed_count.saturating_add(1);
                        reclaimed_bytes = reclaimed_bytes.saturating_add(receipt.logical_bytes());
                    }
                    ReclamationState::AlreadyAbsent => {
                        already_absent_count = already_absent_count.saturating_add(1);
                    }
                    ReclamationState::Retained | ReclamationState::Prepared => {
                        retained_count = retained_count.saturating_add(1);
                    }
                },
                None => {
                    retained_count = retained_count.saturating_add(1);
                }
            }
        }

        Ok(Reply::PurgeCanonicalized {
            dry_run: false,
            expired_count,
            reclaimed_count,
            reclaimed_bytes,
            retained_count,
            already_absent_count,
        })
    }

    pub(super) async fn similar_media_preview_auto(
        &self,
        workspace_id: &str,
        limit: Option<u32>,
    ) -> Result<Reply> {
        store::text(workspace_id, 256)?;
        let limit = limit.unwrap_or(DEFAULT_PREVIEW_AUTO_LIMIT);
        if limit == 0 || limit > MAX_PREVIEW_AUTO_LIMIT {
            return Err(Error::Invalid("preview-auto limit must be 1 through 10000"));
        }

        let library = self.store.library(workspace_id)?;
        if !is_v1_schema_installed(&library).await? {
            return Ok(Reply::PreviewAuto {
                candidates: Vec::new(),
                total_clusters: 0,
                total_reclaimable_bytes: 0,
            });
        }

        let mut candidates = Vec::new();
        let mut after = String::new();
        loop {
            let page = library
                .query(
                    ItemQuery {
                        scope: ItemQueryScope::All,
                        predicate: ItemFilter {
                            types: vec![SIMILARITY_CLUSTER_TYPE.into()],
                            properties: vec![equal(
                                SIM_TIER,
                                ItemScalar::String(SIM_TIER_EXACT.into()),
                            )],
                        }
                        .into(),
                        order: Vec::new(),
                    },
                    after,
                    128,
                )
                .await
                .map_err(catalog_err)?;

            for entry in &page.entries {
                if !entry.item.alive {
                    continue;
                }
                let cluster_item = library
                    .get(entry.item.id.clone())
                    .await
                    .map_err(catalog_err)?;
                let loaded = load_cluster(&library, &cluster_item).await?;

                // Only consider live non-empty represented members.
                let live_members: Vec<&LoadedClusterMember> = loaded
                    .members
                    .iter()
                    .filter(|m| {
                        !is_empty_media_file(m.info.file_size, &m.info.cas_hash)
                            && m.info.work_count > 0
                    })
                    .collect();

                let Some(winner) = live_members.iter().find(|m| m.info.rank == 1) else {
                    continue;
                };
                if (winner.info.clarity_flags & CLARITY_FLAG_UPSCALE_SUSPECTED) != 0 {
                    continue;
                }

                let losers: Vec<&LoadedClusterMember> = live_members
                    .iter()
                    .copied()
                    .filter(|m| m.info.cas_hash != winner.info.cas_hash)
                    .collect();
                if losers.is_empty() {
                    continue;
                }

                let dominates_all = losers.iter().all(|loser| {
                    winner.info.effective_resolution >= loser.info.effective_resolution
                        && winner.info.clarity_score >= loser.info.clarity_score
                });
                if !dominates_all {
                    continue;
                }

                let losing_cas_sizes: BTreeMap<&str, u64> = losers
                    .iter()
                    .map(|m| (m.info.cas_hash.as_str(), m.info.file_size))
                    .collect();
                let reclaimable_bytes = losing_cas_sizes
                    .values()
                    .copied()
                    .fold(0u64, u64::saturating_add);
                let distinct_cas_count = 1 + losing_cas_sizes.len();

                candidates.push(AutoCandidate {
                    cluster_id: loaded.cluster_id,
                    cluster_key: loaded.cluster_key,
                    tier: loaded.tier,
                    media_kind: loaded.media_kind,
                    keep_file_id: winner.info.file_id.clone(),
                    keep_rank: winner.info.rank,
                    keep_cas_hash: winner.info.cas_hash.clone(),
                    keep_file_size: winner.info.file_size,
                    keep_clarity_score: winner.info.clarity_score,
                    keep_clarity_grade: winner.info.clarity_grade.clone(),
                    keep_effective_resolution: winner.info.effective_resolution,
                    keep_title: winner.info.title.clone(),
                    member_count: live_members.len(),
                    distinct_cas_count,
                    losing_cas_count: losing_cas_sizes.len(),
                    reclaimable_bytes,
                    savings_band: sim_savings_band(reclaimable_bytes).to_owned(),
                });
            }

            if !page.has_more || page.through.is_empty() {
                break;
            }
            after = page.through;
        }

        candidates.sort_by(|a, b| {
            b.reclaimable_bytes
                .cmp(&a.reclaimable_bytes)
                .then_with(|| a.cluster_key.cmp(&b.cluster_key))
        });

        let total_clusters = candidates.len();
        let total_reclaimable_bytes = candidates
            .iter()
            .map(|c| c.reclaimable_bytes)
            .fold(0u64, u64::saturating_add);
        candidates.truncate(limit as usize);

        Ok(Reply::PreviewAuto {
            candidates,
            total_clusters,
            total_reclaimable_bytes,
        })
    }
}
