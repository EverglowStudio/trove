use super::{Result, check, disk::Bag};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{collections::BTreeMap, path::Path, time::Instant};
use weft_core::{items::*, service::Owner};

pub fn ms(start: Instant) -> f64 {
    start.elapsed().as_secs_f64() * 1000.0
}

pub async fn cache(owner: &Owner) -> Result<ItemCacheStats> {
    Ok(owner
        .storage(|store| Box::pin(async move { Ok(store.item_cache_stats()) }))
        .await?)
}
pub fn frozen_limits() -> Result<()> {
    check(
        MAX_ITEM_CACHE_DOCS == 8
            && MAX_ITEM_CACHE_BYTES == 64 * 1024 * 1024
            && MAX_ITEM_MANIFEST_PARTS == 128
            && MAX_ITEM_CANDIDATE_BYTES == 256 * 1024 * 1024
            && MAX_ITEM_ASSEMBLY_BYTES == 64 * 1024 * 1024
            && MAX_ITEM_SHARD_RECORDS == 4096
            && MAX_ITEM_SHARD_BYTES == 8 * 1024 * 1024
            && MAX_ITEM_COMMAND_BYTES == 4 * 1024 * 1024
            && MAX_ITEM_MUTATIONS == 1024
            && MAX_ITEM_PAGE == 128
            && MAX_ITEM_MANIFEST_BYTES == 1024 * 1024
            && MAX_ITEM_FRAGMENT_CHUNK_BYTES == 256 * 1024
            && MAX_ITEM_DEPENDENCIES == 512
            && MAX_ITEM_POSITION_BYTES == 256
            && MAX_ITEM_TIE_REPAIR == 128,
        "compiled organization limits differ from the current storage contract",
    )
}
pub fn budget(stats: &ItemCacheStats) -> Result<()> {
    check(
        stats.peak_docs <= MAX_ITEM_CACHE_DOCS && stats.candidate_peak_docs <= 8,
        "ordinary document/cache candidate budget",
    )?;
    check(
        stats.peak_encoded_bytes <= MAX_ITEM_CACHE_BYTES
            && stats.candidate_peak_encoded_bytes <= MAX_ITEM_ASSEMBLY_BYTES,
        "ordinary encoded cache/candidate budget",
    )
}
pub fn local_delta(
    before: &ItemCacheStats,
    after: &ItemCacheStats,
    items: u64,
    edges: u64,
) -> Result<Value> {
    budget(after)?;
    let imports = after
        .imports
        .checked_sub(before.imports)
        .ok_or("cache import counter regressed")?;
    let projected_items = after
        .projected_items
        .checked_sub(before.projected_items)
        .ok_or("item projection counter regressed")?;
    let projected_edges = after
        .projected_edges
        .checked_sub(before.projected_edges)
        .ok_or("edge projection counter regressed")?;
    check(
        projected_items == items && projected_edges == edges,
        "local mutation projected unrelated records",
    )?;
    check(
        imports <= 1,
        "single-record mutation imported more than one shard",
    )?;
    Ok(
        json!({"imports":imports,"projected_items":projected_items,"projected_edges":projected_edges,"before":before,"after":after}),
    )
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct EdgeFact {
    pub id: String,
    pub parent: String,
    pub child: String,
    pub relation: String,
    pub types: Vec<String>,
    pub name: String,
    pub properties: ItemProperties,
    pub alive: bool,
    pub visible: bool,
}
impl From<&ItemEdge> for EdgeFact {
    fn from(edge: &ItemEdge) -> Self {
        Self {
            id: edge.id.clone(),
            parent: edge.parent.clone(),
            child: edge.child.clone(),
            relation: edge.relation.clone(),
            types: edge.types.clone(),
            name: edge.name.clone(),
            properties: edge.properties.clone(),
            alive: edge.alive,
            visible: edge.visible,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Directory {
    pub ordinal: u64,
    pub id: String,
    pub count: u64,
    pub first: Vec<EdgeFact>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Parents {
    pub ordinal: u64,
    pub id: String,
    pub edges: Vec<EdgeFact>,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct Counts {
    pub folders: u64,
    pub documents: u64,
    pub files: u64,
    pub descriptor_bytes: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SavedCommand {
    pub command_id: String,
    pub mutations: Vec<ItemMutation>,
    pub result: ItemMutationResult,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Seed {
    pub schema: u32,
    pub library_root: std::path::PathBuf,
    pub fixture: std::path::PathBuf,
    pub workspace_id: String,
    pub limit: u64,
    pub sample_class: String,
    pub source: Value,
    pub state: ItemSpaceState,
    pub counts: Counts,
    pub item_bag: Bag,
    pub edge_bag: Bag,
    pub roots: Vec<String>,
    pub directories: Vec<Directory>,
    pub parents: Vec<Parents>,
    pub first_command: SavedCommand,
    pub sidecar_sha256: BTreeMap<String, String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Probe {
    pub state: ItemSpaceState,
    pub item_bag: Bag,
    pub edge_bag: Bag,
    pub cold_item: Item,
    pub moved: ItemEdge,
    pub name_collision_anchor: ItemEdge,
}

pub fn receipt(result: &ItemMutationResult, duplicate: bool) -> Result<()> {
    check(
        result.receipt.applied && result.receipt.durable && result.receipt.duplicate == duplicate,
        "durable/applied/duplicate receipt",
    )?;
    super::disk::uuid(&result.receipt.batch_id)?;
    check(
        result.state.pending == 0,
        "unexpected pending local operation",
    )
}

/// Stat only the three known SQLite paths after owned close. Never walk CAS or user data.
pub fn database_bytes(root: &Path) -> Result<Value> {
    let mut out = serde_json::Map::new();
    for name in ["library.sqlite", "library.sqlite-wal", "library.sqlite-shm"] {
        let bytes = match std::fs::symlink_metadata(root.join(name)) {
            Ok(metadata) => {
                check(metadata.is_file(), "SQLite path is not a regular file")?;
                metadata.len()
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound && name != "library.sqlite" => 0,
            Err(e) => return Err(e.into()),
        };
        out.insert(name.into(), bytes.into());
    }
    Ok(out.into())
}

pub fn limitations() -> Value {
    json!({
        "scope":"Library scale metadata slice via real TroveHost / fixed trove Library / Owner; not Library scale acceptance",
        "sql_plan":null,"sql_scanned_rows":null,"sql_loaded_row_bytes":null,
        "sql_gap":"No public query-plan/row-byte counter. Cache counters are not SQL scans or total RSS.",
        "history_storage_gap":"SQLite total file bytes are available; per-table/checkpoint/body physical allocation has no public meter. Audit separately measures actual organization fragment payloads and reserialized manifests.",
        "cas_ingested_bytes":0,"file_ready_published":0,"body_text_read_or_edited":0,
        "body_boundary":"Document creation initializes an empty body. Header audit does not load text; rooted-library text_seed/text_bytes are deferred to the sync/body workset.",
        "dedup_ratio":null,"dedup_boundary":"Descriptors hash Item storage synthetic bytes; content_group count is not an observed CAS dedup ratio.",
        "cpu_rss":"External wait4 per driver process; not a process tree, SQLite cache, mmap, OS cache or whole-product RSS",
        "os_cache":"New process / empty application CRDT cache does not establish OS-cold storage",
        "tails":"Individual samples only; no p95 from insufficient samples",
        "remaining":"synchronization million sync/body/backlog; provider integration/ingest/NAS/CAS; mounted video; mixed load; full logging/lifecycle; SQL plan evidence; central build and sole R1"
    })
}
