//! Clustered-shard-order, resumable importer from a normalized SQLite bundle into Trove Catalog Schema v4.
use super::{
    bundle::{
        ArtifactRow, AuthorRow, BoxError, Bundle, CollectionRow, EdgeRow, FileRow,
        SourceLocationRow, TagRow, WorkBodyRow, WorkRow,
    },
    progress::{
        ProgressEmitter, collect_optional_outputs, collect_optional_paths,
        validate_output_paths_disjoint, write_json_atomic,
    },
    snapshot::is_valid_cas_hash,
    state::{ImportState, ResumeFingerprint, TRANSFORM_VERSION},
    version_pins::{build_scope_context, register_offline_version_pins},
    views::{DailyViewEntry, save_daily_views, save_daily_views_with_owned_ids},
};
use clap::{ArgAction, Args};
use sea_orm::{
    ConnectionTrait, Database, DatabaseConnection, DbBackend, Statement,
    sea_query::{Alias, Expr, Order, Query},
};
use serde::Serialize;
use serde_json::{Map, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
};
use trove_core::library::{
    ItemContentKind, ItemFile, ItemFilter, ItemMutation, ItemOrderTarget, ItemProperties,
    ItemQuery, ItemQueryScope, ItemRef, Library,
    catalog::{
        ALLOWED_RELATED_ARTIFACT_KINDS, ALLOWED_RELATED_WORK_KINDS, ARTIFACT_FILE_RELATION,
        ARTIFACT_TYPE, AUTHOR_TYPE, AUTHORED_RELATION, CATALOG_TYPE, COLLECTION_TYPE,
        CONFIRMED_PROPERTY, EXTERNAL_ID_PROPERTY, ExternalId, FILE_TYPE, HAS_BODY_RELATION,
        IN_COLLECTION_RELATION, LOCATED_AT_RELATION, PERSON_IDENTITY_RELATION,
        PUBLIC_IDENTITY_TYPE, RELATED_ARTIFACT_RELATION, RELATED_WORK_RELATION,
        RELATION_KIND_PROPERTY, ROLE_PROPERTY, Record, SOURCE_LOCATION_TYPE, SOURCE_PROPERTY,
        TAG_ALIAS_RELATION, TAG_PARENT_RELATION, TAG_TYPE, WORK_ARTIFACT_RELATION, WORK_BODY_TYPE,
        WORK_FILE_RELATION, WORK_TAG_RELATION, WORK_TYPE,
        facts::{
            self, ALIASES_PROPERTY, BODY_FORMAT_PROPERTY, DURATION_MS, EXT_PROPERTY, FactOrigin,
            Facts, HEIGHT, IS_PREFERRED, MediaFacts, MediaKind, MediaRole, PAGE_ORDINAL,
            PROVIDER_TAG_KEY, PROVIDER_TAG_REF, PresentationFacts, RATING100,
            SOURCE_DIR_COMPONENTS, SOURCE_HOST, SOURCE_KEY, SOURCE_PARENT_DIR, SOURCE_PROVIDER,
            SOURCE_REL_PATH, SOURCE_ROOT_ID, SOURCE_URL, SUMMARY_PROPERTY, SourceFacts,
            TAG_SCOPE_REF, TimeFact, TimeField, TimeInput, TimePrecision, TimeValue, VARIANT_KEY,
            WIDTH, ZoneOrigin, fact_properties, truncate_summary, validate_body_format,
            validate_edge_properties, validate_ext, validate_public_properties,
            validate_public_text, validate_public_url,
        },
        identity::{
            self, AccountScope, FileIdentity, LocalPromotionEvidence, MemberIdentity,
            SourceLocationIdentity,
        },
        normalize::normalize_time,
        projection::{LocalCompanionRole, LocalTargetMetadata, PUBLICATION_PROVIDER},
        record_mutation,
        search::provision_search_index,
        work_body_mutation,
    },
    views::ProviderViewSpec,
};
use web_time::Instant;
use weft_core::{
    CancellationToken,
    client::Client,
    files::{Adoption, FileError, FileStore, Manifest},
    items::{
        EditItemBody, ItemBodyKey, ItemSpaceKey, MAX_ITEM_COMMAND_BYTES, MAX_ITEM_MUTATIONS,
        MAX_ITEM_TITLE_BYTES,
    },
    service::Owner,
};
use weft_storage::{
    Store,
    items::{LocalFileFact, LocalFileStatus},
};

#[derive(Args, Clone, Debug)]
#[group(required = true, multiple = false)]
pub struct TargetArgs {
    /// Target Trove SQLite database file path.
    #[arg(long, value_name = "PATH")]
    pub target_sqlite: Option<PathBuf>,
    /// Target Trove PostgreSQL DSN (postgres://...).
    #[arg(long, value_name = "DSN")]
    pub target_postgres: Option<String>,
}

#[derive(Args, Clone, Debug)]
pub struct ImportArgs {
    /// Normalized SQLite bundle path.
    #[arg(long, value_name = "PATH")]
    pub bundle: PathBuf,
    #[command(flatten)]
    pub target: TargetArgs,
    /// Optional target CAS root for blob adoption and Ready verification.
    #[arg(long, value_name = "DIR")]
    pub cas_target_root: Option<PathBuf>,
    /// Repeatable source CAS directories containing `<xx>/<blake3>` object files.
    #[arg(long = "cas-source-root", value_name = "DIR", action = ArgAction::Append)]
    pub cas_source_roots: Vec<PathBuf>,
    /// Register `LocalFileStatus::Ready` for imported files verified in `--cas-target-root`.
    #[arg(long)]
    pub register_ready: bool,
    /// Optional worker count for CAS adoption/verification (defaults to CPU parallelism clamped to 1..=8; use 1-2 on spinning HDD arrays).
    #[arg(long, value_name = "N")]
    pub cas_jobs: Option<usize>,
    /// Maximum logical rows per `Library::apply` batch (use <= 180 for live-mounted testing).
    #[arg(long, default_value_t = 512, value_parser = parse_batch_size)]
    pub batch_size: usize,
    /// Run `PRAGMA wal_checkpoint(PASSIVE)` on SQLite targets every N batches (0 disables).
    #[arg(long, default_value_t = 25)]
    pub checkpoint_every: usize,
    /// Initialize and save/replace the daily views from `provider_specs`.
    #[arg(long)]
    pub save_views: bool,
    /// Only (re-)save the daily views from `provider_specs` without importing rows.
    #[arg(long, conflicts_with_all = ["graph_only", "adopt_only"])]
    pub views_only: bool,
    /// Commit graph tables, daily views, and search index without running CAS adoption or version-pin registration.
    #[arg(long, conflicts_with_all = ["views_only", "adopt_only"])]
    pub graph_only: bool,
    /// Run CAS adoption, Ready registration, and version-pin registration against an already-committed graph (`graph_committed=true` in `--state-db`).
    #[arg(long, conflicts_with_all = ["views_only", "graph_only"])]
    pub adopt_only: bool,
    /// Target library workspace ID (reuses unique existing space or creates a new UUIDv7).
    #[arg(long, value_name = "ID")]
    pub space_id: Option<String>,
    /// Optional metadata profile label included in the JSON report.
    #[arg(long, value_name = "STR")]
    pub profile_name: Option<String>,
    /// Sidecar SQLite mapping path for idempotent resume (`:memory:` disables persistence).
    #[arg(long, value_name = "PATH")]
    pub state_db: Option<PathBuf>,
    /// Skip `rebuild_search()` at the end of import.
    #[arg(long)]
    pub skip_search_rebuild: bool,
    /// Optional output path for the structured JSON import report.
    #[arg(long, value_name = "PATH")]
    pub json_report: Option<PathBuf>,
    /// Optional atomic low-cardinality JSON progress heartbeat file path.
    #[arg(long, value_name = "PATH")]
    pub progress_file: Option<PathBuf>,
    /// Optional provider-agnostic JSON map `{ "<provider_slug>": { "<legacy_external_val>": "<canonical_external_val>" } }`
    /// rewriting legacy username-style creator keys to canonical creator IDs while preserving handles as aliases.
    #[arg(long, value_name = "PATH")]
    pub creator_aliases: Option<PathBuf>,
    /// Fail closed before importing if any author row still carries an unmapped username-style creator key.
    #[arg(long)]
    pub require_canonical_creators: bool,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct TableCounts {
    pub provider_specs: usize,
    pub authors: usize,
    pub canonicalized_creators: usize,
    pub unmapped_username_creators: usize,
    pub collections: usize,
    pub tags: usize,
    pub works: usize,
    pub standalone_works: usize,
    pub work_bodies: usize,
    pub artifacts: usize,
    pub files: usize,
    pub source_locations: usize,
    pub edges: usize,
    pub related_edges_classified: usize,
    pub related_edges_unclassified: usize,
    pub ingest_ledger_rows: usize,
    pub skipped_existing: usize,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct UnmappedCreator {
    pub author_row_id: i64,
    pub source_provider: String,
    pub external_val: String,
    pub handle: String,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct UnclassifiedRelation {
    pub edge_row_id: i64,
    pub raw_relation: String,
    pub from_table: String,
    pub from_id: i64,
    pub to_table: String,
    pub to_id: i64,
    pub reason: String,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct CasStats {
    pub unique_blobs: usize,
    pub linked: usize,
    pub reused: usize,
    pub copied_fallback: usize,
    pub already_present: usize,
    pub missing_source: usize,
    pub ready_registered: usize,
    pub ready_already_set: usize,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct PhaseTimingsMs {
    pub open_and_schema_ms: f64,
    pub authors_ms: f64,
    pub collections_ms: f64,
    pub tags_ms: f64,
    pub works_ms: f64,
    pub work_bodies_ms: f64,
    pub artifacts_ms: f64,
    pub files_ms: f64,
    pub source_locations_ms: f64,
    pub edges_ms: f64,
    pub cas_and_ready_ms: f64,
    pub version_pins_ms: f64,
    pub views_ms: f64,
    pub search_rebuild_ms: f64,
    pub total_ms: f64,
}

#[derive(Clone, Debug, Serialize)]
pub struct ImportReport {
    pub space_id: String,
    pub profile_name: Option<String>,
    pub views_only: bool,
    pub graph_only: bool,
    pub adopt_only: bool,
    pub graph_committed: bool,
    pub graph_committed_at_ms: Option<i64>,
    pub cas_backfill_verified: bool,
    pub cas_backfill_verified_at_ms: Option<i64>,
    pub cas_backfill_target_root: Option<String>,
    pub batches_applied: usize,
    pub wal_checkpoints: usize,
    pub counts: TableCounts,
    pub unmapped_creators: Vec<UnmappedCreator>,
    pub unclassified_relations: Vec<UnclassifiedRelation>,
    pub cas: CasStats,
    pub version_pin_input: usize,
    pub version_pin_pinned: usize,
    pub version_pin_mappable: usize,
    pub version_pin_ready: usize,
    pub version_pin_inserted: usize,
    pub version_pin_already_present: usize,
    pub version_pin_conflicts: usize,
    pub views: Vec<DailyViewEntry>,
    pub timings: PhaseTimingsMs,
    pub peak_rss_kib: Option<u64>,
}

#[derive(Clone, Debug)]
struct ProviderBinding {
    slug: String,
    publication_provider: String,
    emit_publication_provider: bool,
}

impl ProviderBinding {
    fn from_raw(raw_provider: &str) -> Result<Self, BoxError> {
        let slug = identity::canonical_provider_slug(raw_provider)?;
        let publication_provider = identity::canonical_publication_provider(raw_provider)?;
        let emit_publication_provider = !identity::is_local_provider(&slug);
        Ok(Self {
            slug,
            publication_provider,
            emit_publication_provider,
        })
    }

    fn edge_source(&self) -> &str {
        if identity::is_local_provider(&self.slug) {
            identity::LOCAL_IMPORT_PLUGIN_ID
        } else {
            &self.publication_provider
        }
    }

    fn apply_item_properties(&self, properties: &mut ItemProperties) {
        properties.insert(SOURCE_PROVIDER.into(), self.slug.clone().into());
        if self.emit_publication_provider {
            properties.insert(
                PUBLICATION_PROVIDER.into(),
                self.publication_provider.clone().into(),
            );
        }
    }
}

#[derive(Clone, Debug, Default)]
struct CreatorAliasMap {
    by_provider: BTreeMap<String, BTreeMap<String, String>>,
    digest_hex: Option<String>,
}

impl CreatorAliasMap {
    fn load(path: Option<&Path>) -> Result<Self, BoxError> {
        let Some(path) = path else {
            return Ok(Self::default());
        };
        let bytes = std::fs::read(path)
            .map_err(|err| format!("failed to read --creator-aliases {}: {err}", path.display()))?;
        let raw: BTreeMap<String, BTreeMap<String, String>> = serde_json::from_slice(&bytes)
            .map_err(|err| {
                format!(
                    "invalid JSON in --creator-aliases {}: {err}",
                    path.display()
                )
            })?;
        let mut by_provider: BTreeMap<String, BTreeMap<String, String>> = BTreeMap::new();
        for (raw_provider, entries) in raw {
            let slug = identity::canonical_provider_slug(&raw_provider)?;
            let table = by_provider.entry(slug.clone()).or_default();
            for (legacy, canonical) in entries {
                let legacy = legacy.trim();
                let canonical = canonical.trim();
                if legacy.is_empty() || canonical.is_empty() {
                    return Err(format!(
                        "--creator-aliases for provider '{slug}' contains an empty key or canonical value"
                    )
                    .into());
                }
                validate_public_text(legacy, "creator alias legacy key")?;
                validate_public_text(canonical, "creator alias canonical value")?;
                if extract_username_handle(canonical).is_some() {
                    return Err(format!(
                        "--creator-aliases for provider '{slug}': canonical target '{canonical}' for '{legacy}' must not be a username placeholder"
                    )
                    .into());
                }
                if let Some(prev) = table.insert(legacy.to_owned(), canonical.to_owned())
                    && prev != canonical
                {
                    return Err(format!(
                        "--creator-aliases conflict for provider '{slug}' key '{legacy}': '{prev}' vs '{canonical}'"
                    )
                    .into());
                }
            }
        }
        let encoded = serde_json::to_vec(&by_provider)?;
        let digest = blake3::hash(&encoded).to_hex().to_string();
        Ok(Self {
            by_provider,
            digest_hex: Some(digest),
        })
    }

    fn resolve(&self, provider_slug: &str, external_val: &str) -> Option<&str> {
        self.by_provider
            .get(provider_slug)
            .and_then(|m| m.get(external_val))
            .map(String::as_str)
    }

    fn transform_version_tag(&self) -> String {
        match &self.digest_hex {
            Some(digest) => format!("{TRANSFORM_VERSION}:creator-aliases={}", &digest[..16]),
            None => TRANSFORM_VERSION.to_owned(),
        }
    }
}

fn extract_username_handle(external_val: &str) -> Option<&str> {
    let trimmed = external_val.trim();
    trimmed
        .strip_prefix("creator:username:")
        .or_else(|| trimmed.strip_prefix("username:"))
        .map(str::trim)
        .filter(|h| !h.is_empty())
}

#[derive(Clone, Debug)]
struct WorkMeta {
    binding: ProviderBinding,
    scope: AccountScope,
    external_id: ExternalId,
    title: String,
}

#[derive(Clone, Debug)]
struct ResolvedArtifact {
    binding: ProviderBinding,
    scope: AccountScope,
    member_ext: ExternalId,
    standalone_work_ext: Option<ExternalId>,
    local_evidence: Option<LocalPromotionEvidence>,
    companion_role: Option<MediaRole>,
    provider_work_id: Option<String>,
    provider_file_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct EdgeIdentity {
    relation: String,
    parent_id: String,
    child_id: String,
    discriminator: BTreeMap<String, String>,
}

impl EdgeIdentity {
    fn from_properties(
        relation: &str,
        parent_id: &str,
        child_id: &str,
        properties: &ItemProperties,
    ) -> Self {
        let mut discriminator = BTreeMap::new();
        let mut push_key = |key: &str| {
            if let Some(val) = scalar_prop_key(properties, key) {
                discriminator.insert(key.to_owned(), val);
            }
        };
        match relation {
            AUTHORED_RELATION => {
                push_key(SOURCE_PROPERTY);
                push_key(ROLE_PROPERTY);
            }
            WORK_TAG_RELATION => {
                push_key(SOURCE_PROPERTY);
                push_key(ROLE_PROPERTY);
                push_key(TAG_SCOPE_REF);
                push_key(PROVIDER_TAG_REF);
                push_key(PROVIDER_TAG_KEY);
                push_key(SOURCE_KEY);
            }
            RELATED_WORK_RELATION | RELATED_ARTIFACT_RELATION => {
                push_key(SOURCE_PROPERTY);
                push_key(RELATION_KIND_PROPERTY);
            }
            IN_COLLECTION_RELATION => {
                push_key(SOURCE_PROPERTY);
                push_key("trove:position");
                push_key(PAGE_ORDINAL);
                push_key(SOURCE_KEY);
            }
            ARTIFACT_FILE_RELATION => {
                let variant = properties
                    .get(VARIANT_KEY)
                    .and_then(Value::as_str)
                    .unwrap_or(facts::DEFAULT_VARIANT_KEY);
                discriminator.insert(VARIANT_KEY.to_owned(), variant.to_owned());
            }
            WORK_ARTIFACT_RELATION | LOCATED_AT_RELATION => {
                push_key(SOURCE_PROPERTY);
            }
            HAS_BODY_RELATION => {}
            PERSON_IDENTITY_RELATION | TAG_PARENT_RELATION | TAG_ALIAS_RELATION => {
                push_key(SOURCE_PROPERTY);
                push_key(SOURCE_KEY);
            }
            _ => {
                push_key(SOURCE_PROPERTY);
                push_key(ROLE_PROPERTY);
                push_key(RELATION_KIND_PROPERTY);
                push_key(SOURCE_KEY);
            }
        }
        Self {
            relation: relation.to_owned(),
            parent_id: parent_id.to_owned(),
            child_id: child_id.to_owned(),
            discriminator,
        }
    }
}

fn scalar_prop_key(properties: &ItemProperties, key: &str) -> Option<String> {
    match properties.get(key)? {
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        Value::Bool(b) => Some(b.to_string()),
        _ => None,
    }
}

struct ExistingEdgeCache {
    by_parent_rel: BTreeMap<(String, String), Vec<(EdgeIdentity, String)>>,
    loaded_from_db: BTreeSet<(String, String)>,
}

impl ExistingEdgeCache {
    fn new() -> Self {
        Self {
            by_parent_rel: BTreeMap::new(),
            loaded_from_db: BTreeSet::new(),
        }
    }

    fn find_cached(&self, identity: &EdgeIdentity) -> Option<String> {
        let key = (identity.parent_id.clone(), identity.relation.clone());
        self.by_parent_rel.get(&key).and_then(|list| {
            list.iter()
                .find(|(cand, _)| cand == identity)
                .map(|(_, edge_id)| edge_id.clone())
        })
    }

    async fn load_parent_relation(
        &mut self,
        library: &Library,
        parent_id: &str,
        relation: &str,
    ) -> Result<&[(EdgeIdentity, String)], BoxError> {
        let key = (parent_id.to_owned(), relation.to_owned());
        if !self.loaded_from_db.contains(&key) {
            let mut edges = self.by_parent_rel.remove(&key).unwrap_or_default();
            let mut seen_ids: BTreeSet<String> = edges.iter().map(|(_, id)| id.clone()).collect();
            let mut after = String::new();
            loop {
                let page = library
                    .query(
                        ItemQuery {
                            scope: ItemQueryScope::Children {
                                parent: parent_id.to_owned(),
                                relation: relation.to_owned(),
                            },
                            predicate: Default::default(),
                            order: Vec::new(),
                        },
                        after.clone(),
                        128,
                    )
                    .await?;
                for entry in page.entries {
                    if let Some(edge) = entry.edge
                        && seen_ids.insert(edge.id.clone())
                    {
                        let ident = EdgeIdentity::from_properties(
                            relation,
                            parent_id,
                            &entry.item.id,
                            &edge.properties,
                        );
                        edges.push((ident, edge.id));
                    }
                }
                if !page.has_more {
                    break;
                }
                after = page.through;
            }
            edges.sort_by(|a, b| a.1.cmp(&b.1));
            self.by_parent_rel.insert(key.clone(), edges);
            self.loaded_from_db.insert(key.clone());
        }
        Ok(self.by_parent_rel.get(&key).map_or(&[], Vec::as_slice))
    }

    async fn find_matching(
        &mut self,
        library: &Library,
        identity: &EdgeIdentity,
    ) -> Result<Option<String>, BoxError> {
        if let Some(cached) = self.find_cached(identity) {
            return Ok(Some(cached));
        }
        let list = self
            .load_parent_relation(library, &identity.parent_id, &identity.relation)
            .await?;
        Ok(list
            .iter()
            .find(|(cand, _)| cand == identity)
            .map(|(_, edge_id)| edge_id.clone()))
    }

    /// Check in-memory committed edges unconditionally (including edges created by
    /// earlier phases on a fresh run), and fall back to querying the target DB when
    /// `probe_existing` is true.
    async fn find_existing(
        &mut self,
        library: &Library,
        identity: &EdgeIdentity,
        probe_existing: bool,
    ) -> Result<Option<String>, BoxError> {
        if let Some(cached) = self.find_cached(identity) {
            return Ok(Some(cached));
        }
        if probe_existing {
            return self.find_matching(library, identity).await;
        }
        Ok(None)
    }

    fn record_committed(&mut self, identity: EdgeIdentity, edge_id: String) {
        let key = (identity.parent_id.clone(), identity.relation.clone());
        let entries = self.by_parent_rel.entry(key).or_default();
        if !entries
            .iter()
            .any(|(_, existing_id)| existing_id == &edge_id)
        {
            entries.push((identity, edge_id));
            entries.sort_by(|a, b| a.1.cmp(&b.1));
        }
    }
}

fn parse_batch_size(raw: &str) -> Result<usize, String> {
    let n: usize = raw.parse().map_err(|_| "expected integer 1..=2000")?;
    if (1..=2000).contains(&n) {
        Ok(n)
    } else {
        Err("batch_size must be in 1..=2000".into())
    }
}

fn elapsed_ms(start: Instant) -> f64 {
    start.elapsed().as_secs_f64() * 1000.0
}

pub fn sample_rss_kib() -> Option<u64> {
    let pid = std::process::id().to_string();
    let out = std::process::Command::new("ps")
        .args(["-o", "rss=", "-p", &pid])
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    String::from_utf8_lossy(&out.stdout).trim().parse().ok()
}

pub fn sqlite_rwc_url(path: &Path) -> Result<String, BoxError> {
    let abs = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()?.join(path)
    };
    if let Some(parent) = abs.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let url = url::Url::from_file_path(&abs)
        .map_err(|()| format!("invalid sqlite path: {}", abs.display()))?;
    Ok(format!("sqlite://{}?mode=rwc", url.path()))
}

fn target_database_url(target: &TargetArgs) -> Result<(String, bool), BoxError> {
    if let Some(path) = &target.target_sqlite {
        return Ok((sqlite_rwc_url(path)?, true));
    }
    if let Some(dsn) = &target.target_postgres {
        if !(dsn.starts_with("postgres://") || dsn.starts_with("postgresql://")) {
            return Err("target_postgres must start with postgres:// or postgresql://".into());
        }
        return Ok((dsn.clone(), false));
    }
    Err("either --target-sqlite or --target-postgres is required".into())
}

/// Resolve the unique existing Trove workspace from `weft_item_space` via SeaQuery.
///
/// Works on both SQLite and PostgreSQL, propagates all database errors, and fails
/// closed if multiple workspaces exist without an explicit `--space-id`.
pub async fn resolve_existing_space(target_url: &str) -> Result<Option<String>, BoxError> {
    use sea_orm::sea_query::ExprTrait;
    let db = Database::connect(target_url).await?;
    let query = Query::select()
        .column(Alias::new("workspace_id"))
        .from(Alias::new("weft_item_space"))
        .and_where(Expr::col(Alias::new("app_id")).eq("trove"))
        .order_by(Alias::new("workspace_id"), Order::Asc)
        .to_owned();
    let result = db.query_all(&query).await;
    let _ = db.close().await;
    let rows = result?;
    let mut ids = Vec::with_capacity(rows.len());
    for row in rows {
        ids.push(row.try_get::<String>("", "workspace_id")?);
    }
    match ids.len() {
        0 => Ok(None),
        1 => Ok(Some(ids.into_iter().next().unwrap())),
        _ => Err(format!(
            "multiple trove workspaces found in target database ({}); specify --space-id explicitly",
            ids.join(", ")
        )
        .into()),
    }
}

async fn resolve_target_space(
    target_url: &str,
    explicit_space_id: Option<&str>,
) -> Result<String, BoxError> {
    if let Some(explicit) = explicit_space_id {
        let trimmed = explicit.trim();
        if trimmed.is_empty() || trimmed.contains('\0') {
            return Err("invalid --space-id value".into());
        }
        return Ok(trimmed.to_owned());
    }
    Ok(resolve_existing_space(target_url)
        .await?
        .unwrap_or_else(|| uuid::Uuid::now_v7().to_string()))
}

/// Read the authoritative `epoch` of `(app_id='trove', workspace_id=space_id)` via SeaQuery.
async fn read_target_epoch(target_url: &str, space_id: &str) -> Result<String, BoxError> {
    use sea_orm::sea_query::ExprTrait;
    let db = Database::connect(target_url).await?;
    let query = Query::select()
        .column(Alias::new("epoch"))
        .from(Alias::new("weft_item_space"))
        .and_where(Expr::col(Alias::new("app_id")).eq("trove"))
        .and_where(Expr::col(Alias::new("workspace_id")).eq(space_id))
        .to_owned();
    let result = db.query_one(&query).await;
    let _ = db.close().await;
    let row = result?.ok_or_else(|| {
        format!(
            "workspace_id={space_id:?} not found in target weft_item_space after initialization"
        )
    })?;
    Ok(row.try_get("", "epoch")?)
}

async fn has_existing_catalog_items(library: &Library) -> Result<bool, BoxError> {
    let page = library
        .query(
            ItemQuery {
                scope: ItemQueryScope::All,
                predicate: ItemFilter {
                    types: vec![CATALOG_TYPE.into()],
                    properties: Vec::new(),
                }
                .into(),
                order: Vec::new(),
            },
            String::new(),
            1,
        )
        .await?;
    Ok(!page.entries.is_empty())
}

fn clamp_title(raw: &str) -> String {
    let cleaned: String = raw.chars().filter(|&c| c != '\0').collect();
    let trimmed = cleaned.trim();
    if trimmed.is_empty() {
        return "untitled".into();
    }
    if trimmed.len() <= MAX_ITEM_TITLE_BYTES {
        trimmed.to_owned()
    } else {
        trimmed[..trimmed.floor_char_boundary(MAX_ITEM_TITLE_BYTES)].to_owned()
    }
}

fn merge_scopes(lhs: &AccountScope, rhs: &AccountScope) -> Result<AccountScope, BoxError> {
    match (lhs, rhs) {
        (AccountScope::Shared, other) | (other, AccountScope::Shared) => Ok(other.clone()),
        (AccountScope::Account(a), AccountScope::Account(b)) if a == b => {
            Ok(AccountScope::Account(a.clone()))
        }
        (AccountScope::Account(a), AccountScope::Account(b)) => {
            Err(format!("conflicting account scopes: {a:?} vs {b:?}").into())
        }
    }
}

enum EntityScopeKind {
    Work,
    Author,
    Other,
}

fn canonicalize_scoped_entity_external_id(
    kind: EntityScopeKind,
    source_provider: &str,
    external_ns: &str,
    external_val: &str,
    explicit_account_scope: Option<&str>,
) -> Result<(ProviderBinding, AccountScope, ExternalId), BoxError> {
    let binding = ProviderBinding::from_raw(source_provider)?;
    let explicit_scope = AccountScope::from_optional(
        explicit_account_scope
            .map(str::trim)
            .filter(|s| !s.is_empty()),
    )?;
    let (_, ns_scope) =
        identity::resolve_namespace_account_scope(&binding.publication_provider, external_ns)?;
    let effective_scope = merge_scopes(&explicit_scope, &ns_scope)?;
    if identity::is_local_provider(&binding.slug) && effective_scope != AccountScope::Shared {
        return Err("local provider entities must not specify an account_scope".into());
    }
    let raw_ext = ExternalId {
        namespace: external_ns.to_owned(),
        value: external_val.to_owned(),
    };
    let scoped = match kind {
        EntityScopeKind::Work => identity::scoped_work_external_id(
            &binding.publication_provider,
            &effective_scope,
            &raw_ext,
        )?,
        EntityScopeKind::Author => identity::scoped_author_external_id(
            &binding.publication_provider,
            &effective_scope,
            &raw_ext,
        )?,
        EntityScopeKind::Other => identity::scoped_entity_external_id(
            &binding.publication_provider,
            &effective_scope,
            &raw_ext,
        )?,
    };
    scoped.key()?;
    Ok((binding, effective_scope, scoped))
}

fn canonicalize_work_external_id(
    source_provider: &str,
    external_ns: &str,
    external_val: &str,
    explicit_account_scope: Option<&str>,
) -> Result<(ProviderBinding, AccountScope, ExternalId), BoxError> {
    canonicalize_scoped_entity_external_id(
        EntityScopeKind::Work,
        source_provider,
        external_ns,
        external_val,
        explicit_account_scope,
    )
}

fn canonicalize_author_external_id(
    source_provider: &str,
    external_ns: &str,
    external_val: &str,
    explicit_account_scope: Option<&str>,
) -> Result<(ProviderBinding, AccountScope, ExternalId), BoxError> {
    canonicalize_scoped_entity_external_id(
        EntityScopeKind::Author,
        source_provider,
        external_ns,
        external_val,
        explicit_account_scope,
    )
}

fn canonicalize_entity_external_id(
    source_provider: &str,
    external_ns: &str,
    external_val: &str,
    explicit_account_scope: Option<&str>,
) -> Result<(ProviderBinding, AccountScope, ExternalId), BoxError> {
    canonicalize_scoped_entity_external_id(
        EntityScopeKind::Other,
        source_provider,
        external_ns,
        external_val,
        explicit_account_scope,
    )
}

fn is_canonical_uuid(value: &str) -> bool {
    uuid::Uuid::parse_str(value).is_ok_and(|id| id.to_string() == value)
}

fn merge_promotion_evidence(
    target: &mut LocalPromotionEvidence,
    fallback: LocalPromotionEvidence,
    artifact_id: i64,
) -> Result<(), BoxError> {
    let merge_opt = |dst: &mut Option<String>,
                     src: Option<String>,
                     field: &str|
     -> Result<(), BoxError> {
        if let Some(src_val) = src {
            match dst {
                Some(existing) if existing != &src_val => {
                    return Err(format!(
                        "artifact id={artifact_id}: conflicting local promotion evidence for '{field}'"
                    )
                    .into());
                }
                Some(_) => {}
                None => *dst = Some(src_val),
            }
        }
        Ok(())
    };
    merge_opt(&mut target.source_url, fallback.source_url, "source_url")?;
    merge_opt(&mut target.origin_host, fallback.origin_host, "origin_host")?;
    merge_opt(
        &mut target.download_client,
        fallback.download_client,
        "download_client",
    )?;
    merge_opt(
        &mut target.original_name,
        fallback.original_name,
        "original_name",
    )?;
    merge_opt(
        &mut target.content_hash,
        fallback.content_hash,
        "content_hash",
    )?;
    target.validate()?;
    Ok(())
}

fn resolve_artifact_identity(
    row: &ArtifactRow,
    work_meta: &BTreeMap<i64, WorkMeta>,
    primary_file_hashes: &BTreeMap<i64, String>,
) -> Result<ResolvedArtifact, BoxError> {
    let binding = ProviderBinding::from_raw(&row.source_provider)?;
    let ext_map = parse_ext_map(row.ext_json.as_deref())?;

    enum Class {
        Platform,
        SingleFileTarget,
        Local,
    }
    let class = match row
        .member_class
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        Some("platform") => {
            if identity::is_local_provider(&binding.slug) {
                return Err(format!(
                    "artifact id={}: local provider must not use member_class='platform'",
                    row.id
                )
                .into());
            }
            if row.work_id.is_none() {
                return Err(format!(
                    "artifact id={}: member_class='platform' requires a work_id",
                    row.id
                )
                .into());
            }
            Class::Platform
        }
        Some("single_file_target") => {
            if identity::is_local_provider(&binding.slug) {
                return Err(format!(
                    "artifact id={}: local provider must use member_class='local' with a persisted LocalMemberIdentity UUID, not 'single_file_target'",
                    row.id
                )
                .into());
            }
            Class::SingleFileTarget
        }
        Some("local") => {
            if !identity::is_local_provider(&binding.slug) {
                return Err(format!(
                    "artifact id={}: member_class='local' requires local provider, got '{}'",
                    row.id, binding.slug
                )
                .into());
            }
            Class::Local
        }
        Some(other) => {
            return Err(
                format!("artifact id={}: unsupported member_class '{other}'", row.id).into(),
            );
        }
        None => {
            if identity::is_local_provider(&binding.slug) {
                Class::Local
            } else if row.work_id.is_none() {
                Class::SingleFileTarget
            } else {
                Class::Platform
            }
        }
    };

    match class {
        Class::Platform => {
            let wid = row.work_id.ok_or_else(|| {
                format!("artifact id={} missing work_id for platform member", row.id)
            })?;
            let work = work_meta.get(&wid).ok_or_else(|| {
                format!("artifact id={} references missing work_id={wid}", row.id)
            })?;
            if !identity::providers_equivalent(&binding.slug, &work.binding.slug) {
                return Err(format!(
                    "artifact id={} provider '{}' conflicts with work id={wid} provider '{}'",
                    row.id, binding.slug, work.binding.slug
                )
                .into());
            }
            let (_, media_scope, media_ext) = canonicalize_entity_external_id(
                &row.source_provider,
                &row.external_ns,
                &row.external_val,
                row.account_scope.as_deref(),
            )?;
            if work.scope != media_scope {
                return Err(format!(
                    "artifact id={} account scope {:?} conflicts with work id={wid} account scope {:?}",
                    row.id, media_scope, work.scope
                )
                .into());
            }
            let effective_scope = work.scope.clone();
            let member = MemberIdentity::platform(
                &binding.publication_provider,
                effective_scope.clone(),
                work.external_id.clone(),
                media_ext.clone(),
            );
            let member_ext = member.external_id()?;
            Ok(ResolvedArtifact {
                binding,
                scope: effective_scope,
                member_ext,
                standalone_work_ext: None,
                local_evidence: None,
                companion_role: None,
                provider_work_id: Some(work.external_id.value.clone()),
                provider_file_id: media_ext.value,
            })
        }
        Class::SingleFileTarget => {
            let explicit_scope = AccountScope::from_optional(
                row.account_scope
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty()),
            )?;
            let (resolved_ns, ns_scope) = identity::resolve_namespace_account_scope(
                &binding.publication_provider,
                &row.external_ns,
            )?;
            let effective_scope = merge_scopes(&explicit_scope, &ns_scope)?;
            identity::validate_authorized_namespace(
                &binding.publication_provider,
                &effective_scope,
                &resolved_ns,
            )?;
            let work_ext_val = if let Some(wid) = row.work_id {
                let work = work_meta.get(&wid).ok_or_else(|| {
                    format!("artifact id={} references missing work_id={wid}", row.id)
                })?;
                if work.scope != effective_scope {
                    return Err(format!(
                        "artifact id={} account scope {:?} conflicts with work id={wid} account scope {:?}",
                        row.id, effective_scope, work.scope
                    )
                    .into());
                }
                Some(work.external_id.value.clone())
            } else {
                None
            };
            let target = row
                .single_file_target
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(row.external_val.trim())
                .to_owned();
            if target.is_empty() {
                return Err(format!("artifact id={} has empty single_file_target", row.id).into());
            }
            let member = MemberIdentity::single_file_target(
                &binding.publication_provider,
                effective_scope.clone(),
                target.clone(),
            );
            let member_ext = member.external_id()?;
            let target_digest = blake3::hash(target.as_bytes()).to_hex().to_string();
            let standalone_work_ext = if row.work_id.is_none() {
                Some(identity::scoped_work_external_id(
                    &binding.publication_provider,
                    &effective_scope,
                    &ExternalId {
                        namespace: binding.publication_provider.clone(),
                        value: target_digest.clone(),
                    },
                )?)
            } else {
                None
            };
            Ok(ResolvedArtifact {
                binding,
                scope: effective_scope,
                member_ext,
                standalone_work_ext,
                local_evidence: None,
                companion_role: None,
                provider_work_id: work_ext_val.or(Some(target_digest.clone())),
                provider_file_id: target_digest,
            })
        }
        Class::Local => {
            if row
                .account_scope
                .as_deref()
                .map(str::trim)
                .is_some_and(|s| !s.is_empty())
            {
                return Err(format!(
                    "artifact id={}: local unattributed member must not specify an account_scope",
                    row.id
                )
                .into());
            }
            let (_, ns_scope) = identity::resolve_namespace_account_scope(
                &binding.publication_provider,
                &row.external_ns,
            )?;
            if ns_scope != AccountScope::Shared {
                return Err(format!(
                    "artifact id={}: local unattributed member namespace must not carry an account_scope",
                    row.id
                )
                .into());
            }
            let mut row_evidence: LocalPromotionEvidence = if let Some(raw_ev) = row
                .promotion_evidence_json
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                serde_json::from_str(raw_ev).map_err(|err| {
                    format!(
                        "artifact id={}: invalid promotion_evidence_json: {err}",
                        row.id
                    )
                })?
            } else {
                LocalPromotionEvidence::default()
            };
            if row_evidence.source_url.is_none() {
                row_evidence.source_url = row
                    .source_url
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned);
            }
            if row_evidence.origin_host.is_none() {
                row_evidence.origin_host =
                    derive_source_host(row.source_host.as_deref(), row.source_url.as_deref())
                        .or_else(|| {
                            ext_map
                                .as_ref()
                                .and_then(|m| m.get("origin_host"))
                                .and_then(Value::as_str)
                                .map(str::trim)
                                .filter(|s| !s.is_empty())
                                .map(str::to_owned)
                        });
            }
            if row_evidence.download_client.is_none() {
                row_evidence.download_client = ext_map
                    .as_ref()
                    .and_then(|m| m.get("download_client"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned);
            }
            if row_evidence.original_name.is_none() {
                row_evidence.original_name = row
                    .original_name
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned);
            }
            if row_evidence.content_hash.is_none() {
                row_evidence.content_hash = primary_file_hashes.get(&row.id).cloned();
            }
            row_evidence.validate()?;

            let explicit_col_uuid = row
                .local_member_uuid
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned);
            let ext_val_uuid = if let Some(stripped) = row
                .external_val
                .trim()
                .strip_prefix(identity::LOCAL_MEMBER_PREFIX)
                && is_canonical_uuid(stripped)
            {
                Some(stripped.to_owned())
            } else if is_canonical_uuid(row.external_val.trim()) {
                Some(row.external_val.trim().to_owned())
            } else {
                None
            };
            if let (Some(col_u), Some(ext_u)) = (&explicit_col_uuid, &ext_val_uuid)
                && col_u != ext_u
            {
                return Err(format!(
                    "artifact id={}: local_member_uuid '{col_u}' conflicts with external_val UUID '{ext_u}'",
                    row.id
                )
                .into());
            }

            let mut local_target = if let Some(raw_meta) = row
                .local_target_metadata_json
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                let mut parsed =
                    LocalTargetMetadata::parse(raw_meta.as_bytes()).map_err(|err| {
                        format!(
                            "artifact id={}: invalid local_target_metadata_json: {err}",
                            row.id
                        )
                    })?;
                if let Some(col_u) = explicit_col_uuid.as_deref().or(ext_val_uuid.as_deref())
                    && parsed.local_member.member_uuid != col_u
                {
                    return Err(format!(
                        "artifact id={}: local_target_metadata_json member_uuid '{}' conflicts with '{}'",
                        row.id, parsed.local_member.member_uuid, col_u
                    )
                    .into());
                }
                merge_promotion_evidence(
                    &mut parsed.local_member.promotion_evidence,
                    row_evidence,
                    row.id,
                )?;
                parsed
            } else {
                let member_uuid = explicit_col_uuid.or(ext_val_uuid).ok_or_else(|| {
                    format!(
                        "artifact id={}: local unattributed member requires a persisted local_member_uuid, local_target_metadata_json, or local-member:<uuid> external_val",
                        row.id
                    )
                })?;
                LocalTargetMetadata::from_uuid(member_uuid, row_evidence)?
            };

            // Derive authoritative member key directly via `local_member_external_id`
            // matching `weft.local-import` live projection and `recently_deleted`.
            let member_ext =
                identity::local_member_external_id(&local_target.local_member.member_uuid)?;
            let companion_role = local_target.companion.map(|c| match c {
                LocalCompanionRole::Subtitle => MediaRole::Subtitle,
                LocalCompanionRole::Metadata => MediaRole::Metadata,
            });
            let standalone_work_ext = if let Some(wid) = row.work_id {
                let work = work_meta.get(&wid).ok_or_else(|| {
                    format!("artifact id={} references missing work_id={wid}", row.id)
                })?;
                if !identity::is_local_provider(&work.binding.slug) {
                    return Err(format!(
                        "artifact id={}: local member cannot attach to non-local work id={wid} ('{}')",
                        row.id, work.binding.slug
                    )
                    .into());
                }
                if work.scope != AccountScope::Shared {
                    return Err(format!(
                        "artifact id={}: local member cannot attach to account-scoped work id={wid}",
                        row.id
                    )
                    .into());
                }
                if let Some(target_work_ext) = &local_target.work_external_id {
                    let canonical_target_work = identity::scoped_work_external_id(
                        identity::LOCAL_PUBLICATION_PROVIDER,
                        &AccountScope::Shared,
                        target_work_ext,
                    )?;
                    if canonical_target_work != work.external_id {
                        return Err(format!(
                            "artifact id={}: local_target_metadata_json work_external_id {:?} conflicts with work id={wid} external_id {:?}",
                            row.id, canonical_target_work, work.external_id
                        )
                        .into());
                    }
                }
                None
            } else {
                let target_work_ext = match local_target.work_external_id.take() {
                    Some(explicit_work) => identity::scoped_work_external_id(
                        identity::LOCAL_PUBLICATION_PROVIDER,
                        &AccountScope::Shared,
                        &explicit_work,
                    )?,
                    None => local_target.local_member.work_external_id()?,
                };
                Some(target_work_ext)
            };
            let work_ext_val = row
                .work_id
                .and_then(|wid| work_meta.get(&wid))
                .map(|w| w.external_id.value.clone())
                .or_else(|| standalone_work_ext.as_ref().map(|e| e.value.clone()));
            let evidence = local_target.local_member.promotion_evidence;
            Ok(ResolvedArtifact {
                binding,
                scope: AccountScope::Shared,
                member_ext: member_ext.clone(),
                standalone_work_ext,
                local_evidence: Some(evidence),
                companion_role,
                provider_work_id: work_ext_val,
                provider_file_id: member_ext.value,
            })
        }
    }
}

fn parse_ext_map(raw: Option<&str>) -> Result<Option<Map<String, Value>>, BoxError> {
    let Some(raw) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(None);
    };
    let parsed: Value = serde_json::from_str(raw)?;
    let Value::Object(map) = parsed else {
        return Err("ext_json must be a JSON object".into());
    };
    if map.is_empty() {
        return Ok(None);
    }
    validate_ext(&map)?;
    Ok(Some(map))
}

fn parse_aliases(raw: Option<&str>) -> Result<Vec<String>, BoxError> {
    let Some(raw) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(Vec::new());
    };
    let parsed: Vec<String> = serde_json::from_str(raw)?;
    let mut seen = BTreeSet::new();
    let mut out = Vec::new();
    for item in parsed {
        let clean = item.trim();
        if !clean.is_empty() && !clean.contains('\0') && seen.insert(clean.to_owned()) {
            validate_public_text(clean, "alias")?;
            out.push(clean.to_owned());
        }
    }
    Ok(out)
}

fn parse_media_kind(raw: &str) -> MediaKind {
    match raw.trim().to_ascii_lowercase().as_str() {
        "video" => MediaKind::Video,
        "image" => MediaKind::Image,
        "image_set" | "imageset" => MediaKind::ImageSet,
        "audio" => MediaKind::Audio,
        "archive" => MediaKind::Archive,
        "document" => MediaKind::Document,
        "file" => MediaKind::File,
        _ => MediaKind::Unknown,
    }
}

fn parse_media_role(raw: &str) -> MediaRole {
    match raw.trim().to_ascii_lowercase().as_str() {
        "primary" => MediaRole::Primary,
        "attachment" => MediaRole::Attachment,
        "ugoira" => MediaRole::Ugoira,
        "subtitle" => MediaRole::Subtitle,
        "cover" => MediaRole::Cover,
        "thumbnail" => MediaRole::Thumbnail,
        "preview" => MediaRole::Preview,
        "metadata" => MediaRole::Metadata,
        "appledouble" => MediaRole::Appledouble,
        "sidecar" => MediaRole::Sidecar,
        _ => MediaRole::Unknown,
    }
}

fn derive_source_host(explicit: Option<&str>, url_str: Option<&str>) -> Option<String> {
    if let Some(host) = explicit.map(str::trim).filter(|s| !s.is_empty()) {
        return Some(host.to_ascii_lowercase());
    }
    url_str
        .and_then(|u| url::Url::parse(u).ok())
        .and_then(|u| u.host_str().map(str::to_ascii_lowercase))
}

fn build_published_time_fact(work: &WorkRow, source_key: &str) -> Option<TimeFact> {
    let origin = FactOrigin {
        source_key: source_key.to_owned(),
        field: "/works/published".into(),
    };
    let gran = work
        .published_granularity
        .as_deref()
        .map(|s| s.trim().to_ascii_lowercase());
    match gran.as_deref() {
        Some("local" | "local_datetime") => {
            if let Some(local) = work
                .published_local
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                let fact = normalize_time(
                    TimeField::Published,
                    Some(TimeInput::Text(local.to_owned())),
                    origin.clone(),
                    None,
                );
                if !matches!(fact.value, TimeValue::Unknown { .. }) {
                    return Some(fact);
                }
            }
        }
        Some("day" | "date" | "civil_date") => {
            if let Some(local) = work
                .published_local
                .as_deref()
                .map(str::trim)
                .filter(|s| s.len() >= 10)
            {
                let date_only = &local[..10];
                let fact = normalize_time(
                    TimeField::Published,
                    Some(TimeInput::Text(date_only.to_owned())),
                    origin.clone(),
                    None,
                );
                if !matches!(fact.value, TimeValue::Unknown { .. }) {
                    return Some(fact);
                }
            }
        }
        _ => {}
    }

    if let Some(ms) = work.published_ms {
        let precision = match gran.as_deref() {
            Some("minute") => TimePrecision::Minute,
            Some("second") => TimePrecision::Second,
            _ => TimePrecision::Fraction { digits: 3 },
        };
        return Some(TimeFact {
            field: TimeField::Published,
            raw: Some(TimeInput::EpochMilliseconds(ms)),
            source_record: origin,
            import_event_id: None,
            precision,
            zone_origin: ZoneOrigin::Epoch,
            value: TimeValue::Instant { utc_ms: ms },
        });
    }

    work.published_local
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|local| {
            normalize_time(
                TimeField::Published,
                Some(TimeInput::Text(local.to_owned())),
                origin,
                None,
            )
        })
        .filter(|fact| !matches!(fact.value, TimeValue::Unknown { .. }))
}

fn instant_or_day_fact(
    field: TimeField,
    ms: Option<i64>,
    day: Option<&str>,
    source_key: &str,
    pointer: &str,
) -> Option<TimeFact> {
    let origin = FactOrigin {
        source_key: source_key.to_owned(),
        field: pointer.to_owned(),
    };
    if let Some(ms) = ms {
        return Some(TimeFact {
            field,
            raw: Some(TimeInput::EpochMilliseconds(ms)),
            source_record: origin,
            import_event_id: None,
            precision: TimePrecision::Fraction { digits: 3 },
            zone_origin: ZoneOrigin::Epoch,
            value: TimeValue::Instant { utc_ms: ms },
        });
    }
    let day = day.map(str::trim).filter(|s| !s.is_empty())?;
    let fact = normalize_time(field, Some(TimeInput::Text(day.to_owned())), origin, None);
    (!matches!(fact.value, TimeValue::Unknown { .. })).then_some(fact)
}

struct ApplyController<'a> {
    library: &'a Library,
    checkpoint_db: Option<DatabaseConnection>,
    fingerprint_digest: String,
    batch_size: usize,
    checkpoint_every: usize,
    batches_applied: usize,
    items_applied: u64,
    wal_checkpoints: usize,
    peak_rss_kib: Option<u64>,
    progress: ProgressEmitter,
}

impl<'a> ApplyController<'a> {
    fn new(
        library: &'a Library,
        checkpoint_db: Option<DatabaseConnection>,
        fingerprint_digest: String,
        batch_size: usize,
        checkpoint_every: usize,
        progress: ProgressEmitter,
    ) -> Self {
        Self {
            library,
            checkpoint_db,
            fingerprint_digest,
            batch_size: batch_size.clamp(1, MAX_ITEM_MUTATIONS),
            checkpoint_every,
            batches_applied: 0,
            items_applied: 0,
            wal_checkpoints: 0,
            peak_rss_kib: sample_rss_kib(),
            progress,
        }
    }

    fn record_rss(&mut self) {
        if let Some(rss) = sample_rss_kib() {
            self.peak_rss_kib = Some(self.peak_rss_kib.map_or(rss, |cur| cur.max(rss)));
        }
        if let Some(rss) = self.progress.peak_rss_kib() {
            self.peak_rss_kib = Some(self.peak_rss_kib.map_or(rss, |cur| cur.max(rss)));
        }
    }

    async fn apply_batch(
        &mut self,
        phase: &str,
        batch_keys: &[String],
        mutations: Vec<ItemMutation>,
    ) -> Result<trove_core::library::ItemMutationResult, BoxError> {
        let mutations_bytes = serde_json::to_vec(&mutations)?;
        let mut hasher = blake3::Hasher::new();
        hasher.update(self.fingerprint_digest.as_bytes());
        hasher.update(b"\0");
        hasher.update(phase.as_bytes());
        for key in batch_keys {
            hasher.update(b"\0");
            hasher.update(key.as_bytes());
        }
        hasher.update(b"\0");
        hasher.update(&mutations_bytes);
        let batch_items = batch_keys.len() as u64;
        let cmd_id = format!("native-import:{phase}:{}", hasher.finalize().to_hex());
        let receipt = self.library.apply(cmd_id, None, mutations).await?;
        if !receipt.receipt.durable || !receipt.receipt.applied {
            return Err(format!("batch apply for phase={phase} was not durably applied").into());
        }
        self.batches_applied += 1;
        self.items_applied = self.items_applied.saturating_add(batch_items);
        let cursor = format!("batch:{}", self.batches_applied);
        self.progress.emit_tick(
            phase,
            None,
            self.items_applied,
            self.batches_applied as u64,
            Some(&cursor),
        );
        if self.checkpoint_every > 0
            && self.batches_applied.is_multiple_of(self.checkpoint_every)
            && let Some(db) = &self.checkpoint_db
        {
            db.execute_raw(Statement::from_string(
                DbBackend::Sqlite,
                "PRAGMA wal_checkpoint(PASSIVE);",
            ))
            .await?;
            self.wal_checkpoints += 1;
            self.record_rss();
        }
        Ok(receipt)
    }

    async fn close(self) {
        if let Some(db) = self.checkpoint_db {
            let _ = db
                .execute_raw(Statement::from_string(
                    DbBackend::Sqlite,
                    "PRAGMA wal_checkpoint(PASSIVE);",
                ))
                .await;
            let _ = db.close().await;
        }
    }
}

fn estimated_mutation_bytes(mutation: &ItemMutation) -> usize {
    serde_json::to_vec(mutation).map_or(4096, |v| v.len() + 32)
}

async fn lookup_existing_by_ext(
    library: &Library,
    type_id: Option<&str>,
    ext_id: &ExternalId,
) -> Result<Option<String>, BoxError> {
    let page = library
        .catalog()
        .lookup(type_id.map(str::to_owned), ext_id.clone(), String::new(), 2)
        .await?;
    if page.entries.len() > 1 || page.has_more {
        return Err(format!(
            "ambiguous existing catalog lookup for type={type_id:?} external_id={ext_id:?}"
        )
        .into());
    }
    Ok(page.entries.into_iter().next().map(|entry| entry.item.id))
}

async fn find_existing_work_body(
    library: &Library,
    work_uuid: &str,
) -> Result<Option<(String, String)>, BoxError> {
    let page = library
        .query(
            ItemQuery {
                scope: ItemQueryScope::Children {
                    parent: work_uuid.to_owned(),
                    relation: HAS_BODY_RELATION.into(),
                },
                predicate: ItemFilter {
                    types: vec![WORK_BODY_TYPE.into()],
                    properties: Vec::new(),
                }
                .into(),
                order: Vec::new(),
            },
            String::new(),
            2,
        )
        .await?;
    if page.entries.len() > 1 || page.has_more {
        return Err(format!("ambiguous existing work_body for work {work_uuid}").into());
    }
    Ok(page.entries.into_iter().next().and_then(|entry| {
        let edge_id = entry.edge?.id;
        Some((entry.item.id, edge_id))
    }))
}

async fn find_existing_location_occupants(
    library: &Library,
    location_uuid: &str,
) -> Result<Vec<String>, BoxError> {
    let mut occupants = Vec::new();
    let mut after = String::new();
    loop {
        let page = library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::Parents {
                        child: location_uuid.to_owned(),
                        relation: LOCATED_AT_RELATION.into(),
                    },
                    predicate: ItemFilter {
                        types: vec![ARTIFACT_TYPE.into()],
                        properties: Vec::new(),
                    }
                    .into(),
                    order: Vec::new(),
                },
                after.clone(),
                128,
            )
            .await?;
        for entry in page.entries {
            if !occupants.contains(&entry.item.id) {
                occupants.push(entry.item.id);
            }
        }
        if !page.has_more {
            break;
        }
        after = page.through;
    }
    Ok(occupants)
}

fn build_author_mutation(
    temp_id: String,
    row: &AuthorRow,
    binding: &ProviderBinding,
    external_id: &ExternalId,
    merged_aliases: &[String],
) -> Result<ItemMutation, BoxError> {
    let source_key = external_id.key()?;
    let mut properties = ItemProperties::new();
    binding.apply_item_properties(&mut properties);
    properties.insert(SOURCE_KEY.into(), source_key.into());
    if !merged_aliases.is_empty() {
        properties.insert(
            ALIASES_PROPERTY.into(),
            serde_json::to_value(merged_aliases)?,
        );
    }
    if let Some(url) = row
        .source_url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        validate_public_url(url, "author source_url")?;
        properties.insert(SOURCE_URL.into(), url.into());
    }
    if let Some(ext) = parse_ext_map(row.ext_json.as_deref())? {
        properties.insert(EXT_PROPERTY.into(), Value::Object(ext));
    }
    let title = clamp_title(&row.title);
    validate_public_text(&title, "author title")?;
    validate_public_properties(&properties)?;
    let mutation = record_mutation(
        temp_id,
        Record {
            type_id: PUBLIC_IDENTITY_TYPE.into(),
            title,
            external_id: Some(external_id.clone()),
            properties,
        },
    )?;
    Ok(mutation)
}

fn build_collection_mutation(
    temp_id: String,
    row: &CollectionRow,
) -> Result<(ItemMutation, ProviderBinding, AccountScope, ExternalId), BoxError> {
    let (binding, scope, external_id) = canonicalize_entity_external_id(
        &row.source_provider,
        &row.external_ns,
        &row.external_val,
        row.account_scope.as_deref(),
    )?;
    let source_key = external_id.key()?;
    let mut properties = ItemProperties::new();
    binding.apply_item_properties(&mut properties);
    properties.insert(SOURCE_KEY.into(), source_key.into());
    if let Some(url) = row
        .source_url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        validate_public_url(url, "collection source_url")?;
        properties.insert(SOURCE_URL.into(), url.into());
    }
    if let Some(ext) = parse_ext_map(row.ext_json.as_deref())? {
        properties.insert(EXT_PROPERTY.into(), Value::Object(ext));
    }
    let title = clamp_title(&row.title);
    validate_public_text(&title, "collection title")?;
    validate_public_properties(&properties)?;
    let mutation = record_mutation(
        temp_id,
        Record {
            type_id: COLLECTION_TYPE.into(),
            title,
            external_id: Some(external_id.clone()),
            properties,
        },
    )?;
    Ok((mutation, binding, scope, external_id))
}

fn build_tag_mutation(
    temp_id: String,
    row: &TagRow,
) -> Result<(ItemMutation, ProviderBinding, AccountScope, ExternalId), BoxError> {
    let (binding, scope, external_id) = canonicalize_entity_external_id(
        &row.source_provider,
        &row.external_ns,
        &row.external_val,
        row.account_scope.as_deref(),
    )?;
    let source_key = external_id.key()?;
    let mut properties = ItemProperties::new();
    binding.apply_item_properties(&mut properties);
    properties.insert(SOURCE_KEY.into(), source_key.into());
    if let Some(translated) = row
        .translated_name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.contains('\0') && *s != row.title.trim())
    {
        validate_public_text(translated, "tag translated_name")?;
        properties.insert(ALIASES_PROPERTY.into(), serde_json::json!([translated]));
    }
    if let Some(ext) = parse_ext_map(row.ext_json.as_deref())? {
        properties.insert(EXT_PROPERTY.into(), Value::Object(ext));
    }
    let title = clamp_title(&row.title);
    validate_public_text(&title, "tag title")?;
    validate_public_properties(&properties)?;
    let mutation = record_mutation(
        temp_id,
        Record {
            type_id: TAG_TYPE.into(),
            title,
            external_id: Some(external_id.clone()),
            properties,
        },
    )?;
    Ok((mutation, binding, scope, external_id))
}

fn build_work_mutation(
    temp_id: String,
    row: &WorkRow,
    rating100: Option<i64>,
) -> Result<(ItemMutation, WorkMeta), BoxError> {
    let (binding, scope, external_id) = canonicalize_work_external_id(
        &row.source_provider,
        &row.external_ns,
        &row.external_val,
        row.account_scope.as_deref(),
    )?;
    let source_key = external_id.key()?;
    let mut times = Vec::new();
    if let Some(published) = build_published_time_fact(row, &source_key) {
        times.push(published);
    }
    let mut properties = fact_properties(&Facts {
        source: Some(SourceFacts {
            provider: Some(binding.slug.clone()),
            key: source_key,
        }),
        times,
        ..Facts::default()
    })?;
    binding.apply_item_properties(&mut properties);
    if let Some(summary) = row
        .summary
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        // Validate FULL summary text before truncating so credentials or signed URLs
        // past byte 2048 can never slip past truncation.
        validate_public_text(summary, "work summary")?;
        properties.insert(SUMMARY_PROPERTY.into(), truncate_summary(summary).into());
    }
    if let Some(url) = row
        .source_url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        validate_public_url(url, "work source_url")?;
        properties.insert(SOURCE_URL.into(), url.into());
    }
    if let Some(host) = derive_source_host(row.source_host.as_deref(), row.source_url.as_deref()) {
        validate_public_text(&host, "work source_host")?;
        properties.insert(SOURCE_HOST.into(), host.into());
    }
    if let Some(rating) = rating100 {
        properties.insert(RATING100.into(), rating.into());
    }
    if let Some(ext) = parse_ext_map(row.ext_json.as_deref())? {
        properties.insert(EXT_PROPERTY.into(), Value::Object(ext));
    }
    let title = clamp_title(&row.title);
    validate_public_text(&title, "work title")?;
    validate_public_properties(&properties)?;
    let mutation = record_mutation(
        temp_id,
        Record {
            type_id: WORK_TYPE.into(),
            title: title.clone(),
            external_id: Some(external_id.clone()),
            properties,
        },
    )?;
    Ok((
        mutation,
        WorkMeta {
            binding,
            scope,
            external_id,
            title,
        },
    ))
}

fn build_standalone_work_mutation(
    temp_id: String,
    row: &ArtifactRow,
    resolved: &ResolvedArtifact,
    work_ext: &ExternalId,
) -> Result<ItemMutation, BoxError> {
    let work_key = work_ext.key()?;
    let mut properties = fact_properties(&Facts {
        source: Some(SourceFacts {
            provider: Some(resolved.binding.slug.clone()),
            key: work_key,
        }),
        ..Facts::default()
    })?;
    resolved.binding.apply_item_properties(&mut properties);
    if let Some(url) = resolved
        .local_evidence
        .as_ref()
        .and_then(|e| e.source_url.as_deref())
        .or_else(|| {
            row.source_url
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
        })
    {
        validate_public_url(url, "standalone work source_url")?;
        properties.insert(SOURCE_URL.into(), url.into());
    }
    if let Some(host) = resolved
        .local_evidence
        .as_ref()
        .and_then(|e| e.origin_host.as_deref())
        .map(str::to_owned)
        .or_else(|| derive_source_host(row.source_host.as_deref(), row.source_url.as_deref()))
    {
        validate_public_text(&host, "standalone work source_host")?;
        properties.insert(SOURCE_HOST.into(), host.into());
    }
    if let Some(rating) = row.rating100 {
        properties.insert(RATING100.into(), rating.into());
    }
    let title = clamp_title(&row.title);
    validate_public_text(&title, "standalone work title")?;
    validate_public_properties(&properties)?;
    Ok(record_mutation(
        temp_id,
        Record {
            type_id: WORK_TYPE.into(),
            title,
            external_id: Some(work_ext.clone()),
            properties,
        },
    )?)
}

fn build_artifact_mutation(
    temp_id: String,
    row: &ArtifactRow,
    resolved: &ResolvedArtifact,
    primary_rel_path: Option<&str>,
) -> Result<ItemMutation, BoxError> {
    let source_key = resolved.member_ext.key()?;
    let first_ms = row.first_import_ms.or(row.latest_import_ms);
    let latest_ms = row.latest_import_ms.or(row.first_import_ms);
    let mut times = Vec::new();
    if let Some(first) = instant_or_day_fact(
        TimeField::FirstImport,
        first_ms,
        row.import_day.as_deref(),
        &source_key,
        "/artifacts/first_import_ms",
    ) {
        times.push(first);
    }
    if let Some(latest) = instant_or_day_fact(
        TimeField::LatestImport,
        latest_ms,
        row.import_day.as_deref(),
        &source_key,
        "/artifacts/latest_import_ms",
    ) {
        times.push(latest);
    }
    let original_name = row
        .original_name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .unwrap_or_else(|| clamp_title(&row.title));
    validate_public_text(&original_name, "artifact original_name")?;
    let mut properties = fact_properties(&Facts {
        source: Some(SourceFacts {
            provider: Some(resolved.binding.slug.clone()),
            key: source_key,
        }),
        times,
        media: Some(MediaFacts {
            kind: parse_media_kind(&row.media_kind),
            mime: row
                .media_mime
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned),
            role: resolved
                .companion_role
                .unwrap_or_else(|| parse_media_role(&row.media_role)),
            display_unit_ref: None,
            page_ordinal: row.page_ordinal,
        }),
        presentation: Some(PresentationFacts {
            original_name: Some(original_name),
            provider_work_id: resolved.provider_work_id.clone(),
            provider_file_id: Some(resolved.provider_file_id.clone()),
            source_relative_path: primary_rel_path.map(str::to_owned),
            collection: row
                .collection_name
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned),
            binding_key: Some(resolved.member_ext.value.clone()),
            ..PresentationFacts::default()
        }),
        ..Facts::default()
    })?;
    resolved.binding.apply_item_properties(&mut properties);
    if let Some(w) = row.width {
        properties.insert(WIDTH.into(), w.into());
    }
    if let Some(h) = row.height {
        properties.insert(HEIGHT.into(), h.into());
    }
    if let Some(d) = row.duration_ms {
        properties.insert(DURATION_MS.into(), d.into());
    }
    if let Some(url) = row
        .source_url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        validate_public_url(url, "artifact source_url")?;
        properties.insert(SOURCE_URL.into(), url.into());
    }
    if let Some(host) = derive_source_host(row.source_host.as_deref(), row.source_url.as_deref()) {
        validate_public_text(&host, "artifact source_host")?;
        properties.insert(SOURCE_HOST.into(), host.into());
    }
    if let Some(rating) = row.rating100 {
        properties.insert(RATING100.into(), rating.into());
    }
    let mut ext_map = parse_ext_map(row.ext_json.as_deref())?.unwrap_or_default();
    if let Some(evidence) = &resolved.local_evidence {
        if let Some(client) = &evidence.download_client {
            ext_map
                .entry("download_client".to_owned())
                .or_insert_with(|| Value::String(client.clone()));
        }
        if let Some(host) = &evidence.origin_host {
            ext_map
                .entry("origin_host".to_owned())
                .or_insert_with(|| Value::String(host.clone()));
        }
        if let Some(hash) = &evidence.content_hash {
            ext_map
                .entry("promotion_content_hash".to_owned())
                .or_insert_with(|| Value::String(hash.clone()));
        }
    }
    if !ext_map.is_empty() {
        validate_ext(&ext_map)?;
        properties.insert(EXT_PROPERTY.into(), Value::Object(ext_map));
    }
    let title = clamp_title(&row.title);
    validate_public_text(&title, "artifact title")?;
    validate_public_properties(&properties)?;
    Ok(record_mutation(
        temp_id,
        Record {
            type_id: ARTIFACT_TYPE.into(),
            title,
            external_id: Some(resolved.member_ext.clone()),
            properties,
        },
    )?)
}

fn build_has_artifact_properties(binding: &ProviderBinding) -> Result<ItemProperties, BoxError> {
    let mut props = ItemProperties::new();
    props.insert(SOURCE_PROPERTY.into(), binding.edge_source().into());
    props.insert(CONFIRMED_PROPERTY.into(), true.into());
    props.insert(SOURCE_PROVIDER.into(), binding.slug.clone().into());
    validate_edge_properties(WORK_ARTIFACT_RELATION, &props)?;
    Ok(props)
}

struct FileLinkContext<'a> {
    artifact: &'a ArtifactRow,
    resolved: &'a ResolvedArtifact,
    artifact_uuid: &'a str,
    work_uuid: &'a str,
    primary_rel_path: Option<&'a str>,
}

struct PreparedFileAndRep {
    create_file: ItemMutation,
    rep_name: String,
    rep_props: ItemProperties,
    file_external_id: ExternalId,
    blake3_hex: String,
    size: u64,
    variant_key: String,
}

fn prepare_file_and_representation(
    file_temp: String,
    file: &FileRow,
    ctx: &FileLinkContext<'_>,
) -> Result<PreparedFileAndRep, BoxError> {
    let artifact = ctx.artifact;
    let resolved = ctx.resolved;
    let size = u64::try_from(file.size_bytes)
        .map_err(|_| format!("negative size_bytes on file id={}", file.id))?;
    let blake3_hex = file.blake3_hex.trim().to_ascii_lowercase();
    if blake3_hex.len() != 64 || !blake3_hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(format!("invalid blake3_hex on file id={}: {blake3_hex}", file.id).into());
    }
    let variant_key = if file.variant_key.trim().is_empty() {
        facts::DEFAULT_VARIANT_KEY.to_owned()
    } else {
        file.variant_key.trim().to_owned()
    };
    let media_mime = file
        .media_mime
        .as_deref()
        .or(artifact.media_mime.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("application/octet-stream")
        .to_owned();
    let original_name = file
        .original_name
        .as_deref()
        .or(artifact.original_name.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(clamp_title)
        .unwrap_or_else(|| clamp_title(&artifact.title));
    validate_public_text(&original_name, "file title")?;

    // Claim File strictly by authoritative `(member_external_id, variant_key)`.
    let file_identity = FileIdentity::new(resolved.member_ext.clone(), variant_key.clone())?;
    let file_external_id = file_identity.external_id()?;
    let file_ext_key = file_external_id.key()?;

    let mut file_props = ItemProperties::new();
    file_props.insert(EXTERNAL_ID_PROPERTY.into(), file_ext_key.clone().into());
    resolved.binding.apply_item_properties(&mut file_props);
    file_props.insert(SOURCE_KEY.into(), file_ext_key.clone().into());
    file_props.insert(VARIANT_KEY.into(), variant_key.clone().into());
    if let Some(w) = file.width.or(artifact.width) {
        file_props.insert(WIDTH.into(), w.into());
    }
    if let Some(h) = file.height.or(artifact.height) {
        file_props.insert(HEIGHT.into(), h.into());
    }
    if let Some(d) = file.duration_ms.or(artifact.duration_ms) {
        file_props.insert(DURATION_MS.into(), d.into());
    }
    let mut ext_map = parse_ext_map(file.ext_json.as_deref())?.unwrap_or_default();
    if let Some(sha) = file
        .sha256_hex
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        ext_map
            .entry("sha256_hex".to_owned())
            .or_insert_with(|| Value::String(sha.to_ascii_lowercase()));
    }
    if let Some(raw_hashes) = file
        .source_hashes_json
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let parsed: Value = serde_json::from_str(raw_hashes)
            .map_err(|err| format!("invalid source_hashes_json on file id={}: {err}", file.id))?;
        ext_map.entry("source_hashes".to_owned()).or_insert(parsed);
    }
    if !ext_map.is_empty() {
        validate_ext(&ext_map)?;
        file_props.insert(EXT_PROPERTY.into(), Value::Object(ext_map));
    }
    validate_public_properties(&file_props)?;

    // Keep `trove:file` item type tag on File items; NEVER emit Work -> File relation edges.
    // Match `weft-ingest`'s platform `ItemFile.media_type` ("application/octet-stream") so
    // offline version-pinned Files stay byte-for-byte compatible with same-version re-downloads
    // when local Ready state is cleared (Trove semantic MIME lives in `MediaFacts.mime` on the
    // Artifact and `trove:represents` edge).
    let create_file = ItemMutation::Create {
        temp_id: file_temp,
        kind: ItemContentKind::File,
        types: vec![CATALOG_TYPE.into(), FILE_TYPE.into()],
        title: original_name.clone(),
        properties: file_props,
        file: Some(ItemFile {
            hash: blake3_hex.clone(),
            size,
            media_type: "application/octet-stream".into(),
        }),
    };

    let binding_ms = artifact.first_import_ms.or(artifact.latest_import_ms);
    let mut rep_times = Vec::new();
    if let Some(binding_imported) = instant_or_day_fact(
        TimeField::BindingImported,
        binding_ms,
        artifact.import_day.as_deref(),
        &file_ext_key,
        "/files/binding_imported",
    ) {
        rep_times.push(binding_imported);
    }
    let mut rep_props = fact_properties(&Facts {
        source: Some(SourceFacts {
            provider: Some(resolved.binding.slug.clone()),
            key: file_ext_key,
        }),
        times: rep_times,
        media: Some(MediaFacts {
            kind: parse_media_kind(&artifact.media_kind),
            mime: Some(media_mime),
            role: resolved
                .companion_role
                .unwrap_or_else(|| parse_media_role(&file.media_role)),
            display_unit_ref: Some(ctx.work_uuid.to_owned()),
            page_ordinal: artifact.page_ordinal,
        }),
        presentation: Some(PresentationFacts {
            original_name: Some(original_name.clone()),
            provider_work_id: resolved.provider_work_id.clone(),
            provider_file_id: Some(resolved.provider_file_id.clone()),
            source_relative_path: ctx.primary_rel_path.map(str::to_owned),
            collection: artifact
                .collection_name
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned),
            work_ref: Some(ctx.work_uuid.to_owned()),
            artifact_ref: Some(ctx.artifact_uuid.to_owned()),
            binding_key: Some(resolved.member_ext.value.clone()),
            ..PresentationFacts::default()
        }),
        ..Facts::default()
    })?;
    rep_props.insert(VARIANT_KEY.into(), variant_key.clone().into());
    rep_props.insert(IS_PREFERRED.into(), file.is_preferred.into());
    rep_props.insert(
        SOURCE_PROPERTY.into(),
        resolved.binding.edge_source().into(),
    );
    rep_props.insert(CONFIRMED_PROPERTY.into(), true.into());
    if let Some(w) = file.width {
        rep_props.insert(WIDTH.into(), w.into());
    }
    if let Some(h) = file.height {
        rep_props.insert(HEIGHT.into(), h.into());
    }
    if let Some(d) = file.duration_ms {
        rep_props.insert(DURATION_MS.into(), d.into());
    }
    validate_edge_properties(ARTIFACT_FILE_RELATION, &rep_props)?;

    Ok(PreparedFileAndRep {
        create_file,
        rep_name: original_name,
        rep_props,
        file_external_id,
        blake3_hex,
        size,
        variant_key,
    })
}

fn prepare_source_location(
    loc_temp: String,
    row: &SourceLocationRow,
    artifact_resolved: &ResolvedArtifact,
) -> Result<(ItemMutation, ItemProperties, ExternalId), BoxError> {
    let loc_binding = ProviderBinding::from_raw(&row.source_provider)?;
    let explicit_scope = AccountScope::from_optional(
        row.account_scope
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty()),
    )?;
    let (_, ns_scope) = identity::resolve_namespace_account_scope(
        &loc_binding.publication_provider,
        &row.external_ns,
    )?;
    let row_scope = merge_scopes(&explicit_scope, &ns_scope)?;
    if row_scope != artifact_resolved.scope {
        return Err(format!(
            "source_location id={} account scope {:?} conflicts with artifact id={} account scope {:?}",
            row.id, row_scope, row.artifact_id, artifact_resolved.scope
        )
        .into());
    }
    let effective_scope = artifact_resolved.scope.clone();
    let root_id = if row.root_id.trim().is_empty() {
        loc_binding.slug.as_str()
    } else {
        identity::validate_source_root_id(row.root_id.trim())?
    };
    let normalized = identity::normalize_source_rel_path(&row.rel_path)?;
    let loc_identity = SourceLocationIdentity::new(effective_scope, root_id, &normalized.rel_path)?;
    let external_id = loc_identity.external_id()?;
    let source_key = external_id.key()?;

    let mut properties = ItemProperties::new();
    properties.insert(SOURCE_PROVIDER.into(), loc_binding.slug.clone().into());
    properties.insert(SOURCE_KEY.into(), source_key.into());
    properties.insert(SOURCE_ROOT_ID.into(), root_id.into());
    properties.insert(SOURCE_PARENT_DIR.into(), normalized.parent_dir.into());
    properties.insert(SOURCE_REL_PATH.into(), normalized.rel_path.into());
    properties.insert(
        SOURCE_DIR_COMPONENTS.into(),
        serde_json::to_value(normalized.dir_components)?,
    );
    let title = clamp_title(&normalized.leaf);
    validate_public_text(&title, "source_location title")?;
    validate_public_properties(&properties)?;

    let create_loc = record_mutation(
        loc_temp,
        Record {
            type_id: SOURCE_LOCATION_TYPE.into(),
            title,
            external_id: Some(external_id.clone()),
            properties,
        },
    )?;

    let mut edge_props = ItemProperties::new();
    edge_props.insert(SOURCE_PROPERTY.into(), loc_binding.edge_source().into());
    edge_props.insert(CONFIRMED_PROPERTY.into(), true.into());
    edge_props.insert(SOURCE_PROVIDER.into(), loc_binding.slug.into());
    validate_edge_properties(LOCATED_AT_RELATION, &edge_props)?;

    Ok((create_loc, edge_props, external_id))
}

fn find_cas_source_file(roots: &[PathBuf], blake3_hex: &str) -> Option<PathBuf> {
    if !is_valid_cas_hash(blake3_hex) {
        return None;
    }
    let p1 = &blake3_hex[0..2];
    let p2 = &blake3_hex[2..4];
    for root in roots {
        let candidates = [
            root.join(p1).join(blake3_hex),
            root.join("objects").join(p1).join(p2).join(blake3_hex),
            root.join(p1).join(p2).join(blake3_hex),
            root.join(blake3_hex),
        ];
        for candidate in candidates {
            if candidate
                .symlink_metadata()
                .is_ok_and(|meta| meta.is_file())
            {
                return Some(candidate);
            }
        }
    }
    None
}

struct CasAdoptOptions<'a> {
    target_root: &'a Path,
    source_roots: &'a [PathBuf],
    register_ready: bool,
    jobs: Option<usize>,
}

async fn adopt_and_register_cas(
    owner: &Owner,
    space: &ItemSpaceKey,
    options: CasAdoptOptions<'_>,
    imported_files: &[(String, String, u64)],
    progress: &ProgressEmitter,
) -> Result<CasStats, BoxError> {
    let CasAdoptOptions {
        target_root: cas_target_root,
        source_roots: cas_source_roots,
        register_ready,
        jobs: cas_jobs,
    } = options;
    let mut stats = CasStats::default();
    let target_root = cas_target_root.to_path_buf();
    let store = tokio::task::spawn_blocking(move || FileStore::open(&target_root))
        .await
        .map_err(|err| format!("cas open join error: {err}"))??;

    // Deduplicate blobs by (hash, size) for physical adoption.
    let mut unique_blobs: BTreeMap<String, u64> = BTreeMap::new();
    for (_, hash, size) in imported_files {
        if let Some(&prev) = unique_blobs.get(hash)
            && prev != *size
        {
            return Err(
                format!("conflicting size_bytes for blake3={hash}: {prev} vs {size}").into(),
            );
        }
        unique_blobs.insert(hash.clone(), *size);
    }
    stats.unique_blobs = unique_blobs.len();
    progress.emit_transition("cas_adopt", None, 0, 0, Some("start"));

    let source_roots = cas_source_roots.to_vec();
    let store_for_adopt = store.clone();
    let progress_for_adopt = progress.clone();
    let blobs_vec: Vec<(String, u64)> = unique_blobs.into_iter().collect();
    let total_blobs = blobs_vec.len();
    let (linked, reused, copied, already_present, missing_source, ready_hashes) =
        tokio::task::spawn_blocking(move || -> Result<_, BoxError> {
            use std::sync::{
                Mutex,
                atomic::{AtomicBool, AtomicUsize, Ordering},
            };
            let cancel = CancellationToken::new();
            let next_idx = AtomicUsize::new(0);
            let done_cnt = AtomicUsize::new(0);
            let failed = AtomicBool::new(false);
            let linked = AtomicUsize::new(0);
            let reused = AtomicUsize::new(0);
            let copied = AtomicUsize::new(0);
            let already_present = AtomicUsize::new(0);
            let missing_source = AtomicUsize::new(0);
            let ready_hashes: Mutex<BTreeSet<String>> = Mutex::new(BTreeSet::new());
            let first_err: Mutex<Option<String>> = Mutex::new(None);
            let workers = cas_jobs
                .map(|n| n.clamp(1, 64))
                .unwrap_or_else(|| {
                    std::thread::available_parallelism()
                        .map(|n| n.get().clamp(1, 8))
                        .unwrap_or(4)
                });

            std::thread::scope(|scope| {
                for _ in 0..workers {
                    scope.spawn(|| {
                        let mut local_ready = Vec::new();
                        loop {
                            if failed.load(Ordering::Relaxed) {
                                break;
                            }
                            let idx = next_idx.fetch_add(1, Ordering::Relaxed);
                            let Some((hash, size)) = blobs_vec.get(idx) else {
                                break;
                            };
                            let size = *size;
                            match store_for_adopt.inspect_object(hash, Some(size), &cancel) {
                                Ok(manifest) if manifest.hash == *hash && manifest.size == size => {
                                    already_present.fetch_add(1, Ordering::Relaxed);
                                    local_ready.push(hash.clone());
                                }
                                Ok(manifest) => {
                                    failed.store(true, Ordering::Relaxed);
                                    let mut guard = first_err.lock().unwrap();
                                    if guard.is_none() {
                                        *guard = Some(format!(
                                            "existing CAS object manifest mismatch for {hash} ({size}B): got {} ({}B)",
                                            manifest.hash, manifest.size
                                        ));
                                    }
                                    break;
                                }
                                Err(FileError::Io(io_err))
                                    if io_err.kind() == std::io::ErrorKind::NotFound =>
                                {
                                    if let Some(src) = find_cas_source_file(&source_roots, hash) {
                                        let expected = Manifest {
                                            hash: hash.clone(),
                                            size,
                                        };
                                        match store_for_adopt.adopt_immutable_object(
                                            &src,
                                            &expected,
                                            &cancel,
                                        ) {
                                            Ok(Adoption::Linked) => {
                                                linked.fetch_add(1, Ordering::Relaxed);
                                                local_ready.push(hash.clone());
                                            }
                                            Ok(Adoption::Reused) => {
                                                reused.fetch_add(1, Ordering::Relaxed);
                                                local_ready.push(hash.clone());
                                            }
                                            Err(FileError::Io(io_err))
                                                if io_err.raw_os_error() == Some(18) =>
                                            {
                                                match store_for_adopt
                                                    .import_file_cancellable(&src, &cancel)
                                                {
                                                    Ok(manifest)
                                                        if manifest.hash == expected.hash
                                                            && manifest.size == expected.size =>
                                                    {
                                                        copied.fetch_add(1, Ordering::Relaxed);
                                                        local_ready.push(hash.clone());
                                                    }
                                                    Ok(manifest) => {
                                                        failed.store(true, Ordering::Relaxed);
                                                        let mut guard = first_err.lock().unwrap();
                                                        if guard.is_none() {
                                                            *guard = Some(format!(
                                                                "CAS import hash/size mismatch for {}: expected {} ({}B), got {} ({}B)",
                                                                src.display(),
                                                                expected.hash,
                                                                expected.size,
                                                                manifest.hash,
                                                                manifest.size
                                                            ));
                                                        }
                                                        break;
                                                    }
                                                    Err(err) => {
                                                        failed.store(true, Ordering::Relaxed);
                                                        let mut guard = first_err.lock().unwrap();
                                                        if guard.is_none() {
                                                            *guard = Some(err.to_string());
                                                        }
                                                        break;
                                                    }
                                                }
                                            }
                                            Err(err) => {
                                                failed.store(true, Ordering::Relaxed);
                                                let mut guard = first_err.lock().unwrap();
                                                if guard.is_none() {
                                                    *guard = Some(format!("adopt {hash}: {err}"));
                                                }
                                                break;
                                            }
                                        }
                                    } else {
                                        missing_source.fetch_add(1, Ordering::Relaxed);
                                    }
                                }
                                Err(err) => {
                                    failed.store(true, Ordering::Relaxed);
                                    let mut guard = first_err.lock().unwrap();
                                    if guard.is_none() {
                                        *guard = Some(format!(
                                            "existing CAS object integrity verification failed for {hash} ({size}B): {err}"
                                        ));
                                    }
                                    break;
                                }
                            }
                            let done = done_cnt.fetch_add(1, Ordering::Relaxed) + 1;
                            if done.is_multiple_of(512) || done == total_blobs {
                                let cursor = format!("{done}/{total_blobs}");
                                progress_for_adopt.emit_tick(
                                    "cas_adopt",
                                    None,
                                    done as u64,
                                    0,
                                    Some(&cursor),
                                );
                            }
                            if done.is_multiple_of(10_000) || done == total_blobs {
                                eprintln!(
                                    "[cas_adopt] {done}/{total_blobs} present={} linked={} reused={} copied={} missing={}",
                                    already_present.load(Ordering::Relaxed),
                                    linked.load(Ordering::Relaxed),
                                    reused.load(Ordering::Relaxed),
                                    copied.load(Ordering::Relaxed),
                                    missing_source.load(Ordering::Relaxed),
                                );
                            }
                        }
                        if !local_ready.is_empty() {
                            ready_hashes.lock().unwrap().extend(local_ready);
                        }
                    });
                }
            });
            if let Some(err) = first_err.into_inner().unwrap() {
                return Err(err.into());
            }
            Ok((
                linked.into_inner(),
                reused.into_inner(),
                copied.into_inner(),
                already_present.into_inner(),
                missing_source.into_inner(),
                ready_hashes.into_inner().unwrap(),
            ))
        })
        .await
        .map_err(|err| format!("cas adopt join error: {err}"))??;

    stats.linked = linked;
    stats.reused = reused;
    stats.copied_fallback = copied;
    stats.already_present = already_present;
    stats.missing_source = missing_source;

    if register_ready && !ready_hashes.is_empty() {
        let ready_items: Vec<(String, String, u64)> = imported_files
            .iter()
            .filter(|(_, hash, _)| ready_hashes.contains(hash))
            .cloned()
            .collect();
        progress.emit_transition("ready_register", None, 0, 0, Some("start"));
        for (chunk_idx, chunk) in ready_items.chunks(256).enumerate() {
            let store_clone = store.clone();
            let lease = tokio::task::spawn_blocking(move || store_clone.acquire_use())
                .await
                .map_err(|err| format!("cas lease join error: {err}"))??;
            let space_clone = space.clone();
            let batch: Vec<(String, LocalFileFact)> = chunk
                .iter()
                .map(|(item_id, hash, size)| {
                    (
                        item_id.clone(),
                        LocalFileFact {
                            hash: hash.clone(),
                            size: *size,
                            status: LocalFileStatus::Ready,
                            verified_bytes: *size,
                        },
                    )
                })
                .collect();
            let (changed_count, unchanged_count) = owner
                .storage_changed(move |storage| {
                    Box::pin(async move {
                        let _lease = lease;
                        let mut changed_n = 0usize;
                        let mut unchanged_n = 0usize;
                        for (item_id, fact) in &batch {
                            let (state, changed) = storage
                                .item_record_file_fact(&space_clone, item_id, fact, false)
                                .await
                                .map_err(|_| {
                                    weft_core::ConnectError::internal(
                                        "failed to record local Ready file fact",
                                    )
                                })?;
                            if state.is_none() {
                                return Err(weft_core::ConnectError::failed_precondition(
                                    "file revision mismatch while recording Ready status",
                                ));
                            }
                            if changed {
                                changed_n += 1;
                            } else {
                                unchanged_n += 1;
                            }
                        }
                        Ok(((changed_n, unchanged_n), changed_n > 0))
                    })
                })
                .await?;
            stats.ready_registered += changed_count;
            stats.ready_already_set += unchanged_count;
            let done_ready = (stats.ready_registered + stats.ready_already_set) as u64;
            let cursor = format!("chunk:{}", chunk_idx + 1);
            progress.emit_tick(
                "ready_register",
                None,
                done_ready,
                (chunk_idx + 1) as u64,
                Some(&cursor),
            );
        }
    }

    Ok(stats)
}

async fn write_work_body_text(
    client: &Client,
    space: &ItemSpaceKey,
    body_item_id: &str,
    text: &str,
) -> Result<(), BoxError> {
    validate_public_text(text, "work body")?;
    let key = ItemBodyKey {
        space: space.clone(),
        item_id: body_item_id.to_owned(),
    };
    let current = client.item_body_get(key.clone()).await?;
    if current.text.as_deref() == Some(text) {
        return Ok(());
    }
    let command_id = format!(
        "native-import:work-body:{}",
        blake3::hash(format!("{body_item_id}\0{text}").as_bytes()).to_hex()
    );
    client
        .item_body_edit(EditItemBody {
            key,
            command_id,
            expected_version: Some(current.state.applied_version),
            text: text.to_owned(),
        })
        .await?;
    Ok(())
}

fn default_state_db_path(bundle: &Path) -> PathBuf {
    let mut os = bundle.as_os_str().to_os_string();
    os.push(".import-state.sqlite");
    PathBuf::from(os)
}

fn now_epoch_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .ok()
        .and_then(|dur| i64::try_from(dur.as_millis()).ok())
        .unwrap_or(0)
}

async fn build_adopt_only_pin_scope_context(
    bundle: &Bundle,
    files: &[FileRow],
    state: &ImportState,
) -> Result<super::version_pins::ImportedScopeContext, BoxError> {
    let authors = bundle.authors().await?;
    let mut author_scopes: BTreeMap<i64, AccountScope> = BTreeMap::new();
    for author in &authors {
        let (_, scope, _) = canonicalize_author_external_id(
            &author.source_provider,
            &author.external_ns,
            &author.external_val,
            author.account_scope.as_deref(),
        )?;
        author_scopes.insert(author.id, scope);
    }

    let artifacts = bundle.artifacts().await?;
    let artifact_by_id: BTreeMap<i64, &ArtifactRow> =
        artifacts.iter().map(|row| (row.id, row)).collect();
    let mut resolved_artifact_scopes: BTreeMap<i64, (String, String, AccountScope)> =
        BTreeMap::new();
    for artifact in &artifacts {
        let binding = ProviderBinding::from_raw(&artifact.source_provider)?;
        let explicit_scope = AccountScope::from_optional(
            artifact
                .account_scope
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty()),
        )?;
        let (_, ns_scope) = identity::resolve_namespace_account_scope(
            &binding.publication_provider,
            &artifact.external_ns,
        )?;
        let effective_scope = merge_scopes(&explicit_scope, &ns_scope)?;
        resolved_artifact_scopes.insert(
            artifact.id,
            (binding.slug, binding.publication_provider, effective_scope),
        );
    }

    let edges = bundle.edges().await?;
    Ok(build_scope_context(
        files,
        &artifact_by_id,
        &resolved_artifact_scopes,
        &edges,
        &author_scopes,
        state,
    ))
}

fn canonical_cas_target_root(path: &Path) -> Result<String, BoxError> {
    let canonical = std::fs::canonicalize(path).map_err(|err| {
        format!(
            "failed to canonicalize --cas-target-root {}: {err}",
            path.display()
        )
    })?;
    Ok(canonical.to_string_lossy().into_owned())
}

pub async fn run(args: ImportArgs) -> Result<ImportReport, BoxError> {
    Box::pin(run_inner(args)).await
}

async fn run_inner(args: ImportArgs) -> Result<ImportReport, BoxError> {
    let mode_count =
        usize::from(args.views_only) + usize::from(args.graph_only) + usize::from(args.adopt_only);
    if mode_count > 1 {
        return Err(
            "flags --views-only, --graph-only, and --adopt-only are mutually exclusive".into(),
        );
    }
    if args.adopt_only && args.cas_target_root.is_none() {
        return Err("--adopt-only requires --cas-target-root".into());
    }
    let state_is_memory = args
        .state_db
        .as_deref()
        .is_some_and(|p| p.to_str() == Some(":memory:"));
    if args.graph_only && state_is_memory {
        return Err(
            "--graph-only requires a persistent --state-db (cannot use :memory:) so --adopt-only can resume"
                .into(),
        );
    }
    if args.adopt_only && state_is_memory {
        return Err(
            "--adopt-only requires a persistent --state-db with graph_committed=true".into(),
        );
    }

    let total_start = Instant::now();
    let open_start = Instant::now();

    // Validate output paths cannot collide with bundle, target SQLite, state DB, CAS roots, or each other.
    let outputs = collect_optional_outputs(&[
        ("--json-report", args.json_report.as_deref()),
        ("--progress-file", args.progress_file.as_deref()),
    ]);
    let effective_state_db = match args.state_db.as_deref() {
        Some(p) if p.to_str() == Some(":memory:") => None,
        Some(p) => Some(p.to_path_buf()),
        None => Some(default_state_db_path(&args.bundle)),
    };
    let protected_files = collect_optional_paths(&[
        ("--bundle", Some(args.bundle.as_path())),
        ("--target-sqlite", args.target.target_sqlite.as_deref()),
        ("--state-db", effective_state_db.as_deref()),
        ("--creator-aliases", args.creator_aliases.as_deref()),
    ]);
    let mut protected_dirs =
        collect_optional_paths(&[("--cas-target-root", args.cas_target_root.as_deref())]);
    for root in &args.cas_source_roots {
        protected_dirs.push(("--cas-source-root", root.as_path()));
    }
    validate_output_paths_disjoint(&outputs, &protected_files, &protected_dirs)?;

    // Validate creator aliases and open the sealed immutable bundle BEFORE touching target DB.
    let creator_aliases = CreatorAliasMap::load(args.creator_aliases.as_deref())?;
    let bundle = Bundle::open(&args.bundle).await?;
    let bundle_sha256 = bundle.sha256().to_owned();

    let progress = ProgressEmitter::new(
        args.progress_file.clone(),
        args.target.target_sqlite.clone(),
    );
    let _liveness = progress.start_liveness_heartbeat(
        std::time::Duration::from_millis(500),
        std::time::Duration::from_secs(2),
    );
    progress.emit_transition("open_and_schema", None, 0, 0, Some("migrating"));

    let (target_url, is_sqlite) = target_database_url(&args.target)?;
    Store::migrate(&target_url).await?;
    {
        use weft_storage::sea_orm::TransactionTrait;
        let store = Store::open_existing(&target_url).await?;
        let init_result: Result<(), BoxError> = async {
            let tx = store.connection().begin().await?;
            weft_ingest::JobStore::ensure_schema(&tx).await?;
            tx.commit().await?;
            let _mgmt = trove_management::ManagementStore::open(&store).await?;
            provision_search_index(&store).await?;
            Ok(())
        }
        .await;
        store.close().await?;
        init_result?;
    }

    let space_id = resolve_target_space(&target_url, args.space_id.as_deref()).await?;

    let owner = Owner::open_existing(&target_url).await?;
    let client = Client::direct(owner.clone());
    let library = Library::local(owner.clone(), &space_id);
    library.catalog().initialize().await?;

    let target_epoch = read_target_epoch(&target_url, &space_id).await?;
    let probe_existing = has_existing_catalog_items(&library).await?;

    let provider_specs = bundle.provider_specs().await?;
    let mut provider_map: BTreeMap<String, ProviderViewSpec> = BTreeMap::new();
    for spec in &provider_specs {
        if let Ok(slug) = identity::canonical_provider_slug(&spec.id) {
            provider_map.insert(slug, spec.clone());
        }
        provider_map.insert(spec.id.clone(), spec.clone());
    }

    let mut counts = TableCounts {
        provider_specs: provider_specs.len(),
        ..TableCounts::default()
    };
    let mut timings = PhaseTimingsMs {
        open_and_schema_ms: elapsed_ms(open_start),
        ..PhaseTimingsMs::default()
    };

    if args.views_only {
        progress.emit_transition("views", None, 0, 0, Some("views_only"));
        let views_start = Instant::now();
        let views_state_path = args
            .state_db
            .as_deref()
            .filter(|path| path.to_str() != Some(":memory:"));
        let views = if let Some(path) = views_state_path {
            let mut owned_view_ids = if path.is_file() {
                ImportState::load_view_item_ids_for_space(path, &target_epoch, &space_id).await?
            } else {
                BTreeMap::new()
            };
            let saved = save_daily_views_with_owned_ids(
                &library,
                &provider_specs,
                Some(&mut owned_view_ids),
            )
            .await?;
            if path.is_file() {
                ImportState::save_view_item_ids_for_space(
                    path,
                    &target_epoch,
                    &space_id,
                    &owned_view_ids,
                )
                .await?;
            }
            saved
        } else {
            save_daily_views(&library, &provider_specs).await?
        };
        timings.views_ms = elapsed_ms(views_start);
        timings.total_ms = elapsed_ms(total_start);
        bundle.close().await?;
        owner.close().await?;
        progress.emit_transition("done", None, views.len() as u64, 0, Some("views_only"));
        let report = ImportReport {
            space_id,
            profile_name: args.profile_name,
            views_only: true,
            graph_only: false,
            adopt_only: false,
            graph_committed: false,
            graph_committed_at_ms: None,
            cas_backfill_verified: false,
            cas_backfill_verified_at_ms: None,
            cas_backfill_target_root: None,
            batches_applied: 0,
            wal_checkpoints: 0,
            counts,
            unmapped_creators: Vec::new(),
            unclassified_relations: Vec::new(),
            cas: CasStats::default(),
            version_pin_input: 0,
            version_pin_pinned: 0,
            version_pin_mappable: 0,
            version_pin_ready: 0,
            version_pin_inserted: 0,
            version_pin_already_present: 0,
            version_pin_conflicts: 0,
            views,
            timings,
            peak_rss_kib: progress.peak_rss_kib().or_else(sample_rss_kib),
        };
        write_report_if_requested(args.json_report.as_deref(), &report)?;
        return Ok(report);
    }

    let fingerprint = ResumeFingerprint {
        bundle_sha256,
        transform_version: creator_aliases.transform_version_tag(),
        target_epoch,
        space_id: space_id.clone(),
    };
    let state_path = args
        .state_db
        .clone()
        .unwrap_or_else(|| default_state_db_path(&args.bundle));
    let mut state = ImportState::open(Some(&state_path), &fingerprint).await?;

    if args.adopt_only {
        if !state.is_graph_committed() {
            let _ = state.close().await;
            let _ = bundle.close().await;
            let _ = owner.close().await;
            return Err(
                "--adopt-only requires a committed graph in --state-db (graph_committed=true); run graph import first"
                    .into(),
            );
        }
        let cas_target = args
            .cas_target_root
            .as_deref()
            .ok_or("--adopt-only requires --cas-target-root")?;
        let files = bundle.files().await?;
        let mut imported_file_blobs: Vec<(String, String, u64)> = Vec::with_capacity(files.len());
        for row in &files {
            let file_uuid = state.get_item("files", row.id).ok_or_else(|| {
                format!(
                    "--adopt-only missing committed file UUID in state db for file id={}",
                    row.id
                )
            })?;
            let size = u64::try_from(row.size_bytes)
                .map_err(|_| format!("negative size_bytes on file id={}", row.id))?;
            let blake3_hex = row.blake3_hex.trim().to_ascii_lowercase();
            if !is_valid_cas_hash(&blake3_hex) {
                return Err(
                    format!("invalid blake3_hex on file id={}: {blake3_hex}", row.id).into(),
                );
            }
            imported_file_blobs.push((file_uuid.to_owned(), blake3_hex, size));
        }

        let ledger_rows = bundle.ingest_ledger().await?;
        counts.ingest_ledger_rows = ledger_rows.len();
        let pin_scope_ctx = if ledger_rows.is_empty() {
            None
        } else {
            Some(Box::pin(build_adopt_only_pin_scope_context(&bundle, &files, &state)).await?)
        };

        let target_space = library.space();
        // Invalidate any prior CAS backfill verification BEFORE starting a scan so
        // an interrupted, failed, or different-target backfill can never leave a
        // stale `cas_backfill_verified=true` marker behind.
        if let Err(err) = state.clear_cas_backfill_verified().await {
            let _ = state.close().await;
            let _ = bundle.close().await;
            let _ = owner.close().await;
            return Err(err);
        }

        let cas_start = Instant::now();
        let cas = match Box::pin(adopt_and_register_cas(
            &owner,
            &target_space,
            CasAdoptOptions {
                target_root: cas_target,
                source_roots: &args.cas_source_roots,
                register_ready: args.register_ready,
                jobs: args.cas_jobs,
            },
            &imported_file_blobs,
            &progress,
        ))
        .await
        {
            Ok(cas) => cas,
            Err(err) => {
                let _ = state.close().await;
                let _ = bundle.close().await;
                let _ = owner.close().await;
                return Err(err);
            }
        };
        timings.cas_and_ready_ms = elapsed_ms(cas_start);

        if cas.missing_source == 0 {
            let canonical_target = match canonical_cas_target_root(cas_target) {
                Ok(path) => path,
                Err(err) => {
                    let _ = state.close().await;
                    let _ = bundle.close().await;
                    let _ = owner.close().await;
                    return Err(err);
                }
            };
            if let Err(err) = state
                .mark_cas_backfill_verified(now_epoch_ms(), &canonical_target)
                .await
            {
                let _ = state.close().await;
                let _ = bundle.close().await;
                let _ = owner.close().await;
                return Err(err);
            }
            progress.emit_transition(
                "cas_backfill_verified",
                None,
                cas.unique_blobs as u64,
                0,
                Some("verified"),
            );
        }
        let phase_state = state.phase_state().clone();

        state.close().await?;
        bundle.close().await?;
        owner.close().await?;

        let pins_start = Instant::now();
        let version_pins = if let Some(scope_ctx) = pin_scope_ctx.as_ref() {
            Box::pin(register_offline_version_pins(
                &target_url,
                &target_space,
                Some(cas_target),
                &ledger_rows,
                scope_ctx,
                &progress,
            ))
            .await?
        } else {
            super::version_pins::VersionPinStats::default()
        };
        timings.version_pins_ms = elapsed_ms(pins_start);

        let peak_rss_kib = progress.peak_rss_kib().or_else(sample_rss_kib);
        drop(_liveness);
        progress.emit_transition("done", None, cas.unique_blobs as u64, 0, Some("adopt_only"));

        timings.total_ms = elapsed_ms(total_start);
        let report = ImportReport {
            space_id,
            profile_name: args.profile_name,
            views_only: false,
            graph_only: false,
            adopt_only: true,
            graph_committed: phase_state.graph_committed,
            graph_committed_at_ms: phase_state.graph_committed_at_ms,
            cas_backfill_verified: phase_state.cas_backfill_verified,
            cas_backfill_verified_at_ms: phase_state.cas_backfill_verified_at_ms,
            cas_backfill_target_root: phase_state.cas_backfill_target_root,
            batches_applied: 0,
            wal_checkpoints: 0,
            counts,
            unmapped_creators: Vec::new(),
            unclassified_relations: Vec::new(),
            cas,
            version_pin_input: version_pins.input,
            version_pin_pinned: version_pins.pinned,
            version_pin_mappable: version_pins.mappable,
            version_pin_ready: version_pins.ready,
            version_pin_inserted: version_pins.inserted,
            version_pin_already_present: version_pins.already_present,
            version_pin_conflicts: version_pins.conflicts,
            views: Vec::new(),
            timings,
            peak_rss_kib,
        };
        write_report_if_requested(args.json_report.as_deref(), &report)?;
        return Ok(report);
    }

    let checkpoint_db = if is_sqlite && args.checkpoint_every > 0 {
        let db = Database::connect(&target_url).await?;
        let _ = db
            .execute_raw(Statement::from_string(
                DbBackend::Sqlite,
                "PRAGMA busy_timeout = 5000;",
            ))
            .await;
        Some(db)
    } else {
        None
    };

    let mut apply = ApplyController::new(
        &library,
        checkpoint_db,
        fingerprint.digest_hex(),
        args.batch_size,
        args.checkpoint_every,
        progress.clone(),
    );
    let max_cmd_bytes = MAX_ITEM_COMMAND_BYTES * 3 / 4;
    let mut edge_cache = ExistingEdgeCache::new();

    // 1. authors (ORDER BY source_provider, external_val, id)
    progress.emit_transition(
        "authors",
        None,
        apply.items_applied,
        apply.batches_applied as u64,
        None,
    );
    let phase_start = Instant::now();
    let authors = bundle.authors().await?;
    let mut author_bindings: BTreeMap<i64, ProviderBinding> = BTreeMap::new();
    let mut author_scopes: BTreeMap<i64, AccountScope> = BTreeMap::new();
    let unmapped_creators = Box::pin(import_authors(
        &authors,
        &creator_aliases,
        args.require_canonical_creators,
        &mut author_bindings,
        &mut author_scopes,
        &mut state,
        &mut apply,
        &mut counts,
        probe_existing,
        max_cmd_bytes,
    ))
    .await?;
    timings.authors_ms = elapsed_ms(phase_start);

    // 2. collections (ORDER BY source_provider, external_val, id)
    progress.emit_transition(
        "collections",
        None,
        apply.items_applied,
        apply.batches_applied as u64,
        None,
    );
    let phase_start = Instant::now();
    let collections = bundle.collections().await?;
    let mut collection_bindings: BTreeMap<i64, ProviderBinding> = BTreeMap::new();
    let mut collection_scopes: BTreeMap<i64, AccountScope> = BTreeMap::new();
    Box::pin(import_collections(
        &collections,
        &mut collection_bindings,
        &mut collection_scopes,
        &mut state,
        &mut apply,
        &mut counts,
        probe_existing,
        max_cmd_bytes,
    ))
    .await?;
    timings.collections_ms = elapsed_ms(phase_start);

    // 3. tags (ORDER BY source_provider, external_val, id)
    progress.emit_transition(
        "tags",
        None,
        apply.items_applied,
        apply.batches_applied as u64,
        None,
    );
    let phase_start = Instant::now();
    let tags = bundle.tags().await?;
    let mut tag_bindings: BTreeMap<i64, ProviderBinding> = BTreeMap::new();
    let mut tag_scopes: BTreeMap<i64, AccountScope> = BTreeMap::new();
    Box::pin(import_tags(
        &tags,
        &mut tag_bindings,
        &mut tag_scopes,
        &mut state,
        &mut apply,
        &mut counts,
        probe_existing,
        max_cmd_bytes,
    ))
    .await?;
    timings.tags_ms = elapsed_ms(phase_start);

    // 4. works (ORDER BY source_provider, COALESCE(primary_author_key, ''), external_val, id)
    progress.emit_transition(
        "works",
        None,
        apply.items_applied,
        apply.batches_applied as u64,
        None,
    );
    let phase_start = Instant::now();
    let works = bundle.works().await?;
    let work_ratings = bundle.work_max_ratings().await?;
    let mut work_meta: BTreeMap<i64, WorkMeta> = BTreeMap::new();
    Box::pin(import_works(
        &works,
        &work_ratings,
        &mut work_meta,
        &mut state,
        &mut apply,
        &mut counts,
        probe_existing,
        max_cmd_bytes,
    ))
    .await?;
    timings.works_ms = elapsed_ms(phase_start);

    // 5. work_bodies (ORDER BY work_id) + trove:has_body + EditItemBody
    progress.emit_transition(
        "work_bodies",
        None,
        apply.items_applied,
        apply.batches_applied as u64,
        None,
    );
    let phase_start = Instant::now();
    let work_bodies = bundle.work_bodies().await?;
    Box::pin(import_work_bodies(
        &work_bodies,
        &work_meta,
        &client,
        &mut edge_cache,
        &mut state,
        &mut apply,
        &mut counts,
        probe_existing,
        max_cmd_bytes,
    ))
    .await?;
    timings.work_bodies_ms = elapsed_ms(phase_start);

    // Pre-read files so primary blob hashes are available as non-secret LocalPromotionEvidence
    // and as proxy-bridge evidence during `related_to` classification.
    let files = bundle.files().await?;
    let mut primary_file_hashes: BTreeMap<i64, String> = BTreeMap::new();
    for file in &files {
        let hash = file.blake3_hex.trim().to_ascii_lowercase();
        if is_valid_cas_hash(&hash) {
            if file.is_preferred {
                primary_file_hashes.insert(file.artifact_id, hash);
            } else {
                primary_file_hashes.entry(file.artifact_id).or_insert(hash);
            }
        }
    }

    // 6. artifacts (ORDER BY source_provider, COALESCE(import_day, ''), external_val, id) + trove:has_artifact
    progress.emit_transition(
        "artifacts",
        None,
        apply.items_applied,
        apply.batches_applied as u64,
        None,
    );
    let phase_start = Instant::now();
    let artifacts = bundle.artifacts().await?;
    let primary_locations = bundle.primary_location_by_artifact().await?;
    let mut normalized_primary_locations = BTreeMap::new();
    for (aid, raw_rel) in &primary_locations {
        if let Ok(normalized) = identity::normalize_source_rel_path(raw_rel) {
            normalized_primary_locations.insert(*aid, normalized.rel_path);
        }
    }
    let mut resolved_artifacts: BTreeMap<i64, ResolvedArtifact> = BTreeMap::new();
    Box::pin(import_artifacts(
        &artifacts,
        &work_meta,
        &primary_file_hashes,
        &normalized_primary_locations,
        &mut resolved_artifacts,
        &mut edge_cache,
        &mut state,
        &mut apply,
        &mut counts,
        probe_existing,
        max_cmd_bytes,
    ))
    .await?;
    timings.artifacts_ms = elapsed_ms(phase_start);

    // 7. files (ORDER BY artifact_id, variant_key, id) — 1-to-1 trove:file + trove:representation
    progress.emit_transition(
        "files",
        None,
        apply.items_applied,
        apply.batches_applied as u64,
        None,
    );
    let phase_start = Instant::now();
    let artifact_by_id: BTreeMap<i64, &ArtifactRow> =
        artifacts.iter().map(|row| (row.id, row)).collect();
    let imported_file_blobs = Box::pin(import_files(
        &files,
        &artifact_by_id,
        &resolved_artifacts,
        &normalized_primary_locations,
        &mut edge_cache,
        &mut state,
        &mut apply,
        &mut counts,
        probe_existing,
        max_cmd_bytes,
    ))
    .await?;
    timings.files_ms = elapsed_ms(phase_start);

    // 8. source_locations (ORDER BY source_provider, root_id, parent_dir, rel_path, id) + trove:located_at
    progress.emit_transition(
        "source_locations",
        None,
        apply.items_applied,
        apply.batches_applied as u64,
        None,
    );
    let phase_start = Instant::now();
    let locations = bundle.source_locations().await?;
    Box::pin(import_source_locations(
        &locations,
        &resolved_artifacts,
        &mut edge_cache,
        &mut state,
        &mut apply,
        &mut counts,
        probe_existing,
        max_cmd_bytes,
    ))
    .await?;
    timings.source_locations_ms = elapsed_ms(phase_start);

    // 9. edges (ORDER BY from_table, from_id, relation, to_table, to_id, id)
    progress.emit_transition(
        "edges",
        None,
        apply.items_applied,
        apply.batches_applied as u64,
        None,
    );
    let phase_start = Instant::now();
    let edges = bundle.edges().await?;
    let edge_ctx = EdgeImportContext {
        work_meta: &work_meta,
        artifact_by_id: &artifact_by_id,
        resolved_artifacts: &resolved_artifacts,
        primary_file_hashes: &primary_file_hashes,
        author_bindings: &author_bindings,
        author_scopes: &author_scopes,
        collection_bindings: &collection_bindings,
        collection_scopes: &collection_scopes,
        tag_bindings: &tag_bindings,
        tag_scopes: &tag_scopes,
        provider_map: &provider_map,
    };
    let unclassified_relations = Box::pin(import_edges(
        &edges,
        &edge_ctx,
        &mut edge_cache,
        &mut state,
        &mut apply,
        &mut counts,
        probe_existing,
        max_cmd_bytes,
    ))
    .await?;
    timings.edges_ms = elapsed_ms(phase_start);

    // Read ingest_ledger rows before closing bundle; verified registration runs
    // after CAS Ready facts commit and Owner closes cleanly.
    let ledger_rows = bundle.ingest_ledger().await?;
    counts.ingest_ledger_rows = ledger_rows.len();

    // Daily views.
    let views_start = Instant::now();
    let views = if args.save_views {
        progress.emit_transition(
            "views",
            None,
            apply.items_applied,
            apply.batches_applied as u64,
            Some("saving_daily_views"),
        );
        let mut owned_view_ids = state.view_item_ids().clone();
        let saved = Box::pin(save_daily_views_with_owned_ids(
            &library,
            &provider_specs,
            Some(&mut owned_view_ids),
        ))
        .await?;
        state.record_view_item_ids(&owned_view_ids).await?;
        saved
    } else {
        Vec::new()
    };
    timings.views_ms = elapsed_ms(views_start);

    // Search index rebuild so `trove_search` reflects all imported works/bodies/locations immediately.
    let search_start = Instant::now();
    if !args.skip_search_rebuild {
        progress.emit_transition(
            "search_rebuild",
            None,
            apply.items_applied,
            apply.batches_applied as u64,
            Some("rebuilding"),
        );
        Box::pin(library.catalog().rebuild_search()).await?;
    }
    timings.search_rebuild_ms = elapsed_ms(search_start);

    // Persist the durable graph-committed marker BEFORE optional multi-TB CAS
    // adoption so downstream metadata sync can start immediately and an
    // interrupted CAS backfill can resume directly via `--adopt-only`.
    state.mark_graph_committed(now_epoch_ms()).await?;
    progress.emit_transition(
        "graph_committed",
        None,
        apply.items_applied,
        apply.batches_applied as u64,
        Some("committed"),
    );

    // CAS adoption and Ready registration (skipped under `--graph-only`).
    let cas_start = Instant::now();
    let target_space = library.space();
    let cas = if !args.graph_only
        && let Some(cas_target) = args.cas_target_root.as_deref()
    {
        // Invalidate any prior CAS backfill verification BEFORE starting a scan so
        // an interrupted, failed, or different-target backfill never leaves a
        // stale `cas_backfill_verified=true` marker behind.
        if let Err(err) = state.clear_cas_backfill_verified().await {
            apply.close().await;
            let _ = state.close().await;
            let _ = bundle.close().await;
            let _ = owner.close().await;
            return Err(err);
        }

        let cas = match Box::pin(adopt_and_register_cas(
            &owner,
            &target_space,
            CasAdoptOptions {
                target_root: cas_target,
                source_roots: &args.cas_source_roots,
                register_ready: args.register_ready,
                jobs: args.cas_jobs,
            },
            &imported_file_blobs,
            &progress,
        ))
        .await
        {
            Ok(cas) => cas,
            Err(err) => {
                apply.close().await;
                let _ = state.close().await;
                let _ = bundle.close().await;
                let _ = owner.close().await;
                return Err(err);
            }
        };
        if cas.missing_source == 0 {
            let canonical_target = match canonical_cas_target_root(cas_target) {
                Ok(path) => path,
                Err(err) => {
                    apply.close().await;
                    let _ = state.close().await;
                    let _ = bundle.close().await;
                    let _ = owner.close().await;
                    return Err(err);
                }
            };
            if let Err(err) = state
                .mark_cas_backfill_verified(now_epoch_ms(), &canonical_target)
                .await
            {
                apply.close().await;
                let _ = state.close().await;
                let _ = bundle.close().await;
                let _ = owner.close().await;
                return Err(err);
            }
            progress.emit_transition(
                "cas_backfill_verified",
                None,
                cas.unique_blobs as u64,
                0,
                Some("verified"),
            );
        }
        cas
    } else {
        CasStats::default()
    };
    timings.cas_and_ready_ms = elapsed_ms(cas_start);

    let phase_state = state.phase_state().clone();

    let pin_scope_ctx = if args.graph_only || ledger_rows.is_empty() {
        None
    } else {
        let resolved_artifact_scopes: BTreeMap<i64, (String, String, AccountScope)> =
            resolved_artifacts
                .iter()
                .map(|(&aid, resolved)| {
                    (
                        aid,
                        (
                            resolved.binding.slug.clone(),
                            resolved.binding.publication_provider.clone(),
                            resolved.scope.clone(),
                        ),
                    )
                })
                .collect();
        Some(build_scope_context(
            &files,
            &artifact_by_id,
            &resolved_artifact_scopes,
            &edges,
            &author_scopes,
            &state,
        ))
    };

    apply.record_rss();
    let batches_applied = apply.batches_applied;
    let items_applied = apply.items_applied;
    let wal_checkpoints = apply.wal_checkpoints;
    let apply_peak_rss = apply.peak_rss_kib;
    apply.close().await;

    state.close().await?;
    bundle.close().await?;
    owner.close().await?;

    // Verified offline version-pin ledger registration into `weft-ingest`.
    let pins_start = Instant::now();
    let version_pins = if let Some(scope_ctx) = pin_scope_ctx.as_ref() {
        Box::pin(register_offline_version_pins(
            &target_url,
            &target_space,
            args.cas_target_root.as_deref(),
            &ledger_rows,
            scope_ctx,
            &progress,
        ))
        .await?
    } else {
        super::version_pins::VersionPinStats::default()
    };
    timings.version_pins_ms = elapsed_ms(pins_start);

    let peak_rss_kib = match (apply_peak_rss, progress.peak_rss_kib()) {
        (Some(a), Some(b)) => Some(a.max(b)),
        (a, b) => a.or(b),
    };

    drop(_liveness);
    progress.emit_transition(
        "done",
        None,
        items_applied,
        batches_applied as u64,
        Some(if args.graph_only {
            "graph_only"
        } else {
            "complete"
        }),
    );

    timings.total_ms = elapsed_ms(total_start);
    let report = ImportReport {
        space_id,
        profile_name: args.profile_name,
        views_only: false,
        graph_only: args.graph_only,
        adopt_only: false,
        graph_committed: phase_state.graph_committed,
        graph_committed_at_ms: phase_state.graph_committed_at_ms,
        cas_backfill_verified: phase_state.cas_backfill_verified,
        cas_backfill_verified_at_ms: phase_state.cas_backfill_verified_at_ms,
        cas_backfill_target_root: phase_state.cas_backfill_target_root,
        batches_applied,
        wal_checkpoints,
        counts,
        unmapped_creators,
        unclassified_relations,
        cas,
        version_pin_input: version_pins.input,
        version_pin_pinned: version_pins.pinned,
        version_pin_mappable: version_pins.mappable,
        version_pin_ready: version_pins.ready,
        version_pin_inserted: version_pins.inserted,
        version_pin_already_present: version_pins.already_present,
        version_pin_conflicts: version_pins.conflicts,
        views,
        timings,
        peak_rss_kib,
    };
    write_report_if_requested(args.json_report.as_deref(), &report)?;
    Ok(report)
}

struct ResolvedAuthorRow<'a> {
    row: &'a AuthorRow,
    binding: ProviderBinding,
    scope: AccountScope,
    external_id: ExternalId,
    ext_key: String,
    row_aliases: Vec<String>,
}

fn resolve_author_canonical_val(
    row: &AuthorRow,
    binding: &ProviderBinding,
    creator_aliases: &CreatorAliasMap,
) -> Result<(String, Option<String>, bool, Option<UnmappedCreator>), BoxError> {
    let raw_val = row.external_val.trim();
    let bundle_canonical = row
        .canonical_external_val
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    let map_canonical = creator_aliases.resolve(&binding.slug, raw_val);
    if let (Some(a), Some(b)) = (bundle_canonical, map_canonical)
        && a != b
    {
        return Err(format!(
            "author id={}: canonical_external_val '{a}' conflicts with --creator-aliases mapping '{b}' for '{raw_val}'",
            row.id
        )
        .into());
    }
    if let Some(canonical) = bundle_canonical.or(map_canonical) {
        validate_public_text(canonical, "canonical creator external_val")?;
        if extract_username_handle(canonical).is_some() {
            return Err(format!(
                "author id={}: canonical creator ID '{canonical}' must not be a username placeholder",
                row.id
            )
            .into());
        }
        let preserved_handle = extract_username_handle(raw_val).map(str::to_owned);
        let rewritten = canonical != raw_val;
        return Ok((canonical.to_owned(), preserved_handle, rewritten, None));
    }
    if let Some(handle) = extract_username_handle(raw_val) {
        return Ok((
            row.external_val.clone(),
            None,
            false,
            Some(UnmappedCreator {
                author_row_id: row.id,
                source_provider: binding.slug.clone(),
                external_val: row.external_val.clone(),
                handle: handle.to_owned(),
            }),
        ));
    }
    Ok((row.external_val.clone(), None, false, None))
}

#[allow(clippy::too_many_arguments)]
async fn flush_simple_entity_batch(
    table: &'static str,
    phase: &'static str,
    mutations: &mut Vec<ItemMutation>,
    pending: &mut Vec<(i64, String, String, bool)>,
    keys: &mut Vec<String>,
    est_bytes: &mut usize,
    claimed_by_ext: &mut BTreeMap<String, String>,
    in_batch_by_ext: &mut BTreeMap<String, String>,
    state: &mut ImportState,
    apply: &mut ApplyController<'_>,
    created_counter: &mut usize,
    skipped_counter: &mut usize,
) -> Result<(), BoxError> {
    let batch = std::mem::take(mutations);
    let receipt = apply.apply_batch(phase, keys, batch).await?;
    let mut mapped = Vec::with_capacity(pending.len());
    for (id, temp, ext_key, is_new) in pending.drain(..) {
        let uuid = receipt.created_items[&temp].clone();
        claimed_by_ext.insert(ext_key, uuid.clone());
        if is_new {
            *created_counter += 1;
        } else {
            *skipped_counter += 1;
        }
        mapped.push((table.to_owned(), id, uuid));
    }
    in_batch_by_ext.clear();
    state.record_items(&mapped).await?;
    keys.clear();
    *est_bytes = 0;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn import_authors(
    authors: &[AuthorRow],
    creator_aliases: &CreatorAliasMap,
    require_canonical_creators: bool,
    author_bindings: &mut BTreeMap<i64, ProviderBinding>,
    author_scopes: &mut BTreeMap<i64, AccountScope>,
    state: &mut ImportState,
    apply: &mut ApplyController<'_>,
    counts: &mut TableCounts,
    probe_existing: bool,
    max_cmd_bytes: usize,
) -> Result<Vec<UnmappedCreator>, BoxError> {
    let mut resolved_rows = Vec::with_capacity(authors.len());
    let mut unmapped_creators = Vec::new();
    let mut merged_aliases_by_ext: BTreeMap<String, Vec<String>> = BTreeMap::new();

    for row in authors {
        let binding = ProviderBinding::from_raw(&row.source_provider)?;
        let (effective_val, preserved_handle, rewritten, unmapped) =
            resolve_author_canonical_val(row, &binding, creator_aliases)?;
        if rewritten {
            counts.canonicalized_creators += 1;
        }
        if let Some(entry) = unmapped {
            counts.unmapped_username_creators += 1;
            unmapped_creators.push(entry);
        }
        let (binding, scope, external_id) = canonicalize_author_external_id(
            &row.source_provider,
            &row.external_ns,
            &effective_val,
            row.account_scope.as_deref(),
        )?;
        let ext_key = external_id.key()?;
        let mut row_aliases = parse_aliases(row.aliases_json.as_deref())?;
        if let Some(handle) = preserved_handle {
            validate_public_text(&handle, "author alias handle")?;
            if !row_aliases.iter().any(|a| a == &handle) {
                row_aliases.push(handle);
            }
        }
        let merged = merged_aliases_by_ext.entry(ext_key.clone()).or_default();
        for alias in &row_aliases {
            if !merged.iter().any(|a| a == alias) {
                merged.push(alias.clone());
            }
        }
        author_bindings.insert(row.id, binding.clone());
        author_scopes.insert(row.id, scope.clone());
        resolved_rows.push(ResolvedAuthorRow {
            row,
            binding,
            scope,
            external_id,
            ext_key,
            row_aliases,
        });
    }

    if require_canonical_creators && !unmapped_creators.is_empty() {
        let first = &unmapped_creators[0];
        return Err(format!(
            "--require-canonical-creators rejected {} unmapped username-style creator(s); first: author id={} provider='{}' external_val='{}'",
            unmapped_creators.len(),
            first.author_row_id,
            first.source_provider,
            first.external_val
        )
        .into());
    }

    let mut mutations = Vec::new();
    let mut pending: Vec<(i64, String, String, bool)> = Vec::new();
    let mut keys = Vec::new();
    let mut est_bytes = 0usize;
    let mut claimed_by_ext: BTreeMap<String, String> = BTreeMap::new();
    let mut in_batch_by_ext: BTreeMap<String, String> = BTreeMap::new();
    let mut synced_existing_aliases: BTreeSet<String> = BTreeSet::new();

    for entry in &resolved_rows {
        let row = entry.row;
        let _ = (&entry.scope, &entry.row_aliases);
        if let Some(existing_id) = state.get_item("authors", row.id).map(str::to_owned) {
            claimed_by_ext.insert(entry.ext_key.clone(), existing_id);
            counts.skipped_existing += 1;
            continue;
        }
        if let Some(existing_id) = claimed_by_ext.get(&entry.ext_key).cloned() {
            state
                .record_items(&[("authors".into(), row.id, existing_id)])
                .await?;
            counts.skipped_existing += 1;
            continue;
        }
        if let Some(existing_temp) = in_batch_by_ext.get(&entry.ext_key).cloned() {
            pending.push((row.id, existing_temp, entry.ext_key.clone(), false));
            continue;
        }
        if probe_existing
            && let Some(existing_id) =
                lookup_existing_by_ext(apply.library, Some(AUTHOR_TYPE), &entry.external_id).await?
        {
            if synced_existing_aliases.insert(existing_id.clone())
                && let Some(desired_aliases) = merged_aliases_by_ext.get(&entry.ext_key)
                && !desired_aliases.is_empty()
            {
                let existing_item = apply.library.get(existing_id.clone()).await?;
                let mut combined: Vec<String> = existing_item
                    .properties
                    .get(ALIASES_PROPERTY)
                    .and_then(Value::as_array)
                    .map(|arr| {
                        arr.iter()
                            .filter_map(Value::as_str)
                            .map(str::to_owned)
                            .collect()
                    })
                    .unwrap_or_default();
                let before_len = combined.len();
                for alias in desired_aliases {
                    if !combined.iter().any(|a| a == alias) {
                        combined.push(alias.clone());
                    }
                }
                if combined.len() != before_len {
                    apply
                        .apply_batch(
                            "author_aliases",
                            std::slice::from_ref(&entry.ext_key),
                            vec![ItemMutation::SetProperty {
                                item: ItemRef::Id(existing_id.clone()),
                                key: ALIASES_PROPERTY.into(),
                                value: Some(serde_json::to_value(combined)?),
                            }],
                        )
                        .await?;
                }
            }
            claimed_by_ext.insert(entry.ext_key.clone(), existing_id.clone());
            state
                .record_items(&[("authors".into(), row.id, existing_id)])
                .await?;
            counts.skipped_existing += 1;
            continue;
        }
        let temp_id = format!("author-{}", row.id);
        let merged_aliases = merged_aliases_by_ext
            .get(&entry.ext_key)
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        let m = build_author_mutation(
            temp_id.clone(),
            row,
            &entry.binding,
            &entry.external_id,
            merged_aliases,
        )?;
        let m_bytes = estimated_mutation_bytes(&m);
        if !mutations.is_empty()
            && (mutations.len() >= apply.batch_size || est_bytes + m_bytes > max_cmd_bytes)
        {
            flush_simple_entity_batch(
                "authors",
                "authors",
                &mut mutations,
                &mut pending,
                &mut keys,
                &mut est_bytes,
                &mut claimed_by_ext,
                &mut in_batch_by_ext,
                state,
                apply,
                &mut counts.authors,
                &mut counts.skipped_existing,
            )
            .await?;
        }
        est_bytes += m_bytes;
        keys.push(format!(
            "{}:{}:{}",
            row.id, entry.external_id.namespace, entry.external_id.value
        ));
        in_batch_by_ext.insert(entry.ext_key.clone(), temp_id.clone());
        pending.push((row.id, temp_id, entry.ext_key.clone(), true));
        mutations.push(m);
    }
    if !mutations.is_empty() {
        flush_simple_entity_batch(
            "authors",
            "authors",
            &mut mutations,
            &mut pending,
            &mut keys,
            &mut est_bytes,
            &mut claimed_by_ext,
            &mut in_batch_by_ext,
            state,
            apply,
            &mut counts.authors,
            &mut counts.skipped_existing,
        )
        .await?;
    }
    Ok(unmapped_creators)
}

#[allow(clippy::too_many_arguments)]
async fn import_collections(
    collections: &[CollectionRow],
    collection_bindings: &mut BTreeMap<i64, ProviderBinding>,
    collection_scopes: &mut BTreeMap<i64, AccountScope>,
    state: &mut ImportState,
    apply: &mut ApplyController<'_>,
    counts: &mut TableCounts,
    probe_existing: bool,
    max_cmd_bytes: usize,
) -> Result<(), BoxError> {
    let mut mutations = Vec::new();
    let mut pending: Vec<(i64, String, String, bool)> = Vec::new();
    let mut keys = Vec::new();
    let mut est_bytes = 0usize;
    let mut claimed_by_ext: BTreeMap<String, String> = BTreeMap::new();
    let mut in_batch_by_ext: BTreeMap<String, String> = BTreeMap::new();
    for row in collections {
        let temp_id = format!("collection-{}", row.id);
        let (m, binding, scope, ext) = build_collection_mutation(temp_id.clone(), row)?;
        let ext_key = ext.key()?;
        collection_bindings.insert(row.id, binding);
        collection_scopes.insert(row.id, scope);
        if let Some(existing_id) = state.get_item("collections", row.id).map(str::to_owned) {
            claimed_by_ext.insert(ext_key, existing_id);
            counts.skipped_existing += 1;
            continue;
        }
        if let Some(existing_id) = claimed_by_ext.get(&ext_key).cloned() {
            state
                .record_items(&[("collections".into(), row.id, existing_id)])
                .await?;
            counts.skipped_existing += 1;
            continue;
        }
        if let Some(existing_temp) = in_batch_by_ext.get(&ext_key).cloned() {
            pending.push((row.id, existing_temp, ext_key, false));
            continue;
        }
        if probe_existing
            && let Some(existing_id) =
                lookup_existing_by_ext(apply.library, Some(COLLECTION_TYPE), &ext).await?
        {
            claimed_by_ext.insert(ext_key, existing_id.clone());
            state
                .record_items(&[("collections".into(), row.id, existing_id)])
                .await?;
            counts.skipped_existing += 1;
            continue;
        }
        let m_bytes = estimated_mutation_bytes(&m);
        if !mutations.is_empty()
            && (mutations.len() >= apply.batch_size || est_bytes + m_bytes > max_cmd_bytes)
        {
            flush_simple_entity_batch(
                "collections",
                "collections",
                &mut mutations,
                &mut pending,
                &mut keys,
                &mut est_bytes,
                &mut claimed_by_ext,
                &mut in_batch_by_ext,
                state,
                apply,
                &mut counts.collections,
                &mut counts.skipped_existing,
            )
            .await?;
        }
        est_bytes += m_bytes;
        keys.push(format!("{}:{}:{}", row.id, ext.namespace, ext.value));
        in_batch_by_ext.insert(ext_key.clone(), temp_id.clone());
        pending.push((row.id, temp_id, ext_key, true));
        mutations.push(m);
    }
    if !mutations.is_empty() {
        flush_simple_entity_batch(
            "collections",
            "collections",
            &mut mutations,
            &mut pending,
            &mut keys,
            &mut est_bytes,
            &mut claimed_by_ext,
            &mut in_batch_by_ext,
            state,
            apply,
            &mut counts.collections,
            &mut counts.skipped_existing,
        )
        .await?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn import_tags(
    tags: &[TagRow],
    tag_bindings: &mut BTreeMap<i64, ProviderBinding>,
    tag_scopes: &mut BTreeMap<i64, AccountScope>,
    state: &mut ImportState,
    apply: &mut ApplyController<'_>,
    counts: &mut TableCounts,
    probe_existing: bool,
    max_cmd_bytes: usize,
) -> Result<(), BoxError> {
    let mut mutations = Vec::new();
    let mut pending: Vec<(i64, String, String, bool)> = Vec::new();
    let mut keys = Vec::new();
    let mut est_bytes = 0usize;
    let mut claimed_by_ext: BTreeMap<String, String> = BTreeMap::new();
    let mut in_batch_by_ext: BTreeMap<String, String> = BTreeMap::new();
    for row in tags {
        let temp_id = format!("tag-{}", row.id);
        let (m, binding, scope, ext) = build_tag_mutation(temp_id.clone(), row)?;
        let ext_key = ext.key()?;
        tag_bindings.insert(row.id, binding);
        tag_scopes.insert(row.id, scope);
        if let Some(existing_id) = state.get_item("tags", row.id).map(str::to_owned) {
            claimed_by_ext.insert(ext_key, existing_id);
            counts.skipped_existing += 1;
            continue;
        }
        if let Some(existing_id) = claimed_by_ext.get(&ext_key).cloned() {
            state
                .record_items(&[("tags".into(), row.id, existing_id)])
                .await?;
            counts.skipped_existing += 1;
            continue;
        }
        if let Some(existing_temp) = in_batch_by_ext.get(&ext_key).cloned() {
            pending.push((row.id, existing_temp, ext_key, false));
            continue;
        }
        if probe_existing
            && let Some(existing_id) =
                lookup_existing_by_ext(apply.library, Some(TAG_TYPE), &ext).await?
        {
            claimed_by_ext.insert(ext_key, existing_id.clone());
            state
                .record_items(&[("tags".into(), row.id, existing_id)])
                .await?;
            counts.skipped_existing += 1;
            continue;
        }
        let m_bytes = estimated_mutation_bytes(&m);
        if !mutations.is_empty()
            && (mutations.len() >= apply.batch_size || est_bytes + m_bytes > max_cmd_bytes)
        {
            flush_simple_entity_batch(
                "tags",
                "tags",
                &mut mutations,
                &mut pending,
                &mut keys,
                &mut est_bytes,
                &mut claimed_by_ext,
                &mut in_batch_by_ext,
                state,
                apply,
                &mut counts.tags,
                &mut counts.skipped_existing,
            )
            .await?;
        }
        est_bytes += m_bytes;
        keys.push(format!("{}:{}:{}", row.id, ext.namespace, ext.value));
        in_batch_by_ext.insert(ext_key.clone(), temp_id.clone());
        pending.push((row.id, temp_id, ext_key, true));
        mutations.push(m);
    }
    if !mutations.is_empty() {
        flush_simple_entity_batch(
            "tags",
            "tags",
            &mut mutations,
            &mut pending,
            &mut keys,
            &mut est_bytes,
            &mut claimed_by_ext,
            &mut in_batch_by_ext,
            state,
            apply,
            &mut counts.tags,
            &mut counts.skipped_existing,
        )
        .await?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn import_works(
    works: &[WorkRow],
    work_ratings: &BTreeMap<i64, i64>,
    work_meta: &mut BTreeMap<i64, WorkMeta>,
    state: &mut ImportState,
    apply: &mut ApplyController<'_>,
    counts: &mut TableCounts,
    probe_existing: bool,
    max_cmd_bytes: usize,
) -> Result<(), BoxError> {
    let mut mutations = Vec::new();
    let mut pending: Vec<(i64, String, String, bool)> = Vec::new();
    let mut keys = Vec::new();
    let mut est_bytes = 0usize;
    let mut claimed_by_ext: BTreeMap<String, String> = BTreeMap::new();
    let mut in_batch_by_ext: BTreeMap<String, String> = BTreeMap::new();
    for row in works {
        let temp_id = format!("work-{}", row.id);
        let (m, meta) =
            build_work_mutation(temp_id.clone(), row, work_ratings.get(&row.id).copied())?;
        let ext = meta.external_id.clone();
        let ext_key = ext.key()?;
        work_meta.insert(row.id, meta);
        if let Some(existing_id) = state.get_item("works", row.id).map(str::to_owned) {
            claimed_by_ext.insert(ext_key, existing_id);
            counts.skipped_existing += 1;
            continue;
        }
        if let Some(existing_id) = claimed_by_ext.get(&ext_key).cloned() {
            state
                .record_items(&[("works".into(), row.id, existing_id)])
                .await?;
            counts.skipped_existing += 1;
            continue;
        }
        if let Some(existing_temp) = in_batch_by_ext.get(&ext_key).cloned() {
            pending.push((row.id, existing_temp, ext_key, false));
            continue;
        }
        if probe_existing
            && let Some(existing_id) =
                lookup_existing_by_ext(apply.library, Some(WORK_TYPE), &ext).await?
        {
            claimed_by_ext.insert(ext_key, existing_id.clone());
            state
                .record_items(&[("works".into(), row.id, existing_id)])
                .await?;
            counts.skipped_existing += 1;
            continue;
        }
        let m_bytes = estimated_mutation_bytes(&m);
        if !mutations.is_empty()
            && (mutations.len() >= apply.batch_size || est_bytes + m_bytes > max_cmd_bytes)
        {
            flush_simple_entity_batch(
                "works",
                "works",
                &mut mutations,
                &mut pending,
                &mut keys,
                &mut est_bytes,
                &mut claimed_by_ext,
                &mut in_batch_by_ext,
                state,
                apply,
                &mut counts.works,
                &mut counts.skipped_existing,
            )
            .await?;
        }
        est_bytes += m_bytes;
        keys.push(format!("{}:{}:{}", row.id, ext.namespace, ext.value));
        in_batch_by_ext.insert(ext_key.clone(), temp_id.clone());
        pending.push((row.id, temp_id, ext_key, true));
        mutations.push(m);
    }
    if !mutations.is_empty() {
        flush_simple_entity_batch(
            "works",
            "works",
            &mut mutations,
            &mut pending,
            &mut keys,
            &mut est_bytes,
            &mut claimed_by_ext,
            &mut in_batch_by_ext,
            state,
            apply,
            &mut counts.works,
            &mut counts.skipped_existing,
        )
        .await?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn import_work_bodies(
    work_bodies: &[WorkBodyRow],
    work_meta: &BTreeMap<i64, WorkMeta>,
    client: &Client,
    edge_cache: &mut ExistingEdgeCache,
    state: &mut ImportState,
    apply: &mut ApplyController<'_>,
    counts: &mut TableCounts,
    probe_existing: bool,
    max_cmd_bytes: usize,
) -> Result<(), BoxError> {
    // Enforce recursive public-text and body_format privacy guards BEFORE creating any item or edge.
    for row in work_bodies {
        validate_public_text(&row.body_text, "work body")?;
        let format = if row.content_kind.trim().is_empty() {
            "plain"
        } else {
            row.content_kind.trim()
        };
        validate_body_format(format)?;
    }

    let mut mutations = Vec::new();
    let mut pending: Vec<(i64, String, String, String, ItemProperties)> = Vec::new();
    let mut keys = Vec::new();
    let mut est_bytes = 0usize;
    for row in work_bodies {
        if state.get_item("work_bodies", row.work_id).is_some()
            && state.get_internal_edge("has_body", row.work_id).is_some()
        {
            continue;
        }
        let Some(work_uuid) = state.get_item("works", row.work_id).map(str::to_owned) else {
            return Err(format!("work_bodies references missing work_id={}", row.work_id).into());
        };
        if probe_existing
            && let Some((existing_body_id, existing_edge_id)) =
                find_existing_work_body(apply.library, &work_uuid).await?
        {
            let ident = EdgeIdentity::from_properties(
                HAS_BODY_RELATION,
                &work_uuid,
                &existing_body_id,
                &ItemProperties::new(),
            );
            edge_cache.record_committed(ident, existing_edge_id.clone());
            state
                .record_items_and_internal_edges(
                    &[("work_bodies".into(), row.work_id, existing_body_id)],
                    &[("has_body".into(), row.work_id, existing_edge_id)],
                )
                .await?;
            continue;
        }
        let meta = work_meta.get(&row.work_id);
        let title = meta
            .map(|m| format!("{} body", m.title))
            .unwrap_or_else(|| format!("work {} body", row.work_id));
        let body_temp = format!("work-body-{}", row.work_id);
        let edge_temp = format!("has-body-{}", row.work_id);
        let format = if row.content_kind.trim().is_empty() {
            "plain"
        } else {
            row.content_kind.trim()
        };
        let create_m = work_body_mutation(body_temp.clone(), clamp_title(&title), Some(format))?;
        let mut edge_props = ItemProperties::new();
        let edge_source = meta
            .map(|m| m.binding.edge_source())
            .unwrap_or("native-import");
        edge_props.insert(SOURCE_PROPERTY.into(), edge_source.into());
        edge_props.insert(CONFIRMED_PROPERTY.into(), true.into());
        edge_props.insert(BODY_FORMAT_PROPERTY.into(), format.into());
        validate_edge_properties(HAS_BODY_RELATION, &edge_props)?;
        let link_m = ItemMutation::Link {
            temp_id: edge_temp.clone(),
            parent: ItemRef::Id(work_uuid.clone()),
            child: ItemRef::Temp(body_temp.clone()),
            relation: HAS_BODY_RELATION.into(),
            types: Vec::new(),
            name: String::new(),
            properties: edge_props.clone(),
            order: ItemOrderTarget::End,
        };
        let pair_bytes = estimated_mutation_bytes(&create_m) + estimated_mutation_bytes(&link_m);
        if !mutations.is_empty()
            && (mutations.len() + 2 > apply.batch_size || est_bytes + pair_bytes > max_cmd_bytes)
        {
            let receipt = apply.apply_batch("work_bodies", &keys, mutations).await?;
            let mut item_mapped = Vec::with_capacity(pending.len());
            let mut edge_mapped = Vec::with_capacity(pending.len());
            for (wid, w_uuid, bt, et, e_props) in pending.drain(..) {
                let body_id = receipt.created_items[&bt].clone();
                let edge_id = receipt.created_edges[&et].clone();
                let ident =
                    EdgeIdentity::from_properties(HAS_BODY_RELATION, &w_uuid, &body_id, &e_props);
                edge_cache.record_committed(ident, edge_id.clone());
                item_mapped.push(("work_bodies".to_owned(), wid, body_id));
                edge_mapped.push(("has_body".to_owned(), wid, edge_id));
            }
            state
                .record_items_and_internal_edges(&item_mapped, &edge_mapped)
                .await?;
            mutations = Vec::new();
            keys.clear();
            est_bytes = 0;
        }
        est_bytes += pair_bytes;
        keys.push(row.work_id.to_string());
        pending.push((row.work_id, work_uuid, body_temp, edge_temp, edge_props));
        mutations.push(create_m);
        mutations.push(link_m);
    }
    if !mutations.is_empty() {
        let receipt = apply.apply_batch("work_bodies", &keys, mutations).await?;
        let mut item_mapped = Vec::with_capacity(pending.len());
        let mut edge_mapped = Vec::with_capacity(pending.len());
        for (wid, w_uuid, bt, et, e_props) in pending {
            let body_id = receipt.created_items[&bt].clone();
            let edge_id = receipt.created_edges[&et].clone();
            let ident =
                EdgeIdentity::from_properties(HAS_BODY_RELATION, &w_uuid, &body_id, &e_props);
            edge_cache.record_committed(ident, edge_id.clone());
            item_mapped.push(("work_bodies".to_owned(), wid, body_id));
            edge_mapped.push(("has_body".to_owned(), wid, edge_id));
        }
        state
            .record_items_and_internal_edges(&item_mapped, &edge_mapped)
            .await?;
    }

    let space = apply.library.space();
    for row in work_bodies {
        let body_hash = blake3::hash(row.body_text.as_bytes()).to_hex().to_string();
        if state.body_hash(row.work_id) == Some(body_hash.as_str()) {
            counts.skipped_existing += 1;
            continue;
        }
        let body_uuid = state
            .get_item("work_bodies", row.work_id)
            .ok_or_else(|| format!("missing work_body uuid for work_id={}", row.work_id))?
            .to_owned();
        write_work_body_text(client, &space, &body_uuid, &row.body_text).await?;
        state.record_body(row.work_id, &body_hash).await?;
        counts.work_bodies += 1;
    }
    Ok(())
}

struct PendingArtifactCommit {
    artifact_id: i64,
    member_ext_key: String,
    standalone_work_ext_key: Option<String>,
    standalone_work: Option<PendingItemRef>,
    artifact: PendingItemRef,
    has_artifact_edge: PendingEdgeRef,
    edge_props: ItemProperties,
    counts_as_skip: bool,
}

#[derive(Clone)]
enum PendingItemRef {
    Existing(String),
    CreatedTemp(String),
    AliasTemp(String),
}

impl PendingItemRef {
    fn resolve(&self, receipt: &trove_core::library::ItemMutationResult) -> String {
        match self {
            Self::Existing(id) => id.clone(),
            Self::CreatedTemp(temp) | Self::AliasTemp(temp) => receipt.created_items[temp].clone(),
        }
    }

    fn is_created(&self) -> bool {
        matches!(self, Self::CreatedTemp(_))
    }

    fn as_alias(&self) -> Self {
        match self {
            Self::Existing(id) => Self::Existing(id.clone()),
            Self::CreatedTemp(temp) | Self::AliasTemp(temp) => Self::AliasTemp(temp.clone()),
        }
    }
}

#[derive(Clone)]
enum PendingEdgeRef {
    CreatedTemp(String),
    AliasTemp(String),
}

impl PendingEdgeRef {
    fn resolve(&self, receipt: &trove_core::library::ItemMutationResult) -> String {
        match self {
            Self::CreatedTemp(temp) | Self::AliasTemp(temp) => receipt.created_edges[temp].clone(),
        }
    }

    fn temp_name(&self) -> &str {
        match self {
            Self::CreatedTemp(temp) | Self::AliasTemp(temp) => temp.as_str(),
        }
    }
}

struct InBatchMemberClaim {
    artifact: PendingItemRef,
    standalone_work: Option<PendingItemRef>,
    edge_temp: String,
}

#[allow(clippy::too_many_arguments)]
async fn import_artifacts(
    artifacts: &[ArtifactRow],
    work_meta: &BTreeMap<i64, WorkMeta>,
    primary_file_hashes: &BTreeMap<i64, String>,
    normalized_primary_locations: &BTreeMap<i64, String>,
    resolved_artifacts: &mut BTreeMap<i64, ResolvedArtifact>,
    edge_cache: &mut ExistingEdgeCache,
    state: &mut ImportState,
    apply: &mut ApplyController<'_>,
    counts: &mut TableCounts,
    probe_existing: bool,
    max_cmd_bytes: usize,
) -> Result<(), BoxError> {
    let mut mutations = Vec::new();
    let mut pending: Vec<PendingArtifactCommit> = Vec::new();
    let mut keys = Vec::new();
    let mut est_bytes = 0usize;

    // Cross-batch and in-batch canonical claims preventing duplicate Creates on fresh
    // targets (e.g., `alpha` and `trove.alpha` normalizing to the same canonical key).
    let mut claimed_artifact_by_ext: BTreeMap<String, String> = BTreeMap::new();
    let mut claimed_has_artifact_by_ext: BTreeMap<String, String> = BTreeMap::new();
    let mut claimed_standalone_work_by_ext: BTreeMap<String, String> = BTreeMap::new();
    let mut claimed_artifact_work_by_ext: BTreeMap<String, String> = BTreeMap::new();
    let mut in_batch_member_by_ext: BTreeMap<String, InBatchMemberClaim> = BTreeMap::new();
    let mut in_batch_standalone_work_by_ext: BTreeMap<String, String> = BTreeMap::new();

    for row in artifacts {
        let resolved = resolve_artifact_identity(row, work_meta, primary_file_hashes)?;
        let member_ext_key = resolved.member_ext.key()?;
        let standalone_work_ext_key = match &resolved.standalone_work_ext {
            Some(ext) => Some(ext.key()?),
            None => None,
        };
        let canonical_work_key = if let Some(wid) = row.work_id {
            let work_uuid = state.get_item("works", wid).ok_or_else(|| {
                format!("artifact id={} references missing work_id={wid}", row.id)
            })?;
            format!("work:{work_uuid}")
        } else {
            let sw_key = standalone_work_ext_key.as_ref().ok_or_else(|| {
                format!(
                    "artifact id={} missing standalone work identity for work_id=None",
                    row.id
                )
            })?;
            format!("standalone:{sw_key}")
        };
        if let Some(prev_work_key) = claimed_artifact_work_by_ext.get(&member_ext_key)
            && prev_work_key != &canonical_work_key
        {
            return Err(format!(
                "artifact id={} shares canonical member identity {} with an earlier row attached to a different work ({prev_work_key} vs {canonical_work_key})",
                row.id, member_ext_key
            )
            .into());
        }
        claimed_artifact_work_by_ext.insert(member_ext_key.clone(), canonical_work_key);
        resolved_artifacts.insert(row.id, resolved.clone());

        let edge_props = build_has_artifact_properties(&resolved.binding)?;

        if let Some(art_id) = state.get_item("artifacts", row.id).map(str::to_owned)
            && let Some(edge_id) = state
                .get_internal_edge("has_artifact", row.id)
                .map(str::to_owned)
        {
            let sw_id = state
                .get_item("standalone_works", row.id)
                .map(str::to_owned);
            if row.work_id.is_some() || sw_id.is_some() {
                let work_uuid = if let Some(wid) = row.work_id {
                    state
                        .get_item("works", wid)
                        .map(str::to_owned)
                        .ok_or_else(|| {
                            format!("artifact id={} references missing work_id={wid}", row.id)
                        })?
                } else {
                    sw_id.clone().unwrap()
                };
                if let (Some(sw_key), Some(sw_uuid)) = (&standalone_work_ext_key, &sw_id) {
                    claimed_standalone_work_by_ext.insert(sw_key.clone(), sw_uuid.clone());
                }
                claimed_artifact_by_ext.insert(member_ext_key.clone(), art_id.clone());
                claimed_has_artifact_by_ext.insert(member_ext_key, edge_id.clone());
                let ident = EdgeIdentity::from_properties(
                    WORK_ARTIFACT_RELATION,
                    &work_uuid,
                    &art_id,
                    &edge_props,
                );
                edge_cache.record_committed(ident, edge_id);
                counts.skipped_existing += 1;
                continue;
            }
        }

        // Duplicate canonical member already committed in an earlier batch (e.g. `alpha` + `trove.alpha`).
        if let Some(existing_art_id) = claimed_artifact_by_ext.get(&member_ext_key).cloned()
            && let Some(existing_edge_id) =
                claimed_has_artifact_by_ext.get(&member_ext_key).cloned()
        {
            let mut items_to_record = vec![("artifacts".to_owned(), row.id, existing_art_id)];
            if let Some(sw_key) = &standalone_work_ext_key
                && let Some(sw_id) = claimed_standalone_work_by_ext.get(sw_key).cloned()
            {
                items_to_record.push(("standalone_works".to_owned(), row.id, sw_id));
            }
            state
                .record_items_and_internal_edges(
                    &items_to_record,
                    &[("has_artifact".to_owned(), row.id, existing_edge_id)],
                )
                .await?;
            counts.skipped_existing += 1;
            continue;
        }

        // Duplicate canonical member already queued in the current unflushed batch.
        if let Some(in_batch) = in_batch_member_by_ext.get(&member_ext_key) {
            pending.push(PendingArtifactCommit {
                artifact_id: row.id,
                member_ext_key,
                standalone_work_ext_key,
                standalone_work: in_batch
                    .standalone_work
                    .as_ref()
                    .map(PendingItemRef::as_alias),
                artifact: in_batch.artifact.as_alias(),
                has_artifact_edge: PendingEdgeRef::AliasTemp(in_batch.edge_temp.clone()),
                edge_props,
                counts_as_skip: true,
            });
            continue;
        }

        let mut row_mutations = Vec::new();
        let (mut work_ref, mut standalone_commit, mut new_sw_temp) = if let Some(wid) = row.work_id
        {
            let work_uuid = state
                .get_item("works", wid)
                .ok_or_else(|| format!("artifact id={} references missing work_id={wid}", row.id))?
                .to_owned();
            (ItemRef::Id(work_uuid), None, None)
        } else if let Some(existing_wrapper) = state.get_item("standalone_works", row.id) {
            let id = existing_wrapper.to_owned();
            if let Some(sw_key) = &standalone_work_ext_key {
                claimed_standalone_work_by_ext.insert(sw_key.clone(), id.clone());
            }
            (
                ItemRef::Id(id.clone()),
                Some(PendingItemRef::Existing(id)),
                None,
            )
        } else {
            let work_ext = resolved.standalone_work_ext.as_ref().ok_or_else(|| {
                format!(
                    "artifact id={} missing standalone work identity for work_id=None",
                    row.id
                )
            })?;
            let sw_key = standalone_work_ext_key.as_ref().unwrap();
            if let Some(committed_sw_id) = claimed_standalone_work_by_ext.get(sw_key).cloned() {
                (
                    ItemRef::Id(committed_sw_id.clone()),
                    Some(PendingItemRef::Existing(committed_sw_id)),
                    None,
                )
            } else if let Some(batch_sw_temp) = in_batch_standalone_work_by_ext.get(sw_key).cloned()
            {
                (
                    ItemRef::Temp(batch_sw_temp.clone()),
                    Some(PendingItemRef::AliasTemp(batch_sw_temp)),
                    None,
                )
            } else if probe_existing
                && let Some(existing_work_id) =
                    lookup_existing_by_ext(apply.library, Some(WORK_TYPE), work_ext).await?
            {
                claimed_standalone_work_by_ext.insert(sw_key.clone(), existing_work_id.clone());
                (
                    ItemRef::Id(existing_work_id.clone()),
                    Some(PendingItemRef::Existing(existing_work_id)),
                    None,
                )
            } else {
                let work_temp = format!("standalone-work-{}", row.id);
                row_mutations.push(build_standalone_work_mutation(
                    work_temp.clone(),
                    row,
                    &resolved,
                    work_ext,
                )?);
                (
                    ItemRef::Temp(work_temp.clone()),
                    Some(PendingItemRef::CreatedTemp(work_temp.clone())),
                    Some((sw_key.clone(), work_temp)),
                )
            }
        };

        let existing_artifact_uuid = if let Some(id) = state.get_item("artifacts", row.id) {
            Some(id.to_owned())
        } else if let Some(id) = claimed_artifact_by_ext.get(&member_ext_key) {
            Some(id.clone())
        } else if probe_existing {
            lookup_existing_by_ext(apply.library, Some(ARTIFACT_TYPE), &resolved.member_ext).await?
        } else {
            None
        };

        if let Some(artifact_uuid) = existing_artifact_uuid {
            claimed_artifact_by_ext.insert(member_ext_key.clone(), artifact_uuid.clone());
            if let ItemRef::Id(work_uuid) = &work_ref {
                let edge_ident = EdgeIdentity::from_properties(
                    WORK_ARTIFACT_RELATION,
                    work_uuid,
                    &artifact_uuid,
                    &edge_props,
                );
                if let Some(existing_edge_id) = edge_cache
                    .find_existing(apply.library, &edge_ident, probe_existing)
                    .await?
                {
                    claimed_has_artifact_by_ext
                        .insert(member_ext_key.clone(), existing_edge_id.clone());
                    let mut items_to_record = vec![("artifacts".to_owned(), row.id, artifact_uuid)];
                    if let Some(PendingItemRef::Existing(sw_id)) = standalone_commit {
                        items_to_record.push(("standalone_works".to_owned(), row.id, sw_id));
                    }
                    state
                        .record_items_and_internal_edges(
                            &items_to_record,
                            &[("has_artifact".to_owned(), row.id, existing_edge_id)],
                        )
                        .await?;
                    counts.skipped_existing += 1;
                    continue;
                }
            }
            // Artifact exists in target DB, but `has_artifact` edge is NOT yet claimed:
            // NEVER skip linking the edge!
            let edge_temp = format!("has-artifact-{}", row.id);
            let link_idx = row_mutations.len();
            row_mutations.push(ItemMutation::Link {
                temp_id: edge_temp.clone(),
                parent: work_ref.clone(),
                child: ItemRef::Id(artifact_uuid.clone()),
                relation: WORK_ARTIFACT_RELATION.into(),
                types: Vec::new(),
                name: String::new(),
                properties: edge_props.clone(),
                order: ItemOrderTarget::End,
            });
            let row_bytes: usize = row_mutations.iter().map(estimated_mutation_bytes).sum();
            if !mutations.is_empty()
                && (mutations.len() + row_mutations.len() > apply.batch_size
                    || est_bytes + row_bytes > max_cmd_bytes)
            {
                flush_artifact_batch(
                    &mut mutations,
                    &mut pending,
                    &mut keys,
                    &mut est_bytes,
                    work_meta,
                    artifacts,
                    &mut claimed_artifact_by_ext,
                    &mut claimed_has_artifact_by_ext,
                    &mut claimed_standalone_work_by_ext,
                    &mut in_batch_member_by_ext,
                    &mut in_batch_standalone_work_by_ext,
                    edge_cache,
                    state,
                    apply,
                    counts,
                )
                .await?;
                if matches!(standalone_commit, Some(PendingItemRef::AliasTemp(_)))
                    && let Some(sw_key) = &standalone_work_ext_key
                    && let Some(committed_sw_id) =
                        claimed_standalone_work_by_ext.get(sw_key).cloned()
                {
                    work_ref = ItemRef::Id(committed_sw_id.clone());
                    standalone_commit = Some(PendingItemRef::Existing(committed_sw_id));
                    if let ItemMutation::Link { parent, .. } = &mut row_mutations[link_idx] {
                        *parent = work_ref.clone();
                    }
                }
            }
            if let Some((sw_key, sw_temp)) = new_sw_temp.take() {
                in_batch_standalone_work_by_ext.insert(sw_key, sw_temp);
            }
            let art_ref = PendingItemRef::Existing(artifact_uuid);
            in_batch_member_by_ext.insert(
                member_ext_key.clone(),
                InBatchMemberClaim {
                    artifact: art_ref.as_alias(),
                    standalone_work: standalone_commit.as_ref().map(PendingItemRef::as_alias),
                    edge_temp: edge_temp.clone(),
                },
            );
            est_bytes += row_mutations
                .iter()
                .map(estimated_mutation_bytes)
                .sum::<usize>();
            keys.push(format!(
                "{}:{}:{}",
                row.id, resolved.member_ext.namespace, resolved.member_ext.value
            ));
            pending.push(PendingArtifactCommit {
                artifact_id: row.id,
                member_ext_key,
                standalone_work_ext_key,
                standalone_work: standalone_commit,
                artifact: art_ref,
                has_artifact_edge: PendingEdgeRef::CreatedTemp(edge_temp),
                edge_props,
                counts_as_skip: false,
            });
            mutations.extend(row_mutations);
            continue;
        }

        let art_temp = format!("artifact-{}", row.id);
        let edge_temp = format!("has-artifact-{}", row.id);
        row_mutations.push(build_artifact_mutation(
            art_temp.clone(),
            row,
            &resolved,
            normalized_primary_locations
                .get(&row.id)
                .map(String::as_str),
        )?);
        let link_idx = row_mutations.len();
        row_mutations.push(ItemMutation::Link {
            temp_id: edge_temp.clone(),
            parent: work_ref.clone(),
            child: ItemRef::Temp(art_temp.clone()),
            relation: WORK_ARTIFACT_RELATION.into(),
            types: Vec::new(),
            name: String::new(),
            properties: edge_props.clone(),
            order: ItemOrderTarget::End,
        });

        let row_bytes: usize = row_mutations.iter().map(estimated_mutation_bytes).sum();
        if !mutations.is_empty()
            && (mutations.len() + row_mutations.len() > apply.batch_size
                || est_bytes + row_bytes > max_cmd_bytes)
        {
            flush_artifact_batch(
                &mut mutations,
                &mut pending,
                &mut keys,
                &mut est_bytes,
                work_meta,
                artifacts,
                &mut claimed_artifact_by_ext,
                &mut claimed_has_artifact_by_ext,
                &mut claimed_standalone_work_by_ext,
                &mut in_batch_member_by_ext,
                &mut in_batch_standalone_work_by_ext,
                edge_cache,
                state,
                apply,
                counts,
            )
            .await?;
            if matches!(standalone_commit, Some(PendingItemRef::AliasTemp(_)))
                && let Some(sw_key) = &standalone_work_ext_key
                && let Some(committed_sw_id) = claimed_standalone_work_by_ext.get(sw_key).cloned()
            {
                work_ref = ItemRef::Id(committed_sw_id.clone());
                standalone_commit = Some(PendingItemRef::Existing(committed_sw_id));
                if let ItemMutation::Link { parent, .. } = &mut row_mutations[link_idx] {
                    *parent = work_ref.clone();
                }
            }
        }
        if let Some((sw_key, sw_temp)) = new_sw_temp.take() {
            in_batch_standalone_work_by_ext.insert(sw_key, sw_temp);
        }
        let art_ref = PendingItemRef::CreatedTemp(art_temp);
        in_batch_member_by_ext.insert(
            member_ext_key.clone(),
            InBatchMemberClaim {
                artifact: art_ref.as_alias(),
                standalone_work: standalone_commit.as_ref().map(PendingItemRef::as_alias),
                edge_temp: edge_temp.clone(),
            },
        );
        est_bytes += row_mutations
            .iter()
            .map(estimated_mutation_bytes)
            .sum::<usize>();
        keys.push(format!(
            "{}:{}:{}",
            row.id, resolved.member_ext.namespace, resolved.member_ext.value
        ));
        pending.push(PendingArtifactCommit {
            artifact_id: row.id,
            member_ext_key,
            standalone_work_ext_key,
            standalone_work: standalone_commit,
            artifact: art_ref,
            has_artifact_edge: PendingEdgeRef::CreatedTemp(edge_temp),
            edge_props,
            counts_as_skip: false,
        });
        mutations.extend(row_mutations);
    }

    if !mutations.is_empty() {
        flush_artifact_batch(
            &mut mutations,
            &mut pending,
            &mut keys,
            &mut est_bytes,
            work_meta,
            artifacts,
            &mut claimed_artifact_by_ext,
            &mut claimed_has_artifact_by_ext,
            &mut claimed_standalone_work_by_ext,
            &mut in_batch_member_by_ext,
            &mut in_batch_standalone_work_by_ext,
            edge_cache,
            state,
            apply,
            counts,
        )
        .await?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn flush_artifact_batch(
    mutations: &mut Vec<ItemMutation>,
    pending: &mut Vec<PendingArtifactCommit>,
    keys: &mut Vec<String>,
    est_bytes: &mut usize,
    _work_meta: &BTreeMap<i64, WorkMeta>,
    artifacts: &[ArtifactRow],
    claimed_artifact_by_ext: &mut BTreeMap<String, String>,
    claimed_has_artifact_by_ext: &mut BTreeMap<String, String>,
    claimed_standalone_work_by_ext: &mut BTreeMap<String, String>,
    in_batch_member_by_ext: &mut BTreeMap<String, InBatchMemberClaim>,
    in_batch_standalone_work_by_ext: &mut BTreeMap<String, String>,
    edge_cache: &mut ExistingEdgeCache,
    state: &mut ImportState,
    apply: &mut ApplyController<'_>,
    counts: &mut TableCounts,
) -> Result<(), BoxError> {
    let batch = std::mem::take(mutations);
    let receipt = apply.apply_batch("artifacts", keys, batch).await?;
    let mut item_records = Vec::new();
    let mut edge_records = Vec::new();
    let artifact_work_id: BTreeMap<i64, Option<i64>> =
        artifacts.iter().map(|a| (a.id, a.work_id)).collect();
    for entry in pending.drain(..) {
        let art_uuid = entry.artifact.resolve(&receipt);
        let edge_uuid = entry.has_artifact_edge.resolve(&receipt);
        let _ = entry.has_artifact_edge.temp_name();
        if entry.artifact.is_created() {
            counts.artifacts += 1;
        }
        if entry.counts_as_skip {
            counts.skipped_existing += 1;
        }
        claimed_artifact_by_ext.insert(entry.member_ext_key.clone(), art_uuid.clone());
        claimed_has_artifact_by_ext.insert(entry.member_ext_key, edge_uuid.clone());
        item_records.push(("artifacts".to_owned(), entry.artifact_id, art_uuid.clone()));
        let work_uuid = if let Some(sw) = entry.standalone_work {
            let sw_uuid = sw.resolve(&receipt);
            if sw.is_created() {
                counts.standalone_works += 1;
            }
            if let Some(sw_key) = entry.standalone_work_ext_key {
                claimed_standalone_work_by_ext.insert(sw_key, sw_uuid.clone());
            }
            item_records.push((
                "standalone_works".to_owned(),
                entry.artifact_id,
                sw_uuid.clone(),
            ));
            Some(sw_uuid)
        } else {
            artifact_work_id
                .get(&entry.artifact_id)
                .copied()
                .flatten()
                .and_then(|wid| state.get_item("works", wid).map(str::to_owned))
        };
        if let Some(work_uuid) = work_uuid {
            let ident = EdgeIdentity::from_properties(
                WORK_ARTIFACT_RELATION,
                &work_uuid,
                &art_uuid,
                &entry.edge_props,
            );
            edge_cache.record_committed(ident, edge_uuid.clone());
        }
        edge_records.push(("has_artifact".to_owned(), entry.artifact_id, edge_uuid));
    }
    in_batch_member_by_ext.clear();
    in_batch_standalone_work_by_ext.clear();
    state
        .record_items_and_internal_edges(&item_records, &edge_records)
        .await?;
    keys.clear();
    *est_bytes = 0;
    Ok(())
}

struct PendingFileCommit {
    file_row_id: i64,
    artifact_uuid: String,
    file: PendingItemRef,
    edge_temp: String,
    rep_props: ItemProperties,
    blake3_hex: String,
    size: u64,
}

#[allow(clippy::too_many_arguments)]
async fn import_files(
    files: &[FileRow],
    artifact_by_id: &BTreeMap<i64, &ArtifactRow>,
    resolved_artifacts: &BTreeMap<i64, ResolvedArtifact>,
    normalized_primary_locations: &BTreeMap<i64, String>,
    edge_cache: &mut ExistingEdgeCache,
    state: &mut ImportState,
    apply: &mut ApplyController<'_>,
    counts: &mut TableCounts,
    probe_existing: bool,
    max_cmd_bytes: usize,
) -> Result<Vec<(String, String, u64)>, BoxError> {
    let mut seen_variant_ownership: BTreeSet<(i64, String)> = BTreeSet::new();
    let mut seen_file_claims: BTreeSet<String> = BTreeSet::new();
    let mut imported_file_blobs: Vec<(String, String, u64)> = Vec::with_capacity(files.len());
    let mut mutations = Vec::new();
    let mut pending: Vec<PendingFileCommit> = Vec::new();
    let mut keys = Vec::new();
    let mut est_bytes = 0usize;

    for row in files {
        let variant_key = if row.variant_key.trim().is_empty() {
            facts::DEFAULT_VARIANT_KEY.to_owned()
        } else {
            row.variant_key.trim().to_owned()
        };
        if !seen_variant_ownership.insert((row.artifact_id, variant_key.clone())) {
            return Err(format!(
                "duplicate (artifact_id={}, variant_key={variant_key}) violates 1-to-1 trove:file ownership",
                row.artifact_id
            )
            .into());
        }
        let artifact = *artifact_by_id.get(&row.artifact_id).ok_or_else(|| {
            format!(
                "file id={} references missing artifact_id={}",
                row.id, row.artifact_id
            )
        })?;
        let resolved = resolved_artifacts.get(&row.artifact_id).ok_or_else(|| {
            format!(
                "file id={} missing resolved artifact identity for artifact_id={}",
                row.id, row.artifact_id
            )
        })?;
        let artifact_uuid = state
            .get_item("artifacts", row.artifact_id)
            .ok_or_else(|| format!("missing artifact uuid for artifact_id={}", row.artifact_id))?
            .to_owned();
        let work_uuid = if let Some(wid) = artifact.work_id {
            state
                .get_item("works", wid)
                .ok_or_else(|| format!("missing work uuid for work_id={wid}"))?
                .to_owned()
        } else {
            state
                .get_item("standalone_works", artifact.id)
                .ok_or_else(|| {
                    format!(
                        "missing standalone work uuid for artifact_id={}",
                        artifact.id
                    )
                })?
                .to_owned()
        };

        let file_temp = format!("file-{}", row.id);
        let prepared = prepare_file_and_representation(
            file_temp.clone(),
            row,
            &FileLinkContext {
                artifact,
                resolved,
                artifact_uuid: &artifact_uuid,
                work_uuid: &work_uuid,
                primary_rel_path: normalized_primary_locations
                    .get(&artifact.id)
                    .map(String::as_str),
            },
        )?;
        let claim_key = prepared.file_external_id.key()?;
        if !seen_file_claims.insert(claim_key) {
            return Err(format!(
                "duplicate file claim identity on file id={} (artifact_id={}, variant_key={}) violates 1-to-1 trove:file ownership",
                row.id, row.artifact_id, prepared.variant_key
            )
            .into());
        }

        if let Some(existing_file_id) = state.get_item("files", row.id)
            && let Some(existing_edge_id) = state.get_internal_edge("rep", row.id)
        {
            let ident = EdgeIdentity::from_properties(
                ARTIFACT_FILE_RELATION,
                &artifact_uuid,
                existing_file_id,
                &prepared.rep_props,
            );
            edge_cache.record_committed(ident, existing_edge_id.to_owned());
            imported_file_blobs.push((
                existing_file_id.to_owned(),
                prepared.blake3_hex,
                prepared.size,
            ));
            counts.skipped_existing += 1;
            continue;
        }

        let existing_file_id = if let Some(id) = state.get_item("files", row.id) {
            Some(id.to_owned())
        } else if probe_existing {
            lookup_existing_by_ext(apply.library, Some(FILE_TYPE), &prepared.file_external_id)
                .await?
        } else {
            None
        };

        if let Some(existing_id) = existing_file_id {
            let existing_item = apply.library.get(existing_id.clone()).await?;
            let bytes_match = existing_item
                .summary
                .file
                .as_ref()
                .is_some_and(|f| f.hash == prepared.blake3_hex && f.size == prepared.size);
            if !bytes_match {
                return Err(format!(
                    "existing file item {existing_id} for file id={} has conflicting bytes",
                    row.id
                )
                .into());
            }
            let edge_ident = EdgeIdentity::from_properties(
                ARTIFACT_FILE_RELATION,
                &artifact_uuid,
                &existing_id,
                &prepared.rep_props,
            );
            if let Some(existing_edge_id) = edge_cache
                .find_existing(apply.library, &edge_ident, probe_existing)
                .await?
            {
                state
                    .record_items_and_internal_edges(
                        &[("files".into(), row.id, existing_id.clone())],
                        &[("rep".into(), row.id, existing_edge_id)],
                    )
                    .await?;
                imported_file_blobs.push((existing_id, prepared.blake3_hex, prepared.size));
                counts.skipped_existing += 1;
                continue;
            }
            // Existing File claimed by identity, but `representation` edge is missing:
            // NEVER skip linking the edge on resume!
            let edge_temp = format!("rep-{}", row.id);
            let link_rep = ItemMutation::Link {
                temp_id: edge_temp.clone(),
                parent: ItemRef::Id(artifact_uuid.clone()),
                child: ItemRef::Id(existing_id.clone()),
                relation: ARTIFACT_FILE_RELATION.into(),
                types: Vec::new(),
                name: prepared.rep_name,
                properties: prepared.rep_props.clone(),
                order: ItemOrderTarget::End,
            };
            let m_bytes = estimated_mutation_bytes(&link_rep);
            if !mutations.is_empty()
                && (mutations.len() + 1 > apply.batch_size || est_bytes + m_bytes > max_cmd_bytes)
            {
                flush_file_batch(
                    &mut mutations,
                    &mut pending,
                    &mut keys,
                    &mut est_bytes,
                    &mut imported_file_blobs,
                    edge_cache,
                    state,
                    apply,
                    counts,
                )
                .await?;
            }
            est_bytes += m_bytes;
            keys.push(format!(
                "{}:{}:{}",
                row.id, row.artifact_id, prepared.variant_key
            ));
            pending.push(PendingFileCommit {
                file_row_id: row.id,
                artifact_uuid,
                file: PendingItemRef::Existing(existing_id),
                edge_temp,
                rep_props: prepared.rep_props,
                blake3_hex: prepared.blake3_hex,
                size: prepared.size,
            });
            mutations.push(link_rep);
            continue;
        }

        let edge_temp = format!("rep-{}", row.id);
        let link_rep = ItemMutation::Link {
            temp_id: edge_temp.clone(),
            parent: ItemRef::Id(artifact_uuid.clone()),
            child: ItemRef::Temp(file_temp.clone()),
            relation: ARTIFACT_FILE_RELATION.into(),
            types: Vec::new(),
            name: prepared.rep_name,
            properties: prepared.rep_props.clone(),
            order: ItemOrderTarget::End,
        };
        let pair_bytes =
            estimated_mutation_bytes(&prepared.create_file) + estimated_mutation_bytes(&link_rep);
        if !mutations.is_empty()
            && (mutations.len() + 2 > apply.batch_size || est_bytes + pair_bytes > max_cmd_bytes)
        {
            flush_file_batch(
                &mut mutations,
                &mut pending,
                &mut keys,
                &mut est_bytes,
                &mut imported_file_blobs,
                edge_cache,
                state,
                apply,
                counts,
            )
            .await?;
        }
        est_bytes += pair_bytes;
        keys.push(format!(
            "{}:{}:{}",
            row.id, row.artifact_id, prepared.variant_key
        ));
        pending.push(PendingFileCommit {
            file_row_id: row.id,
            artifact_uuid,
            file: PendingItemRef::CreatedTemp(file_temp),
            edge_temp,
            rep_props: prepared.rep_props,
            blake3_hex: prepared.blake3_hex,
            size: prepared.size,
        });
        mutations.push(prepared.create_file);
        mutations.push(link_rep);
    }

    if !mutations.is_empty() {
        flush_file_batch(
            &mut mutations,
            &mut pending,
            &mut keys,
            &mut est_bytes,
            &mut imported_file_blobs,
            edge_cache,
            state,
            apply,
            counts,
        )
        .await?;
    }
    Ok(imported_file_blobs)
}

#[allow(clippy::too_many_arguments)]
async fn flush_file_batch(
    mutations: &mut Vec<ItemMutation>,
    pending: &mut Vec<PendingFileCommit>,
    keys: &mut Vec<String>,
    est_bytes: &mut usize,
    imported_file_blobs: &mut Vec<(String, String, u64)>,
    edge_cache: &mut ExistingEdgeCache,
    state: &mut ImportState,
    apply: &mut ApplyController<'_>,
    counts: &mut TableCounts,
) -> Result<(), BoxError> {
    let batch = std::mem::take(mutations);
    let receipt = apply.apply_batch("files", keys, batch).await?;
    let mut item_records = Vec::with_capacity(pending.len());
    let mut edge_records = Vec::with_capacity(pending.len());
    for entry in pending.drain(..) {
        let file_uuid = entry.file.resolve(&receipt);
        let edge_uuid = receipt.created_edges[&entry.edge_temp].clone();
        if entry.file.is_created() {
            counts.files += 1;
        }
        imported_file_blobs.push((file_uuid.clone(), entry.blake3_hex, entry.size));
        item_records.push(("files".to_owned(), entry.file_row_id, file_uuid.clone()));
        edge_records.push(("rep".to_owned(), entry.file_row_id, edge_uuid.clone()));
        let ident = EdgeIdentity::from_properties(
            ARTIFACT_FILE_RELATION,
            &entry.artifact_uuid,
            &file_uuid,
            &entry.rep_props,
        );
        edge_cache.record_committed(ident, edge_uuid);
    }
    state
        .record_items_and_internal_edges(&item_records, &edge_records)
        .await?;
    keys.clear();
    *est_bytes = 0;
    Ok(())
}

struct PendingLocationCommit {
    loc_row_id: i64,
    loc_ext_key: String,
    artifact_uuid: String,
    location: PendingItemRef,
    edge_temp: String,
    edge_props: ItemProperties,
}

#[allow(clippy::too_many_arguments)]
async fn import_source_locations(
    locations: &[SourceLocationRow],
    resolved_artifacts: &BTreeMap<i64, ResolvedArtifact>,
    edge_cache: &mut ExistingEdgeCache,
    state: &mut ImportState,
    apply: &mut ApplyController<'_>,
    counts: &mut TableCounts,
    probe_existing: bool,
    max_cmd_bytes: usize,
) -> Result<(), BoxError> {
    // Pre-pass: validate all rows and enforce at most ONE active member occupant
    // per canonical `(account_scope, root_id, blake3(canonical_rel_path))` coordinate.
    let mut active_occupant_by_coord: BTreeMap<String, (String, i64, i64)> = BTreeMap::new();
    for row in locations {
        let artifact_resolved = resolved_artifacts.get(&row.artifact_id).ok_or_else(|| {
            format!(
                "source_location id={} references missing artifact_id={}",
                row.id, row.artifact_id
            )
        })?;
        let artifact_uuid = state
            .get_item("artifacts", row.artifact_id)
            .ok_or_else(|| {
                format!(
                    "source_location id={} references missing artifact_id={}",
                    row.id, row.artifact_id
                )
            })?
            .to_owned();
        let (_, _, ext_id) =
            prepare_source_location(format!("loc-check-{}", row.id), row, artifact_resolved)?;
        if row.is_current_occupant == Some(false) {
            continue;
        }
        let ext_key = ext_id.key()?;
        if let Some((prev_art_uuid, prev_art_id, prev_row_id)) =
            active_occupant_by_coord.get(&ext_key)
        {
            if prev_art_uuid != &artifact_uuid {
                return Err(format!(
                    "conflicting active source_location coordinate {ext_key}: row id={} (artifact_id={}) conflicts with row id={} (artifact_id={}); at most one active occupant per coordinate is allowed",
                    row.id, row.artifact_id, prev_row_id, prev_art_id
                )
                .into());
            }
        } else {
            active_occupant_by_coord.insert(ext_key, (artifact_uuid, row.artifact_id, row.id));
        }
    }

    let mut mutations = Vec::new();
    let mut pending: Vec<PendingLocationCommit> = Vec::new();
    let mut keys = Vec::new();
    let mut est_bytes = 0usize;
    let mut committed_loc_by_ext: BTreeMap<String, String> = BTreeMap::new();
    let mut in_batch_loc_by_ext: BTreeMap<String, String> = BTreeMap::new();
    let mut seen_located_at: BTreeSet<(String, String)> = BTreeSet::new();

    for row in locations {
        if row.is_current_occupant == Some(false) {
            continue;
        }
        let artifact_resolved = resolved_artifacts.get(&row.artifact_id).ok_or_else(|| {
            format!(
                "source_location id={} references missing artifact_id={}",
                row.id, row.artifact_id
            )
        })?;
        let artifact_uuid = state
            .get_item("artifacts", row.artifact_id)
            .ok_or_else(|| {
                format!(
                    "source_location id={} references missing artifact_id={}",
                    row.id, row.artifact_id
                )
            })?
            .to_owned();
        let loc_temp = format!("loc-{}", row.id);
        let (create_loc, edge_props, ext_id) =
            prepare_source_location(loc_temp.clone(), row, artifact_resolved)?;
        let ext_key = ext_id.key()?;

        if let Some(existing_loc) = state.get_item("source_locations", row.id)
            && let Some(existing_edge) = state.get_internal_edge("located_at", row.id)
        {
            committed_loc_by_ext.insert(ext_key.clone(), existing_loc.to_owned());
            seen_located_at.insert((artifact_uuid.clone(), ext_key));
            let ident = EdgeIdentity::from_properties(
                LOCATED_AT_RELATION,
                &artifact_uuid,
                existing_loc,
                &edge_props,
            );
            edge_cache.record_committed(ident, existing_edge.to_owned());
            counts.skipped_existing += 1;
            continue;
        }
        if !seen_located_at.insert((artifact_uuid.clone(), ext_key.clone())) {
            counts.skipped_existing += 1;
            continue;
        }

        let existing_loc_id = if let Some(id) = state.get_item("source_locations", row.id) {
            Some(id.to_owned())
        } else if let Some(id) = committed_loc_by_ext.get(&ext_key) {
            Some(id.clone())
        } else if probe_existing && !in_batch_loc_by_ext.contains_key(&ext_key) {
            lookup_existing_by_ext(apply.library, Some(SOURCE_LOCATION_TYPE), &ext_id).await?
        } else {
            None
        };

        if let Some(existing_id) = existing_loc_id {
            if probe_existing {
                let occupants =
                    find_existing_location_occupants(apply.library, &existing_id).await?;
                if let Some(other_art) = occupants.iter().find(|id| *id != &artifact_uuid) {
                    return Err(format!(
                        "source_location coordinate {ext_key} (item {existing_id}) is already occupied by artifact {other_art}; cannot bind artifact {artifact_uuid} (row id={})",
                        row.id
                    )
                    .into());
                }
            }
            committed_loc_by_ext.insert(ext_key.clone(), existing_id.clone());
            let edge_ident = EdgeIdentity::from_properties(
                LOCATED_AT_RELATION,
                &artifact_uuid,
                &existing_id,
                &edge_props,
            );
            if let Some(existing_edge_id) = edge_cache
                .find_existing(apply.library, &edge_ident, probe_existing)
                .await?
            {
                state
                    .record_items_and_internal_edges(
                        &[("source_locations".into(), row.id, existing_id)],
                        &[("located_at".into(), row.id, existing_edge_id)],
                    )
                    .await?;
                counts.skipped_existing += 1;
                continue;
            }
            // Existing SourceLocation found, but `located_at` edge is NOT yet claimed:
            // NEVER skip linking the edge!
            let edge_temp = format!("located-at-{}", row.id);
            let link_loc = ItemMutation::Link {
                temp_id: edge_temp.clone(),
                parent: ItemRef::Id(artifact_uuid.clone()),
                child: ItemRef::Id(existing_id.clone()),
                relation: LOCATED_AT_RELATION.into(),
                types: Vec::new(),
                name: String::new(),
                properties: edge_props.clone(),
                order: ItemOrderTarget::End,
            };
            let m_bytes = estimated_mutation_bytes(&link_loc);
            if !mutations.is_empty()
                && (mutations.len() + 1 > apply.batch_size || est_bytes + m_bytes > max_cmd_bytes)
            {
                flush_location_batch(
                    &mut mutations,
                    &mut pending,
                    &mut keys,
                    &mut est_bytes,
                    &mut committed_loc_by_ext,
                    &mut in_batch_loc_by_ext,
                    edge_cache,
                    state,
                    apply,
                    counts,
                )
                .await?;
            }
            est_bytes += m_bytes;
            keys.push(format!("{}:{}:{}", row.id, ext_id.namespace, ext_id.value));
            pending.push(PendingLocationCommit {
                loc_row_id: row.id,
                loc_ext_key: ext_key,
                artifact_uuid,
                location: PendingItemRef::Existing(existing_id),
                edge_temp,
                edge_props,
            });
            mutations.push(link_loc);
            continue;
        }

        let (maybe_create, child_temp, need_create) =
            if let Some(batch_temp) = in_batch_loc_by_ext.get(&ext_key) {
                (None, batch_temp.clone(), false)
            } else {
                (Some(create_loc), loc_temp, true)
            };
        let edge_temp = format!("located-at-{}", row.id);
        let link_loc = ItemMutation::Link {
            temp_id: edge_temp.clone(),
            parent: ItemRef::Id(artifact_uuid.clone()),
            child: ItemRef::Temp(child_temp.clone()),
            relation: LOCATED_AT_RELATION.into(),
            types: Vec::new(),
            name: String::new(),
            properties: edge_props.clone(),
            order: ItemOrderTarget::End,
        };
        let mut add_count = 1usize;
        let mut add_bytes = estimated_mutation_bytes(&link_loc);
        if let Some(c) = &maybe_create {
            add_count += 1;
            add_bytes += estimated_mutation_bytes(c);
        }
        if !mutations.is_empty()
            && (mutations.len() + add_count > apply.batch_size
                || est_bytes + add_bytes > max_cmd_bytes)
        {
            // Flush current batch; if we were reusing an in-batch temp from that batch,
            // it will now exist in `committed_loc_by_ext`!
            flush_location_batch(
                &mut mutations,
                &mut pending,
                &mut keys,
                &mut est_bytes,
                &mut committed_loc_by_ext,
                &mut in_batch_loc_by_ext,
                edge_cache,
                state,
                apply,
                counts,
            )
            .await?;
            if let Some(committed_id) = committed_loc_by_ext.get(&ext_key).cloned() {
                let link_existing = ItemMutation::Link {
                    temp_id: edge_temp.clone(),
                    parent: ItemRef::Id(artifact_uuid.clone()),
                    child: ItemRef::Id(committed_id.clone()),
                    relation: LOCATED_AT_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: edge_props.clone(),
                    order: ItemOrderTarget::End,
                };
                est_bytes += estimated_mutation_bytes(&link_existing);
                keys.push(format!("{}:{}:{}", row.id, ext_id.namespace, ext_id.value));
                pending.push(PendingLocationCommit {
                    loc_row_id: row.id,
                    loc_ext_key: ext_key,
                    artifact_uuid,
                    location: PendingItemRef::Existing(committed_id),
                    edge_temp,
                    edge_props,
                });
                mutations.push(link_existing);
                continue;
            }
        }
        est_bytes += add_bytes;
        keys.push(format!("{}:{}:{}", row.id, ext_id.namespace, ext_id.value));
        if let Some(c) = maybe_create {
            in_batch_loc_by_ext.insert(ext_key.clone(), child_temp.clone());
            mutations.push(c);
        }
        pending.push(PendingLocationCommit {
            loc_row_id: row.id,
            loc_ext_key: ext_key,
            artifact_uuid,
            location: if need_create {
                PendingItemRef::CreatedTemp(child_temp)
            } else {
                // Resolved from same-batch temp without double-counting `counts.source_locations`.
                PendingItemRef::CreatedTemp(child_temp)
            },
            edge_temp,
            edge_props,
        });
        mutations.push(link_loc);
    }

    if !mutations.is_empty() {
        flush_location_batch(
            &mut mutations,
            &mut pending,
            &mut keys,
            &mut est_bytes,
            &mut committed_loc_by_ext,
            &mut in_batch_loc_by_ext,
            edge_cache,
            state,
            apply,
            counts,
        )
        .await?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn flush_location_batch(
    mutations: &mut Vec<ItemMutation>,
    pending: &mut Vec<PendingLocationCommit>,
    keys: &mut Vec<String>,
    est_bytes: &mut usize,
    committed_loc_by_ext: &mut BTreeMap<String, String>,
    in_batch_loc_by_ext: &mut BTreeMap<String, String>,
    edge_cache: &mut ExistingEdgeCache,
    state: &mut ImportState,
    apply: &mut ApplyController<'_>,
    counts: &mut TableCounts,
) -> Result<(), BoxError> {
    let batch = std::mem::take(mutations);
    let receipt = apply.apply_batch("source_locations", keys, batch).await?;
    let mut item_records = Vec::with_capacity(pending.len());
    let mut edge_records = Vec::with_capacity(pending.len());
    let mut counted_temps = BTreeSet::new();
    for entry in pending.drain(..) {
        let loc_uuid = entry.location.resolve(&receipt);
        let edge_uuid = receipt.created_edges[&entry.edge_temp].clone();
        if let PendingItemRef::CreatedTemp(temp) = &entry.location
            && counted_temps.insert(temp.clone())
        {
            counts.source_locations += 1;
        }
        committed_loc_by_ext.insert(entry.loc_ext_key, loc_uuid.clone());
        item_records.push((
            "source_locations".to_owned(),
            entry.loc_row_id,
            loc_uuid.clone(),
        ));
        edge_records.push(("located_at".to_owned(), entry.loc_row_id, edge_uuid.clone()));
        let ident = EdgeIdentity::from_properties(
            LOCATED_AT_RELATION,
            &entry.artifact_uuid,
            &loc_uuid,
            &entry.edge_props,
        );
        edge_cache.record_committed(ident, edge_uuid);
    }
    in_batch_loc_by_ext.clear();
    state
        .record_items_and_internal_edges(&item_records, &edge_records)
        .await?;
    keys.clear();
    *est_bytes = 0;
    Ok(())
}

struct EdgeImportContext<'a> {
    work_meta: &'a BTreeMap<i64, WorkMeta>,
    artifact_by_id: &'a BTreeMap<i64, &'a ArtifactRow>,
    resolved_artifacts: &'a BTreeMap<i64, ResolvedArtifact>,
    primary_file_hashes: &'a BTreeMap<i64, String>,
    author_bindings: &'a BTreeMap<i64, ProviderBinding>,
    author_scopes: &'a BTreeMap<i64, AccountScope>,
    collection_bindings: &'a BTreeMap<i64, ProviderBinding>,
    collection_scopes: &'a BTreeMap<i64, AccountScope>,
    tag_bindings: &'a BTreeMap<i64, ProviderBinding>,
    tag_scopes: &'a BTreeMap<i64, AccountScope>,
    provider_map: &'a BTreeMap<String, ProviderViewSpec>,
}

enum EdgeResolution {
    Emit {
        relation: String,
        parent_uuid: String,
        child_uuid: String,
        properties: ItemProperties,
        identity: EdgeIdentity,
        classified_related: bool,
    },
    Unclassified(UnclassifiedRelation),
}

struct PendingEdgeCommit {
    edge_row_id: i64,
    edge_temp: String,
    identity: EdgeIdentity,
    is_new_link: bool,
    classified_related: bool,
}

#[allow(clippy::too_many_arguments)]
async fn import_edges(
    edges: &[EdgeRow],
    ctx: &EdgeImportContext<'_>,
    edge_cache: &mut ExistingEdgeCache,
    state: &mut ImportState,
    apply: &mut ApplyController<'_>,
    counts: &mut TableCounts,
    probe_existing: bool,
    max_cmd_bytes: usize,
) -> Result<Vec<UnclassifiedRelation>, BoxError> {
    let mut mutations = Vec::new();
    let mut pending: Vec<PendingEdgeCommit> = Vec::new();
    let mut keys = Vec::new();
    let mut est_bytes = 0usize;
    let mut unclassified = Vec::new();
    let mut claimed_by_identity: BTreeMap<EdgeIdentity, String> = BTreeMap::new();
    let mut in_batch_by_identity: BTreeMap<EdgeIdentity, String> = BTreeMap::new();

    for row in edges {
        let resolved = resolve_edge(row, state, ctx)?;
        let (relation, parent_uuid, child_uuid, properties, identity, classified_related) =
            match resolved {
                EdgeResolution::Unclassified(record) => {
                    counts.related_edges_unclassified += 1;
                    unclassified.push(record);
                    continue;
                }
                EdgeResolution::Emit {
                    relation,
                    parent_uuid,
                    child_uuid,
                    properties,
                    identity,
                    classified_related,
                } => (
                    relation,
                    parent_uuid,
                    child_uuid,
                    properties,
                    identity,
                    classified_related,
                ),
            };

        if let Some(existing_edge_id) = state.get_edge(row.id) {
            edge_cache.record_committed(identity.clone(), existing_edge_id.to_owned());
            claimed_by_identity.insert(identity, existing_edge_id.to_owned());
            counts.skipped_existing += 1;
            continue;
        }
        if let Some(already_claimed) = claimed_by_identity.get(&identity).cloned() {
            state.record_edges(&[(row.id, already_claimed)]).await?;
            counts.skipped_existing += 1;
            continue;
        }
        if !in_batch_by_identity.contains_key(&identity)
            && let Some(existing_edge_id) = edge_cache
                .find_existing(apply.library, &identity, probe_existing)
                .await?
        {
            claimed_by_identity.insert(identity, existing_edge_id.clone());
            // Persist sidecar ONLY AFTER verifying target DB holds this claimed edge.
            state.record_edges(&[(row.id, existing_edge_id)]).await?;
            counts.skipped_existing += 1;
            continue;
        }

        if let Some(existing_temp) = in_batch_by_identity.get(&identity).cloned() {
            pending.push(PendingEdgeCommit {
                edge_row_id: row.id,
                edge_temp: existing_temp,
                identity,
                is_new_link: false,
                classified_related: false,
            });
            continue;
        }

        let edge_temp = format!("edge-{}", row.id);
        let m = ItemMutation::Link {
            temp_id: edge_temp.clone(),
            parent: ItemRef::Id(parent_uuid),
            child: ItemRef::Id(child_uuid),
            relation: relation.clone(),
            types: Vec::new(),
            name: String::new(),
            properties,
            order: ItemOrderTarget::End,
        };
        let m_bytes = estimated_mutation_bytes(&m);
        if !mutations.is_empty()
            && (mutations.len() >= apply.batch_size || est_bytes + m_bytes > max_cmd_bytes)
        {
            flush_edge_batch(
                &mut mutations,
                &mut pending,
                &mut keys,
                &mut est_bytes,
                &mut claimed_by_identity,
                &mut in_batch_by_identity,
                edge_cache,
                state,
                apply,
                counts,
            )
            .await?;
        }
        est_bytes += m_bytes;
        keys.push(format!(
            "{}:{}:{}:{}:{}:{}",
            row.id, row.from_table, row.from_id, relation, row.to_table, row.to_id
        ));
        in_batch_by_identity.insert(identity.clone(), edge_temp.clone());
        pending.push(PendingEdgeCommit {
            edge_row_id: row.id,
            edge_temp,
            identity,
            is_new_link: true,
            classified_related,
        });
        mutations.push(m);
    }

    if !mutations.is_empty() {
        flush_edge_batch(
            &mut mutations,
            &mut pending,
            &mut keys,
            &mut est_bytes,
            &mut claimed_by_identity,
            &mut in_batch_by_identity,
            edge_cache,
            state,
            apply,
            counts,
        )
        .await?;
    }
    Ok(unclassified)
}

#[allow(clippy::too_many_arguments)]
async fn flush_edge_batch(
    mutations: &mut Vec<ItemMutation>,
    pending: &mut Vec<PendingEdgeCommit>,
    keys: &mut Vec<String>,
    est_bytes: &mut usize,
    claimed_by_identity: &mut BTreeMap<EdgeIdentity, String>,
    in_batch_by_identity: &mut BTreeMap<EdgeIdentity, String>,
    edge_cache: &mut ExistingEdgeCache,
    state: &mut ImportState,
    apply: &mut ApplyController<'_>,
    counts: &mut TableCounts,
) -> Result<(), BoxError> {
    let batch = std::mem::take(mutations);
    // Commit to target DB FIRST; sidecar is written ONLY AFTER durable target claim.
    let receipt = apply.apply_batch("edges", keys, batch).await?;
    let mut mapped = Vec::with_capacity(pending.len());
    for entry in pending.drain(..) {
        let edge_uuid = receipt.created_edges[&entry.edge_temp].clone();
        if entry.is_new_link {
            counts.edges += 1;
            if entry.classified_related {
                counts.related_edges_classified += 1;
            }
            edge_cache.record_committed(entry.identity.clone(), edge_uuid.clone());
            claimed_by_identity.insert(entry.identity, edge_uuid.clone());
        }
        mapped.push((entry.edge_row_id, edge_uuid));
    }
    in_batch_by_identity.clear();
    state.record_edges(&mapped).await?;
    keys.clear();
    *est_bytes = 0;
    Ok(())
}

fn map_work_relation_kind(raw: &str) -> Option<&'static str> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "reply_to" | "reply" | "in_reply_to" => Some("reply_to"),
        "quotes" | "quote" | "quote_of" => Some("quotes"),
        "revision_of" | "revision" | "supersedes" => Some("revision_of"),
        "child_of" | "part_of" | "episode_of" | "chapter_of" => Some("child_of"),
        _ => None,
    }
}

fn map_artifact_relation_kind(raw: &str) -> Option<&'static str> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "same_asset" | "proxy_bridge" | "proxy_of" | "proxy" | "bridge" => Some("proxy_of"),
        "thumbnail_of" | "thumbnail" | "thumb" | "preview_of" => Some("thumbnail_of"),
        "cover_of" | "cover" => Some("cover_of"),
        "subtitle_of" | "subtitle" | "captions_of" => Some("subtitle_of"),
        "extracted_from" | "archive_source" | "unpacked_from" | "archive_page" => {
            Some("extracted_from")
        }
        "download_version_of" | "download_version" | "transcode_of" => Some("download_version_of"),
        _ => None,
    }
}

fn classify_legacy_related_to(
    row: &EdgeRow,
    raw_props: &mut Map<String, Value>,
    ctx: &EdgeImportContext<'_>,
) -> Result<Option<(&'static str, &'static str)>, String> {
    // Check explicit classification hints on edge props or role.
    let hint_keys = [
        RELATION_KIND_PROPERTY,
        "relation_kind",
        "link_kind",
        "source_relation",
        "kind",
        "evidence",
    ];
    let mut explicit_hint: Option<(Option<&'static str>, String)> = None;
    for key in hint_keys {
        if let Some(val) = raw_props.get(key).and_then(Value::as_str)
            && !val.trim().is_empty()
        {
            explicit_hint = Some((Some(key), val.trim().to_owned()));
            break;
        }
    }
    if explicit_hint.is_none()
        && let Some(role) = row.role.as_deref().map(str::trim).filter(|s| !s.is_empty())
    {
        explicit_hint = Some((None, role.to_owned()));
    }

    if row.from_table == "works" && row.to_table == "works" {
        if let Some((hint_key, hint_val)) = explicit_hint {
            if let Some(kind) = map_work_relation_kind(&hint_val) {
                if let Some(k) = hint_key
                    && k != RELATION_KIND_PROPERTY
                {
                    raw_props.remove(k);
                }
                return Ok(Some((RELATED_WORK_RELATION, kind)));
            }
            return Err(format!(
                "unrecognized work related_to evidence '{hint_val}'"
            ));
        }
        return Err("missing source evidence to classify works -> works related_to edge".into());
    }

    if row.from_table == "artifacts" && row.to_table == "artifacts" {
        if let Some((hint_key, hint_val)) = explicit_hint {
            if let Some(kind) = map_artifact_relation_kind(&hint_val) {
                if let Some(k) = hint_key
                    && k != RELATION_KIND_PROPERTY
                {
                    raw_props.remove(k);
                }
                return Ok(Some((RELATED_ARTIFACT_RELATION, kind)));
            }
            return Err(format!(
                "unrecognized artifact related_to evidence '{hint_val}'"
            ));
        }
        // Fallback to deterministic endpoint artifact evidence (proxy bridge, thumbnail/cover/subtitle, archive source).
        if let (Some(from_art), Some(to_art)) = (
            ctx.artifact_by_id.get(&row.from_id),
            ctx.artifact_by_id.get(&row.to_id),
        ) {
            let from_local = identity::is_local_provider(&from_art.source_provider);
            let to_local = identity::is_local_provider(&to_art.source_provider);
            if from_local
                && !to_local
                && let (Some(h_from), Some(h_to)) = (
                    ctx.primary_file_hashes.get(&from_art.id),
                    ctx.primary_file_hashes.get(&to_art.id),
                )
                && h_from == h_to
            {
                return Ok(Some((RELATED_ARTIFACT_RELATION, "proxy_of")));
            }
            let from_role = from_art.media_role.trim().to_ascii_lowercase();
            let to_role = to_art.media_role.trim().to_ascii_lowercase();
            if from_role == "thumbnail" && to_role != "thumbnail" {
                return Ok(Some((RELATED_ARTIFACT_RELATION, "thumbnail_of")));
            }
            if from_role == "cover" && to_role != "cover" {
                return Ok(Some((RELATED_ARTIFACT_RELATION, "cover_of")));
            }
            if from_role == "subtitle" && to_role != "subtitle" {
                return Ok(Some((RELATED_ARTIFACT_RELATION, "subtitle_of")));
            }
            let from_kind = from_art.media_kind.trim().to_ascii_lowercase();
            let to_kind = to_art.media_kind.trim().to_ascii_lowercase();
            if to_kind == "archive" && from_kind != "archive" {
                return Ok(Some((RELATED_ARTIFACT_RELATION, "extracted_from")));
            }
        }
        return Err(
            "missing source evidence to classify artifacts -> artifacts related_to edge".into(),
        );
    }

    Err(format!(
        "unsupported endpoint pair {} -> {} for legacy related_to",
        row.from_table, row.to_table
    ))
}

fn infer_edge_provider<'a>(
    row: &EdgeRow,
    ctx: &'a EdgeImportContext<'a>,
) -> Option<&'a ProviderBinding> {
    let lookup_table = |table: &str, id: i64| -> Option<&'a ProviderBinding> {
        match table {
            "works" => ctx.work_meta.get(&id).map(|m| &m.binding),
            "artifacts" => ctx.resolved_artifacts.get(&id).map(|r| &r.binding),
            "authors" => ctx.author_bindings.get(&id),
            "collections" => ctx.collection_bindings.get(&id),
            "tags" => ctx.tag_bindings.get(&id),
            _ => None,
        }
    };
    lookup_table(&row.from_table, row.from_id).or_else(|| lookup_table(&row.to_table, row.to_id))
}

fn endpoint_scope<'a>(
    table: &str,
    id: i64,
    ctx: &'a EdgeImportContext<'a>,
) -> Option<&'a AccountScope> {
    match table {
        "works" => ctx.work_meta.get(&id).map(|m| &m.scope),
        "artifacts" => ctx.resolved_artifacts.get(&id).map(|r| &r.scope),
        "authors" => ctx.author_scopes.get(&id),
        "collections" => ctx.collection_scopes.get(&id),
        "tags" => ctx.tag_scopes.get(&id),
        _ => None,
    }
}

fn resolve_edge(
    row: &EdgeRow,
    state: &ImportState,
    ctx: &EdgeImportContext<'_>,
) -> Result<EdgeResolution, BoxError> {
    // Reject retired Work -> File shortcut relation explicitly.
    if row.relation == WORK_FILE_RELATION {
        return Err(format!(
            "edge id={}: Work -> File relation '{}' is retired; traverse trove:has_artifact -> trove:representation",
            row.id, WORK_FILE_RELATION
        )
        .into());
    }

    if let (Some(from_scope), Some(to_scope)) = (
        endpoint_scope(&row.from_table, row.from_id, ctx),
        endpoint_scope(&row.to_table, row.to_id, ctx),
    ) && from_scope != to_scope
    {
        return Err(format!(
            "edge id={}: account scope mismatch between {} id={} ({from_scope:?}) and {} id={} ({to_scope:?})",
            row.id, row.from_table, row.from_id, row.to_table, row.to_id
        )
        .into());
    }

    let from_uuid = state
        .get_item(&row.from_table, row.from_id)
        .ok_or_else(|| {
            format!(
                "edge id={} missing from endpoint ({}, {})",
                row.id, row.from_table, row.from_id
            )
        })?
        .to_owned();
    let to_uuid = state
        .get_item(&row.to_table, row.to_id)
        .ok_or_else(|| {
            format!(
                "edge id={} missing to endpoint ({}, {})",
                row.id, row.to_table, row.to_id
            )
        })?
        .to_owned();

    let mut raw_props: Map<String, Value> = if let Some(raw) = row
        .props_json
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let parsed: Value = serde_json::from_str(raw)?;
        let Value::Object(map) = parsed else {
            return Err(format!("edge id={} props_json must be a JSON object", row.id).into());
        };
        map
    } else {
        Map::new()
    };

    let mut classified_related = false;
    let mut forced_relation_kind: Option<&'static str> = None;
    let (relation, parent_uuid, child_uuid) = match row.relation.as_str() {
        "trove:authored_by" | AUTHORED_RELATION => {
            if row.from_table == "works" && row.to_table == "authors" {
                (AUTHORED_RELATION.to_owned(), to_uuid, from_uuid)
            } else if row.from_table == "authors" && row.to_table == "works" {
                (AUTHORED_RELATION.to_owned(), from_uuid, to_uuid)
            } else {
                return Err(format!(
                    "edge id={}: invalid endpoints {} -> {} for {}",
                    row.id, row.from_table, row.to_table, AUTHORED_RELATION
                )
                .into());
            }
        }
        IN_COLLECTION_RELATION => {
            if row.from_table == "works" && row.to_table == "collections" {
                (IN_COLLECTION_RELATION.to_owned(), to_uuid, from_uuid)
            } else if row.from_table == "collections" && row.to_table == "works" {
                (IN_COLLECTION_RELATION.to_owned(), from_uuid, to_uuid)
            } else {
                return Err(format!(
                    "edge id={}: invalid endpoints {} -> {} for {}",
                    row.id, row.from_table, row.to_table, IN_COLLECTION_RELATION
                )
                .into());
            }
        }
        WORK_TAG_RELATION => {
            if row.from_table == "tags" && row.to_table != "tags" {
                (WORK_TAG_RELATION.to_owned(), to_uuid, from_uuid)
            } else if row.to_table == "tags" {
                (WORK_TAG_RELATION.to_owned(), from_uuid, to_uuid)
            } else {
                return Err(format!(
                    "edge id={}: invalid endpoints {} -> {} for {}",
                    row.id, row.from_table, row.to_table, WORK_TAG_RELATION
                )
                .into());
            }
        }
        "trove:reply_to" | "trove:quotes" | "trove:revision_of" | "trove:child_of" => {
            if row.from_table != "works" || row.to_table != "works" {
                return Err(format!(
                    "edge id={}: relation '{}' requires works -> works endpoints",
                    row.id, row.relation
                )
                .into());
            }
            let kind = map_work_relation_kind(
                row.relation.strip_prefix("trove:").unwrap_or(&row.relation),
            )
            .unwrap();
            classified_related = true;
            forced_relation_kind = Some(kind);
            (RELATED_WORK_RELATION.to_owned(), from_uuid, to_uuid)
        }
        "trove:cover_of"
        | "trove:thumbnail_of"
        | "trove:subtitle_of"
        | "trove:extracted_from"
        | "trove:proxy_of"
        | "trove:download_version_of" => {
            if row.from_table != "artifacts" || row.to_table != "artifacts" {
                return Err(format!(
                    "edge id={}: relation '{}' requires artifacts -> artifacts endpoints",
                    row.id, row.relation
                )
                .into());
            }
            let kind = map_artifact_relation_kind(
                row.relation.strip_prefix("trove:").unwrap_or(&row.relation),
            )
            .unwrap();
            classified_related = true;
            forced_relation_kind = Some(kind);
            (RELATED_ARTIFACT_RELATION.to_owned(), from_uuid, to_uuid)
        }
        "trove:related_to" | "related_to" => {
            match classify_legacy_related_to(row, &mut raw_props, ctx) {
                Ok(Some((rel, kind))) => {
                    classified_related = true;
                    forced_relation_kind = Some(kind);
                    (rel.to_owned(), from_uuid, to_uuid)
                }
                Ok(None) => {
                    return Ok(EdgeResolution::Unclassified(UnclassifiedRelation {
                        edge_row_id: row.id,
                        raw_relation: row.relation.clone(),
                        from_table: row.from_table.clone(),
                        from_id: row.from_id,
                        to_table: row.to_table.clone(),
                        to_id: row.to_id,
                        reason: "unclassifiable related_to edge".into(),
                    }));
                }
                Err(reason) => {
                    return Ok(EdgeResolution::Unclassified(UnclassifiedRelation {
                        edge_row_id: row.id,
                        raw_relation: row.relation.clone(),
                        from_table: row.from_table.clone(),
                        from_id: row.from_id,
                        to_table: row.to_table.clone(),
                        to_id: row.to_id,
                        reason,
                    }));
                }
            }
        }
        RELATED_WORK_RELATION => {
            if row.from_table != "works" || row.to_table != "works" {
                return Err(format!(
                    "edge id={}: {} requires works -> works endpoints",
                    row.id, RELATED_WORK_RELATION
                )
                .into());
            }
            let kind = raw_props
                .get(RELATION_KIND_PROPERTY)
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    format!(
                        "edge id={}: {} requires {}",
                        row.id, RELATED_WORK_RELATION, RELATION_KIND_PROPERTY
                    )
                })?;
            if !ALLOWED_RELATED_WORK_KINDS.contains(&kind) {
                return Err(format!(
                    "edge id={}: unsupported {} kind '{kind}'",
                    row.id, RELATED_WORK_RELATION
                )
                .into());
            }
            (RELATED_WORK_RELATION.to_owned(), from_uuid, to_uuid)
        }
        RELATED_ARTIFACT_RELATION => {
            if row.from_table != "artifacts" || row.to_table != "artifacts" {
                return Err(format!(
                    "edge id={}: {} requires artifacts -> artifacts endpoints",
                    row.id, RELATED_ARTIFACT_RELATION
                )
                .into());
            }
            let kind = raw_props
                .get(RELATION_KIND_PROPERTY)
                .and_then(Value::as_str)
                .ok_or_else(|| {
                    format!(
                        "edge id={}: {} requires {}",
                        row.id, RELATED_ARTIFACT_RELATION, RELATION_KIND_PROPERTY
                    )
                })?;
            if !ALLOWED_RELATED_ARTIFACT_KINDS.contains(&kind) {
                return Err(format!(
                    "edge id={}: unsupported {} kind '{kind}'",
                    row.id, RELATED_ARTIFACT_RELATION
                )
                .into());
            }
            (RELATED_ARTIFACT_RELATION.to_owned(), from_uuid, to_uuid)
        }
        WORK_ARTIFACT_RELATION => {
            if row.from_table != "works" || row.to_table != "artifacts" {
                return Err(format!(
                    "edge id={}: {} requires works -> artifacts endpoints",
                    row.id, WORK_ARTIFACT_RELATION
                )
                .into());
            }
            (WORK_ARTIFACT_RELATION.to_owned(), from_uuid, to_uuid)
        }
        PERSON_IDENTITY_RELATION
        | HAS_BODY_RELATION
        | ARTIFACT_FILE_RELATION
        | LOCATED_AT_RELATION
        | TAG_PARENT_RELATION
        | TAG_ALIAS_RELATION => (row.relation.clone(), from_uuid, to_uuid),
        other => {
            return Err(format!(
                "edge id={}: unknown or unregistered catalog relation '{other}' is not allowed",
                row.id
            )
            .into());
        }
    };

    let endpoint_binding = infer_edge_provider(row, ctx);
    let explicit_source = match raw_props.remove(SOURCE_PROPERTY) {
        None => None,
        Some(Value::String(s)) if !s.trim().is_empty() => Some(s.trim().to_owned()),
        Some(_) => {
            return Err(format!(
                "edge id={}: {SOURCE_PROPERTY} in props_json must be a non-empty string",
                row.id
            )
            .into());
        }
    };
    let explicit_confirmed = match raw_props.remove(CONFIRMED_PROPERTY) {
        None => None,
        Some(Value::Bool(b)) => Some(b),
        Some(_) => {
            return Err(format!(
                "edge id={}: {CONFIRMED_PROPERTY} in props_json must be a boolean",
                row.id
            )
            .into());
        }
    };
    let explicit_role = match raw_props.remove(ROLE_PROPERTY) {
        None => None,
        Some(Value::String(s)) if !s.trim().is_empty() => Some(s.trim().to_owned()),
        Some(_) => {
            return Err(format!(
                "edge id={}: {ROLE_PROPERTY} in props_json must be a non-empty string",
                row.id
            )
            .into());
        }
    };

    let mut properties = ItemProperties::new();
    for (k, v) in raw_props {
        properties.insert(k, v);
    }

    let edge_source = match explicit_source {
        Some(raw_src) => {
            validate_public_text(&raw_src, "edge source")?;
            if let Some(binding) = endpoint_binding
                && (identity::providers_equivalent(&raw_src, &binding.slug)
                    || (identity::is_local_provider(&binding.slug)
                        && raw_src == identity::LOCAL_IMPORT_PLUGIN_ID))
            {
                binding.edge_source().to_owned()
            } else {
                raw_src
            }
        }
        None => endpoint_binding
            .map(|b| b.edge_source().to_owned())
            .unwrap_or_else(|| "native-import".to_owned()),
    };
    properties.insert(SOURCE_PROPERTY.into(), edge_source.into());
    properties.insert(
        CONFIRMED_PROPERTY.into(),
        explicit_confirmed.unwrap_or(true).into(),
    );

    if let Some(kind) = forced_relation_kind {
        properties.insert(RELATION_KIND_PROPERTY.into(), kind.into());
    }

    if relation == AUTHORED_RELATION {
        let role = row
            .role
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .or(explicit_role)
            .or_else(|| {
                endpoint_binding
                    .and_then(|b| ctx.provider_map.get(&b.slug))
                    .map(|spec| spec.effective_creator_role().to_owned())
            })
            .unwrap_or_else(|| "creator".to_owned());
        validate_public_text(&role, "edge role")?;
        properties.insert(ROLE_PROPERTY.into(), role.into());
    } else if !classified_related
        && let Some(role) = row
            .role
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .or(explicit_role)
    {
        validate_public_text(&role, "edge role")?;
        properties.insert(ROLE_PROPERTY.into(), role.into());
    }

    // Shared recursive privacy + relation allowlist guard before touching the graph.
    validate_edge_properties(&relation, &properties)?;

    let identity = EdgeIdentity::from_properties(&relation, &parent_uuid, &child_uuid, &properties);
    Ok(EdgeResolution::Emit {
        relation,
        parent_uuid,
        child_uuid,
        properties,
        identity,
        classified_related,
    })
}

fn write_report_if_requested(path: Option<&Path>, report: &ImportReport) -> Result<(), BoxError> {
    if let Some(path) = path {
        write_json_atomic(path, report)?;
    }
    Ok(())
}
