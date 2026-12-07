//! Clustered-shard-order, resumable importer from a normalized SQLite bundle into Trove Schema v3.
use super::{
    bundle::{
        ArtifactRow, AuthorRow, BoxError, Bundle, CollectionRow, EdgeRow, FileRow,
        SourceLocationRow, TagRow, WorkRow,
    },
    progress::{
        ProgressEmitter, collect_optional_outputs, collect_optional_paths,
        validate_output_paths_disjoint, write_json_atomic,
    },
    snapshot::is_valid_cas_hash,
    state::ImportState,
    views::{SavedDailyView, save_daily_views},
};
use clap::{ArgAction, Args};
use sea_orm::{ConnectionTrait, Database, DatabaseConnection, DbBackend, Statement};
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
        ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, AUTHOR_TYPE, AUTHORED_RELATION, CATALOG_TYPE,
        COLLECTION_TYPE, CONFIRMED_PROPERTY, EXTERNAL_ID_PROPERTY, ExternalId, FILE_TYPE,
        HAS_BODY_RELATION, IN_COLLECTION_RELATION, LOCATED_AT_RELATION, PUBLIC_IDENTITY_TYPE,
        ROLE_PROPERTY, Record, SOURCE_LOCATION_TYPE, SOURCE_PROPERTY, TAG_TYPE,
        WORK_ARTIFACT_RELATION, WORK_BODY_TYPE, WORK_TYPE,
        facts::{
            self, ALIASES_PROPERTY, DURATION_MS, EXT_PROPERTY, FactOrigin, Facts, HEIGHT,
            IS_PREFERRED, MediaFacts, MediaKind, MediaRole, PresentationFacts, RATING100,
            SOURCE_DIR_COMPONENTS, SOURCE_HOST, SOURCE_KEY, SOURCE_PARENT_DIR, SOURCE_PROVIDER,
            SOURCE_REL_PATH, SOURCE_ROOT_ID, SOURCE_URL, SUMMARY_PROPERTY, SourceFacts, TimeFact,
            TimeField, TimeInput, TimePrecision, TimeValue, VARIANT_KEY, WIDTH, ZoneOrigin,
            fact_properties, truncate_summary, validate_ext,
        },
        normalize::{normalize_time, source_directory_components, source_parent_dir},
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
    #[arg(long)]
    pub views_only: bool,
    /// Target library workspace ID (reuses existing primary space or creates a new UUIDv7).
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
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct TableCounts {
    pub provider_specs: usize,
    pub authors: usize,
    pub collections: usize,
    pub tags: usize,
    pub works: usize,
    pub standalone_works: usize,
    pub work_bodies: usize,
    pub artifacts: usize,
    pub files: usize,
    pub source_locations: usize,
    pub edges: usize,
    pub ingest_ledger_rows: usize,
    pub skipped_existing: usize,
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
    pub views_ms: f64,
    pub search_rebuild_ms: f64,
    pub total_ms: f64,
}

#[derive(Clone, Debug, Serialize)]
pub struct ImportReport {
    pub space_id: String,
    pub profile_name: Option<String>,
    pub views_only: bool,
    pub batches_applied: usize,
    pub wal_checkpoints: usize,
    pub counts: TableCounts,
    pub cas: CasStats,
    pub views: Vec<SavedDailyView>,
    pub timings: PhaseTimingsMs,
    pub peak_rss_kib: Option<u64>,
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

pub async fn resolve_existing_space(sqlite_url: &str) -> Result<Option<String>, BoxError> {
    let db = Database::connect(sqlite_url).await?;
    let rows = db
        .query_all_raw(Statement::from_string(
            DbBackend::Sqlite,
            "SELECT workspace_id FROM weft_item_space WHERE app_id = 'trove' ORDER BY workspace_id ASC LIMIT 2",
        ))
        .await;
    let _ = db.close().await;
    match rows {
        Ok(list) if !list.is_empty() => Ok(Some(list[0].try_get("", "workspace_id")?)),
        _ => Ok(None),
    }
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

fn normalize_rel_path(raw: &str) -> Result<String, BoxError> {
    let trimmed = raw.trim().trim_start_matches('/');
    let parts: Vec<String> = trimmed
        .split('/')
        .filter(|segment| !segment.is_empty())
        .map(str::to_owned)
        .collect();
    if parts.is_empty() {
        return Err(format!("empty source relative path: {raw:?}").into());
    }
    trove_core::library::views::validate_components(&parts, 256)?;
    Ok(parts.join("/"))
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
        batch_size: usize,
        checkpoint_every: usize,
        progress: ProgressEmitter,
    ) -> Self {
        Self {
            library,
            checkpoint_db,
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
        let mut hasher = blake3::Hasher::new();
        hasher.update(phase.as_bytes());
        for key in batch_keys {
            hasher.update(b"\0");
            hasher.update(key.as_bytes());
        }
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
    Ok(page.entries.into_iter().next().map(|entry| entry.item.id))
}

async fn find_existing_work_body(
    library: &Library,
    work_uuid: &str,
) -> Result<Option<String>, BoxError> {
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
    Ok(page.entries.into_iter().next().map(|entry| entry.item.id))
}

fn build_author_mutation(temp_id: String, row: &AuthorRow) -> Result<ItemMutation, BoxError> {
    let external_id = ExternalId {
        namespace: row.external_ns.clone(),
        value: row.external_val.clone(),
    };
    let source_key = external_id.key()?;
    let mut properties = ItemProperties::new();
    properties.insert(SOURCE_PROVIDER.into(), row.source_provider.clone().into());
    properties.insert(SOURCE_KEY.into(), source_key.into());
    let aliases = parse_aliases(row.aliases_json.as_deref())?;
    if !aliases.is_empty() {
        properties.insert(ALIASES_PROPERTY.into(), serde_json::to_value(aliases)?);
    }
    if let Some(url) = row
        .source_url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        properties.insert(SOURCE_URL.into(), url.into());
    }
    if let Some(ext) = parse_ext_map(row.ext_json.as_deref())? {
        properties.insert(EXT_PROPERTY.into(), Value::Object(ext));
    }
    Ok(record_mutation(
        temp_id,
        Record {
            type_id: PUBLIC_IDENTITY_TYPE.into(),
            title: clamp_title(&row.title),
            external_id: Some(external_id),
            properties,
        },
    )?)
}

fn build_collection_mutation(
    temp_id: String,
    row: &CollectionRow,
) -> Result<ItemMutation, BoxError> {
    let external_id = ExternalId {
        namespace: row.external_ns.clone(),
        value: row.external_val.clone(),
    };
    let source_key = external_id.key()?;
    let mut properties = ItemProperties::new();
    properties.insert(SOURCE_PROVIDER.into(), row.source_provider.clone().into());
    properties.insert(SOURCE_KEY.into(), source_key.into());
    if let Some(url) = row
        .source_url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        properties.insert(SOURCE_URL.into(), url.into());
    }
    if let Some(ext) = parse_ext_map(row.ext_json.as_deref())? {
        properties.insert(EXT_PROPERTY.into(), Value::Object(ext));
    }
    Ok(record_mutation(
        temp_id,
        Record {
            type_id: COLLECTION_TYPE.into(),
            title: clamp_title(&row.title),
            external_id: Some(external_id),
            properties,
        },
    )?)
}

fn build_tag_mutation(temp_id: String, row: &TagRow) -> Result<ItemMutation, BoxError> {
    let external_id = ExternalId {
        namespace: row.external_ns.clone(),
        value: row.external_val.clone(),
    };
    let source_key = external_id.key()?;
    let mut properties = ItemProperties::new();
    properties.insert(SOURCE_PROVIDER.into(), row.source_provider.clone().into());
    properties.insert(SOURCE_KEY.into(), source_key.into());
    if let Some(translated) = row
        .translated_name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.contains('\0') && *s != row.title.trim())
    {
        properties.insert(ALIASES_PROPERTY.into(), serde_json::json!([translated]));
    }
    if let Some(ext) = parse_ext_map(row.ext_json.as_deref())? {
        properties.insert(EXT_PROPERTY.into(), Value::Object(ext));
    }
    Ok(record_mutation(
        temp_id,
        Record {
            type_id: TAG_TYPE.into(),
            title: clamp_title(&row.title),
            external_id: Some(external_id),
            properties,
        },
    )?)
}

fn build_work_mutation(
    temp_id: String,
    row: &WorkRow,
    rating100: Option<i64>,
) -> Result<ItemMutation, BoxError> {
    let external_id = ExternalId {
        namespace: row.external_ns.clone(),
        value: row.external_val.clone(),
    };
    let source_key = external_id.key()?;
    let mut times = Vec::new();
    if let Some(published) = build_published_time_fact(row, &source_key) {
        times.push(published);
    }
    let mut properties = fact_properties(&Facts {
        source: Some(SourceFacts {
            provider: Some(row.source_provider.clone()),
            key: source_key,
        }),
        times,
        ..Facts::default()
    })?;
    if let Some(summary) = row
        .summary
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        properties.insert(SUMMARY_PROPERTY.into(), truncate_summary(summary).into());
    }
    if let Some(url) = row
        .source_url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        properties.insert(SOURCE_URL.into(), url.into());
    }
    if let Some(host) = derive_source_host(row.source_host.as_deref(), row.source_url.as_deref()) {
        properties.insert(SOURCE_HOST.into(), host.into());
    }
    if let Some(rating) = rating100 {
        properties.insert(RATING100.into(), rating.into());
    }
    if let Some(ext) = parse_ext_map(row.ext_json.as_deref())? {
        properties.insert(EXT_PROPERTY.into(), Value::Object(ext));
    }
    Ok(record_mutation(
        temp_id,
        Record {
            type_id: WORK_TYPE.into(),
            title: clamp_title(&row.title),
            external_id: Some(external_id),
            properties,
        },
    )?)
}

fn build_artifact_mutation(
    temp_id: String,
    row: &ArtifactRow,
    work_external_val: Option<&str>,
    primary_rel_path: Option<&str>,
) -> Result<ItemMutation, BoxError> {
    let external_id = ExternalId {
        namespace: row.external_ns.clone(),
        value: row.external_val.clone(),
    };
    let source_key = external_id.key()?;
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
    let mut properties = fact_properties(&Facts {
        source: Some(SourceFacts {
            provider: Some(row.source_provider.clone()),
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
            role: parse_media_role(&row.media_role),
            display_unit_ref: None,
            page_ordinal: row.page_ordinal,
        }),
        presentation: Some(PresentationFacts {
            original_name: Some(original_name),
            provider_work_id: work_external_val.map(str::to_owned),
            provider_file_id: Some(row.external_val.clone()),
            source_relative_path: primary_rel_path.map(str::to_owned),
            collection: row
                .collection_name
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned),
            binding_key: Some(row.external_val.clone()),
            ..PresentationFacts::default()
        }),
        ..Facts::default()
    })?;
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
        properties.insert(SOURCE_URL.into(), url.into());
    }
    if let Some(host) = derive_source_host(row.source_host.as_deref(), row.source_url.as_deref()) {
        properties.insert(SOURCE_HOST.into(), host.into());
    }
    if let Some(rating) = row.rating100 {
        properties.insert(RATING100.into(), rating.into());
    }
    if let Some(ext) = parse_ext_map(row.ext_json.as_deref())? {
        properties.insert(EXT_PROPERTY.into(), Value::Object(ext));
    }
    Ok(record_mutation(
        temp_id,
        Record {
            type_id: ARTIFACT_TYPE.into(),
            title: clamp_title(&row.title),
            external_id: Some(external_id),
            properties,
        },
    )?)
}

struct FileLinkContext<'a> {
    artifact: &'a ArtifactRow,
    artifact_uuid: &'a str,
    work_uuid: &'a str,
    work_external_val: Option<&'a str>,
    primary_rel_path: Option<&'a str>,
}

fn build_file_and_representation(
    file_temp: String,
    edge_temp: String,
    file: &FileRow,
    ctx: &FileLinkContext<'_>,
) -> Result<(ItemMutation, ItemMutation, ExternalId), BoxError> {
    let artifact = ctx.artifact;
    let artifact_uuid = ctx.artifact_uuid;
    let work_uuid = ctx.work_uuid;
    let work_external_val = ctx.work_external_val;
    let primary_rel_path = ctx.primary_rel_path;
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

    let file_external_id = ExternalId {
        namespace: format!("file:{}", artifact.source_provider),
        value: format!("{}:{variant_key}", artifact.external_val),
    };
    let file_ext_key = file_external_id.key()?;

    let mut file_props = ItemProperties::new();
    file_props.insert(EXTERNAL_ID_PROPERTY.into(), file_ext_key.clone().into());
    file_props.insert(
        SOURCE_PROVIDER.into(),
        artifact.source_provider.clone().into(),
    );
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
        && let Ok(parsed) = serde_json::from_str::<Value>(raw_hashes)
    {
        ext_map.entry("source_hashes".to_owned()).or_insert(parsed);
    }
    if !ext_map.is_empty() && validate_ext(&ext_map).is_ok() {
        file_props.insert(EXT_PROPERTY.into(), Value::Object(ext_map));
    }

    let create_file = ItemMutation::Create {
        temp_id: file_temp.clone(),
        kind: ItemContentKind::File,
        types: vec![CATALOG_TYPE.into(), FILE_TYPE.into()],
        title: original_name.clone(),
        properties: file_props,
        file: Some(ItemFile {
            hash: blake3_hex,
            size,
            media_type: media_mime.clone(),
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
            provider: Some(artifact.source_provider.clone()),
            key: file_ext_key,
        }),
        times: rep_times,
        media: Some(MediaFacts {
            kind: parse_media_kind(&artifact.media_kind),
            mime: Some(media_mime),
            role: parse_media_role(&file.media_role),
            display_unit_ref: Some(work_uuid.to_owned()),
            page_ordinal: artifact.page_ordinal,
        }),
        presentation: Some(PresentationFacts {
            original_name: Some(original_name.clone()),
            provider_work_id: work_external_val.map(str::to_owned),
            provider_file_id: Some(artifact.external_val.clone()),
            source_relative_path: primary_rel_path.map(str::to_owned),
            collection: artifact
                .collection_name
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned),
            work_ref: Some(work_uuid.to_owned()),
            artifact_ref: Some(artifact_uuid.to_owned()),
            binding_key: Some(format!("{}:{variant_key}", artifact.external_val)),
            ..PresentationFacts::default()
        }),
        ..Facts::default()
    })?;
    rep_props.insert(VARIANT_KEY.into(), variant_key.into());
    rep_props.insert(IS_PREFERRED.into(), file.is_preferred.into());
    rep_props.insert(
        SOURCE_PROPERTY.into(),
        artifact.source_provider.clone().into(),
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

    let link_rep = ItemMutation::Link {
        temp_id: edge_temp,
        parent: ItemRef::Id(artifact_uuid.to_owned()),
        child: ItemRef::Temp(file_temp),
        relation: ARTIFACT_FILE_RELATION.into(),
        types: Vec::new(),
        name: original_name,
        properties: rep_props,
        order: ItemOrderTarget::End,
    };

    Ok((create_file, link_rep, file_external_id))
}

fn build_source_location_mutations(
    loc_temp: String,
    edge_temp: String,
    row: &SourceLocationRow,
    artifact_uuid: &str,
) -> Result<(ItemMutation, ItemMutation, ExternalId), BoxError> {
    let rel_path = normalize_rel_path(&row.rel_path)?;
    let parent_dir = source_parent_dir(&rel_path);
    let dir_components = source_directory_components(&rel_path);
    let basename = rel_path.rsplit('/').next().unwrap_or(&rel_path).to_owned();
    let external_id = ExternalId {
        namespace: row.external_ns.clone(),
        value: row.external_val.clone(),
    };
    let source_key = external_id.key()?;
    let mut properties = ItemProperties::new();
    properties.insert(SOURCE_PROVIDER.into(), row.source_provider.clone().into());
    properties.insert(SOURCE_KEY.into(), source_key.into());
    if !row.root_id.trim().is_empty() {
        properties.insert(SOURCE_ROOT_ID.into(), row.root_id.trim().into());
    }
    properties.insert(SOURCE_PARENT_DIR.into(), parent_dir.into());
    properties.insert(SOURCE_REL_PATH.into(), rel_path.into());
    properties.insert(
        SOURCE_DIR_COMPONENTS.into(),
        serde_json::to_value(dir_components)?,
    );

    let create_loc = record_mutation(
        loc_temp.clone(),
        Record {
            type_id: SOURCE_LOCATION_TYPE.into(),
            title: clamp_title(&basename),
            external_id: Some(external_id.clone()),
            properties,
        },
    )?;
    let link_loc = ItemMutation::Link {
        temp_id: edge_temp,
        parent: ItemRef::Id(artifact_uuid.to_owned()),
        child: ItemRef::Temp(loc_temp),
        relation: LOCATED_AT_RELATION.into(),
        types: Vec::new(),
        name: String::new(),
        properties: ItemProperties::new(),
        order: ItemOrderTarget::End,
    };
    Ok((create_loc, link_loc, external_id))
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

async fn adopt_and_register_cas(
    owner: &Owner,
    space: &ItemSpaceKey,
    cas_target_root: &Path,
    cas_source_roots: &[PathBuf],
    register_ready: bool,
    imported_files: &[(String, String, u64)],
    progress: &ProgressEmitter,
) -> Result<CasStats, BoxError> {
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
            let workers = std::thread::available_parallelism()
                .map(|n| n.get().clamp(1, 8))
                .unwrap_or(4);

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
                            // Fast O(1) check: manifest + object presence & exact byte length (no full re-hash/fsync).
                            if store_for_adopt
                                .open_reader(hash)
                                .is_ok_and(|reader| reader.manifest().size == size)
                            {
                                already_present.fetch_add(1, Ordering::Relaxed);
                                local_ready.push(hash.clone());
                            } else if let Some(src) = find_cas_source_file(&source_roots, hash) {
                                let expected = Manifest {
                                    hash: hash.clone(),
                                    size,
                                };
                                match store_for_adopt.adopt_immutable_object(&src, &expected, &cancel) {
                                    Ok(Adoption::Linked) => {
                                        linked.fetch_add(1, Ordering::Relaxed);
                                        local_ready.push(hash.clone());
                                    }
                                    Ok(Adoption::Reused) => {
                                        reused.fetch_add(1, Ordering::Relaxed);
                                        local_ready.push(hash.clone());
                                    }
                                    Err(FileError::Io(io_err)) if io_err.raw_os_error() == Some(18) => {
                                        match store_for_adopt.import_file_cancellable(&src, &cancel) {
                                            Ok(manifest) if manifest.hash == expected.hash && manifest.size == expected.size => {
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

pub async fn run(args: ImportArgs) -> Result<ImportReport, BoxError> {
    Box::pin(run_inner(args)).await
}

async fn run_inner(args: ImportArgs) -> Result<ImportReport, BoxError> {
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
    ]);
    let mut protected_dirs =
        collect_optional_paths(&[("--cas-target-root", args.cas_target_root.as_deref())]);
    for root in &args.cas_source_roots {
        protected_dirs.push(("--cas-source-root", root.as_path()));
    }
    validate_output_paths_disjoint(&outputs, &protected_files, &protected_dirs)?;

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

    let space_id = if let Some(explicit) = args.space_id.clone() {
        explicit
    } else if is_sqlite {
        resolve_existing_space(&target_url)
            .await?
            .unwrap_or_else(|| uuid::Uuid::now_v7().to_string())
    } else {
        uuid::Uuid::now_v7().to_string()
    };

    let owner = Owner::open_existing(&target_url).await?;
    let client = Client::direct(owner.clone());
    let library = Library::local(owner.clone(), &space_id);
    library.catalog().initialize().await?;

    let initial_state = library.state().await?;
    let probe_existing = initial_state.item_count > 100;

    let bundle = Bundle::open(&args.bundle).await?;
    let provider_specs = bundle.provider_specs().await?;
    let provider_map: BTreeMap<String, ProviderViewSpec> = provider_specs
        .iter()
        .map(|spec| (spec.id.clone(), spec.clone()))
        .collect();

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
        let views = save_daily_views(&library, &provider_specs).await?;
        timings.views_ms = elapsed_ms(views_start);
        timings.total_ms = elapsed_ms(total_start);
        bundle.close().await?;
        owner.close().await?;
        progress.emit_transition("done", None, views.len() as u64, 0, Some("views_only"));
        let report = ImportReport {
            space_id,
            profile_name: args.profile_name,
            views_only: true,
            batches_applied: 0,
            wal_checkpoints: 0,
            counts,
            cas: CasStats::default(),
            views,
            timings,
            peak_rss_kib: progress.peak_rss_kib().or_else(sample_rss_kib),
        };
        write_report_if_requested(args.json_report.as_deref(), &report)?;
        return Ok(report);
    }

    let state_path = args
        .state_db
        .clone()
        .unwrap_or_else(|| default_state_db_path(&args.bundle));
    let mut state = ImportState::open(Some(&state_path), &space_id).await?;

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
        args.batch_size,
        args.checkpoint_every,
        progress.clone(),
    );
    let max_cmd_bytes = MAX_ITEM_COMMAND_BYTES * 3 / 4;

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
    Box::pin(import_authors(
        &authors,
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
    Box::pin(import_collections(
        &collections,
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
    Box::pin(import_tags(
        &tags,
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
    let mut work_meta: BTreeMap<i64, (String, String, String)> = BTreeMap::new();
    for w in &works {
        work_meta.insert(
            w.id,
            (
                w.source_provider.clone(),
                w.external_val.clone(),
                clamp_title(&w.title),
            ),
        );
    }
    Box::pin(import_works(
        &works,
        &work_ratings,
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
        &mut state,
        &mut apply,
        &mut counts,
        probe_existing,
        max_cmd_bytes,
    ))
    .await?;
    timings.work_bodies_ms = elapsed_ms(phase_start);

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
        if let Ok(rel) = normalize_rel_path(raw_rel) {
            normalized_primary_locations.insert(*aid, rel);
        }
    }
    Box::pin(import_artifacts(
        &artifacts,
        &work_meta,
        &normalized_primary_locations,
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
    let files = bundle.files().await?;
    let artifact_by_id: BTreeMap<i64, &ArtifactRow> =
        artifacts.iter().map(|row| (row.id, row)).collect();
    let imported_file_blobs = Box::pin(import_files(
        &files,
        &artifact_by_id,
        &work_meta,
        &normalized_primary_locations,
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
    Box::pin(import_edges(
        &edges,
        &work_meta,
        &provider_map,
        &mut state,
        &mut apply,
        &mut counts,
        max_cmd_bytes,
    ))
    .await?;
    timings.edges_ms = elapsed_ms(phase_start);

    // Optional ingest_ledger audit count.
    counts.ingest_ledger_rows = bundle.ingest_ledger().await?.len();

    // CAS adoption and Ready registration.
    let cas_start = Instant::now();
    let cas = if let Some(cas_target) = args.cas_target_root.as_deref() {
        Box::pin(adopt_and_register_cas(
            &owner,
            &library.space(),
            cas_target,
            &args.cas_source_roots,
            args.register_ready,
            &imported_file_blobs,
            &progress,
        ))
        .await?
    } else {
        CasStats::default()
    };
    timings.cas_and_ready_ms = elapsed_ms(cas_start);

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
        Box::pin(save_daily_views(&library, &provider_specs)).await?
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

    apply.record_rss();
    let batches_applied = apply.batches_applied;
    let items_applied = apply.items_applied;
    let wal_checkpoints = apply.wal_checkpoints;
    let peak_rss_kib = match (apply.peak_rss_kib, progress.peak_rss_kib()) {
        (Some(a), Some(b)) => Some(a.max(b)),
        (a, b) => a.or(b),
    };
    apply.close().await;

    state.close().await?;
    bundle.close().await?;
    owner.close().await?;

    drop(_liveness);
    progress.emit_transition(
        "done",
        None,
        items_applied,
        batches_applied as u64,
        Some("complete"),
    );

    timings.total_ms = elapsed_ms(total_start);
    let report = ImportReport {
        space_id,
        profile_name: args.profile_name,
        views_only: false,
        batches_applied,
        wal_checkpoints,
        counts,
        cas,
        views,
        timings,
        peak_rss_kib,
    };
    write_report_if_requested(args.json_report.as_deref(), &report)?;
    Ok(report)
}

async fn import_authors(
    authors: &[AuthorRow],
    state: &mut ImportState,
    apply: &mut ApplyController<'_>,
    counts: &mut TableCounts,
    probe_existing: bool,
    max_cmd_bytes: usize,
) -> Result<(), BoxError> {
    let mut mutations = Vec::new();
    let mut pending: Vec<(i64, String)> = Vec::new();
    let mut keys = Vec::new();
    let mut est_bytes = 0usize;
    for row in authors {
        if state.get_item("authors", row.id).is_some() {
            counts.skipped_existing += 1;
            continue;
        }
        if probe_existing {
            let ext = ExternalId {
                namespace: row.external_ns.clone(),
                value: row.external_val.clone(),
            };
            if let Some(existing_id) =
                lookup_existing_by_ext(apply.library, Some(AUTHOR_TYPE), &ext).await?
            {
                state
                    .record_items(&[("authors".into(), row.id, existing_id)])
                    .await?;
                counts.skipped_existing += 1;
                continue;
            }
        }
        let temp_id = format!("author-{}", row.id);
        let m = build_author_mutation(temp_id.clone(), row)?;
        let m_bytes = estimated_mutation_bytes(&m);
        if !mutations.is_empty()
            && (mutations.len() >= apply.batch_size || est_bytes + m_bytes > max_cmd_bytes)
        {
            let receipt = apply.apply_batch("authors", &keys, mutations).await?;
            let mapped: Vec<_> = pending
                .drain(..)
                .map(|(id, t)| ("authors".to_owned(), id, receipt.created_items[&t].clone()))
                .collect();
            counts.authors += mapped.len();
            state.record_items(&mapped).await?;
            mutations = Vec::new();
            keys.clear();
            est_bytes = 0;
        }
        est_bytes += m_bytes;
        keys.push(format!(
            "{}:{}:{}",
            row.id, row.external_ns, row.external_val
        ));
        pending.push((row.id, temp_id));
        mutations.push(m);
    }
    if !mutations.is_empty() {
        let receipt = apply.apply_batch("authors", &keys, mutations).await?;
        let mapped: Vec<_> = pending
            .into_iter()
            .map(|(id, t)| ("authors".to_owned(), id, receipt.created_items[&t].clone()))
            .collect();
        counts.authors += mapped.len();
        state.record_items(&mapped).await?;
    }
    Ok(())
}

async fn import_collections(
    collections: &[CollectionRow],
    state: &mut ImportState,
    apply: &mut ApplyController<'_>,
    counts: &mut TableCounts,
    probe_existing: bool,
    max_cmd_bytes: usize,
) -> Result<(), BoxError> {
    let mut mutations = Vec::new();
    let mut pending: Vec<(i64, String)> = Vec::new();
    let mut keys = Vec::new();
    let mut est_bytes = 0usize;
    for row in collections {
        if state.get_item("collections", row.id).is_some() {
            counts.skipped_existing += 1;
            continue;
        }
        if probe_existing {
            let ext = ExternalId {
                namespace: row.external_ns.clone(),
                value: row.external_val.clone(),
            };
            if let Some(existing_id) =
                lookup_existing_by_ext(apply.library, Some(COLLECTION_TYPE), &ext).await?
            {
                state
                    .record_items(&[("collections".into(), row.id, existing_id)])
                    .await?;
                counts.skipped_existing += 1;
                continue;
            }
        }
        let temp_id = format!("collection-{}", row.id);
        let m = build_collection_mutation(temp_id.clone(), row)?;
        let m_bytes = estimated_mutation_bytes(&m);
        if !mutations.is_empty()
            && (mutations.len() >= apply.batch_size || est_bytes + m_bytes > max_cmd_bytes)
        {
            let receipt = apply.apply_batch("collections", &keys, mutations).await?;
            let mapped: Vec<_> = pending
                .drain(..)
                .map(|(id, t)| {
                    (
                        "collections".to_owned(),
                        id,
                        receipt.created_items[&t].clone(),
                    )
                })
                .collect();
            counts.collections += mapped.len();
            state.record_items(&mapped).await?;
            mutations = Vec::new();
            keys.clear();
            est_bytes = 0;
        }
        est_bytes += m_bytes;
        keys.push(format!(
            "{}:{}:{}",
            row.id, row.external_ns, row.external_val
        ));
        pending.push((row.id, temp_id));
        mutations.push(m);
    }
    if !mutations.is_empty() {
        let receipt = apply.apply_batch("collections", &keys, mutations).await?;
        let mapped: Vec<_> = pending
            .into_iter()
            .map(|(id, t)| {
                (
                    "collections".to_owned(),
                    id,
                    receipt.created_items[&t].clone(),
                )
            })
            .collect();
        counts.collections += mapped.len();
        state.record_items(&mapped).await?;
    }
    Ok(())
}

async fn import_tags(
    tags: &[TagRow],
    state: &mut ImportState,
    apply: &mut ApplyController<'_>,
    counts: &mut TableCounts,
    probe_existing: bool,
    max_cmd_bytes: usize,
) -> Result<(), BoxError> {
    let mut mutations = Vec::new();
    let mut pending: Vec<(i64, String)> = Vec::new();
    let mut keys = Vec::new();
    let mut est_bytes = 0usize;
    for row in tags {
        if state.get_item("tags", row.id).is_some() {
            counts.skipped_existing += 1;
            continue;
        }
        if probe_existing {
            let ext = ExternalId {
                namespace: row.external_ns.clone(),
                value: row.external_val.clone(),
            };
            if let Some(existing_id) =
                lookup_existing_by_ext(apply.library, Some(TAG_TYPE), &ext).await?
            {
                state
                    .record_items(&[("tags".into(), row.id, existing_id)])
                    .await?;
                counts.skipped_existing += 1;
                continue;
            }
        }
        let temp_id = format!("tag-{}", row.id);
        let m = build_tag_mutation(temp_id.clone(), row)?;
        let m_bytes = estimated_mutation_bytes(&m);
        if !mutations.is_empty()
            && (mutations.len() >= apply.batch_size || est_bytes + m_bytes > max_cmd_bytes)
        {
            let receipt = apply.apply_batch("tags", &keys, mutations).await?;
            let mapped: Vec<_> = pending
                .drain(..)
                .map(|(id, t)| ("tags".to_owned(), id, receipt.created_items[&t].clone()))
                .collect();
            counts.tags += mapped.len();
            state.record_items(&mapped).await?;
            mutations = Vec::new();
            keys.clear();
            est_bytes = 0;
        }
        est_bytes += m_bytes;
        keys.push(format!(
            "{}:{}:{}",
            row.id, row.external_ns, row.external_val
        ));
        pending.push((row.id, temp_id));
        mutations.push(m);
    }
    if !mutations.is_empty() {
        let receipt = apply.apply_batch("tags", &keys, mutations).await?;
        let mapped: Vec<_> = pending
            .into_iter()
            .map(|(id, t)| ("tags".to_owned(), id, receipt.created_items[&t].clone()))
            .collect();
        counts.tags += mapped.len();
        state.record_items(&mapped).await?;
    }
    Ok(())
}

async fn import_works(
    works: &[WorkRow],
    work_ratings: &BTreeMap<i64, i64>,
    state: &mut ImportState,
    apply: &mut ApplyController<'_>,
    counts: &mut TableCounts,
    probe_existing: bool,
    max_cmd_bytes: usize,
) -> Result<(), BoxError> {
    let mut mutations = Vec::new();
    let mut pending: Vec<(i64, String)> = Vec::new();
    let mut keys = Vec::new();
    let mut est_bytes = 0usize;
    for row in works {
        if state.get_item("works", row.id).is_some() {
            counts.skipped_existing += 1;
            continue;
        }
        if probe_existing {
            let ext = ExternalId {
                namespace: row.external_ns.clone(),
                value: row.external_val.clone(),
            };
            if let Some(existing_id) =
                lookup_existing_by_ext(apply.library, Some(WORK_TYPE), &ext).await?
            {
                state
                    .record_items(&[("works".into(), row.id, existing_id)])
                    .await?;
                counts.skipped_existing += 1;
                continue;
            }
        }
        let temp_id = format!("work-{}", row.id);
        let m = build_work_mutation(temp_id.clone(), row, work_ratings.get(&row.id).copied())?;
        let m_bytes = estimated_mutation_bytes(&m);
        if !mutations.is_empty()
            && (mutations.len() >= apply.batch_size || est_bytes + m_bytes > max_cmd_bytes)
        {
            let receipt = apply.apply_batch("works", &keys, mutations).await?;
            let mapped: Vec<_> = pending
                .drain(..)
                .map(|(id, t)| ("works".to_owned(), id, receipt.created_items[&t].clone()))
                .collect();
            counts.works += mapped.len();
            state.record_items(&mapped).await?;
            mutations = Vec::new();
            keys.clear();
            est_bytes = 0;
        }
        est_bytes += m_bytes;
        keys.push(format!(
            "{}:{}:{}",
            row.id, row.external_ns, row.external_val
        ));
        pending.push((row.id, temp_id));
        mutations.push(m);
    }
    if !mutations.is_empty() {
        let receipt = apply.apply_batch("works", &keys, mutations).await?;
        let mapped: Vec<_> = pending
            .into_iter()
            .map(|(id, t)| ("works".to_owned(), id, receipt.created_items[&t].clone()))
            .collect();
        counts.works += mapped.len();
        state.record_items(&mapped).await?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn import_work_bodies(
    work_bodies: &[super::bundle::WorkBodyRow],
    work_meta: &BTreeMap<i64, (String, String, String)>,
    client: &Client,
    state: &mut ImportState,
    apply: &mut ApplyController<'_>,
    counts: &mut TableCounts,
    probe_existing: bool,
    max_cmd_bytes: usize,
) -> Result<(), BoxError> {
    let mut mutations = Vec::new();
    let mut pending: Vec<(i64, String)> = Vec::new();
    let mut keys = Vec::new();
    let mut est_bytes = 0usize;
    for row in work_bodies {
        if state.get_item("work_bodies", row.work_id).is_some() {
            continue;
        }
        let Some(work_uuid) = state.get_item("works", row.work_id).map(str::to_owned) else {
            return Err(format!("work_bodies references missing work_id={}", row.work_id).into());
        };
        if probe_existing
            && let Some(existing_body_id) =
                find_existing_work_body(apply.library, &work_uuid).await?
        {
            state
                .record_items(&[("work_bodies".into(), row.work_id, existing_body_id)])
                .await?;
            continue;
        }
        let title = work_meta
            .get(&row.work_id)
            .map(|(_, _, t)| format!("{t} body"))
            .unwrap_or_else(|| format!("work {} body", row.work_id));
        let body_temp = format!("work-body-{}", row.work_id);
        let edge_temp = format!("has-body-{}", row.work_id);
        let format = if row.content_kind.trim().is_empty() {
            "text"
        } else {
            row.content_kind.trim()
        };
        let create_m = work_body_mutation(body_temp.clone(), clamp_title(&title), Some(format))?;
        let link_m = ItemMutation::Link {
            temp_id: edge_temp,
            parent: ItemRef::Id(work_uuid),
            child: ItemRef::Temp(body_temp.clone()),
            relation: HAS_BODY_RELATION.into(),
            types: Vec::new(),
            name: String::new(),
            properties: ItemProperties::new(),
            order: ItemOrderTarget::End,
        };
        let pair_bytes = estimated_mutation_bytes(&create_m) + estimated_mutation_bytes(&link_m);
        if !mutations.is_empty()
            && (mutations.len() + 2 > apply.batch_size || est_bytes + pair_bytes > max_cmd_bytes)
        {
            let receipt = apply.apply_batch("work_bodies", &keys, mutations).await?;
            let mapped: Vec<_> = pending
                .drain(..)
                .map(|(wid, t)| {
                    (
                        "work_bodies".to_owned(),
                        wid,
                        receipt.created_items[&t].clone(),
                    )
                })
                .collect();
            state.record_items(&mapped).await?;
            mutations = Vec::new();
            keys.clear();
            est_bytes = 0;
        }
        est_bytes += pair_bytes;
        keys.push(row.work_id.to_string());
        pending.push((row.work_id, body_temp));
        mutations.push(create_m);
        mutations.push(link_m);
    }
    if !mutations.is_empty() {
        let receipt = apply.apply_batch("work_bodies", &keys, mutations).await?;
        let mapped: Vec<_> = pending
            .into_iter()
            .map(|(wid, t)| {
                (
                    "work_bodies".to_owned(),
                    wid,
                    receipt.created_items[&t].clone(),
                )
            })
            .collect();
        state.record_items(&mapped).await?;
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

#[allow(clippy::too_many_arguments)]
async fn import_artifacts(
    artifacts: &[ArtifactRow],
    work_meta: &BTreeMap<i64, (String, String, String)>,
    normalized_primary_locations: &BTreeMap<i64, String>,
    state: &mut ImportState,
    apply: &mut ApplyController<'_>,
    counts: &mut TableCounts,
    probe_existing: bool,
    max_cmd_bytes: usize,
) -> Result<(), BoxError> {
    let mut mutations = Vec::new();
    let mut pending: Vec<(String, i64, String)> = Vec::new();
    let mut keys = Vec::new();
    let mut est_bytes = 0usize;
    for row in artifacts {
        if state.get_item("artifacts", row.id).is_some() {
            counts.skipped_existing += 1;
            continue;
        }
        if probe_existing {
            let ext = ExternalId {
                namespace: row.external_ns.clone(),
                value: row.external_val.clone(),
            };
            if let Some(existing_id) =
                lookup_existing_by_ext(apply.library, Some(ARTIFACT_TYPE), &ext).await?
            {
                state
                    .record_items(&[("artifacts".into(), row.id, existing_id)])
                    .await?;
                counts.skipped_existing += 1;
                continue;
            }
        }

        let mut row_mutations = Vec::new();
        let mut row_pending = Vec::new();
        let work_ref = if let Some(wid) = row.work_id {
            let work_uuid = state
                .get_item("works", wid)
                .ok_or_else(|| format!("artifact id={} references missing work_id={wid}", row.id))?
                .to_owned();
            ItemRef::Id(work_uuid)
        } else if let Some(existing_wrapper) = state.get_item("standalone_works", row.id) {
            ItemRef::Id(existing_wrapper.to_owned())
        } else {
            let wrapper_temp = format!("standalone-work-{}", row.id);
            let wrapper_ext = ExternalId {
                namespace: row.external_ns.clone(),
                value: format!("work:{}", row.external_val),
            };
            let wrapper_key = wrapper_ext.key()?;
            let mut wrapper_props = fact_properties(&Facts {
                source: Some(SourceFacts {
                    provider: Some(row.source_provider.clone()),
                    key: wrapper_key,
                }),
                ..Facts::default()
            })?;
            if let Some(rating) = row.rating100 {
                wrapper_props.insert(RATING100.into(), rating.into());
            }
            row_mutations.push(record_mutation(
                wrapper_temp.clone(),
                Record {
                    type_id: WORK_TYPE.into(),
                    title: clamp_title(&row.title),
                    external_id: Some(wrapper_ext),
                    properties: wrapper_props,
                },
            )?);
            row_pending.push(("standalone_works".to_owned(), row.id, wrapper_temp.clone()));
            counts.standalone_works += 1;
            ItemRef::Temp(wrapper_temp)
        };

        let work_ext_val = row
            .work_id
            .and_then(|wid| work_meta.get(&wid))
            .map(|(_, ext_val, _)| ext_val.as_str());
        let art_temp = format!("artifact-{}", row.id);
        let edge_temp = format!("has-artifact-{}", row.id);
        row_mutations.push(build_artifact_mutation(
            art_temp.clone(),
            row,
            work_ext_val,
            normalized_primary_locations
                .get(&row.id)
                .map(String::as_str),
        )?);
        row_mutations.push(ItemMutation::Link {
            temp_id: edge_temp,
            parent: work_ref,
            child: ItemRef::Temp(art_temp.clone()),
            relation: WORK_ARTIFACT_RELATION.into(),
            types: Vec::new(),
            name: String::new(),
            properties: ItemProperties::new(),
            order: ItemOrderTarget::End,
        });
        row_pending.push(("artifacts".to_owned(), row.id, art_temp));

        let row_bytes: usize = row_mutations.iter().map(estimated_mutation_bytes).sum();
        if !mutations.is_empty()
            && (mutations.len() + row_mutations.len() > apply.batch_size
                || est_bytes + row_bytes > max_cmd_bytes)
        {
            let receipt = apply.apply_batch("artifacts", &keys, mutations).await?;
            let mapped: Vec<_> = pending
                .drain(..)
                .map(|(tbl, id, t)| (tbl, id, receipt.created_items[&t].clone()))
                .collect();
            counts.artifacts += mapped
                .iter()
                .filter(|(tbl, _, _)| tbl == "artifacts")
                .count();
            state.record_items(&mapped).await?;
            mutations = Vec::new();
            keys.clear();
            est_bytes = 0;
        }
        est_bytes += row_bytes;
        keys.push(format!(
            "{}:{}:{}",
            row.id, row.external_ns, row.external_val
        ));
        pending.extend(row_pending);
        mutations.extend(row_mutations);
    }
    if !mutations.is_empty() {
        let receipt = apply.apply_batch("artifacts", &keys, mutations).await?;
        let mapped: Vec<_> = pending
            .into_iter()
            .map(|(tbl, id, t)| (tbl, id, receipt.created_items[&t].clone()))
            .collect();
        counts.artifacts += mapped
            .iter()
            .filter(|(tbl, _, _)| tbl == "artifacts")
            .count();
        state.record_items(&mapped).await?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn import_files(
    files: &[FileRow],
    artifact_by_id: &BTreeMap<i64, &ArtifactRow>,
    work_meta: &BTreeMap<i64, (String, String, String)>,
    normalized_primary_locations: &BTreeMap<i64, String>,
    state: &mut ImportState,
    apply: &mut ApplyController<'_>,
    counts: &mut TableCounts,
    probe_existing: bool,
    max_cmd_bytes: usize,
) -> Result<Vec<(String, String, u64)>, BoxError> {
    let mut seen_variant_ownership: BTreeSet<(i64, String)> = BTreeSet::new();
    let mut imported_file_blobs: Vec<(String, String, u64)> = Vec::with_capacity(files.len());
    let mut mutations = Vec::new();
    let mut pending: Vec<(i64, String, String, u64)> = Vec::new();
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
        let size = u64::try_from(row.size_bytes)
            .map_err(|_| format!("negative size_bytes on file id={}", row.id))?;
        let blake3_hex = row.blake3_hex.trim().to_ascii_lowercase();
        if let Some(existing_file_id) = state.get_item("files", row.id) {
            imported_file_blobs.push((existing_file_id.to_owned(), blake3_hex, size));
            counts.skipped_existing += 1;
            continue;
        }
        let artifact = *artifact_by_id.get(&row.artifact_id).ok_or_else(|| {
            format!(
                "file id={} references missing artifact_id={}",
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
        let work_ext_val = artifact
            .work_id
            .and_then(|wid| work_meta.get(&wid))
            .map(|(_, ext_val, _)| ext_val.as_str());

        let file_temp = format!("file-{}", row.id);
        let edge_temp = format!("rep-{}", row.id);
        let (create_file, link_rep, file_ext_id) = build_file_and_representation(
            file_temp.clone(),
            edge_temp,
            row,
            &FileLinkContext {
                artifact,
                artifact_uuid: &artifact_uuid,
                work_uuid: &work_uuid,
                work_external_val: work_ext_val,
                primary_rel_path: normalized_primary_locations
                    .get(&artifact.id)
                    .map(String::as_str),
            },
        )?;
        if probe_existing
            && let Some(existing_id) =
                lookup_existing_by_ext(apply.library, Some(FILE_TYPE), &file_ext_id).await?
        {
            state
                .record_items(&[("files".into(), row.id, existing_id.clone())])
                .await?;
            imported_file_blobs.push((existing_id, blake3_hex, size));
            counts.skipped_existing += 1;
            continue;
        }

        let pair_bytes =
            estimated_mutation_bytes(&create_file) + estimated_mutation_bytes(&link_rep);
        if !mutations.is_empty()
            && (mutations.len() + 2 > apply.batch_size || est_bytes + pair_bytes > max_cmd_bytes)
        {
            let receipt = apply.apply_batch("files", &keys, mutations).await?;
            let mut mapped = Vec::with_capacity(pending.len());
            for (fid, t, hash, sz) in pending.drain(..) {
                let uuid = receipt.created_items[&t].clone();
                imported_file_blobs.push((uuid.clone(), hash, sz));
                mapped.push(("files".to_owned(), fid, uuid));
            }
            counts.files += mapped.len();
            state.record_items(&mapped).await?;
            mutations = Vec::new();
            keys.clear();
            est_bytes = 0;
        }
        est_bytes += pair_bytes;
        keys.push(format!("{}:{}:{variant_key}", row.id, row.artifact_id));
        pending.push((row.id, file_temp, blake3_hex, size));
        mutations.push(create_file);
        mutations.push(link_rep);
    }
    if !mutations.is_empty() {
        let receipt = apply.apply_batch("files", &keys, mutations).await?;
        let mut mapped = Vec::with_capacity(pending.len());
        for (fid, t, hash, sz) in pending {
            let uuid = receipt.created_items[&t].clone();
            imported_file_blobs.push((uuid.clone(), hash, sz));
            mapped.push(("files".to_owned(), fid, uuid));
        }
        counts.files += mapped.len();
        state.record_items(&mapped).await?;
    }
    Ok(imported_file_blobs)
}

async fn import_source_locations(
    locations: &[SourceLocationRow],
    state: &mut ImportState,
    apply: &mut ApplyController<'_>,
    counts: &mut TableCounts,
    probe_existing: bool,
    max_cmd_bytes: usize,
) -> Result<(), BoxError> {
    let mut mutations = Vec::new();
    let mut pending: Vec<(i64, String)> = Vec::new();
    let mut keys = Vec::new();
    let mut est_bytes = 0usize;
    for row in locations {
        if state.get_item("source_locations", row.id).is_some() {
            counts.skipped_existing += 1;
            continue;
        }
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
        let edge_temp = format!("located-at-{}", row.id);
        let (create_loc, link_loc, ext_id) =
            build_source_location_mutations(loc_temp.clone(), edge_temp, row, &artifact_uuid)?;
        if probe_existing
            && let Some(existing_id) =
                lookup_existing_by_ext(apply.library, Some(SOURCE_LOCATION_TYPE), &ext_id).await?
        {
            state
                .record_items(&[("source_locations".into(), row.id, existing_id)])
                .await?;
            counts.skipped_existing += 1;
            continue;
        }
        let pair_bytes =
            estimated_mutation_bytes(&create_loc) + estimated_mutation_bytes(&link_loc);
        if !mutations.is_empty()
            && (mutations.len() + 2 > apply.batch_size || est_bytes + pair_bytes > max_cmd_bytes)
        {
            let receipt = apply
                .apply_batch("source_locations", &keys, mutations)
                .await?;
            let mapped: Vec<_> = pending
                .drain(..)
                .map(|(id, t)| {
                    (
                        "source_locations".to_owned(),
                        id,
                        receipt.created_items[&t].clone(),
                    )
                })
                .collect();
            counts.source_locations += mapped.len();
            state.record_items(&mapped).await?;
            mutations = Vec::new();
            keys.clear();
            est_bytes = 0;
        }
        est_bytes += pair_bytes;
        keys.push(format!(
            "{}:{}:{}",
            row.id, row.external_ns, row.external_val
        ));
        pending.push((row.id, loc_temp));
        mutations.push(create_loc);
        mutations.push(link_loc);
    }
    if !mutations.is_empty() {
        let receipt = apply
            .apply_batch("source_locations", &keys, mutations)
            .await?;
        let mapped: Vec<_> = pending
            .into_iter()
            .map(|(id, t)| {
                (
                    "source_locations".to_owned(),
                    id,
                    receipt.created_items[&t].clone(),
                )
            })
            .collect();
        counts.source_locations += mapped.len();
        state.record_items(&mapped).await?;
    }
    Ok(())
}

async fn import_edges(
    edges: &[EdgeRow],
    work_meta: &BTreeMap<i64, (String, String, String)>,
    provider_map: &BTreeMap<String, ProviderViewSpec>,
    state: &mut ImportState,
    apply: &mut ApplyController<'_>,
    counts: &mut TableCounts,
    max_cmd_bytes: usize,
) -> Result<(), BoxError> {
    let mut mutations = Vec::new();
    let mut pending: Vec<(i64, String)> = Vec::new();
    let mut keys = Vec::new();
    let mut est_bytes = 0usize;
    for row in edges {
        if state.get_edge(row.id).is_some() {
            counts.skipped_existing += 1;
            continue;
        }
        let edge_temp = format!("edge-{}", row.id);
        let m = build_edge_mutation(edge_temp.clone(), row, state, work_meta, provider_map)?;
        let m_bytes = estimated_mutation_bytes(&m);
        if !mutations.is_empty()
            && (mutations.len() >= apply.batch_size || est_bytes + m_bytes > max_cmd_bytes)
        {
            let receipt = apply.apply_batch("edges", &keys, mutations).await?;
            let mapped: Vec<_> = pending
                .drain(..)
                .map(|(id, t)| (id, receipt.created_edges[&t].clone()))
                .collect();
            counts.edges += mapped.len();
            state.record_edges(&mapped).await?;
            mutations = Vec::new();
            keys.clear();
            est_bytes = 0;
        }
        est_bytes += m_bytes;
        keys.push(format!(
            "{}:{}:{}:{}:{}:{}",
            row.id, row.from_table, row.from_id, row.relation, row.to_table, row.to_id
        ));
        pending.push((row.id, edge_temp));
        mutations.push(m);
    }
    if !mutations.is_empty() {
        let receipt = apply.apply_batch("edges", &keys, mutations).await?;
        let mapped: Vec<_> = pending
            .into_iter()
            .map(|(id, t)| (id, receipt.created_edges[&t].clone()))
            .collect();
        counts.edges += mapped.len();
        state.record_edges(&mapped).await?;
    }
    Ok(())
}

fn build_edge_mutation(
    edge_temp: String,
    row: &EdgeRow,
    state: &ImportState,
    work_meta: &BTreeMap<i64, (String, String, String)>,
    provider_map: &BTreeMap<String, ProviderViewSpec>,
) -> Result<ItemMutation, BoxError> {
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

    // Normalize relation names and schema-mandated edge directions.
    let (relation, parent, child, work_id_hint) = match row.relation.as_str() {
        "trove:authored_by" | AUTHORED_RELATION => {
            if row.from_table == "works" && row.to_table == "authors" {
                (
                    AUTHORED_RELATION.to_owned(),
                    to_uuid,
                    from_uuid,
                    Some(row.from_id),
                )
            } else {
                let wid = (row.to_table == "works").then_some(row.to_id);
                (AUTHORED_RELATION.to_owned(), from_uuid, to_uuid, wid)
            }
        }
        IN_COLLECTION_RELATION => {
            if row.from_table == "works" && row.to_table == "collections" {
                (
                    IN_COLLECTION_RELATION.to_owned(),
                    to_uuid,
                    from_uuid,
                    Some(row.from_id),
                )
            } else {
                let wid = (row.to_table == "works").then_some(row.to_id);
                (IN_COLLECTION_RELATION.to_owned(), from_uuid, to_uuid, wid)
            }
        }
        trove_core::library::catalog::WORK_TAG_RELATION => {
            if row.from_table == "tags" && row.to_table != "tags" {
                let wid = (row.to_table == "works").then_some(row.to_id);
                (
                    trove_core::library::catalog::WORK_TAG_RELATION.to_owned(),
                    to_uuid,
                    from_uuid,
                    wid,
                )
            } else {
                let wid = (row.from_table == "works").then_some(row.from_id);
                (
                    trove_core::library::catalog::WORK_TAG_RELATION.to_owned(),
                    from_uuid,
                    to_uuid,
                    wid,
                )
            }
        }
        other => {
            let wid = (row.from_table == "works")
                .then_some(row.from_id)
                .or_else(|| (row.to_table == "works").then_some(row.to_id));
            (other.to_owned(), from_uuid, to_uuid, wid)
        }
    };

    let mut properties = ItemProperties::new();
    if let Some(raw_props) = row
        .props_json
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let parsed: Value = serde_json::from_str(raw_props)?;
        let Value::Object(map) = parsed else {
            return Err(format!("edge id={} props_json must be a JSON object", row.id).into());
        };
        for (k, v) in map {
            if ![SOURCE_PROPERTY, CONFIRMED_PROPERTY, ROLE_PROPERTY].contains(&k.as_str()) {
                properties.insert(k, v);
            }
        }
    }

    let source_provider = work_id_hint
        .and_then(|wid| work_meta.get(&wid))
        .map(|(provider, _, _)| provider.as_str())
        .unwrap_or("native-import");
    properties.insert(SOURCE_PROPERTY.into(), source_provider.into());
    properties.insert(CONFIRMED_PROPERTY.into(), true.into());

    if relation == AUTHORED_RELATION {
        let role = row
            .role
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| {
                provider_map
                    .get(source_provider)
                    .map(ProviderViewSpec::effective_creator_role)
            })
            .unwrap_or("creator");
        properties.insert(ROLE_PROPERTY.into(), role.into());
    } else if let Some(role) = row.role.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        properties.insert(ROLE_PROPERTY.into(), role.into());
    }

    Ok(ItemMutation::Link {
        temp_id: edge_temp,
        parent: ItemRef::Id(parent),
        child: ItemRef::Id(child),
        relation,
        types: Vec::new(),
        name: String::new(),
        properties,
        order: ItemOrderTarget::End,
    })
}

fn write_report_if_requested(path: Option<&Path>, report: &ImportReport) -> Result<(), BoxError> {
    if let Some(path) = path {
        write_json_atomic(path, report)?;
    }
    Ok(())
}
