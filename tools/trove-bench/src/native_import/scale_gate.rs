//! Local dual-layer scale gate:
//! - `scale-gate fast`: deterministic seeded skewed synthetic library + ANALYZE,
//!   separately reporting `fixture_build_ms` and `gate_exec_ms`, executing both
//!   SQL `EXPLAIN QUERY PLAN` assertions and Rust production write-entry refresh-decision assertions.
//! - `scale-gate full`: read-only online backup snapshot across all 5 views
//!   (`date-type`, `native`, `rated`, `imported-file`, `_objects`) and all 7 §6.6 metrics
//!   written atomically to `gate_verdict.json`.
use super::{
    bench::{
        build_live_batch_for_provider, build_live_batch_mutations, compile_into_catalog,
        current_binding, current_uid_gid, elapsed_ms, find_file_in_subtree,
        find_live_entry_in_native, install_generation, list_all_children, load_all_five_views,
        parse_view_path, summarize_latencies, walk_materialized_tree,
    },
    bundle::BoxError,
    importer::{sample_rss_kib, sqlite_rwc_url},
    progress::{
        ProgressEmitter, collect_optional_outputs, collect_optional_paths,
        validate_output_paths_disjoint, write_json_atomic,
    },
    snapshot::{
        BaselineSnapshot, BaselineWorkspace, create_private_tempdir, open_sqlite_readonly,
        prepare_private_cas_copy, sea_select_to_rusqlite,
    },
    views::{
        date_type_program, imported_file_program, native_program, objects_program, rated_program,
        save_daily_views,
    },
};
use clap::{ArgAction, Args, Subcommand};
use sea_orm::sea_query::{Alias, Expr, ExprTrait, Order, Query};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use trove_core::library::{
    ItemContentKind, ItemFile, ItemFilter, ItemMutation, ItemOrderTarget, ItemProperties,
    ItemPropertyFilter, ItemPropertyOperator, ItemQuery, ItemQueryOrder, ItemQueryScope, ItemRef,
    ItemScalar, ItemSortDirection, Library,
    catalog::{
        ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, AUTHORED_RELATION, CATALOG_TYPE, CONFIRMED_PROPERTY,
        EXTERNAL_ID_PROPERTY, ExternalId, FILE_TYPE, HAS_BODY_RELATION, LOCATED_AT_RELATION,
        PUBLIC_IDENTITY_TYPE, ROLE_PROPERTY, Record, SOURCE_LOCATION_TYPE, SOURCE_PROPERTY,
        WORK_ARTIFACT_RELATION, WORK_TYPE,
        facts::{
            EXT_PROPERTY, FactOrigin, Facts, IS_PREFERRED, MediaFacts, MediaKind, MediaRole,
            PresentationFacts, RATING100, SOURCE_DIR_COMPONENTS, SOURCE_KEY, SOURCE_PARENT_DIR,
            SOURCE_PROVIDER, SOURCE_REL_PATH, SOURCE_ROOT_ID, SUMMARY_PROPERTY, SourceFacts,
            TimeFact, TimeField, TimeInput, TimePrecision, TimeValue, VARIANT_KEY, ZoneOrigin,
            fact_properties,
        },
        normalize::{source_directory_components, source_parent_dir},
        record_mutation, work_body_mutation,
    },
    views::{
        DateSourceLabel, NativeViewLayout, ProviderViewSpec, ViewCompiler, ViewLookupRequest,
        ViewPageRequest, ViewPlan, ViewTarget, read::ViewReadState,
    },
};
use trove_host::mount::{
    CacheLimits, WritebackLimits,
    derived::{Namespace, saved_plan},
};
use web_time::Instant;
use weft_core::{
    client::Client,
    files::FileStore,
    items::{
        DIRECTORY_TYPE, DateCountMode, EditItemBody, ItemBodyKey, ItemSelection,
        ItemSelectionCountRequest, ItemSelectionExplainRequest, ItemSelectionScope, ItemSpaceKey,
    },
    service::Owner,
};
use weft_file_host::mount::MountOptions;
use weft_mount_bridge::FileSystemType;
use weft_mount_catalog::{
    CatalogError, CatalogStore, DerivedBinding, DerivedInputVersion, DerivedMount,
    DerivedNamespace, DerivedPhase, DerivedRefresh, DerivedReuse, Entry, EntryKind, MountConfig,
    OccurrenceId,
};
use weft_storage::Store;

pub const REQUIRED_FIVE_VIEWS: [&str; 5] =
    ["date-type", "native", "rated", "imported-file", "_objects"];

pub const REQUIRED_SECTION_6_6_METRICS: [&str; 7] = [
    "mount_hot_lookup_p99_ms",
    "cold_flat_dir_ms",
    "cold_nested_dir_first_page_ms",
    "live_incremental_refresh_ms",
    "rule_hot_swap_ms",
    "ext_enrichment_unchanged_ratio",
    "steady_state_peak_rss_mib",
];

#[derive(Args, Clone, Debug)]
pub struct ScaleGateArgs {
    #[command(subcommand)]
    pub command: ScaleGateCommand,
}

#[derive(Subcommand, Clone, Debug)]
pub enum ScaleGateCommand {
    /// Deterministic seeded skewed synthetic SQLite gate (SQL EXPLAIN + Rust refresh decisions).
    Fast(ScaleGateFastArgs),
    /// Real-library 5-view scale gate via read-only online backup snapshot emitting §6.6 gate_verdict.json.
    Full(ScaleGateFullArgs),
}

#[derive(Args, Clone, Debug)]
pub struct ScaleGateFastArgs {
    /// Deterministic PRNG seed for the skewed synthetic fixture.
    #[arg(long, default_value_t = 2026_1207)]
    pub seed: u64,
    /// Enforce non-Full refresh scope on `_objects` for ordinary writes (defaults to false).
    #[arg(long)]
    pub enforce_objects_local: bool,
    /// Optional output path for the structured JSON report.
    #[arg(long, value_name = "PATH")]
    pub json_report: Option<PathBuf>,
    /// Optional atomic low-cardinality JSON progress heartbeat file path.
    #[arg(long, value_name = "PATH")]
    pub progress_file: Option<PathBuf>,
}

#[derive(Args, Clone, Debug)]
pub struct ScaleGateFullArgs {
    /// Read-only source Trove SQLite database file path (acquired strictly via online backup).
    #[arg(long = "db", value_name = "READONLY_SRC")]
    pub db: PathBuf,
    /// Output path for structured `gate_verdict.json` containing all 7 §6.6 metrics.
    #[arg(long = "output", value_name = "VERDICT_JSON")]
    pub output: PathBuf,
    /// Optional source CAS root (copied strictly read-only into private writable CAS staging).
    #[arg(long, value_name = "DIR")]
    pub cas_root: Option<PathBuf>,
    /// Target workspace ID (auto-discovered from baseline snapshot when omitted).
    #[arg(long, value_name = "ID")]
    pub space_id: Option<String>,
    /// Optional mounted FSKit volume directory used to measure live mount lookup/getattr P99.
    /// When omitted, `mount_hot_lookup_p99_ms` is reported as unmeasured (failed unless waived)
    /// while offline `CatalogStore` diagnostics are recorded separately.
    #[arg(long, value_name = "DIR")]
    pub mount_point: Option<PathBuf>,
    /// Explicit flat directory path to cold-list (e.g. `date-type/2026-11-07/video`).
    #[arg(long, value_name = "PATH")]
    pub flat_dir: Option<String>,
    /// Repeatable explicit nested directory paths for cold first-page timing (at least 2 required
    /// for §6.6 compliance, e.g. `date-type/2026-09-01/other` and `native/<provider>/<creator>`).
    #[arg(long = "nested-dir", value_name = "PATH", action = ArgAction::Append)]
    pub nested_dirs: Vec<String>,
    /// Synthetic batch size for live incremental refresh (1..=180).
    #[arg(long, default_value_t = 12, value_parser = parse_live_batch_size)]
    pub live_batch_size: usize,
    /// Target work batch size for pure metadata ext/summary enrichment (1..=100).
    #[arg(long, default_value_t = 100, value_parser = parse_ext_batch_size)]
    pub ext_batch_size: usize,
    /// Number of hot lookup/getattr samples distributed across all 5 views.
    #[arg(long, default_value_t = 128, value_parser = parse_lookup_samples)]
    pub lookup_samples: usize,
    /// Optional explicit run ID recorded in every metric verdict.
    #[arg(long, value_name = "ID")]
    pub run_id: Option<String>,
    /// Explicitly record a waived metric exception (`<metric_name>=<reason>`, repeatable).
    #[arg(long = "waive", value_name = "METRIC=REASON", action = ArgAction::Append)]
    pub waives: Vec<String>,
    /// Optional atomic low-cardinality JSON progress heartbeat file path.
    #[arg(long, value_name = "PATH")]
    pub progress_file: Option<PathBuf>,
}

fn parse_live_batch_size(raw: &str) -> Result<usize, String> {
    let n: usize = raw.parse().map_err(|_| "expected integer 1..=180")?;
    if (1..=180).contains(&n) {
        Ok(n)
    } else {
        Err("live_batch_size must be in 1..=180".into())
    }
}

fn parse_ext_batch_size(raw: &str) -> Result<usize, String> {
    let n: usize = raw.parse().map_err(|_| "expected integer 1..=100")?;
    if (1..=100).contains(&n) {
        Ok(n)
    } else {
        Err("ext_batch_size must be in 1..=100".into())
    }
}

fn parse_lookup_samples(raw: &str) -> Result<usize, String> {
    let n: usize = raw.parse().map_err(|_| "expected integer 1..=2048")?;
    if (1..=2048).contains(&n) {
        Ok(n)
    } else {
        Err("lookup_samples must be in 1..=2048".into())
    }
}

fn parse_waives(entries: &[String]) -> Result<BTreeMap<String, String>, BoxError> {
    let mut map = BTreeMap::new();
    for entry in entries {
        let Some((name, reason)) = entry.split_once('=') else {
            return Err(format!("invalid --waive {entry:?}: expected METRIC=REASON").into());
        };
        let name = name.trim();
        let reason = reason.trim();
        if name.is_empty() || reason.is_empty() {
            return Err(
                format!("invalid --waive {entry:?}: metric and reason must be non-empty").into(),
            );
        }
        map.insert(name.to_owned(), reason.to_owned());
    }
    Ok(map)
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SqlExplainCheck {
    pub name: String,
    pub passed: bool,
    pub required_index: Option<String>,
    pub plan_lines: Vec<String>,
    pub forbidden_hits: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RefreshDecisionCheck {
    pub name: String,
    pub view: String,
    pub observed_scope: String,
    pub expected_scope: String,
    pub dirty_subtrees: Option<usize>,
    pub generation_before: i64,
    pub generation_after: i64,
    pub exact_new_leaf_verified: Option<bool>,
    pub enforced: bool,
    pub passed: bool,
    pub detail: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ScaleGateFastReport {
    pub schema_version: u32,
    pub seed: u64,
    pub fixture_build_ms: f64,
    pub gate_exec_ms: f64,
    pub total_ms: f64,
    pub enforce_objects_local: bool,
    pub observed_objects_scope: String,
    pub sql_explain_checks: Vec<SqlExplainCheck>,
    pub refresh_decision_checks: Vec<RefreshDecisionCheck>,
    pub passed: bool,
    pub failed_checks: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ViewMaterializeSummary {
    pub view_name: String,
    pub materialize_ms: f64,
    pub directory_count: usize,
    pub file_count: usize,
    pub top_level_count: usize,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct GateMetricVerdict {
    pub name: String,
    pub value: Option<f64>,
    pub threshold: f64,
    pub comparator: String,
    pub unit: String,
    pub samples: usize,
    pub measurement_point: String,
    pub passed: bool,
    pub waived_exception: Option<String>,
    pub run_id: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct GateVerdictReport {
    pub schema_version: u32,
    pub run_id: String,
    pub baseline_workspace_id: String,
    pub baseline_epoch: String,
    pub baseline_head: i64,
    pub baseline_change_head: i64,
    pub snapshot_ms: f64,
    pub views_covered: Vec<String>,
    pub view_reports: Vec<ViewMaterializeSummary>,
    pub observed_live_refresh_scopes: BTreeMap<String, String>,
    pub observed_ext_enrichment_scopes: BTreeMap<String, String>,
    pub catalog_hot_lookup_p99_ms: Option<f64>,
    pub catalog_hot_getattr_p99_ms: Option<f64>,
    pub metrics: Vec<GateMetricVerdict>,
    pub peak_rss_mib: Option<f64>,
    pub peak_wal_mib: f64,
    pub max_retiring_generations: usize,
    pub all_required_present: bool,
    pub passed: bool,
    pub failed_metrics: Vec<String>,
    pub total_ms: f64,
}

struct SplitMix64 {
    state: u64,
}

impl SplitMix64 {
    fn new(seed: u64) -> Self {
        Self {
            state: seed.wrapping_add(0x9E37_79B9_7F4A_7C15),
        }
    }

    fn next_u64(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn next_usize(&mut self, bound: usize) -> usize {
        (self.next_u64() as usize) % bound.max(1)
    }
}

fn scope_label(decision: &DerivedRefresh) -> &'static str {
    match decision {
        DerivedRefresh::Unchanged(_) => "Unchanged",
        DerivedRefresh::Partial { .. } => "Partial",
        DerivedRefresh::Full(_) => "Full",
    }
}

/// Detect forbidden full table/alias scans (`SCAN <table>`, `SCAN <alias>`, `SCAN TABLE ...`)
/// or unexpected temporary B-trees in SQLite `EXPLAIN QUERY PLAN` output.
/// Only `SCAN CONSTANT ROW`, `SCAN SUBQUERY <n>`, and CTEs explicitly introduced by
/// `MATERIALIZE <name>` / `CO-ROUTINE <name>` in the same plan are exempt.
pub(super) fn detect_forbidden_plan_patterns(
    plan_lines: &[String],
    allow_order_by_temp_btree: bool,
) -> Vec<String> {
    let mut materialized_ctes = BTreeSet::new();
    for line in plan_lines {
        let upper = line.trim().to_ascii_uppercase();
        if let Some(rest) = upper
            .strip_prefix("MATERIALIZE ")
            .or_else(|| upper.strip_prefix("CO-ROUTINE "))
            && let Some(name) = rest.split_whitespace().next()
        {
            materialized_ctes.insert(name.trim_matches('"').to_owned());
        }
    }

    let mut hits = Vec::new();
    for line in plan_lines {
        let upper = line.trim().to_ascii_uppercase();
        if upper.contains("USE TEMP B-TREE") {
            let is_expected_order_by =
                allow_order_by_temp_btree && upper == "USE TEMP B-TREE FOR ORDER BY";
            if !is_expected_order_by {
                hits.push(format!("unexpected_temp_btree: {line}"));
            }
        }
        // Check `SCAN ...` anywhere at the start of a plan node (including after `|--` / ``--` prefixes).
        let normalized = upper.trim_start_matches(['|', '`', '-', ' ', '\t']).trim();
        if let Some(rest) = normalized.strip_prefix("SCAN ") {
            let mut words = rest.split_whitespace();
            let first = words.next().unwrap_or("");
            let second = words.next().unwrap_or("");
            let is_constant_row = first == "CONSTANT" && second == "ROW";
            let is_subquery = first == "SUBQUERY";
            let target = if first == "TABLE" { second } else { first }.trim_matches('"');
            let is_materialized_cte = !target.is_empty() && materialized_ctes.contains(target);
            if !is_constant_row && !is_subquery && !is_materialized_cte {
                hits.push(format!("unexpected_full_scan: {line}"));
            }
        }
    }
    hits
}

/// Pure deterministic §6.6 gate verdict evaluator (tested directly for missing metrics,
/// threshold failures, and explicit waivers).
#[allow(clippy::too_many_arguments)]
pub(super) fn evaluate_gate_verdict(
    run_id: String,
    baseline: &BaselineWorkspace,
    snapshot_ms: f64,
    views_covered: Vec<String>,
    view_reports: Vec<ViewMaterializeSummary>,
    observed_live_refresh_scopes: BTreeMap<String, String>,
    observed_ext_enrichment_scopes: BTreeMap<String, String>,
    catalog_hot_lookup_p99_ms: Option<f64>,
    catalog_hot_getattr_p99_ms: Option<f64>,
    mut metrics: Vec<GateMetricVerdict>,
    waives: &BTreeMap<String, String>,
    peak_rss_mib: Option<f64>,
    peak_wal_mib: f64,
    max_retiring_generations: usize,
    total_ms: f64,
) -> GateVerdictReport {
    for metric in &mut metrics {
        if let Some(reason) = waives.get(&metric.name) {
            metric.waived_exception = Some(reason.clone());
        }
    }

    let present_names: BTreeSet<&str> = metrics.iter().map(|m| m.name.as_str()).collect();
    let covered_views: BTreeSet<&str> = views_covered.iter().map(String::as_str).collect();

    let mut failed_metrics = Vec::new();
    let mut all_required_present = true;

    for required_view in REQUIRED_FIVE_VIEWS {
        if !covered_views.contains(required_view) {
            all_required_present = false;
            failed_metrics.push(format!("missing_view:{required_view}"));
        }
    }

    for required_metric in REQUIRED_SECTION_6_6_METRICS {
        if !present_names.contains(required_metric) {
            all_required_present = false;
            failed_metrics.push(format!("missing_metric:{required_metric}"));
        }
    }

    for metric in &metrics {
        let ok = (metric.value.is_some() && metric.passed) || metric.waived_exception.is_some();
        if !ok {
            failed_metrics.push(metric.name.clone());
        }
    }

    let passed = all_required_present && failed_metrics.is_empty();
    GateVerdictReport {
        schema_version: 1,
        run_id,
        baseline_workspace_id: baseline.workspace_id.clone(),
        baseline_epoch: baseline.epoch.clone(),
        baseline_head: baseline.head,
        baseline_change_head: baseline.change_head,
        snapshot_ms,
        views_covered,
        view_reports,
        observed_live_refresh_scopes,
        observed_ext_enrichment_scopes,
        catalog_hot_lookup_p99_ms,
        catalog_hot_getattr_p99_ms,
        metrics,
        peak_rss_mib,
        peak_wal_mib,
        max_retiring_generations,
        all_required_present,
        passed,
        failed_metrics,
        total_ms,
    }
}

fn synthetic_provider_specs() -> Result<Vec<ProviderViewSpec>, BoxError> {
    let spec_a: ProviderViewSpec = serde_json::from_value(serde_json::json!({
        "id": "provider-a",
        "label": "Provider A",
        "short_code": "pa",
        "layout": "creator_works",
        "creator_role": "creator",
        "date_source_label": { "code": "pa", "separator": ".", "max_chars": 18 }
    }))?;
    let spec_b: ProviderViewSpec = serde_json::from_value(serde_json::json!({
        "id": "provider-b",
        "label": "Provider B",
        "short_code": "pb",
        "layout": "source_tree",
        "date_source_label": { "code": "pb", "separator": ".", "max_chars": 18 }
    }))?;
    Ok(vec![spec_a, spec_b])
}

async fn build_skewed_synthetic_library(
    db_path: &Path,
    seed: u64,
    progress: &ProgressEmitter,
) -> Result<(String, Vec<ProviderViewSpec>, String, String), BoxError> {
    let space_id = "scale-gate-fast".to_owned();
    let sqlite_url = sqlite_rwc_url(db_path)?;
    Store::migrate(&sqlite_url).await?;
    let owner = Owner::open_existing(&sqlite_url).await?;
    let client = Client::direct(owner.clone());
    let library = Library::local(owner.clone(), &space_id);
    library.catalog().initialize().await?;

    let providers = synthetic_provider_specs()?;
    let mut rng = SplitMix64::new(seed);

    // 1. Seed skewed creators: creator-00 is hot (~60%), creator-01..05 are cold (~40%).
    let creator_names = [
        "creator-hot",
        "creator-cold-1",
        "creator-cold-2",
        "creator-cold-3",
        "creator-cold-4",
        "creator-cold-5",
    ];
    let mut author_muts = Vec::with_capacity(creator_names.len());
    for (idx, name) in creator_names.iter().enumerate() {
        let ext = ExternalId {
            namespace: "provider-a:author".into(),
            value: (*name).to_owned(),
        };
        let key = ext.key()?;
        let mut props = ItemProperties::new();
        props.insert(SOURCE_PROVIDER.into(), "provider-a".into());
        props.insert(SOURCE_KEY.into(), key.into());
        author_muts.push(record_mutation(
            format!("author-{idx}"),
            Record {
                type_id: PUBLIC_IDENTITY_TYPE.into(),
                title: (*name).to_owned(),
                external_id: Some(ext),
                properties: props,
            },
        )?);
    }
    let author_receipt = library
        .apply(format!("sg-authors:{seed}"), None, author_muts)
        .await?;
    let author_ids: Vec<String> = (0..creator_names.len())
        .map(|i| author_receipt.created_items[&format!("author-{i}")].clone())
        .collect();
    let hot_author_id = author_ids[0].clone();

    // Days in UTC+8: 2026-12-03 is hot (~65%), remaining 5 days are cold (~35%).
    // Base UTC ms for 2026-12-03T04:00:00Z = 1_796_270_400_000 (UTC+8 2026-12-03 12:00).
    let day_timestamps: [i64; 6] = [
        1_796_270_400_000, // 2026-12-03 (hot)
        1_796_184_000_000, // 2026-12-02
        1_796_097_600_000, // 2026-12-01
        1_796_011_200_000, // 2026-11-30
        1_795_924_800_000, // 2026-11-29
        1_795_838_400_000, // 2026-11-28
    ];

    // 2. Seed 48 skewed works + 60 artifacts + 68 files + 18 source locations in bounded batches.
    let mut mutations = Vec::new();
    let mut batch_idx = 0usize;
    let mut sample_ext_key = String::new();
    let mut created_work_bodies: Vec<(String, String)> = Vec::new();

    for w_idx in 0..48usize {
        let provider = if w_idx < 30 {
            "provider-a"
        } else if w_idx < 40 {
            "provider-b"
        } else {
            "local"
        };
        let day_ms = if rng.next_usize(100) < 65 {
            day_timestamps[0]
        } else {
            day_timestamps[1 + rng.next_usize(day_timestamps.len() - 1)]
        };
        let pub_ms = day_ms - ((w_idx as i64) * 60_000);
        let rated = w_idx % 3 == 0;
        let is_video = rng.next_usize(100) < 55;
        let media_kind = if is_video {
            MediaKind::Video
        } else {
            MediaKind::Image
        };
        let (mime, ext_suffix) = if is_video {
            ("video/mp4", "mp4")
        } else {
            ("image/jpeg", "jpg")
        };

        let w_temp = format!("sg-w-{w_idx}");
        let work_ext = ExternalId {
            namespace: format!("{provider}:work"),
            value: format!("sg-work-{w_idx:04}"),
        };
        let work_key = work_ext.key()?;
        if w_idx == 0 {
            sample_ext_key = work_key.clone();
        }
        let mut w_props = fact_properties(&Facts {
            source: Some(SourceFacts {
                provider: Some(provider.to_owned()),
                key: work_key.clone(),
            }),
            times: vec![TimeFact {
                field: TimeField::Published,
                raw: Some(TimeInput::EpochMilliseconds(pub_ms)),
                source_record: FactOrigin {
                    source_key: work_key,
                    field: "/published".into(),
                },
                import_event_id: None,
                precision: TimePrecision::Minute,
                zone_origin: ZoneOrigin::Epoch,
                value: TimeValue::Instant { utc_ms: pub_ms },
            }],
            ..Facts::default()
        })?;
        if rated {
            w_props.insert(RATING100.into(), (60 + (w_idx as i64 % 40)).into());
        }
        mutations.push(record_mutation(
            w_temp.clone(),
            Record {
                type_id: WORK_TYPE.into(),
                title: format!("Skewed Synthetic Work {w_idx:04}"),
                external_id: Some(work_ext.clone()),
                properties: w_props,
            },
        )?);

        if provider == "provider-a" {
            let author_id = if rng.next_usize(100) < 60 {
                &author_ids[0]
            } else {
                &author_ids[1 + rng.next_usize(author_ids.len() - 1)]
            };
            let mut edge_props = ItemProperties::new();
            edge_props.insert(SOURCE_PROPERTY.into(), provider.into());
            edge_props.insert(CONFIRMED_PROPERTY.into(), true.into());
            edge_props.insert(ROLE_PROPERTY.into(), "creator".into());
            mutations.push(ItemMutation::Link {
                temp_id: format!("sg-auth-{w_idx}"),
                parent: ItemRef::Id(author_id.clone()),
                child: ItemRef::Temp(w_temp.clone()),
                relation: AUTHORED_RELATION.into(),
                types: Vec::new(),
                name: String::new(),
                properties: edge_props,
                order: ItemOrderTarget::End,
            });
        }

        let artifact_count = if w_idx < 12 { 2 } else { 1 };
        for a_sub in 0..artifact_count {
            let a_temp = format!("sg-a-{w_idx}-{a_sub}");
            let f_temp = format!("sg-f-{w_idx}-{a_sub}");
            let file_name = format!("item-{w_idx:04}-{a_sub}.{ext_suffix}");
            let art_ext = ExternalId {
                namespace: format!("{provider}:art"),
                value: format!("sg-art-{w_idx:04}-{a_sub}"),
            };
            let art_key = art_ext.key()?;
            let file_ext = ExternalId {
                namespace: format!("file:{provider}"),
                value: format!("sg-art-{w_idx:04}-{a_sub}:original"),
            };
            let file_key = file_ext.key()?;
            let rel_path = if provider == "provider-b" {
                let bucket = if w_idx % 4 != 0 {
                    "albums/hot"
                } else {
                    "albums/cold"
                };
                Some(format!("{bucket}/{file_name}"))
            } else if provider == "local" {
                Some(format!("archive/2026/{file_name}"))
            } else {
                None
            };

            let mut a_props = fact_properties(&Facts {
                source: Some(SourceFacts {
                    provider: Some(provider.to_owned()),
                    key: art_key.clone(),
                }),
                times: vec![
                    TimeFact {
                        field: TimeField::FirstImport,
                        raw: Some(TimeInput::EpochMilliseconds(day_ms)),
                        source_record: FactOrigin {
                            source_key: art_key.clone(),
                            field: "/first_import".into(),
                        },
                        import_event_id: None,
                        precision: TimePrecision::Fraction { digits: 3 },
                        zone_origin: ZoneOrigin::Epoch,
                        value: TimeValue::Instant { utc_ms: day_ms },
                    },
                    TimeFact {
                        field: TimeField::LatestImport,
                        raw: Some(TimeInput::EpochMilliseconds(day_ms)),
                        source_record: FactOrigin {
                            source_key: art_key,
                            field: "/latest_import".into(),
                        },
                        import_event_id: None,
                        precision: TimePrecision::Fraction { digits: 3 },
                        zone_origin: ZoneOrigin::Epoch,
                        value: TimeValue::Instant { utc_ms: day_ms },
                    },
                ],
                media: Some(MediaFacts {
                    kind: media_kind,
                    mime: Some(mime.into()),
                    role: MediaRole::Primary,
                    display_unit_ref: None,
                    page_ordinal: Some((a_sub + 1) as i64),
                }),
                presentation: Some(PresentationFacts {
                    original_name: Some(file_name.clone()),
                    provider_work_id: Some(work_ext.value.clone()),
                    provider_file_id: Some(art_ext.value.clone()),
                    binding_key: Some(art_ext.value.clone()),
                    ..PresentationFacts::default()
                }),
                ..Facts::default()
            })?;
            if let Some(rel) = rel_path.as_deref() {
                a_props.insert(SOURCE_REL_PATH.into(), rel.into());
            }

            let mut f_props = ItemProperties::new();
            f_props.insert(EXTERNAL_ID_PROPERTY.into(), file_key.clone().into());
            f_props.insert(SOURCE_PROVIDER.into(), provider.into());
            f_props.insert(VARIANT_KEY.into(), "original".into());

            let mut rep_props = fact_properties(&Facts {
                source: Some(SourceFacts {
                    provider: Some(provider.to_owned()),
                    key: file_key,
                }),
                media: Some(MediaFacts {
                    kind: media_kind,
                    mime: Some(mime.into()),
                    role: MediaRole::Primary,
                    display_unit_ref: None,
                    page_ordinal: Some((a_sub + 1) as i64),
                }),
                presentation: Some(PresentationFacts {
                    original_name: Some(file_name.clone()),
                    provider_work_id: Some(work_ext.value.clone()),
                    provider_file_id: Some(art_ext.value.clone()),
                    binding_key: Some(format!("{}:original", art_ext.value)),
                    ..PresentationFacts::default()
                }),
                ..Facts::default()
            })?;
            rep_props.insert(VARIANT_KEY.into(), "original".into());
            rep_props.insert(IS_PREFERRED.into(), true.into());
            rep_props.insert(SOURCE_PROPERTY.into(), provider.into());
            rep_props.insert(CONFIRMED_PROPERTY.into(), true.into());

            let hash = blake3::hash(format!("sg-blob-{seed}-{w_idx}-{a_sub}").as_bytes())
                .to_hex()
                .to_string();

            mutations.push(record_mutation(
                a_temp.clone(),
                Record {
                    type_id: ARTIFACT_TYPE.into(),
                    title: file_name.clone(),
                    external_id: Some(art_ext),
                    properties: a_props,
                },
            )?);
            mutations.push(ItemMutation::Create {
                temp_id: f_temp.clone(),
                kind: ItemContentKind::File,
                types: vec![CATALOG_TYPE.into(), FILE_TYPE.into()],
                title: file_name.clone(),
                properties: f_props,
                file: Some(ItemFile {
                    hash,
                    size: 4096 + (w_idx as u64 * 17),
                    media_type: mime.into(),
                }),
            });
            mutations.push(ItemMutation::Link {
                temp_id: format!("sg-ha-{w_idx}-{a_sub}"),
                parent: ItemRef::Temp(w_temp.clone()),
                child: ItemRef::Temp(a_temp.clone()),
                relation: WORK_ARTIFACT_RELATION.into(),
                types: Vec::new(),
                name: String::new(),
                properties: ItemProperties::new(),
                order: ItemOrderTarget::End,
            });
            mutations.push(ItemMutation::Link {
                temp_id: format!("sg-rep-{w_idx}-{a_sub}"),
                parent: ItemRef::Temp(a_temp.clone()),
                child: ItemRef::Temp(f_temp),
                relation: ARTIFACT_FILE_RELATION.into(),
                types: Vec::new(),
                name: file_name.clone(),
                properties: rep_props,
                order: ItemOrderTarget::End,
            });

            if let Some(rel) = rel_path {
                let loc_temp = format!("sg-loc-{w_idx}-{a_sub}");
                let loc_ext = ExternalId {
                    namespace: format!("{provider}:loc"),
                    value: format!("loc-{w_idx:04}-{a_sub}"),
                };
                let loc_key = loc_ext.key()?;
                let mut loc_props = ItemProperties::new();
                loc_props.insert(SOURCE_PROVIDER.into(), provider.into());
                loc_props.insert(SOURCE_KEY.into(), loc_key.into());
                loc_props.insert(SOURCE_ROOT_ID.into(), format!("root-{provider}").into());
                loc_props.insert(SOURCE_REL_PATH.into(), rel.clone().into());
                loc_props.insert(SOURCE_PARENT_DIR.into(), source_parent_dir(&rel).into());
                loc_props.insert(
                    SOURCE_DIR_COMPONENTS.into(),
                    serde_json::to_value(source_directory_components(&rel))?,
                );
                mutations.push(record_mutation(
                    loc_temp.clone(),
                    Record {
                        type_id: SOURCE_LOCATION_TYPE.into(),
                        title: rel,
                        external_id: Some(loc_ext),
                        properties: loc_props,
                    },
                )?);
                mutations.push(ItemMutation::Link {
                    temp_id: format!("sg-loc-edge-{w_idx}-{a_sub}"),
                    parent: ItemRef::Temp(a_temp),
                    child: ItemRef::Temp(loc_temp),
                    relation: LOCATED_AT_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: ItemProperties::new(),
                    order: ItemOrderTarget::End,
                });
            }
        }

        if w_idx < 4 {
            let body_temp = format!("sg-body-{w_idx}");
            mutations.push(work_body_mutation(
                body_temp.clone(),
                format!("Skewed Work {w_idx:04} body"),
                Some("plain"),
            )?);
            mutations.push(ItemMutation::Link {
                temp_id: format!("sg-has-body-{w_idx}"),
                parent: ItemRef::Temp(w_temp),
                child: ItemRef::Temp(body_temp.clone()),
                relation: HAS_BODY_RELATION.into(),
                types: Vec::new(),
                name: String::new(),
                properties: ItemProperties::new(),
                order: ItemOrderTarget::End,
            });
            created_work_bodies.push((
                body_temp,
                format!("Long synthetic narrative body #{w_idx}. ").repeat(60),
            ));
        }

        if mutations.len() >= 120 {
            let receipt = library
                .apply(
                    format!("sg-seed:{seed}:{batch_idx}"),
                    None,
                    std::mem::take(&mut mutations),
                )
                .await?;
            for (temp, text) in std::mem::take(&mut created_work_bodies) {
                if let Some(body_id) = receipt.created_items.get(&temp) {
                    let key = ItemBodyKey {
                        space: library.space(),
                        item_id: body_id.clone(),
                    };
                    let cur = client.item_body_get(key.clone()).await?;
                    client
                        .item_body_edit(EditItemBody {
                            key,
                            command_id: format!("sg-body-edit:{seed}:{temp}"),
                            expected_version: Some(cur.state.applied_version),
                            text,
                        })
                        .await?;
                }
            }
            batch_idx += 1;
            progress.emit_tick(
                "fixture_build",
                None,
                (w_idx + 1) as u64,
                batch_idx as u64,
                Some("seeding"),
            );
        }
    }
    if !mutations.is_empty() {
        let receipt = library
            .apply(format!("sg-seed:{seed}:{batch_idx}"), None, mutations)
            .await?;
        for (temp, text) in created_work_bodies {
            if let Some(body_id) = receipt.created_items.get(&temp) {
                let key = ItemBodyKey {
                    space: library.space(),
                    item_id: body_id.clone(),
                };
                let cur = client.item_body_get(key.clone()).await?;
                client
                    .item_body_edit(EditItemBody {
                        key,
                        command_id: format!("sg-body-edit:{seed}:{temp}"),
                        expected_version: Some(cur.state.applied_version),
                        text,
                    })
                    .await?;
            }
        }
    }

    save_daily_views(&library, &providers).await?;
    owner.close().await?;

    Ok((space_id, providers, hot_author_id, sample_ext_key))
}

fn run_sqlite_analyze(db_path: &Path) -> Result<(), BoxError> {
    let conn = rusqlite::Connection::open_with_flags(
        db_path,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    conn.busy_timeout(Duration::from_secs(30))?;
    conn.execute_batch("ANALYZE;")?;
    conn.close()
        .map_err(|(_, err)| -> BoxError { format!("close after ANALYZE failed: {err}").into() })?;
    Ok(())
}

fn explain_sql_lines(
    conn: &rusqlite::Connection,
    sql: &str,
    params: &[&dyn rusqlite::ToSql],
) -> Result<Vec<String>, BoxError> {
    let explain_sql = format!("EXPLAIN QUERY PLAN {sql}");
    let mut stmt = conn.prepare(&explain_sql)?;
    let rows = stmt
        .query_map(params, |row| row.get::<_, String>(3))?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(rows)
}

struct FastExplainContext<'a> {
    db_path: &'a Path,
    store: &'a Store,
    space: &'a ItemSpaceKey,
    mount_id: &'a str,
    sample_gen_seq: i64,
    sample_parent_inode: i64,
    sample_child_inode: i64,
    sample_child_name: &'a str,
    sample_ext_key: &'a str,
}

async fn run_fast_sql_explain_checks(
    ctx: &FastExplainContext<'_>,
) -> Result<Vec<SqlExplainCheck>, BoxError> {
    let mut checks = Vec::new();

    // 1–5. VFS and adjacency-index pagination SQL EXPLAIN QUERY PLAN assertions built via SeaQuery.
    // Scoped synchronously so non-Send rusqlite references are dropped before any `.await`.
    {
        let conn = open_sqlite_readonly(ctx.db_path)?;
        let edge_sample_query = Query::select()
            .columns([
                Alias::new("space_id"),
                Alias::new("parent_key"),
                Alias::new("child_key"),
                Alias::new("relation_id"),
            ])
            .from(Alias::new("weft_item_edge"))
            .and_where(Expr::col(Alias::new("alive")).eq(1_i64))
            .limit(1)
            .to_owned();
        let (edge_sample_sql, edge_sample_params) = sea_select_to_rusqlite(&edge_sample_query)?;
        let edge_sample_refs: Vec<&dyn rusqlite::ToSql> = edge_sample_params
            .iter()
            .map(|v| v as &dyn rusqlite::ToSql)
            .collect();
        let (sample_space_pk, sample_parent_key, sample_child_key, sample_rel_id): (
            i64,
            i64,
            i64,
            i64,
        ) = conn.query_row(&edge_sample_sql, edge_sample_refs.as_slice(), |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
        })?;

        let vfs_lookup_q = Query::select()
            .columns([
                Alias::new("child_inode"),
                Alias::new("name"),
                Alias::new("kind"),
                Alias::new("file_id"),
                Alias::new("native_incarnation"),
            ])
            .from(Alias::new("weft_mount_vfs_entry"))
            .and_where(Expr::col(Alias::new("mount_id")).eq(ctx.mount_id))
            .and_where(Expr::col(Alias::new("gen")).eq(ctx.sample_gen_seq))
            .and_where(Expr::col(Alias::new("parent_inode")).eq(ctx.sample_parent_inode))
            .and_where(Expr::col(Alias::new("name")).eq(ctx.sample_child_name))
            .to_owned();

        let vfs_readdir_q = Query::select()
            .columns([
                Alias::new("child_inode"),
                Alias::new("sort_order"),
                Alias::new("name"),
                Alias::new("kind"),
            ])
            .from(Alias::new("weft_mount_vfs_entry"))
            .and_where(Expr::col(Alias::new("mount_id")).eq(ctx.mount_id))
            .and_where(Expr::col(Alias::new("gen")).eq(ctx.sample_gen_seq))
            .and_where(Expr::col(Alias::new("parent_inode")).eq(ctx.sample_parent_inode))
            .and_where(Expr::col(Alias::new("sort_order")).gt(-1_i64))
            .order_by(Alias::new("sort_order"), Order::Asc)
            .order_by(Alias::new("child_inode"), Order::Asc)
            .limit(129)
            .to_owned();

        let vfs_getattr_q = Query::select()
            .columns([
                Alias::new("child_inode"),
                Alias::new("kind"),
                Alias::new("size"),
                Alias::new("mtime_ns"),
                Alias::new("link_count"),
            ])
            .from(Alias::new("weft_mount_vfs_entry"))
            .and_where(Expr::col(Alias::new("mount_id")).eq(ctx.mount_id))
            .and_where(Expr::col(Alias::new("child_inode")).eq(ctx.sample_child_inode))
            .to_owned();

        let edge_children_q = Query::select()
            .columns([
                Alias::new("edge_id"),
                Alias::new("child_key"),
                Alias::new("position"),
            ])
            .from(Alias::new("weft_item_edge"))
            .and_where(Expr::col(Alias::new("space_id")).eq(sample_space_pk))
            .and_where(Expr::col(Alias::new("parent_key")).eq(sample_parent_key))
            .and_where(Expr::col(Alias::new("relation_id")).eq(sample_rel_id))
            .and_where(Expr::col(Alias::new("alive")).eq(1_i64))
            .order_by(Alias::new("position"), Order::Asc)
            .order_by(Alias::new("edge_id"), Order::Asc)
            .limit(64)
            .to_owned();

        let edge_parents_q = Query::select()
            .columns([Alias::new("edge_id"), Alias::new("parent_key")])
            .from(Alias::new("weft_item_edge"))
            .and_where(Expr::col(Alias::new("space_id")).eq(sample_space_pk))
            .and_where(Expr::col(Alias::new("child_key")).eq(sample_child_key))
            .and_where(Expr::col(Alias::new("alive")).eq(1_i64))
            .and_where(Expr::col(Alias::new("relation_id")).eq(sample_rel_id))
            .order_by(Alias::new("edge_id"), Order::Asc)
            .limit(64)
            .to_owned();

        let sql_specs = [
            ("vfs_lookup", "weft_mount_vfs_lookup", vfs_lookup_q),
            ("vfs_readdir_page", "weft_mount_vfs_readdir", vfs_readdir_q),
            (
                "vfs_getattr",
                "sqlite_autoindex_weft_mount_vfs_entry_1",
                vfs_getattr_q,
            ),
            ("edge_children_page", "weft_item_children", edge_children_q),
            ("edge_parents_page", "weft_item_parents", edge_parents_q),
        ];

        for (name, required_index, select) in sql_specs {
            let (sql, values) = sea_select_to_rusqlite(&select)?;
            let param_refs: Vec<&dyn rusqlite::ToSql> =
                values.iter().map(|v| v as &dyn rusqlite::ToSql).collect();
            let plan_lines = explain_sql_lines(&conn, &sql, &param_refs)?;
            let mut forbidden_hits = detect_forbidden_plan_patterns(&plan_lines, false);
            let has_index = plan_lines
                .iter()
                .any(|line| line.contains("SEARCH") && line.contains(required_index));
            if !has_index {
                forbidden_hits.push(format!(
                    "missing expected index {required_index} in plan: {plan_lines:?}"
                ));
            }
            checks.push(SqlExplainCheck {
                name: name.to_owned(),
                passed: forbidden_hits.is_empty(),
                required_index: Some(required_index.to_owned()),
                plan_lines,
                forbidden_hits,
            });
        }
    }

    // 6–9. Production weft-storage indexed pagination and EAV-seek queries via `Store::item_query_explain`.
    let query_specs: [(&str, ItemQuery, u32, Option<&str>, bool); 4] = [
        (
            "item_query_works_by_title",
            ItemQuery {
                scope: ItemQueryScope::All,
                predicate: ItemFilter {
                    types: vec![WORK_TYPE.into()],
                    properties: Vec::new(),
                }
                .into(),
                order: vec![ItemQueryOrder::Title {
                    direction: ItemSortDirection::Asc,
                }],
            },
            64,
            Some("weft_item_title"),
            false,
        ),
        (
            "item_query_source_location_parent_dir",
            ItemQuery {
                scope: ItemQueryScope::All,
                predicate: ItemFilter {
                    types: vec![SOURCE_LOCATION_TYPE.into()],
                    properties: vec![ItemPropertyFilter {
                        path: vec![SOURCE_PARENT_DIR.into()],
                        operator: ItemPropertyOperator::Eq,
                        value: ItemScalar::String("albums/hot".into()),
                    }],
                }
                .into(),
                order: vec![ItemQueryOrder::Title {
                    direction: ItemSortDirection::Asc,
                }],
            },
            64,
            Some("SEARCH candidate USING PRIMARY KEY"),
            // Equality seek returns the exact directory bucket via EAV PK, then sorts only matched rows.
            true,
        ),
        (
            "item_query_rated_works",
            ItemQuery {
                scope: ItemQueryScope::All,
                predicate: ItemFilter {
                    types: vec![WORK_TYPE.into()],
                    properties: vec![ItemPropertyFilter {
                        path: vec![RATING100.into()],
                        operator: ItemPropertyOperator::Gte,
                        value: ItemScalar::Integer(0),
                    }],
                }
                .into(),
                order: vec![ItemQueryOrder::Title {
                    direction: ItemSortDirection::Asc,
                }],
            },
            64,
            Some("weft_item_title"),
            false,
        ),
        (
            "item_query_external_id_lookup",
            ItemQuery {
                scope: ItemQueryScope::All,
                predicate: ItemFilter {
                    types: vec![WORK_TYPE.into()],
                    properties: vec![ItemPropertyFilter {
                        path: vec![EXTERNAL_ID_PROPERTY.into()],
                        operator: ItemPropertyOperator::Eq,
                        value: ItemScalar::String(ctx.sample_ext_key.to_owned()),
                    }],
                }
                .into(),
                order: Vec::new(),
            },
            2,
            Some("SEARCH candidate USING PRIMARY KEY"),
            // Exact external_id PK seek followed by canonical item_id tie-breaker sort on <= 2 rows.
            true,
        ),
    ];

    for (name, query, limit, required_marker, allow_order_by_temp) in query_specs {
        let plan_lines = ctx
            .store
            .item_query_explain(ctx.space, &query, "", limit)
            .await?;
        let mut forbidden_hits = detect_forbidden_plan_patterns(&plan_lines, allow_order_by_temp);
        if let Some(marker) = required_marker
            && !plan_lines.iter().any(|line| line.contains(marker))
        {
            forbidden_hits.push(format!(
                "missing expected indexed access {marker:?} in plan: {plan_lines:?}"
            ));
        }
        checks.push(SqlExplainCheck {
            name: name.to_owned(),
            passed: forbidden_hits.is_empty(),
            required_index: required_marker.map(str::to_owned),
            plan_lines,
            forbidden_hits,
        });
    }

    // 10. Production `Store::item_selection_explain` verifying exact selection count uses indexed access.
    let selection_count_req = ItemSelectionExplainRequest::Count {
        request: ItemSelectionCountRequest {
            scope: ItemSelectionScope {
                selection: ItemSelection::Query {
                    query: ItemQuery {
                        scope: ItemQueryScope::All,
                        predicate: ItemFilter {
                            types: vec![SOURCE_LOCATION_TYPE.into()],
                            properties: vec![ItemPropertyFilter {
                                path: vec![SOURCE_PARENT_DIR.into()],
                                operator: ItemPropertyOperator::Eq,
                                value: ItemScalar::String("albums/hot".into()),
                            }],
                        }
                        .into(),
                        order: Vec::new(),
                    },
                },
                groups: Vec::new(),
                unit_predicate: Default::default(),
                generation: "scale-gate-fast".into(),
            },
            mode: DateCountMode::Exact,
        },
    };
    let sel_plan = ctx
        .store
        .item_selection_explain(ctx.space, &selection_count_req)
        .await?;
    let mut sel_hits = detect_forbidden_plan_patterns(&sel_plan, false);
    let has_indexed_search = sel_plan.iter().any(|line| line.contains("SEARCH "));
    if !has_indexed_search {
        sel_hits.push(format!(
            "missing indexed SEARCH in selection explain plan: {sel_plan:?}"
        ));
    }
    checks.push(SqlExplainCheck {
        name: "item_selection_source_location_count".into(),
        passed: sel_hits.is_empty(),
        required_index: Some("SEARCH".into()),
        plan_lines: sel_plan,
        forbidden_hits: sel_hits,
    });

    Ok(checks)
}

fn current_gen_seq_and_ordinal(
    db_path: &Path,
    mount_id: &str,
    boundary_id: &str,
) -> Result<(i64, i64), BoxError> {
    let conn = open_sqlite_readonly(db_path)?;
    let query = Query::select()
        .columns([Alias::new("gen_seq"), Alias::new("gen_ordinal")])
        .from(Alias::new("weft_mount_derived"))
        .and_where(Expr::col(Alias::new("mount_id")).eq(mount_id))
        .and_where(Expr::col(Alias::new("boundary_id")).eq(boundary_id))
        .and_where(Expr::col(Alias::new("phase")).eq("current"))
        .to_owned();
    let (sql, params) = sea_select_to_rusqlite(&query)?;
    let refs: Vec<&dyn rusqlite::ToSql> =
        params.iter().map(|v| v as &dyn rusqlite::ToSql).collect();
    let pair = conn
        .query_row(&sql, refs.as_slice(), |row| {
            Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?))
        })
        .map_err(|err| {
            format!(
                "missing current generation in weft_mount_derived for boundary {boundary_id}: {err}"
            )
        })?;
    Ok(pair)
}

fn current_gen_ordinal(db_path: &Path, mount_id: &str, boundary_id: &str) -> Result<i64, BoxError> {
    Ok(current_gen_seq_and_ordinal(db_path, mount_id, boundary_id)?.1)
}

async fn plan_refresh_only(
    library: &Library,
    catalog: &CatalogStore,
    namespace: &Namespace,
    mount_id: &str,
    space: &ItemSpaceKey,
    boundary_id: &str,
    req: &DerivedMount,
) -> Result<(DerivedRefresh, DerivedBinding), BoxError> {
    let prev = current_binding(catalog, mount_id, boundary_id).await?;
    let snap = namespace.pin(&req.plan, space).await?;
    let decision = match snap.as_ref() {
        Some(pinned) => Box::pin(pinned.reader.plan_refresh(&prev, &pinned.input)).await?,
        None => {
            let state = library.state().await?;
            let target = DerivedInputVersion {
                space: space.clone(),
                version: (&state).into(),
            };
            Box::pin(namespace.plan_refresh(&prev, &target)).await?
        }
    };
    drop(snap);
    Ok((decision, prev))
}

#[allow(clippy::too_many_arguments)]
async fn apply_any_refresh(
    library: &Library,
    catalog: &CatalogStore,
    namespace: &Namespace,
    mount_id: &str,
    space: &ItemSpaceKey,
    boundary_id: &str,
    req: &DerivedMount,
    prev_root: Entry,
) -> Result<(String, Option<usize>, Entry), BoxError> {
    let prev = current_binding(catalog, mount_id, boundary_id).await?;
    let snap = namespace.pin(&req.plan, space).await?;
    let decision = match snap.as_ref() {
        Some(pinned) => Box::pin(pinned.reader.plan_refresh(&prev, &pinned.input)).await?,
        None => {
            let state = library.state().await?;
            let target = DerivedInputVersion {
                space: space.clone(),
                version: (&state).into(),
            };
            Box::pin(namespace.plan_refresh(&prev, &target)).await?
        }
    };
    let label = scope_label(&decision).to_owned();
    let (dirty_subtrees_len, next_root) = match decision {
        DerivedRefresh::Unchanged(_) => (Some(0), prev_root),
        DerivedRefresh::Partial {
            plan,
            dirty_directories,
            dirty_subtrees,
            root_append,
        } => {
            let n = dirty_subtrees.len();
            let candidate = catalog
                .begin_derived_using(mount_id, req, snap.as_ref())
                .await?;
            let next = Box::pin(catalog.complete_derived_using(
                mount_id,
                &candidate.binding,
                &plan,
                Some(DerivedReuse {
                    previous: &prev,
                    dirty_directories: &dirty_directories,
                    dirty_subtrees: &dirty_subtrees,
                    root_append: root_append.as_ref(),
                }),
                snap.as_ref(),
            ))
            .await?;
            let installed =
                Box::pin(install_generation(catalog, next, Some(prev_root.stamp()))).await?;
            (Some(n), installed)
        }
        DerivedRefresh::Full(plan) => {
            let candidate = catalog
                .begin_derived_using(mount_id, req, snap.as_ref())
                .await?;
            let next = Box::pin(catalog.complete_derived_using(
                mount_id,
                &candidate.binding,
                &plan,
                None,
                snap.as_ref(),
            ))
            .await?;
            let installed =
                Box::pin(install_generation(catalog, next, Some(prev_root.stamp()))).await?;
            (None, installed)
        }
    };
    drop(snap);
    Ok((label, dirty_subtrees_len, next_root))
}

pub async fn run(args: ScaleGateArgs) -> Result<serde_json::Value, BoxError> {
    match args.command {
        ScaleGateCommand::Fast(fast_args) => {
            let report = Box::pin(run_fast(fast_args)).await?;
            let value = serde_json::to_value(&report)?;
            if !report.passed {
                println!("{}", serde_json::to_string_pretty(&report)?);
                return Err(format!(
                    "scale-gate fast failed ({} check(s)): {}",
                    report.failed_checks.len(),
                    report.failed_checks.join(", ")
                )
                .into());
            }
            Ok(value)
        }
        ScaleGateCommand::Full(full_args) => {
            let report = Box::pin(run_full(full_args)).await?;
            let value = serde_json::to_value(&report)?;
            if !report.passed {
                println!("{}", serde_json::to_string_pretty(&report)?);
                return Err(format!(
                    "scale-gate full failed ({} metric/view issue(s)): {}",
                    report.failed_metrics.len(),
                    report.failed_metrics.join(", ")
                )
                .into());
            }
            Ok(value)
        }
    }
}

pub async fn run_fast(args: ScaleGateFastArgs) -> Result<ScaleGateFastReport, BoxError> {
    let total_start = Instant::now();
    let outputs = collect_optional_outputs(&[
        ("--json-report", args.json_report.as_deref()),
        ("--progress-file", args.progress_file.as_deref()),
    ]);
    validate_output_paths_disjoint(&outputs, &[], &[])?;

    let fixture_start = Instant::now();
    let dir = create_private_tempdir("trove-sg-fast-")?;
    let db_path = dir.path().join("scale-gate-fast.sqlite");
    let progress = ProgressEmitter::new(args.progress_file.clone(), Some(db_path.clone()));
    let _liveness =
        progress.start_liveness_heartbeat(Duration::from_millis(200), Duration::from_secs(2));
    progress.emit_transition("fixture_build", None, 0, 0, Some("seeding"));

    let (space_id, _providers, hot_author_id, sample_ext_key) = Box::pin(
        build_skewed_synthetic_library(&db_path, args.seed, &progress),
    )
    .await?;

    let sqlite_url = sqlite_rwc_url(&db_path)?;
    let owner = Owner::open_existing(&sqlite_url).await?;
    let client = Client::direct(owner.clone());
    let library = Library::local(owner.clone(), &space_id);
    let space = library.space();
    let store = Store::open_existing(&sqlite_url).await?;
    let namespace = Arc::new(Namespace::new(owner.clone()));
    let catalog = CatalogStore::initialize(&store)
        .await?
        .with_derived_namespace(Some(namespace.clone()));

    let root_receipt = library
        .apply(
            format!("sg-fast-mount-root:{}", args.seed),
            None,
            vec![ItemMutation::Create {
                temp_id: "root".into(),
                kind: ItemContentKind::Metadata,
                types: vec![DIRECTORY_TYPE.into()],
                title: "Scale Gate Fast Root".into(),
                properties: ItemProperties::new(),
                file: None,
            }],
        )
        .await?;
    let (uid, gid) = current_uid_gid(dir.path())?;
    let mount_id = uuid::Uuid::now_v7().to_string();
    catalog
        .create_mount(&MountConfig {
            mount_id: mount_id.clone(),
            space: space.clone(),
            root_item_id: root_receipt.created_items["root"].clone(),
            max_realized_entries: 8_000_000,
        })
        .await?;
    catalog.configure_attributes(&mount_id, uid, gid).await?;

    let views = load_all_five_views(&library).await?;
    let date_boundary = uuid::Uuid::now_v7().to_string();
    let native_boundary = uuid::Uuid::now_v7().to_string();
    let rated_boundary = uuid::Uuid::now_v7().to_string();
    let imported_boundary = uuid::Uuid::now_v7().to_string();
    let objects_boundary = uuid::Uuid::now_v7().to_string();

    let date_req = DerivedMount {
        boundary_id: date_boundary.clone(),
        parent: OccurrenceId::ROOT,
        name: "date-type".into(),
        plan: saved_plan(&views.date_type, &views.date_type.root)?,
    };
    let native_req = DerivedMount {
        boundary_id: native_boundary.clone(),
        parent: OccurrenceId::ROOT,
        name: "native".into(),
        plan: saved_plan(&views.native, &views.native.root)?,
    };
    let rated_req = DerivedMount {
        boundary_id: rated_boundary.clone(),
        parent: OccurrenceId::ROOT,
        name: "rated".into(),
        plan: saved_plan(&views.rated, &views.rated.root)?,
    };
    let imported_req = DerivedMount {
        boundary_id: imported_boundary.clone(),
        parent: OccurrenceId::ROOT,
        name: "imported-file".into(),
        plan: saved_plan(&views.imported_file, &views.imported_file.root)?,
    };
    let objects_req = DerivedMount {
        boundary_id: objects_boundary.clone(),
        parent: OccurrenceId::ROOT,
        name: "_objects".into(),
        plan: saved_plan(&views.objects, &views.objects.root)?,
    };

    let (date_root, _) = Box::pin(compile_into_catalog(
        &catalog, &namespace, &mount_id, &space, &date_req, None,
    ))
    .await?;
    let (native_root, _) = Box::pin(compile_into_catalog(
        &catalog,
        &namespace,
        &mount_id,
        &space,
        &native_req,
        None,
    ))
    .await?;
    let (rated_root, _) = Box::pin(compile_into_catalog(
        &catalog, &namespace, &mount_id, &space, &rated_req, None,
    ))
    .await?;
    let (_imported_root, _) = Box::pin(compile_into_catalog(
        &catalog,
        &namespace,
        &mount_id,
        &space,
        &imported_req,
        None,
    ))
    .await?;
    let (_objects_root, _) = Box::pin(compile_into_catalog(
        &catalog,
        &namespace,
        &mount_id,
        &space,
        &objects_req,
        None,
    ))
    .await?;

    // Run SQLite ANALYZE so sqlite_stat1 reflects the skewed distribution before EXPLAIN checks.
    progress.emit_transition("analyze", None, 0, 0, Some("running_analyze"));
    let db_path_for_analyze = db_path.clone();
    tokio::task::spawn_blocking(move || run_sqlite_analyze(&db_path_for_analyze))
        .await
        .map_err(|err| format!("analyze join error: {err}"))??;

    let fixture_build_ms = elapsed_ms(fixture_start);

    // Start measuring gate assertions independently from fixture build time.
    let gate_start = Instant::now();
    progress.emit_transition("sql_explain", None, 0, 0, Some("checking_query_plans"));

    // Pick a real materialized child in `date-type` for VFS EXPLAIN checks.
    let (sample_gen_seq, _) = current_gen_seq_and_ordinal(&db_path, &mount_id, &date_boundary)?;
    let date_top_children = list_all_children(&catalog, &mount_id, date_root.occurrence_id).await?;
    let first_day_entry = date_top_children
        .first()
        .ok_or("date-type materialized with zero top-level entries")?;
    let sample_parent_inode = date_root.occurrence_id.0 as i64;
    let sample_child_inode = first_day_entry.occurrence_id.0 as i64;
    let sample_child_name = first_day_entry.name.clone();

    let sql_explain_checks = run_fast_sql_explain_checks(&FastExplainContext {
        db_path: &db_path,
        store: &store,
        space: &space,
        mount_id: &mount_id,
        sample_gen_seq,
        sample_parent_inode,
        sample_child_inode,
        sample_child_name: &sample_child_name,
        sample_ext_key: &sample_ext_key,
    })
    .await?;

    // Group (b): Rust production write-entry refresh-decision assertions.
    progress.emit_transition("refresh_decisions", None, 0, 0, Some("new_media_write"));
    let mut refresh_decision_checks = Vec::new();

    // Write 1: Insert a new media Work+Artifact+File+Authored on new day 2026-12-06 under creator-hot.
    let new_day = "2026-12-06";
    // 2026-12-06T02:30:00Z = 1_796_524_200_000 ms => UTC+8 2026-12-06 10:30
    let new_import_ms: i64 = 1_796_524_200_000;
    let (mut new_muts, first_work_temp, first_file_temp) =
        build_live_batch_mutations("provider-a", 1, new_import_ms)?;
    let mut authored_props = ItemProperties::new();
    authored_props.insert(SOURCE_PROPERTY.into(), "provider-a".into());
    authored_props.insert(CONFIRMED_PROPERTY.into(), true.into());
    authored_props.insert(ROLE_PROPERTY.into(), "creator".into());
    new_muts.push(ItemMutation::Link {
        temp_id: "sg-live-authored-0".into(),
        parent: ItemRef::Id(hot_author_id),
        child: ItemRef::Temp(first_work_temp.clone()),
        relation: AUTHORED_RELATION.into(),
        types: Vec::new(),
        name: String::new(),
        properties: authored_props,
        order: ItemOrderTarget::End,
    });
    let write1_receipt = library
        .apply(format!("sg-fast-write1:{}", args.seed), None, new_muts)
        .await?;
    let new_work_id = write1_receipt.created_items[&first_work_temp].clone();
    let new_file_id = write1_receipt.created_items[&first_file_temp].clone();

    // 1a. `date-type`: must be Partial with exact 1 dirty subtree, ordinal advanced, exact new leaf visible.
    let dt_ord_before = current_gen_ordinal(&db_path, &mount_id, &date_boundary)?;
    let (dt_scope, dt_dirty, date_root) = Box::pin(apply_any_refresh(
        &library,
        &catalog,
        &namespace,
        &mount_id,
        &space,
        &date_boundary,
        &date_req,
        date_root,
    ))
    .await?;
    let dt_ord_after = current_gen_ordinal(&db_path, &mount_id, &date_boundary)?;
    let dt_leaf_ok = match catalog
        .lookup(&mount_id, date_root.occurrence_id, new_day)
        .await
    {
        Ok(day_dir) => match catalog
            .lookup(&mount_id, day_dir.occurrence_id, "video")
            .await
        {
            Ok(vid_dir) => list_all_children(&catalog, &mount_id, vid_dir.occurrence_id)
                .await?
                .iter()
                .any(|e| e.kind == EntryKind::File && e.canonical_item_id == new_file_id),
            Err(_) => false,
        },
        Err(_) => false,
    };
    refresh_decision_checks.push(RefreshDecisionCheck {
        name: "write1_date_type_partial_new_leaf".into(),
        view: "date-type".into(),
        observed_scope: dt_scope.clone(),
        expected_scope: "Partial".into(),
        dirty_subtrees: dt_dirty,
        generation_before: dt_ord_before,
        generation_after: dt_ord_after,
        exact_new_leaf_verified: Some(dt_leaf_ok),
        enforced: true,
        passed: dt_scope == "Partial"
            && dt_dirty == Some(1)
            && dt_ord_after > dt_ord_before
            && dt_leaf_ok,
        detail: format!("dirty_subtrees={dt_dirty:?}, new_day={new_day}"),
    });

    // 1b. `native`: must be Partial with exact 1 dirty subtree, ordinal advanced, exact new leaf under creator-hot.
    let nv_ord_before = current_gen_ordinal(&db_path, &mount_id, &native_boundary)?;
    let (nv_scope, nv_dirty, native_root) = Box::pin(apply_any_refresh(
        &library,
        &catalog,
        &namespace,
        &mount_id,
        &space,
        &native_boundary,
        &native_req,
        native_root,
    ))
    .await?;
    let nv_ord_after = current_gen_ordinal(&db_path, &mount_id, &native_boundary)?;
    let nv_leaf_ok = match catalog
        .lookup(&mount_id, native_root.occurrence_id, "Provider A")
        .await
    {
        Ok(prov_dir) => match catalog
            .lookup(&mount_id, prov_dir.occurrence_id, "creator-hot")
            .await
        {
            Ok(creator_dir) => find_file_in_subtree(
                &catalog,
                &mount_id,
                creator_dir.occurrence_id,
                &new_file_id,
                2,
            )
            .await?
            .is_some(),
            Err(_) => false,
        },
        Err(_) => false,
    };
    refresh_decision_checks.push(RefreshDecisionCheck {
        name: "write1_native_partial_new_leaf".into(),
        view: "native".into(),
        observed_scope: nv_scope.clone(),
        expected_scope: "Partial".into(),
        dirty_subtrees: nv_dirty,
        generation_before: nv_ord_before,
        generation_after: nv_ord_after,
        exact_new_leaf_verified: Some(nv_leaf_ok),
        enforced: true,
        passed: nv_scope == "Partial"
            && nv_dirty == Some(1)
            && nv_ord_after > nv_ord_before
            && nv_leaf_ok,
        detail: format!("dirty_subtrees={nv_dirty:?}, creator=creator-hot"),
    });

    // 1c. `rated`: observe new-work write scope and advance to post-Write-1 baseline so Write 2
    // cleanly tests pure ext/summary/work_body Unchanged isolation.
    let rated_ord_before = current_gen_ordinal(&db_path, &mount_id, &rated_boundary)?;
    let (rated_scope, rated_dirty, rated_root) = Box::pin(apply_any_refresh(
        &library,
        &catalog,
        &namespace,
        &mount_id,
        &space,
        &rated_boundary,
        &rated_req,
        rated_root,
    ))
    .await?;
    let rated_ord_after = current_gen_ordinal(&db_path, &mount_id, &rated_boundary)?;
    let unrated_absent_in_rated = !list_all_children(&catalog, &mount_id, rated_root.occurrence_id)
        .await?
        .iter()
        .any(|e| e.canonical_item_id == new_file_id);
    refresh_decision_checks.push(RefreshDecisionCheck {
        name: "write1_rated_excludes_unrated_work".into(),
        view: "rated".into(),
        observed_scope: rated_scope,
        expected_scope: "Unchanged|Partial|Full".into(),
        dirty_subtrees: rated_dirty,
        generation_before: rated_ord_before,
        generation_after: rated_ord_after,
        exact_new_leaf_verified: Some(unrated_absent_in_rated),
        enforced: true,
        passed: unrated_absent_in_rated,
        detail: "unrated work must remain absent from rated view after Write 1".into(),
    });

    // 1d. `imported-file`: observe scope for visibility (W3 R4 eliminates Full fallback).
    let imp_ord_before = current_gen_ordinal(&db_path, &mount_id, &imported_boundary)?;
    let (imp_dec, _) = plan_refresh_only(
        &library,
        &catalog,
        &namespace,
        &mount_id,
        &space,
        &imported_boundary,
        &imported_req,
    )
    .await?;
    let imp_scope = scope_label(&imp_dec).to_owned();
    refresh_decision_checks.push(RefreshDecisionCheck {
        name: "write1_imported_file_observed".into(),
        view: "imported-file".into(),
        observed_scope: imp_scope.clone(),
        expected_scope: "Unchanged|Partial".into(),
        dirty_subtrees: None,
        generation_before: imp_ord_before,
        generation_after: imp_ord_before,
        exact_new_leaf_verified: None,
        enforced: false,
        passed: imp_scope != "Full",
        detail: "diagnostic observation (non-enforced until W3 imported-file localization)".into(),
    });

    // 1e. `_objects`: observe scope clearly; enforce non-Full only when `--enforce-objects-local` is set.
    let obj_ord_before = current_gen_ordinal(&db_path, &mount_id, &objects_boundary)?;
    let (obj_dec, _) = plan_refresh_only(
        &library,
        &catalog,
        &namespace,
        &mount_id,
        &space,
        &objects_boundary,
        &objects_req,
    )
    .await?;
    let observed_objects_scope = scope_label(&obj_dec).to_owned();
    eprintln!(
        "[scale-gate fast] _objects refresh decision on new media write: {observed_objects_scope} (enforce_objects_local={})",
        args.enforce_objects_local
    );
    let objects_is_non_full = observed_objects_scope != "Full";
    refresh_decision_checks.push(RefreshDecisionCheck {
        name: "write1_objects_non_full".into(),
        view: "_objects".into(),
        observed_scope: observed_objects_scope.clone(),
        expected_scope: "Partial|Unchanged".into(),
        dirty_subtrees: None,
        generation_before: obj_ord_before,
        generation_after: obj_ord_before,
        exact_new_leaf_verified: None,
        enforced: args.enforce_objects_local,
        passed: objects_is_non_full || !args.enforce_objects_local,
        detail: if args.enforce_objects_local {
            format!("enforced non-Full check; observed={observed_objects_scope}")
        } else {
            format!(
                "observed={observed_objects_scope} (pass --enforce-objects-local once W3 lands)"
            )
        },
    });

    // Advance `_objects` and `imported-file` bindings so Write 2 tests pure ext enrichment cleanly
    // from an up-to-date generation baseline.
    let (_, _, _imported_root) = Box::pin(apply_any_refresh(
        &library,
        &catalog,
        &namespace,
        &mount_id,
        &space,
        &imported_boundary,
        &imported_req,
        _imported_root,
    ))
    .await?;
    let (_, _, _objects_root) = Box::pin(apply_any_refresh(
        &library,
        &catalog,
        &namespace,
        &mount_id,
        &space,
        &objects_boundary,
        &objects_req,
        _objects_root,
    ))
    .await?;

    // Write 2: Pure non-view enrichment (trove:ext + trove:summary + trove:work_body).
    progress.emit_transition(
        "refresh_decisions",
        None,
        1,
        0,
        Some("ext_enrichment_write"),
    );
    let ext_receipt = library
        .apply(
            format!("sg-fast-ext:{}", args.seed),
            None,
            vec![
                ItemMutation::SetProperty {
                    item: ItemRef::Id(new_work_id.clone()),
                    key: EXT_PROPERTY.into(),
                    value: Some(serde_json::json!({ "views": 42, "enriched": true })),
                },
                ItemMutation::SetProperty {
                    item: ItemRef::Id(new_work_id.clone()),
                    key: SUMMARY_PROPERTY.into(),
                    value: Some("Pure metadata enrichment summary".into()),
                },
                work_body_mutation("sg-ext-body".into(), "Live Clip Body".into(), Some("plain"))?,
                ItemMutation::Link {
                    temp_id: "sg-ext-has-body".into(),
                    parent: ItemRef::Id(new_work_id.clone()),
                    child: ItemRef::Temp("sg-ext-body".into()),
                    relation: HAS_BODY_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: ItemProperties::new(),
                    order: ItemOrderTarget::End,
                },
            ],
        )
        .await?;
    let body_id = ext_receipt.created_items["sg-ext-body"].clone();
    let body_key = ItemBodyKey {
        space: space.clone(),
        item_id: body_id,
    };
    let cur_body = client.item_body_get(body_key.clone()).await?;
    client
        .item_body_edit(EditItemBody {
            key: body_key,
            command_id: format!("sg-fast-ext-body:{}", args.seed),
            expected_version: Some(cur_body.state.applied_version),
            text: "Pure metadata body text outside view footprint. ".repeat(60),
        })
        .await?;

    for (view_name, boundary_id, req) in [
        ("date-type", &date_boundary, &date_req),
        ("native", &native_boundary, &native_req),
        ("rated", &rated_boundary, &rated_req),
        ("imported-file", &imported_boundary, &imported_req),
        ("_objects", &objects_boundary, &objects_req),
    ] {
        let ord = current_gen_ordinal(&db_path, &mount_id, boundary_id)?;
        let (dec, _) = plan_refresh_only(
            &library,
            &catalog,
            &namespace,
            &mount_id,
            &space,
            boundary_id,
            req,
        )
        .await?;
        let obs = scope_label(&dec).to_owned();
        refresh_decision_checks.push(RefreshDecisionCheck {
            name: format!("write2_ext_unchanged_{view_name}"),
            view: view_name.into(),
            observed_scope: obs.clone(),
            expected_scope: "Unchanged".into(),
            dirty_subtrees: None,
            generation_before: ord,
            generation_after: ord,
            exact_new_leaf_verified: None,
            enforced: true,
            passed: obs == "Unchanged",
            detail: "pure ext/summary/work_body write must hit Unchanged".into(),
        });
    }

    // Write 3: Set RATING100 on the newly created work -> `rated` must refresh and expose the new leaf,
    // while `date-type`, `native`, and `_objects` remain Unchanged.
    progress.emit_transition(
        "refresh_decisions",
        Some("rated"),
        2,
        0,
        Some("rating_write"),
    );
    library
        .apply(
            format!("sg-fast-rate:{}", args.seed),
            None,
            vec![ItemMutation::SetProperty {
                item: ItemRef::Id(new_work_id),
                key: RATING100.into(),
                value: Some(92.into()),
            }],
        )
        .await?;

    let rated_ord_before = current_gen_ordinal(&db_path, &mount_id, &rated_boundary)?;
    let (rated_scope, rated_dirty, rated_root) = Box::pin(apply_any_refresh(
        &library,
        &catalog,
        &namespace,
        &mount_id,
        &space,
        &rated_boundary,
        &rated_req,
        rated_root,
    ))
    .await?;
    let rated_ord_after = current_gen_ordinal(&db_path, &mount_id, &rated_boundary)?;
    let rated_leaf_ok = list_all_children(&catalog, &mount_id, rated_root.occurrence_id)
        .await?
        .iter()
        .any(|e| e.kind == EntryKind::File && e.canonical_item_id == new_file_id);
    refresh_decision_checks.push(RefreshDecisionCheck {
        name: "write3_rated_refresh_new_leaf".into(),
        view: "rated".into(),
        observed_scope: rated_scope.clone(),
        expected_scope: "Partial|Full".into(),
        dirty_subtrees: rated_dirty,
        generation_before: rated_ord_before,
        generation_after: rated_ord_after,
        exact_new_leaf_verified: Some(rated_leaf_ok),
        enforced: true,
        passed: rated_scope != "Unchanged" && rated_ord_after > rated_ord_before && rated_leaf_ok,
        detail: "setting RATING100 must advance rated generation and expose exact new leaf".into(),
    });

    for (view_name, boundary_id, req) in [
        ("date-type", &date_boundary, &date_req),
        ("native", &native_boundary, &native_req),
        ("imported-file", &imported_boundary, &imported_req),
        ("_objects", &objects_boundary, &objects_req),
    ] {
        let ord = current_gen_ordinal(&db_path, &mount_id, boundary_id)?;
        let (dec, _) = plan_refresh_only(
            &library,
            &catalog,
            &namespace,
            &mount_id,
            &space,
            boundary_id,
            req,
        )
        .await?;
        let obs = scope_label(&dec).to_owned();
        refresh_decision_checks.push(RefreshDecisionCheck {
            name: format!("write3_rating_unchanged_{view_name}"),
            view: view_name.into(),
            observed_scope: obs.clone(),
            expected_scope: "Unchanged".into(),
            dirty_subtrees: None,
            generation_before: ord,
            generation_after: ord,
            exact_new_leaf_verified: None,
            enforced: true,
            passed: obs == "Unchanged",
            detail: "rating edit must not invalidate non-rated views".into(),
        });
    }

    let gate_exec_ms = elapsed_ms(gate_start);
    drop(catalog);
    drop(namespace);
    store.close().await?;
    owner.close().await?;

    let mut failed_checks = Vec::new();
    for check in &sql_explain_checks {
        if !check.passed {
            failed_checks.push(format!("sql:{}", check.name));
        }
    }
    for check in &refresh_decision_checks {
        if check.enforced && !check.passed {
            failed_checks.push(format!("refresh:{}", check.name));
        }
    }
    let passed = failed_checks.is_empty();
    let total_ms = elapsed_ms(total_start);

    drop(_liveness);
    progress.emit_transition(
        "done",
        None,
        3,
        0,
        Some(if passed { "passed" } else { "failed" }),
    );

    let report = ScaleGateFastReport {
        schema_version: 1,
        seed: args.seed,
        fixture_build_ms,
        gate_exec_ms,
        total_ms,
        enforce_objects_local: args.enforce_objects_local,
        observed_objects_scope,
        sql_explain_checks,
        refresh_decision_checks,
        passed,
        failed_checks,
    };

    if let Some(path) = args.json_report.as_deref() {
        write_json_atomic(path, &report)?;
    }

    Ok(report)
}

async fn cold_materialize_flat_dir(
    sqlite_url: &str,
    space_id: &str,
    selected_plan: &ViewPlan,
    components: &[String],
) -> Result<(usize, f64), BoxError> {
    let owner = Owner::open_existing(sqlite_url).await?;
    let library = Library::local(owner.clone(), space_id);
    let state = library.state().await?;
    let read_state = ViewReadState {
        space: library.space(),
        version: (&state).into(),
    };
    let plan = ViewPlan::from_compiled(
        selected_plan.definition.clone(),
        selected_plan.matching.clone(),
        &read_state,
    )?;
    let compiler = ViewCompiler::new(owner.clone(), library.space(), (&state).into());
    let views = compiler.views(&plan)?;
    let mut dir = plan.root.clone();
    for name in components {
        let res = views
            .lookup(ViewLookupRequest {
                view: plan.definition.identity.clone(),
                directory: dir,
                generation: plan.generation.clone(),
                name: name.clone(),
            })
            .await?;
        let Some(entry) = res.entry else {
            owner.close().await?;
            return Err(format!("cold flat path component {name:?} not found").into());
        };
        let ViewTarget::Directory { key } = entry.target else {
            owner.close().await?;
            return Err(format!("cold flat path component {name:?} is not a directory").into());
        };
        dir = key;
    }
    let start = Instant::now();
    let entries = views
        .materialize_directory(&plan.definition.identity, &dir, &plan.generation, 1_000_000)
        .await?;
    let ms = elapsed_ms(start);
    owner.close().await?;
    Ok((entries.len(), ms))
}

async fn cold_first_page_nested_dir(
    sqlite_url: &str,
    space_id: &str,
    selected_plan: &ViewPlan,
    components: &[String],
) -> Result<(usize, f64), BoxError> {
    let owner = Owner::open_existing(sqlite_url).await?;
    let library = Library::local(owner.clone(), space_id);
    let state = library.state().await?;
    let read_state = ViewReadState {
        space: library.space(),
        version: (&state).into(),
    };
    let plan = ViewPlan::from_compiled(
        selected_plan.definition.clone(),
        selected_plan.matching.clone(),
        &read_state,
    )?;
    let compiler = ViewCompiler::new(owner.clone(), library.space(), (&state).into());
    let views = compiler.views(&plan)?;
    let mut dir = plan.root.clone();
    for name in components {
        let res = views
            .lookup(ViewLookupRequest {
                view: plan.definition.identity.clone(),
                directory: dir,
                generation: plan.generation.clone(),
                name: name.clone(),
            })
            .await?;
        let Some(entry) = res.entry else {
            owner.close().await?;
            return Err(format!("cold nested path component {name:?} not found").into());
        };
        let ViewTarget::Directory { key } = entry.target else {
            owner.close().await?;
            return Err(format!("cold nested path component {name:?} is not a directory").into());
        };
        dir = key;
    }
    let start = Instant::now();
    let page = views
        .page(ViewPageRequest {
            view: plan.definition.identity.clone(),
            directory: dir,
            generation: Some(plan.generation.clone()),
            after: String::new(),
            limit: 128,
        })
        .await?;
    let ms = elapsed_ms(start);
    owner.close().await?;
    Ok((page.entries.len(), ms))
}

fn measure_mount_point_hot_lookup(
    mount_point: &Path,
    max_samples: usize,
) -> Result<super::bench::LatencyStats, BoxError> {
    let meta = fs::metadata(mount_point)
        .map_err(|err| format!("--mount-point is missing or inaccessible: {err}"))?;
    if !meta.is_dir() {
        return Err("--mount-point must be a readable directory".into());
    }
    let mut paths = Vec::with_capacity(max_samples);
    let mut stack: Vec<(PathBuf, usize)> = vec![(mount_point.to_path_buf(), 0)];
    while let Some((dir, depth)) = stack.pop() {
        if paths.len() >= max_samples {
            break;
        }
        let Ok(entries) = fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let p = entry.path();
            paths.push(p.clone());
            if paths.len() >= max_samples {
                break;
            }
            if depth < 4 && fs::symlink_metadata(&p).is_ok_and(|m| m.is_dir()) {
                stack.push((p, depth + 1));
            }
        }
    }
    if paths.is_empty() {
        return Ok(summarize_latencies(Vec::new()));
    }
    // Warm metadata once through the mounted filesystem interface, then measure hot lookup/lstat P99.
    for p in &paths {
        let _ = fs::symlink_metadata(p)?;
    }
    let mut samples_ms = Vec::with_capacity(paths.len());
    for p in &paths {
        let t = Instant::now();
        let _ = fs::symlink_metadata(p)?;
        samples_ms.push(elapsed_ms(t));
    }
    Ok(summarize_latencies(samples_ms))
}

async fn find_swapped_entry_with_cas_reader(
    catalog: &CatalogStore,
    mount_id: &str,
    dt_root: OccurrenceId,
    cas_dir: &Path,
    max_entries_to_probe: usize,
) -> Result<Option<(Entry, weft_core::files::FileReader, u64)>, BoxError> {
    let mut candidates = Vec::new();
    let mut stack = vec![dt_root];
    let mut visited = 0usize;
    while let Some(dir_id) = stack.pop() {
        if visited >= max_entries_to_probe || candidates.len() >= 64 {
            break;
        }
        let children = list_all_children(catalog, mount_id, dir_id).await?;
        for child in children {
            visited += 1;
            if child.kind == EntryKind::File {
                if let Some(hash) = child
                    .file
                    .as_ref()
                    .map(|f| f.hash.clone())
                    .filter(|h| super::snapshot::is_valid_cas_hash(h))
                {
                    candidates.push((child, hash));
                    if candidates.len() >= 64 {
                        break;
                    }
                }
            } else if child.kind == EntryKind::Directory {
                stack.push(child.occurrence_id);
            }
            if visited >= max_entries_to_probe {
                break;
            }
        }
    }
    if candidates.is_empty() {
        return Ok(None);
    }
    let cas_dir_owned = cas_dir.to_path_buf();
    let opened = tokio::task::spawn_blocking(
        move || -> Option<(Entry, weft_core::files::FileReader, u64)> {
            let fs = FileStore::open(&cas_dir_owned).ok()?;
            for (entry, hash) in candidates {
                if let Ok(reader) = fs.open_reader(&hash) {
                    let size = reader.manifest().size;
                    return Some((entry, reader, size));
                }
            }
            None
        },
    )
    .await
    .map_err(|err| format!("CAS reader probe join error: {err}"))?;
    Ok(opened)
}

async fn count_retiring_generations(
    catalog: &CatalogStore,
    mount_id: &str,
) -> Result<usize, BoxError> {
    let rows = catalog.derived_generations(mount_id).await?;
    Ok(rows
        .into_iter()
        .filter(|r| r.phase == DerivedPhase::Retiring)
        .count())
}

pub async fn run_full(args: ScaleGateFullArgs) -> Result<GateVerdictReport, BoxError> {
    Box::pin(run_full_inner(args)).await
}

async fn run_full_inner(args: ScaleGateFullArgs) -> Result<GateVerdictReport, BoxError> {
    let total_start = Instant::now();
    let waives = parse_waives(&args.waives)?;

    // Reject output path collisions with `--db` (+ sidecars), `--cas-root`, `--mount-point`, or each other BEFORE writing.
    let outputs = collect_optional_outputs(&[
        ("--output", Some(args.output.as_path())),
        ("--progress-file", args.progress_file.as_deref()),
    ]);
    let protected_dirs = collect_optional_paths(&[
        ("--cas-root", args.cas_root.as_deref()),
        ("--mount-point", args.mount_point.as_deref()),
    ]);
    validate_output_paths_disjoint(&outputs, &[("--db", args.db.as_path())], &protected_dirs)?;

    let run_id = args
        .run_id
        .clone()
        .unwrap_or_else(|| format!("scale-gate-{}", uuid::Uuid::now_v7()));
    let progress = ProgressEmitter::new(args.progress_file.clone(), None);
    // Continuously sample RSS & WAL at 100ms intervals and keep heartbeats alive during long blocking phases.
    let _liveness =
        progress.start_liveness_heartbeat(Duration::from_millis(100), Duration::from_secs(2));

    // Strictly read-only online backup snapshot (with peer replication disabled on disposable copies).
    let baseline =
        BaselineSnapshot::capture(&args.db, args.space_id.clone(), Some(progress.clone())).await?;
    let space_id = baseline.workspace.workspace_id.clone();

    // Phase 1: Materialize ALL 5 views on an isolated baseline copy and collect offline CatalogStore diagnostics.
    let catalog_db = baseline.derive_copy("scale-gate-catalog")?;
    let catalog_parent = catalog_db
        .parent()
        .ok_or("catalog copy missing parent directory")?;
    progress.set_wal_watch_db(Some(catalog_db.clone()));
    let catalog_url = sqlite_rwc_url(&catalog_db)?;
    let owner = Owner::open_existing(&catalog_url).await?;
    let library = Library::local(owner.clone(), &space_id);
    let space = library.space();
    let scratch_store = Store::open_existing(&catalog_url).await?;
    let namespace = Arc::new(Namespace::new(owner.clone()));
    let catalog = CatalogStore::initialize(&scratch_store)
        .await?
        .with_derived_namespace(Some(namespace.clone()));
    let scratch_root = library
        .apply(
            format!("sg-full-root:{}", uuid::Uuid::now_v7()),
            None,
            vec![ItemMutation::Create {
                temp_id: "root".into(),
                kind: ItemContentKind::Metadata,
                types: vec![DIRECTORY_TYPE.into()],
                title: "Scale Gate Full Root".into(),
                properties: ItemProperties::new(),
                file: None,
            }],
        )
        .await?;
    let (uid, gid) = current_uid_gid(catalog_parent)?;
    let mount_id = uuid::Uuid::now_v7().to_string();
    catalog
        .create_mount(&MountConfig {
            mount_id: mount_id.clone(),
            space: space.clone(),
            root_item_id: scratch_root.created_items["root"].clone(),
            max_realized_entries: 8_000_000,
        })
        .await?;
    catalog.configure_attributes(&mount_id, uid, gid).await?;

    let five_views = load_all_five_views(&library).await?;
    let providers = five_views.providers.clone();

    let view_defs: [(&str, &ViewPlan, bool); 5] = [
        ("date-type", &five_views.date_type, true),
        ("native", &five_views.native, false),
        ("rated", &five_views.rated, false),
        ("imported-file", &five_views.imported_file, false),
        ("_objects", &five_views.objects, false),
    ];

    let mut views_covered = Vec::with_capacity(5);
    let mut view_reports = Vec::with_capacity(5);
    let mut all_samples_by_view: Vec<Vec<(OccurrenceId, String)>> = Vec::with_capacity(5);
    let mut date_widest_flat: Option<(Vec<String>, usize)> = None;
    let mut native_widest_flat: Option<(Vec<String>, usize)> = None;
    let mut native_widest_nested: Option<(Vec<String>, usize)> = None;
    let mut date_widest_nested: Option<(Vec<String>, usize)> = None;
    let mut imported_widest_nested: Option<(Vec<String>, usize)> = None;
    let mut date_has_nov07_video = false;
    let mut date_has_sep01_other = false;
    let mut date_walk_file_hashes: Vec<String> = Vec::new();

    for (view_name, plan, check_date_mtimes) in view_defs {
        progress.emit_transition("materialize", Some(view_name), 0, 0, Some("compiling"));
        let req = DerivedMount {
            boundary_id: uuid::Uuid::now_v7().to_string(),
            parent: OccurrenceId::ROOT,
            name: view_name.into(),
            plan: saved_plan(plan, &plan.root)?,
        };
        let (root_entry, mat_ms) = Box::pin(compile_into_catalog(
            &catalog, &namespace, &mount_id, &space, &req, None,
        ))
        .await
        .map_err(|e| format!("compile {view_name}: {e}"))?;
        progress.sample_resources();

        progress.emit_transition("walk", Some(view_name), 0, 0, Some("walking"));
        let walked = Box::pin(walk_materialized_tree(
            &catalog,
            &mount_id,
            &root_entry,
            check_date_mtimes,
            args.lookup_samples,
        ))
        .await
        .map_err(|e| format!("walk {view_name}: {e}"))?;
        progress.sample_resources();

        if view_name == "date-type" {
            if let Ok(day_dir) = catalog
                .lookup(&mount_id, root_entry.occurrence_id, "2026-11-07")
                .await
                && catalog
                    .lookup(&mount_id, day_dir.occurrence_id, "video")
                    .await
                    .is_ok()
            {
                date_has_nov07_video = true;
            }
            if let Ok(day_dir) = catalog
                .lookup(&mount_id, root_entry.occurrence_id, "2026-09-01")
                .await
                && catalog
                    .lookup(&mount_id, day_dir.occurrence_id, "other")
                    .await
                    .is_ok()
            {
                date_has_sep01_other = true;
            }
            date_widest_flat = walked.widest_flat_dir;
            date_widest_nested = walked.widest_nested_dir;
            date_walk_file_hashes = walked.file_hashes;
        } else if view_name == "native" {
            native_widest_flat = walked.widest_flat_dir;
            native_widest_nested = walked.widest_nested_dir;
        } else if view_name == "imported-file" {
            imported_widest_nested = walked.widest_nested_dir;
        }

        views_covered.push(view_name.to_owned());
        view_reports.push(ViewMaterializeSummary {
            view_name: view_name.to_owned(),
            materialize_ms: mat_ms,
            directory_count: walked.directory_count,
            file_count: walked.file_count,
            top_level_count: walked.top_level_count,
        });
        all_samples_by_view.push(walked.samples);
    }

    // Distribute offline CatalogStore lookup/getattr diagnostic samples across all 5 views.
    let mut sample_pairs = Vec::with_capacity(args.lookup_samples);
    let mut cursor_idx = [0usize; 5];
    while sample_pairs.len() < args.lookup_samples {
        let mut added = false;
        for v in 0..5 {
            if let Some(pair) = all_samples_by_view[v].get(cursor_idx[v]) {
                cursor_idx[v] += 1;
                sample_pairs.push(pair.clone());
                added = true;
                if sample_pairs.len() >= args.lookup_samples {
                    break;
                }
            }
        }
        if !added {
            break;
        }
    }

    progress.emit_transition("hot_lookup", None, 0, 0, Some("timing"));
    let mut warmed_entries = Vec::with_capacity(sample_pairs.len());
    for (parent, name) in &sample_pairs {
        let entry = catalog.lookup(&mount_id, *parent, name).await?;
        let _ = catalog
            .attributes_native(&mount_id, entry.occurrence_id, entry.native_incarnation)
            .await?;
        warmed_entries.push(entry);
    }
    let mut lookup_ms = Vec::with_capacity(sample_pairs.len());
    for (parent, name) in &sample_pairs {
        let t = Instant::now();
        let _ = catalog.lookup(&mount_id, *parent, name).await?;
        lookup_ms.push(elapsed_ms(t));
    }
    let mut getattr_ms = Vec::with_capacity(warmed_entries.len());
    for entry in &warmed_entries {
        let t = Instant::now();
        let _ = catalog
            .attributes_native(&mount_id, entry.occurrence_id, entry.native_incarnation)
            .await?;
        getattr_ms.push(elapsed_ms(t));
    }
    let lookup_stats = summarize_latencies(lookup_ms);
    let getattr_stats = summarize_latencies(getattr_ms);
    let catalog_hot_lookup_p99_ms = (!sample_pairs.is_empty()).then_some(lookup_stats.p99_ms);
    let catalog_hot_getattr_p99_ms = (!warmed_entries.is_empty()).then_some(getattr_stats.p99_ms);

    // Measure actual mount/FSKit lookup/getattr P99 strictly via `--mount-point` when supplied;
    // otherwise report `unmeasured` (failed unless explicitly waived) and NEVER substitute CatalogStore timing.
    let (mount_hot_value, mount_hot_samples, mount_hot_passed, mount_hot_desc) = if let Some(mp) =
        args.mount_point.as_ref()
    {
        let mp_clone = mp.clone();
        let limit = args.lookup_samples;
        let stats =
            tokio::task::spawn_blocking(move || measure_mount_point_hot_lookup(&mp_clone, limit))
                .await
                .map_err(|err| format!("mount lookup worker join error: {err}"))??;
        if stats.samples > 0 {
            (
                Some(stats.p99_ms),
                stats.samples,
                stats.p99_ms < 1.0,
                format!(
                    "Live mount-point lstat/lookup P99={:.3}ms (p50={:.3}ms, max={:.3}ms, n={}); offline CatalogStore lookup_p99={:.3}ms getattr_p99={:.3}ms",
                    stats.p99_ms,
                    stats.p50_ms,
                    stats.max_ms,
                    stats.samples,
                    lookup_stats.p99_ms,
                    getattr_stats.p99_ms,
                ),
            )
        } else {
            (
                None,
                0,
                false,
                "unmeasured: --mount-point yielded 0 readable entries".to_owned(),
            )
        }
    } else {
        (
            None,
            0,
            false,
            format!(
                "unmeasured: --mount-point not provided (offline CatalogStore diagnostics: lookup_p99={:.3}ms, getattr_p99={:.3}ms; pass --mount-point <DIR> or --waive mount_hot_lookup_p99_ms=<reason>)",
                lookup_stats.p99_ms, getattr_stats.p99_ms
            ),
        )
    };

    let mut max_retiring_generations = count_retiring_generations(&catalog, &mount_id).await?;

    drop(catalog);
    drop(namespace);
    scratch_store.close().await?;
    owner.close().await?;

    // Phase 2: Cold widest flat directory on a fresh baseline copy, strictly binding the selected view's compiled plan.
    let flat_target: Option<(String, Vec<String>)> =
        if let Some(explicit) = args.flat_dir.as_deref() {
            Some(parse_view_path(explicit, "date-type"))
        } else if date_has_nov07_video {
            Some((
                "date-type".to_owned(),
                vec!["2026-11-07".into(), "video".into()],
            ))
        } else if let Some((path, _)) = date_widest_flat {
            Some(("date-type".to_owned(), path))
        } else {
            native_widest_flat.map(|(path, _)| ("native".to_owned(), path))
        };

    let (cold_flat_ms, cold_flat_desc) = if let Some((view, path)) = flat_target {
        let selected_plan = five_views.plan_for_view(&view)?;
        progress.emit_transition("cold_flat_dir", Some(&view), 0, 0, Some("listing"));
        let cold_db = baseline.derive_copy("scale-gate-cold-flat")?;
        progress.set_wal_watch_db(Some(cold_db.clone()));
        let cold_url = sqlite_rwc_url(&cold_db)?;
        let (entries, ms) = Box::pin(cold_materialize_flat_dir(
            &cold_url,
            &space_id,
            selected_plan,
            &path,
        ))
        .await?;
        progress.sample_resources();
        (
            Some(ms),
            format!(
                "cold materialize_directory on {view}/{} ({entries} entries)",
                path.join("/")
            ),
        )
    } else {
        (
            None,
            "missing: no flat directory discovered in baseline".to_owned(),
        )
    };

    // Phase 3: Cold widest nested directories FIRST PAGE (< 500 ms §6.6 contract) across BOTH
    // required nested workloads on fresh baseline copies — NEVER fall back to `<root>`!
    let mut nested_targets: Vec<(String, Vec<String>)> = Vec::new();
    if !args.nested_dirs.is_empty() {
        for raw in &args.nested_dirs {
            let (view, path) = parse_view_path(raw, "native");
            if path.is_empty() {
                return Err(format!(
                    "--nested-dir {raw:?} must reference a non-root nested directory, not view root"
                )
                .into());
            }
            let target = (view, path);
            if !nested_targets.contains(&target) {
                nested_targets.push(target);
            }
        }
    } else {
        if date_has_sep01_other {
            nested_targets.push((
                "date-type".to_owned(),
                vec!["2026-09-01".into(), "other".into()],
            ));
        } else if let Some((path, _)) = date_widest_nested
            && !path.is_empty()
        {
            nested_targets.push(("date-type".to_owned(), path));
        }
        if let Some((path, _)) = native_widest_nested
            && !path.is_empty()
        {
            let candidate = ("native".to_owned(), path);
            if !nested_targets.contains(&candidate) {
                nested_targets.push(candidate);
            }
        }
        if nested_targets.len() < 2
            && let Some((path, _)) = imported_widest_nested
            && !path.is_empty()
        {
            let candidate = ("imported-file".to_owned(), path);
            if !nested_targets.contains(&candidate) {
                nested_targets.push(candidate);
            }
        }
    }

    let (cold_nested_ms, cold_nested_samples, cold_nested_desc) = if nested_targets.len() >= 2 {
        let mut worst_ms = 0.0_f64;
        let mut details = Vec::with_capacity(nested_targets.len());
        for (idx, (view, path)) in nested_targets.iter().enumerate() {
            let selected_plan = five_views.plan_for_view(view)?;
            progress.emit_transition(
                "cold_nested_dir",
                Some(view),
                idx as u64,
                0,
                Some("first_page"),
            );
            let cold_db = baseline.derive_copy(&format!("scale-gate-cold-nested-{idx}"))?;
            progress.set_wal_watch_db(Some(cold_db.clone()));
            let cold_url = sqlite_rwc_url(&cold_db)?;
            let (page_entries, ms) = Box::pin(cold_first_page_nested_dir(
                &cold_url,
                &space_id,
                selected_plan,
                path,
            ))
            .await?;
            progress.sample_resources();
            worst_ms = worst_ms.max(ms);
            details.push(format!(
                "{view}/{}={ms:.2}ms ({page_entries} entries)",
                path.join("/")
            ));
        }
        (
            Some(worst_ms),
            nested_targets.len(),
            format!(
                "cold first-page ViewPageRequest(limit=128) worst-case across {} nested workloads: {}",
                nested_targets.len(),
                details.join("; ")
            ),
        )
    } else {
        let found_desc: Vec<String> = nested_targets
            .iter()
            .map(|(v, p)| format!("{v}/{}", p.join("/")))
            .collect();
        (
            None,
            nested_targets.len(),
            format!(
                "missing required nested directory workloads (need >= 2 distinct non-root nested directories, found {}: [{}]; never falls back to root)",
                nested_targets.len(),
                found_desc.join(", ")
            ),
        )
    };

    // Phase 4: Live mutation benchmarks on an isolated `0700` private FileHost + baseline DB + private CAS copy.
    let live_tmp = create_private_tempdir("trove-sg-live-")?;
    let host_root = live_tmp.path().join("sg-live-host");
    let mut sampled_hashes = date_walk_file_hashes;
    for h in baseline.sample_file_hashes(64)? {
        if !sampled_hashes.contains(&h) {
            sampled_hashes.push(h);
        }
    }
    let private_cas = if let Some(src_cas) = args.cas_root.as_deref() {
        let cas_dst = live_tmp.path().join("private-cas");
        prepare_private_cas_copy(src_cas, &cas_dst, &sampled_hashes)?;
        Some(cas_dst)
    } else {
        None
    };

    let fh_config = weft_file_host::Config {
        data_root: host_root.clone(),
        log_filter: "off".into(),
        ingest: weft_ingest::Config {
            provider_capacity: Default::default(),
            lease_ms: 3000,
            call_timeout: Duration::from_secs(30),
            max_staging_bytes: 8 * 1024 * 1024,
        },
    };
    let bootstrap = match private_cas.as_ref() {
        Some(cas) => {
            Box::pin(weft_file_host::FileHost::initialize_with_cas(
                fh_config.clone(),
                cas.clone(),
            ))
            .await?
        }
        None => Box::pin(weft_file_host::FileHost::initialize(fh_config.clone())).await?,
    };
    Box::pin(bootstrap.close()).await?;
    let live_db_path = host_root.join("library.sqlite");
    baseline.derive_copy_to(&live_db_path)?;
    progress.set_wal_watch_db(Some(live_db_path.clone()));
    {
        use weft_storage::sea_orm::TransactionTrait;
        let snap_url = sqlite_rwc_url(&live_db_path)?;
        let store = Box::pin(Store::open_existing(&snap_url)).await?;
        let ensured: Result<(), BoxError> = async {
            let tx = store.connection().begin().await?;
            weft_ingest::JobStore::ensure_schema(&tx).await?;
            tx.commit().await?;
            Ok(())
        }
        .await;
        Box::pin(store.close()).await?;
        ensured?;
    }

    let file_host = match private_cas.as_ref() {
        Some(cas) => {
            Box::pin(weft_file_host::FileHost::open_with_cas(
                fh_config,
                cas.clone(),
            ))
            .await?
        }
        None => Box::pin(weft_file_host::FileHost::open(fh_config)).await?,
    };
    let live_owner = file_host.owner();
    let live_client = Client::direct(live_owner.clone());
    let live_library = Library::local(live_owner.clone(), &space_id);
    let live_space = live_library.space();

    let live_root_receipt = live_library
        .apply(
            format!("sg-live-root:{}", uuid::Uuid::now_v7()),
            None,
            vec![ItemMutation::Create {
                temp_id: "root".into(),
                kind: ItemContentKind::Metadata,
                types: vec![DIRECTORY_TYPE.into()],
                title: "Scale Gate Live Root".into(),
                properties: ItemProperties::new(),
                file: None,
            }],
        )
        .await?;
    let live_mount_id = uuid::Uuid::now_v7().to_string();
    let (live_uid, live_gid) = current_uid_gid(&host_root)?;
    let live_ns = Arc::new(Namespace::new(live_owner.clone()));
    let live_mount = Box::pin(file_host.initialize_mount(MountOptions {
        filesystem_type: FileSystemType::parse("weftfs".into())?,
        catalog: MountConfig {
            mount_id: live_mount_id.clone(),
            space: live_space.clone(),
            root_item_id: live_root_receipt.created_items["root"].clone(),
            max_realized_entries: 8_000_000,
        },
        cache: CacheLimits::default(),
        writeback: WritebackLimits {
            max_dirty_bytes: 32 * 1024 * 1024,
            max_sessions: 128,
            max_operations_per_session: 1024,
        },
        uid: live_uid,
        gid: live_gid,
        volume_name: "Trove Scale Gate".into(),
        remote: None,
        derived_namespace: Some(live_ns.clone()),
    }))
    .await?;
    let live_catalog = Box::pin(CatalogStore::open(&file_host.platform()))
        .await?
        .with_derived_namespace(Some(live_ns.clone()));

    let mut live_providers = providers.clone();
    let live_provider_id = if let Some(first) = live_providers
        .iter()
        .find(|p| {
            matches!(
                p.layout,
                NativeViewLayout::CreatorWorks
                    | NativeViewLayout::CreatorMediaHybrid
                    | NativeViewLayout::CreatorFlat
            )
        })
        .or_else(|| {
            live_providers
                .iter()
                .find(|p| p.layout != NativeViewLayout::SourceTree)
        })
        .or_else(|| live_providers.first())
    {
        first.id.clone()
    } else {
        let synthetic: ProviderViewSpec = serde_json::from_value(serde_json::json!({
            "id": "bench-live",
            "label": "Bench Live",
            "short_code": "bl01",
            "layout": "creator_works"
        }))?;
        live_providers.push(synthetic);
        "bench-live".to_owned()
    };
    let live_provider_spec = live_providers
        .iter()
        .find(|p| p.id == live_provider_id)
        .cloned()
        .ok_or("live provider spec missing")?;

    let live_state = live_library.state().await?;
    let live_read_state = ViewReadState {
        space: live_space.clone(),
        version: (&live_state).into(),
    };
    let (dt_def, dt_match) = date_type_program(&live_providers)?;
    let dt_plan = ViewPlan::from_compiled(dt_def, dt_match, &live_read_state)?;
    let (nv_def, nv_match) = native_program(&live_providers)?;
    let nv_plan = ViewPlan::from_compiled(nv_def, nv_match, &live_read_state)?;
    let (rt_def, rt_match) = rated_program()?;
    let rt_plan = ViewPlan::from_compiled(rt_def, rt_match, &live_read_state)?;
    let (imp_def, imp_match) = imported_file_program()?;
    let imp_plan = ViewPlan::from_compiled(imp_def, imp_match, &live_read_state)?;
    let (obj_def, obj_match) = objects_program()?;
    let obj_plan = ViewPlan::from_compiled(obj_def, obj_match, &live_read_state)?;

    let dt_boundary = uuid::Uuid::now_v7().to_string();
    let nv_boundary = uuid::Uuid::now_v7().to_string();
    let rt_boundary = uuid::Uuid::now_v7().to_string();
    let imp_boundary = uuid::Uuid::now_v7().to_string();
    let obj_boundary = uuid::Uuid::now_v7().to_string();

    let dt_req = DerivedMount {
        boundary_id: dt_boundary.clone(),
        parent: OccurrenceId::ROOT,
        name: "date-type".into(),
        plan: saved_plan(&dt_plan, &dt_plan.root)?,
    };
    let nv_req = DerivedMount {
        boundary_id: nv_boundary.clone(),
        parent: OccurrenceId::ROOT,
        name: "native".into(),
        plan: saved_plan(&nv_plan, &nv_plan.root)?,
    };
    let rt_req = DerivedMount {
        boundary_id: rt_boundary.clone(),
        parent: OccurrenceId::ROOT,
        name: "rated".into(),
        plan: saved_plan(&rt_plan, &rt_plan.root)?,
    };
    let imp_req = DerivedMount {
        boundary_id: imp_boundary.clone(),
        parent: OccurrenceId::ROOT,
        name: "imported-file".into(),
        plan: saved_plan(&imp_plan, &imp_plan.root)?,
    };
    let obj_req = DerivedMount {
        boundary_id: obj_boundary.clone(),
        parent: OccurrenceId::ROOT,
        name: "_objects".into(),
        plan: saved_plan(&obj_plan, &obj_plan.root)?,
    };

    progress.emit_transition("live_prepare", None, 0, 0, Some("preparing_5_views"));
    let dt_root = Box::pin(install_generation(
        &live_catalog,
        Box::pin(live_mount.prepare_derived(dt_req.clone())).await?,
        None,
    ))
    .await?;
    let nv_root = Box::pin(install_generation(
        &live_catalog,
        Box::pin(live_mount.prepare_derived(nv_req.clone())).await?,
        None,
    ))
    .await?;
    let rt_root = Box::pin(install_generation(
        &live_catalog,
        Box::pin(live_mount.prepare_derived(rt_req.clone())).await?,
        None,
    ))
    .await?;
    let imp_root = Box::pin(install_generation(
        &live_catalog,
        Box::pin(live_mount.prepare_derived(imp_req.clone())).await?,
        None,
    ))
    .await?;
    let obj_root = Box::pin(install_generation(
        &live_catalog,
        Box::pin(live_mount.prepare_derived(obj_req.clone())).await?,
        None,
    ))
    .await?;
    progress.sample_resources();

    // 4a. Live incremental refresh (<=180 items): measure total end-to-end wall time from commit
    // until the batch receipt's EXACT new file leaf is verified in BOTH `date-type` AND `native`.
    // Uses `apply_any_refresh` so Full/Unchanged regressions still produce a complete `gate_verdict.json`.
    progress.emit_transition(
        "live_refresh",
        Some("date-type"),
        0,
        0,
        Some("applying_batch"),
    );
    let live_day = "2026-12-05";
    let live_import_ms: i64 = 1_796_437_800_000;
    let (live_muts, first_live_work_temp, first_live_file_temp) =
        build_live_batch_for_provider(&live_provider_spec, args.live_batch_size, live_import_ms)?;

    let apply_start = Instant::now();
    let live_receipt = Box::pin(live_library.apply(
        format!("sg-live-batch:{}", uuid::Uuid::now_v7()),
        None,
        live_muts,
    ))
    .await?;
    let commit_apply_ms = elapsed_ms(apply_start);
    let live_e2e_start = Instant::now();
    let live_work_id = live_receipt.created_items[&first_live_work_temp].clone();
    let live_file_id = live_receipt.created_items[&first_live_file_temp].clone();

    let dt_t = Instant::now();
    let (dt_scope, _dt_dirty, dt_root) = Box::pin(apply_any_refresh(
        &live_library,
        &live_catalog,
        &live_ns,
        &live_mount_id,
        &live_space,
        &dt_boundary,
        &dt_req,
        dt_root,
    ))
    .await?;
    let dt_elapsed_ms = elapsed_ms(dt_t);

    let nv_t = Instant::now();
    let (nv_scope, _nv_dirty, nv_root) = Box::pin(apply_any_refresh(
        &live_library,
        &live_catalog,
        &live_ns,
        &live_mount_id,
        &live_space,
        &nv_boundary,
        &nv_req,
        nv_root,
    ))
    .await?;
    let nv_elapsed_ms = elapsed_ms(nv_t);

    let first_live_date_entry = match live_catalog
        .lookup(&live_mount_id, dt_root.occurrence_id, live_day)
        .await
    {
        Ok(day_entry) => match live_catalog
            .lookup(&live_mount_id, day_entry.occurrence_id, "video")
            .await
        {
            Ok(vid_dir) => list_all_children(&live_catalog, &live_mount_id, vid_dir.occurrence_id)
                .await?
                .into_iter()
                .find(|e| e.kind == EntryKind::File && e.canonical_item_id == live_file_id),
            Err(_) => None,
        },
        Err(_) => None,
    };
    let new_in_dt = first_live_date_entry.is_some();

    let new_in_nv = find_live_entry_in_native(
        &live_catalog,
        &live_mount_id,
        nv_root.occurrence_id,
        &live_provider_spec,
        &live_file_id,
    )
    .await?
    .is_some();
    let live_refresh_ms = elapsed_ms(live_e2e_start);

    let dt_is_partial = dt_scope == "Partial";
    let nv_is_partial = nv_scope == "Partial";
    let live_refresh_ok =
        dt_is_partial && nv_is_partial && new_in_dt && new_in_nv && live_refresh_ms < 500.0;

    let mut observed_live_refresh_scopes = BTreeMap::new();
    observed_live_refresh_scopes.insert("date-type".into(), dt_scope.clone());
    observed_live_refresh_scopes.insert("native".into(), nv_scope.clone());
    for (vname, b_id, req, root_e) in [
        ("rated", &rt_boundary, &rt_req, rt_root),
        ("imported-file", &imp_boundary, &imp_req, imp_root),
        ("_objects", &obj_boundary, &obj_req, obj_root),
    ] {
        let (sc, _, _next_root) = Box::pin(apply_any_refresh(
            &live_library,
            &live_catalog,
            &live_ns,
            &live_mount_id,
            &live_space,
            b_id,
            req,
            root_e,
        ))
        .await?;
        observed_live_refresh_scopes.insert(vname.into(), sc);
    }

    progress.sample_resources();
    max_retiring_generations = max_retiring_generations
        .max(count_retiring_generations(&live_catalog, &live_mount_id).await?);

    // 4b. Zero-CRDT-write rule hot-swap with an actual pre-swap mounted entry & held CAS FileReader
    // on the `date-type` generation being swapped. Never marks `old_fd_ok = true` when unmeasured!
    progress.emit_transition("rule_hot_swap", Some("date-type"), 0, 0, Some("swapping"));
    let (hot_swap_value, hot_swap_ok, hot_swap_desc, dt_req_for_ext) = if let Some(pre_swap_entry) =
        first_live_date_entry
    {
        let old_name = pre_swap_entry.name.clone();

        // Hold an actual pre-swap FileReader opened on a real file entry in `dt_root` (the swapped generation).
        let held_swapped_fd = if let Some(cas_dir) = private_cas.as_deref() {
            find_swapped_entry_with_cas_reader(
                &live_catalog,
                &live_mount_id,
                dt_root.occurrence_id,
                cas_dir,
                512,
            )
            .await?
        } else {
            None
        };

        let change_head_before = live_library.state().await?.change_head;
        let swap_start = Instant::now();
        let mut swapped_providers = live_providers.clone();
        for spec in &mut swapped_providers {
            if spec.id == live_provider_id {
                spec.short_code = Some("hotswap".into());
                spec.date_source_label = Some(DateSourceLabel {
                    code: Some("hotswap".into()),
                    separator: Some(".".into()),
                    max_chars: 18,
                });
            }
        }
        let state_now = live_library.state().await?;
        let (swapped_def, swapped_match) = date_type_program(&swapped_providers)?;
        let swapped_plan = ViewPlan::from_compiled(
            swapped_def,
            swapped_match,
            &ViewReadState {
                space: live_space.clone(),
                version: (&state_now).into(),
            },
        )?;
        let encoded_v2 = saved_plan(&swapped_plan, &swapped_plan.root)?;
        let digest_changed = encoded_v2.digest != dt_req.plan.digest;
        let swapped_req = DerivedMount {
            boundary_id: dt_boundary.clone(),
            parent: OccurrenceId::ROOT,
            name: "date-type".into(),
            plan: encoded_v2,
        };
        let applied_before = live_catalog
            .applied_lookup(&live_mount_id, OccurrenceId::ROOT, "date-type")
            .await?
            .ok_or("missing applied date-type entry before rule hot-swap")?;
        let swapped_root = Box::pin(install_generation(
            &live_catalog,
            Box::pin(live_mount.prepare_derived(swapped_req.clone())).await?,
            Some(applied_before.stamp()),
        ))
        .await?;
        let hot_swap_ms = elapsed_ms(swap_start);
        let change_head_after = live_library.state().await?.change_head;
        let zero_crdt_writes = change_head_after == change_head_before;

        let swapped_day = live_catalog
            .lookup(&live_mount_id, swapped_root.occurrence_id, live_day)
            .await?;
        let swapped_video = live_catalog
            .lookup(&live_mount_id, swapped_day.occurrence_id, "video")
            .await?;
        let swapped_children =
            list_all_children(&live_catalog, &live_mount_id, swapped_video.occurrence_id).await?;
        let new_name = swapped_children
            .iter()
            .find(|e| e.kind == EntryKind::File && e.canonical_item_id == live_file_id)
            .map(|e| e.name.clone())
            .unwrap_or_default();
        let new_name_visible =
            !new_name.is_empty() && new_name != old_name && new_name.starts_with("hotswap.");
        let old_name_absent = matches!(
            live_catalog
                .lookup(&live_mount_id, swapped_video.occurrence_id, &old_name)
                .await,
            Err(CatalogError::NotFound)
        );

        // Verify retiring catalog entry attributes + real held FileReader read on the swapped generation.
        let old_entry_ok = live_catalog
            .attributes_native(
                &live_mount_id,
                pre_swap_entry.occurrence_id,
                pre_swap_entry.native_incarnation,
            )
            .await
            .is_ok();
        let (old_fd_measured, old_fd_ok) = match held_swapped_fd {
            Some((held_entry, mut reader, size)) => {
                let held_attr_ok = live_catalog
                    .attributes_native(
                        &live_mount_id,
                        held_entry.occurrence_id,
                        held_entry.native_incarnation,
                    )
                    .await
                    .is_ok();
                let read_ok = tokio::task::spawn_blocking(move || {
                    let read_len = std::cmp::min(size, 4096);
                    if read_len == 0 {
                        return true;
                    }
                    reader
                        .read_at(0, read_len)
                        .is_ok_and(|bytes| bytes.len() as u64 == read_len)
                })
                .await
                .unwrap_or(false);
                (true, held_attr_ok && read_ok)
            }
            None => (false, false),
        };
        let ok = zero_crdt_writes
            && digest_changed
            && new_name_visible
            && old_name_absent
            && old_entry_ok
            && old_fd_measured
            && old_fd_ok
            && hot_swap_ms < 20_000.0;
        let fd_note = if old_fd_measured {
            format!("old_fd_ok={old_fd_ok}")
        } else {
            "old_fd=unmeasured (pass --cas-root with readable objects for swapped date-type entries or --waive rule_hot_swap_ms=<reason>)".to_owned()
        };
        let desc = format!(
            "publish_derived date-type rule hot-swap (zero_crdt_writes={zero_crdt_writes}, digest_changed={digest_changed}, new_visible={new_name_visible}, old_absent={old_name_absent}, old_entry_ok={old_entry_ok}, {fd_note})"
        );
        (Some(hot_swap_ms), ok, desc, swapped_req)
    } else {
        (
                None,
                false,
                "unmeasured: skipped rule hot-swap because live batch file leaf was not visible in date-type".to_owned(),
                dt_req,
            )
    };
    progress.sample_resources();
    max_retiring_generations = max_retiring_generations
        .max(count_retiring_generations(&live_catalog, &live_mount_id).await?);

    // 4c. Background slow-batch pure metadata enrichment (up to 100 works/batch) -> 100% Unchanged across all 5 views.
    progress.emit_transition("ext_enrichment", None, 0, 0, Some("collecting_works"));
    let mut target_work_ids = vec![live_work_id.clone()];
    let mut seen_works: BTreeSet<String> = target_work_ids.iter().cloned().collect();
    if target_work_ids.len() < args.ext_batch_size {
        let works_page = live_library
            .query(
                ItemQuery {
                    scope: ItemQueryScope::All,
                    predicate: ItemFilter {
                        types: vec![WORK_TYPE.into()],
                        properties: Vec::new(),
                    }
                    .into(),
                    order: Vec::new(),
                },
                String::new(),
                args.ext_batch_size.min(128) as u32,
            )
            .await?;
        for entry in works_page.entries {
            if target_work_ids.len() >= args.ext_batch_size {
                break;
            }
            if seen_works.insert(entry.item.id.clone()) {
                target_work_ids.push(entry.item.id);
            }
        }
    }
    let ext_batch_count = target_work_ids.len();

    let mut ext_muts = Vec::with_capacity(ext_batch_count * 2 + 2);
    for (i, wid) in target_work_ids.iter().enumerate() {
        ext_muts.push(ItemMutation::SetProperty {
            item: ItemRef::Id(wid.clone()),
            key: EXT_PROPERTY.into(),
            value: Some(serde_json::json!({ "sg_enriched": true, "seq": i })),
        });
        ext_muts.push(ItemMutation::SetProperty {
            item: ItemRef::Id(wid.clone()),
            key: SUMMARY_PROPERTY.into(),
            value: Some(format!("Slow-batch pure metadata summary #{i}").into()),
        });
    }
    for (chunk_idx, chunk) in ext_muts.chunks(180).enumerate() {
        live_library
            .apply(
                format!("sg-ext-chunk-{chunk_idx}:{}", uuid::Uuid::now_v7()),
                None,
                chunk.to_vec(),
            )
            .await?;
    }
    let ext_body_receipt = live_library
        .apply(
            format!("sg-ext-body:{}", uuid::Uuid::now_v7()),
            None,
            vec![
                work_body_mutation(
                    "sg-ext-body".into(),
                    "Scale Gate Body".into(),
                    Some("plain"),
                )?,
                ItemMutation::Link {
                    temp_id: "sg-ext-has-body".into(),
                    parent: ItemRef::Id(live_work_id),
                    child: ItemRef::Temp("sg-ext-body".into()),
                    relation: HAS_BODY_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: ItemProperties::new(),
                    order: ItemOrderTarget::End,
                },
            ],
        )
        .await?;
    let body_key = ItemBodyKey {
        space: live_space.clone(),
        item_id: ext_body_receipt.created_items["sg-ext-body"].clone(),
    };
    let cur_body = live_client.item_body_get(body_key.clone()).await?;
    live_client
        .item_body_edit(EditItemBody {
            key: body_key,
            command_id: format!("sg-ext-body-edit:{}", uuid::Uuid::now_v7()),
            expected_version: Some(cur_body.state.applied_version),
            text: "Scale gate slow-batch narrative body outside view footprint. ".repeat(80),
        })
        .await?;

    let mut observed_ext_enrichment_scopes = BTreeMap::new();
    let mut unchanged_views = 0usize;
    for (vname, b_id, req) in [
        ("date-type", &dt_boundary, &dt_req_for_ext),
        ("native", &nv_boundary, &nv_req),
        ("rated", &rt_boundary, &rt_req),
        ("imported-file", &imp_boundary, &imp_req),
        ("_objects", &obj_boundary, &obj_req),
    ] {
        let (dec, _) = plan_refresh_only(
            &live_library,
            &live_catalog,
            &live_ns,
            &live_mount_id,
            &live_space,
            b_id,
            req,
        )
        .await?;
        let label = scope_label(&dec).to_owned();
        if label == "Unchanged" {
            unchanged_views += 1;
        }
        observed_ext_enrichment_scopes.insert(vname.into(), label);
    }
    let ext_unchanged_ratio = unchanged_views as f64 / 5.0;
    progress.sample_resources();
    max_retiring_generations = max_retiring_generations
        .max(count_retiring_generations(&live_catalog, &live_mount_id).await?);

    drop(live_catalog);
    live_mount.close().await?;
    file_host.close().await?;

    // Stop continuous background sampler cleanly before computing final peak metrics.
    drop(_liveness);

    // Never turn a failed RSS probe into a bogus passing `0 MiB` peak.
    let peak_rss_kib = progress.peak_rss_kib().or_else(sample_rss_kib);
    let peak_rss_mib = peak_rss_kib.map(|kib| kib as f64 / 1024.0);
    let peak_wal_mib = progress.peak_wal_bytes().unwrap_or(0) as f64 / (1024.0 * 1024.0);
    let rss_samples_count = progress.rss_samples();
    let steady_resources_ok = peak_rss_mib.is_some_and(|mib| mib < 1536.0)
        && peak_wal_mib < 512.0
        && max_retiring_generations < 64;
    let steady_desc = match peak_rss_mib {
        Some(mib) => format!(
            "Continuous 100ms-sampled peak RSS={mib:.2}MiB (<1536MiB, samples={rss_samples_count}), peak WAL={peak_wal_mib:.2}MiB (<512MiB), max_retiring_generations={max_retiring_generations} (<64)"
        ),
        None => format!(
            "unmeasured: RSS sampling failed (samples=0); peak WAL={peak_wal_mib:.2}MiB, max_retiring_generations={max_retiring_generations}"
        ),
    };

    let metrics = vec![
        GateMetricVerdict {
            name: "mount_hot_lookup_p99_ms".into(),
            value: mount_hot_value,
            threshold: 1.0,
            comparator: "<".into(),
            unit: "ms".into(),
            samples: mount_hot_samples,
            measurement_point: mount_hot_desc,
            passed: mount_hot_passed,
            waived_exception: None,
            run_id: run_id.clone(),
        },
        GateMetricVerdict {
            name: "cold_flat_dir_ms".into(),
            value: cold_flat_ms,
            threshold: 300.0,
            comparator: "<".into(),
            unit: "ms".into(),
            samples: usize::from(cold_flat_ms.is_some()),
            measurement_point: cold_flat_desc,
            passed: cold_flat_ms.is_some_and(|ms| ms < 300.0),
            waived_exception: None,
            run_id: run_id.clone(),
        },
        GateMetricVerdict {
            name: "cold_nested_dir_first_page_ms".into(),
            value: cold_nested_ms,
            threshold: 500.0,
            comparator: "<".into(),
            unit: "ms".into(),
            samples: cold_nested_samples,
            measurement_point: cold_nested_desc,
            passed: cold_nested_ms.is_some_and(|ms| ms < 500.0),
            waived_exception: None,
            run_id: run_id.clone(),
        },
        GateMetricVerdict {
            name: "live_incremental_refresh_ms".into(),
            value: Some(live_refresh_ms),
            threshold: 500.0,
            comparator: "<".into(),
            unit: "ms".into(),
            samples: args.live_batch_size,
            measurement_point: format!(
                "Post-commit {}-item live batch refresh -> exact new file leaf visible in both views: total={live_refresh_ms:.2}ms (commit_apply={commit_apply_ms:.2}ms, date-type={dt_elapsed_ms:.2}ms scope={dt_scope} visible={new_in_dt}, native={nv_elapsed_ms:.2}ms scope={nv_scope} visible={new_in_nv})",
                args.live_batch_size,
            ),
            passed: live_refresh_ok,
            waived_exception: None,
            run_id: run_id.clone(),
        },
        GateMetricVerdict {
            name: "rule_hot_swap_ms".into(),
            value: hot_swap_value,
            threshold: 20_000.0,
            comparator: "<".into(),
            unit: "ms".into(),
            samples: usize::from(hot_swap_value.is_some()),
            measurement_point: hot_swap_desc,
            passed: hot_swap_ok,
            waived_exception: None,
            run_id: run_id.clone(),
        },
        GateMetricVerdict {
            name: "ext_enrichment_unchanged_ratio".into(),
            value: Some(ext_unchanged_ratio),
            threshold: 1.0,
            comparator: "==".into(),
            unit: "ratio".into(),
            samples: ext_batch_count * 5,
            measurement_point: format!(
                "Pure ext/summary/work_body enrichment ({ext_batch_count} works/batch) hitting Unchanged across {unchanged_views}/5 views"
            ),
            passed: unchanged_views == 5,
            waived_exception: None,
            run_id: run_id.clone(),
        },
        GateMetricVerdict {
            name: "steady_state_peak_rss_mib".into(),
            value: peak_rss_mib,
            threshold: 1536.0,
            comparator: "<".into(),
            unit: "MiB".into(),
            samples: rss_samples_count,
            measurement_point: steady_desc,
            passed: steady_resources_ok,
            waived_exception: None,
            run_id: run_id.clone(),
        },
    ];

    let total_ms = elapsed_ms(total_start);
    let verdict = evaluate_gate_verdict(
        run_id,
        &baseline.workspace,
        baseline.meta.snapshot_ms,
        views_covered,
        view_reports,
        observed_live_refresh_scopes,
        observed_ext_enrichment_scopes,
        catalog_hot_lookup_p99_ms,
        catalog_hot_getattr_p99_ms,
        metrics,
        &waives,
        peak_rss_mib,
        peak_wal_mib,
        max_retiring_generations,
        total_ms,
    );

    progress.emit_transition("verdict_write", None, 7, 5, Some("writing_verdict"));
    write_json_atomic(&args.output, &verdict)?;
    progress.emit_transition(
        "done",
        None,
        7,
        5,
        Some(if verdict.passed { "passed" } else { "failed" }),
    );

    Ok(verdict)
}
