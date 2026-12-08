//! View materialization, hot lookup/getattr, cold listing, live refresh, rule hot-swap,
//! ext-enrichment no-op, and search benchmarks over an imported Trove SQLite library.
use super::{
    bundle::BoxError,
    importer::{sample_rss_kib, sqlite_rwc_url},
    progress::{
        ProgressEmitter, collect_optional_outputs, collect_optional_paths,
        validate_output_paths_disjoint, write_json_atomic,
    },
    snapshot::{BaselineSnapshot, create_private_tempdir, prepare_private_cas_copy},
    views::{
        IMPORTED_FILE_VIEW_ID, OBJECTS_VIEW_ID, RATED_VIEW_ID, date_type_program,
        imported_file_program, native_program, objects_program, rated_program,
    },
};
use clap::{ArgAction, Args};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use trove_core::library::{
    ItemContentKind, ItemFile, ItemFilter, ItemMutation, ItemOrderTarget, ItemProperties,
    ItemQuery, ItemQueryScope, ItemRef, Library,
    catalog::{
        ARTIFACT_FILE_RELATION, ARTIFACT_TYPE, AUTHORED_RELATION, CATALOG_TYPE, CONFIRMED_PROPERTY,
        EXTERNAL_ID_PROPERTY, ExternalId, FILE_TYPE, HAS_BODY_RELATION, LOCATED_AT_RELATION,
        PUBLIC_IDENTITY_TYPE, ROLE_PROPERTY, Record, SOURCE_LOCATION_TYPE, SOURCE_PROPERTY,
        WORK_ARTIFACT_RELATION, WORK_TYPE,
        facts::{
            EXT_PROPERTY, FactOrigin, Facts, IS_PREFERRED, MediaFacts, MediaKind, MediaRole,
            PresentationFacts, SOURCE_DIR_COMPONENTS, SOURCE_KEY, SOURCE_PARENT_DIR,
            SOURCE_PROVIDER, SOURCE_REL_PATH, SOURCE_ROOT_ID, SUMMARY_PROPERTY, SourceFacts,
            TimeFact, TimeField, TimeInput, TimePrecision, TimeValue, VARIANT_KEY, ZoneOrigin,
            fact_properties,
        },
        normalize::{source_directory_components, source_parent_dir},
        record_mutation,
        search::SearchRequest,
        work_body_mutation,
    },
    views::{
        DateSourceLabel, NativeViewLayout, ProviderViewSpec, ViewCompiler, ViewLookupRequest,
        ViewPageRequest, ViewPlan, ViewTarget, presets, read::ViewReadState, saved::SavedView,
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
    items::{DIRECTORY_TYPE, EditItemBody, ItemBodyKey, ItemSpaceKey},
    service::Owner,
};
use weft_file_host::mount::MountOptions;
use weft_mount_bridge::FileSystemType;
use weft_mount_catalog::{
    CatalogError, CatalogStore, DerivedBinding, DerivedInputVersion, DerivedMount,
    DerivedNamespace, DerivedPhase, DerivedRefresh, DerivedReuse, Entry, EntryKind, EntryStamp,
    GenerationExecution, GenerationRootRef, GenerationStep, GenerationSwitch, MountConfig,
    OccurrenceId, PublicationCallback,
};
use weft_storage::Store;

/// Maximum resident set size budget (§6.6: `< 1.5 GiB`).
pub(super) const RSS_BUDGET_BYTES: u64 = 1_536 * 1024 * 1024;
/// Maximum steady-state SQLite WAL size budget (§6.6: `< 512 MiB`).
pub(super) const WAL_BUDGET_BYTES: u64 = 512 * 1024 * 1024;

#[derive(Args, Clone, Debug)]
pub struct BenchArgs {
    /// Imported Trove SQLite database file path.
    #[arg(long, value_name = "PATH")]
    pub target_sqlite: PathBuf,
    /// Optional CAS root (used when opening FileHost under `--mutate-live` and verifying open old fd reads).
    #[arg(long, value_name = "DIR")]
    pub cas_root: Option<PathBuf>,
    /// Target workspace ID (auto-discovered from `--target-sqlite` when omitted).
    #[arg(long, value_name = "ID")]
    pub space_id: Option<String>,
    /// Optional mounted FSKit volume directory for live `stat`/`readdir` P99 measurement.
    /// Never substituted by offline `CatalogStore` latency.
    #[arg(long = "mount-path", alias = "mount-point", value_name = "DIR")]
    pub mount_path: Option<PathBuf>,
    /// Explicit wide flat directory path for cold first-page timing
    /// (auto-detects `date-type/2026-11-07/video` when present, falling back to widest flat dir).
    #[arg(long = "wide-flat-dir", alias = "flat-dir", value_name = "PATH")]
    pub wide_flat_dir: Option<String>,
    /// Repeatable explicit nested directory paths for cold first-page (`limit=128`) timing
    /// (e.g. `date-type/2026-09-01/other` and `native/<provider>/<creator>`).
    #[arg(long = "nested-dir", value_name = "PATH", action = ArgAction::Append)]
    pub nested_dirs: Vec<String>,
    /// Search query string for `trove_search` verification (auto-selected if omitted).
    #[arg(long, value_name = "QUERY")]
    pub search_query: Option<String>,
    /// Exercise live-mutation benchmarks (incremental refresh, rule hot-switch, 100-item pure metadata batch)
    /// against an isolated snapshot of `--target-sqlite`.
    #[arg(long)]
    pub mutate_live: bool,
    /// Number of synthetic items inserted for live incremental batch refresh (1..=180).
    #[arg(long, default_value_t = 12, value_parser = parse_live_batch_size)]
    pub live_batch_size: usize,
    /// Target work batch size for pure metadata slow-batch enrichment (1..=100, default 100).
    #[arg(long, default_value_t = 100, value_parser = parse_ext_batch_size)]
    pub ext_batch_size: usize,
    /// Number of hot `lookup` / `getattr` samples.
    #[arg(long, default_value_t = 64, value_parser = parse_lookup_samples)]
    pub lookup_samples: usize,
    /// Optional output path for the structured JSON benchmark report.
    #[arg(long, value_name = "PATH")]
    pub json_report: Option<PathBuf>,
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

pub(super) fn parse_ext_batch_size(raw: &str) -> Result<usize, String> {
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

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct LatencyStats {
    pub samples: usize,
    pub min_ms: f64,
    pub p50_ms: f64,
    pub p95_ms: f64,
    pub p99_ms: f64,
    pub max_ms: f64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FskitHotStats {
    pub mount_path: String,
    pub stat: LatencyStats,
    pub readdir: LatencyStats,
    pub fskit_stat_p99_ms: f64,
    pub fskit_readdir_p99_ms: f64,
    pub fskit_p99_ms: f64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DateDirMtime {
    pub name: String,
    pub mtime_ns: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ViewMaterializeReport {
    pub view_name: String,
    pub materialize_ms: f64,
    pub directory_count: usize,
    pub file_count: usize,
    pub top_level_count: usize,
    pub date_mtimes: Vec<DateDirMtime>,
    pub newest_date_has_highest_mtime_ns: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ColdListReport {
    pub label: String,
    pub view: String,
    pub path: Vec<String>,
    pub full_path: String,
    pub auto_detected_target: bool,
    pub directory_entry_count: Option<usize>,
    pub first_page_entries: usize,
    pub entries: usize,
    pub has_more: bool,
    pub cold_first_page_ms: f64,
    pub cold_list_ms: f64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SearchBenchReport {
    pub query: String,
    pub latency_ms: f64,
    pub total_hits: u64,
    pub returned_hits: usize,
    pub sample_titles: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct LiveRefreshBench {
    pub batch_items: usize,
    pub ingest_apply_ms: f64,
    pub end_to_end_ms: f64,
    pub date_type_scope: String,
    pub date_type_plan_ms: f64,
    pub date_type_partial_refresh_ms: f64,
    pub date_type_is_partial: bool,
    pub date_type_dirty_subtrees: usize,
    pub native_scope: String,
    pub native_plan_ms: f64,
    pub native_partial_refresh_ms: f64,
    pub native_is_partial: bool,
    pub native_dirty_subtrees: usize,
    pub observed_scopes: BTreeMap<String, String>,
    pub new_entry_visible_in_date_type: bool,
    pub new_entry_visible_in_native: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RuleHotSwapBench {
    pub single_plugin_ms: f64,
    pub global_rename_ms: f64,
    pub hot_swap_ms: f64,
    pub change_head_before: u64,
    pub change_head_after: u64,
    pub zero_crdt_writes: bool,
    pub single_plugin_digest_changed: bool,
    pub single_plugin_cow_reused: bool,
    pub single_plugin_old_label: String,
    pub single_plugin_new_label: String,
    pub single_plugin_new_label_visible: bool,
    pub single_plugin_old_label_absent: bool,
    pub digest_changed: bool,
    pub old_name: String,
    pub new_name: String,
    pub new_name_visible: bool,
    pub old_name_absent: bool,
    pub old_entry_attr_ok: bool,
    pub old_fd_measured: bool,
    pub old_fd_continuous_read_ok: bool,
    pub candidate_failure_preserves_active_ok: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ExtEnrichmentBench {
    pub batch_items: usize,
    pub apply_ms: f64,
    pub per_item_ms: f64,
    pub plan_total_ms: f64,
    pub date_type_plan_ms: f64,
    pub date_type_unchanged: bool,
    pub native_plan_ms: f64,
    pub native_unchanged: bool,
    pub observed_scopes: BTreeMap<String, String>,
    pub per_view_plan_ms: BTreeMap<String, f64>,
    pub unchanged_views: usize,
    pub total_views: usize,
    pub unchanged_ratio: f64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct LiveMutationReport {
    pub live_refresh: LiveRefreshBench,
    pub rule_hot_swap: RuleHotSwapBench,
    pub ext_enrichment: ExtEnrichmentBench,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct BenchReport {
    pub space_id: String,
    pub baseline_epoch: String,
    pub baseline_head: i64,
    pub baseline_change_head: i64,
    pub snapshot_ms: f64,
    pub date_type: ViewMaterializeReport,
    pub native: ViewMaterializeReport,
    pub hot_lookup: LatencyStats,
    pub hot_getattr: LatencyStats,
    pub catalog_store_p99_ms: Option<f64>,
    pub fskit_p99_ms: Option<f64>,
    pub fskit_hot: Option<FskitHotStats>,
    pub cold_flat_dir: Option<ColdListReport>,
    pub cold_nested_dirs: Vec<ColdListReport>,
    pub cold_nested_dir: Option<ColdListReport>,
    pub search: SearchBenchReport,
    pub live_mutations: Option<LiveMutationReport>,
    pub peak_rss_kib: Option<u64>,
    pub peak_rss_bytes: Option<u64>,
    pub peak_wal_bytes: u64,
    pub peak_retiring_generations: usize,
    pub rss_under_1536_mib: bool,
    pub wal_under_512_mib: bool,
    pub total_ms: f64,
}

pub(super) fn scope_label(decision: &DerivedRefresh) -> &'static str {
    match decision {
        DerivedRefresh::Unchanged(_) => "Unchanged",
        DerivedRefresh::Partial { .. } => "Partial",
        DerivedRefresh::Full(_) => "Full",
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct ParsedMountEntry {
    pub source: String,
    pub mountpoint: PathBuf,
    pub fstype: String,
}

fn redact_mount_source(source: &str) -> String {
    match source.split_once('?') {
        Some((base, _)) => format!("{base}?<redacted>"),
        None => source.to_owned(),
    }
}

/// Parse macOS `/sbin/mount` output lines of the form:
/// `<source> on <mountpoint> (<fstype>[, <opt>, ...])`.
pub(super) fn parse_macos_mount_table(output: &str) -> Vec<ParsedMountEntry> {
    let mut entries = Vec::new();
    for line in output.lines() {
        let trimmed = line.trim();
        let Some(without_close) = trimmed.strip_suffix(')') else {
            continue;
        };
        let Some((head, options)) = without_close.rsplit_once(" (") else {
            continue;
        };
        let Some(fstype) = options.split(',').next().map(str::trim) else {
            continue;
        };
        if fstype.is_empty() {
            continue;
        }
        let Some((source, mountpoint)) = head.split_once(" on ") else {
            continue;
        };
        let source = source.trim();
        let mountpoint = mountpoint.trim();
        if source.is_empty() || mountpoint.is_empty() {
            continue;
        }
        entries.push(ParsedMountEntry {
            source: source.to_owned(),
            mountpoint: PathBuf::from(mountpoint),
            fstype: fstype.to_owned(),
        });
    }
    entries
}

#[cfg(not(target_os = "macos"))]
fn parse_unix_mount_table(output: &str) -> Vec<ParsedMountEntry> {
    let mut entries = Vec::new();
    for line in output.lines() {
        let trimmed = line.trim();
        let Some(without_close) = trimmed.strip_suffix(')') else {
            continue;
        };
        let Some((head, _options)) = without_close.rsplit_once(" (") else {
            continue;
        };
        let Some((before_type, fstype)) = head.rsplit_once(" type ") else {
            continue;
        };
        let fstype = fstype.trim();
        let Some((source, mountpoint)) = before_type.split_once(" on ") else {
            continue;
        };
        let source = source.trim();
        let mountpoint = mountpoint.trim();
        if source.is_empty() || mountpoint.is_empty() || fstype.is_empty() {
            continue;
        }
        entries.push(ParsedMountEntry {
            source: source.to_owned(),
            mountpoint: PathBuf::from(mountpoint),
            fstype: fstype.to_owned(),
        });
    }
    entries
}

fn is_valid_weftfs_entry(entry: &ParsedMountEntry) -> bool {
    entry.fstype == "weftfs" && entry.source.starts_with("weftfs://")
}

/// Verify that `canonical_path` resolves to an actual mounted `weftfs` filesystem
/// (`fstype == "weftfs"` and `source` starting with `weftfs://`) at its deepest
/// matching OS mountpoint, with no conflicting mount at that mountpoint and no
/// nested non-`weftfs` child mount underneath `canonical_path`.
pub(super) fn verify_weftfs_mount_entries(
    canonical_path: &Path,
    entries: &[ParsedMountEntry],
) -> Result<ParsedMountEntry, BoxError> {
    let mut deepest_depth: Option<usize> = None;
    let mut deepest: Vec<&ParsedMountEntry> = Vec::new();

    for entry in entries {
        if canonical_path.starts_with(&entry.mountpoint) {
            let depth = entry.mountpoint.components().count();
            match deepest_depth {
                None => {
                    deepest_depth = Some(depth);
                    deepest.clear();
                    deepest.push(entry);
                }
                Some(best) if depth > best => {
                    deepest_depth = Some(depth);
                    deepest.clear();
                    deepest.push(entry);
                }
                Some(best) if depth == best => {
                    deepest.push(entry);
                }
                _ => {}
            }
        }
    }

    if deepest.is_empty() {
        return Err(format!(
            "--mount-path '{}' does not match any mounted OS filesystem (expected a mounted weftfs volume)",
            canonical_path.display()
        )
        .into());
    }

    if deepest.len() > 1 || !is_valid_weftfs_entry(deepest[0]) {
        let actual = deepest[0];
        return Err(format!(
            "--mount-path '{}' is not a mounted weftfs filesystem (resolved mountpoint '{}', fstype='{}', source='{}'); refusing to report local directory timings as live FSKit latency",
            canonical_path.display(),
            actual.mountpoint.display(),
            actual.fstype,
            redact_mount_source(&actual.source),
        )
        .into());
    }

    // Refuse any non-`weftfs` child mount nested under `--mount-path` so walking subdirectories
    // cannot silently measure an ordinary local filesystem.
    for entry in entries {
        if entry.mountpoint != canonical_path
            && entry.mountpoint.starts_with(canonical_path)
            && !is_valid_weftfs_entry(entry)
        {
            return Err(format!(
                "--mount-path '{}' contains nested non-weftfs mount '{}' (fstype='{}')",
                canonical_path.display(),
                entry.mountpoint.display(),
                entry.fstype,
            )
            .into());
        }
    }

    Ok(deepest[0].clone())
}

/// Validate that `--mount-path` is a readable directory backed by a real live `weftfs`
/// OS mount (`weftfs://` + `weftfs` filesystem type). Never uses `unsafe` code.
pub(super) fn validate_fskit_mount_path(mount_path: &Path) -> Result<PathBuf, BoxError> {
    let meta = fs::metadata(mount_path)
        .map_err(|err| format!("--mount-path is missing or inaccessible: {err}"))?;
    if !meta.is_dir() {
        return Err("--mount-path must be a readable directory".into());
    }
    let canonical = fs::canonicalize(mount_path)
        .map_err(|err| format!("failed to canonicalize --mount-path: {err}"))?;

    #[cfg(target_os = "macos")]
    let output = std::process::Command::new("/sbin/mount")
        .output()
        .map_err(|err| format!("failed to inspect OS mount table via /sbin/mount: {err}"))?;
    #[cfg(not(target_os = "macos"))]
    let output = std::process::Command::new("mount")
        .output()
        .map_err(|err| format!("failed to inspect OS mount table via mount: {err}"))?;

    if !output.status.success() {
        return Err(format!(
            "OS mount table inspection failed with status {}",
            output.status
        )
        .into());
    }
    let stdout = String::from_utf8_lossy(&output.stdout);
    #[cfg(target_os = "macos")]
    let entries = parse_macos_mount_table(&stdout);
    #[cfg(not(target_os = "macos"))]
    let entries = parse_unix_mount_table(&stdout);

    let _ = verify_weftfs_mount_entries(&canonical, &entries)?;
    Ok(canonical)
}

/// Measure hot `stat` (`symlink_metadata`) and first-page `readdir` (`<= 128` entries) latency
/// directly through a live mounted `weftfs` filesystem path (`--mount-path`).
/// Fails closed if `--mount-path` is not a mounted `weftfs` volume; never substitutes
/// offline `CatalogStore` or local APFS timings.
pub(super) fn measure_fskit_hot_stats(
    mount_path: &Path,
    max_samples: usize,
) -> Result<FskitHotStats, BoxError> {
    let canonical = validate_fskit_mount_path(mount_path)?;
    let dir_cap = max_samples.clamp(1, 32);
    let mut entry_paths = Vec::with_capacity(max_samples);
    let mut dir_paths = Vec::with_capacity(dir_cap);
    dir_paths.push(canonical.clone());
    let mut stack: Vec<(PathBuf, usize)> = vec![(canonical, 0)];
    while let Some((dir, depth)) = stack.pop() {
        if entry_paths.len() >= max_samples && dir_paths.len() >= dir_cap {
            break;
        }
        let Ok(entries) = fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let p = entry.path();
            if entry_paths.len() < max_samples {
                entry_paths.push(p.clone());
            }
            if depth < 4 && fs::symlink_metadata(&p).is_ok_and(|m| m.is_dir()) {
                if dir_paths.len() < dir_cap {
                    dir_paths.push(p.clone());
                }
                stack.push((p, depth + 1));
            }
            if entry_paths.len() >= max_samples && dir_paths.len() >= dir_cap {
                break;
            }
        }
    }

    // Warm metadata and first-page directory caches once through the mounted filesystem interface.
    for p in &entry_paths {
        let _ = fs::symlink_metadata(p)?;
    }
    for d in &dir_paths {
        let _ = fs::read_dir(d)?.take(128).count();
    }

    let mut stat_ms = Vec::with_capacity(entry_paths.len());
    for p in &entry_paths {
        let t = Instant::now();
        let _ = fs::symlink_metadata(p)?;
        stat_ms.push(elapsed_ms(t));
    }

    let mut readdir_ms = Vec::with_capacity(dir_paths.len());
    for d in &dir_paths {
        let t = Instant::now();
        let _ = fs::read_dir(d)?.take(128).count();
        readdir_ms.push(elapsed_ms(t));
    }

    let stat = summarize_latencies(stat_ms);
    let readdir = summarize_latencies(readdir_ms);
    let fskit_stat_p99_ms = stat.p99_ms;
    let fskit_readdir_p99_ms = readdir.p99_ms;
    // Headline hot lookup/getattr P99 tracks live filesystem `stat` (lookup + getattr);
    // `readdir` first-page latency is recorded alongside it without conflation.
    let fskit_p99_ms = fskit_stat_p99_ms;
    Ok(FskitHotStats {
        mount_path: mount_path.display().to_string(),
        stat,
        readdir,
        fskit_stat_p99_ms,
        fskit_readdir_p99_ms,
        fskit_p99_ms,
    })
}

pub(super) async fn count_retiring_generations(
    catalog: &CatalogStore,
    mount_id: &str,
) -> Result<usize, BoxError> {
    let rows = catalog.derived_generations(mount_id).await?;
    Ok(rows
        .into_iter()
        .filter(|r| r.phase == DerivedPhase::Retiring)
        .count())
}

pub(super) fn elapsed_ms(start: Instant) -> f64 {
    start.elapsed().as_secs_f64() * 1000.0
}

pub(super) fn summarize_latencies(mut samples: Vec<f64>) -> LatencyStats {
    if samples.is_empty() {
        return LatencyStats {
            samples: 0,
            min_ms: 0.0,
            p50_ms: 0.0,
            p95_ms: 0.0,
            p99_ms: 0.0,
            max_ms: 0.0,
        };
    }
    samples.sort_by(f64::total_cmp);
    let pct = |p: f64| -> f64 {
        let idx = ((samples.len() - 1) as f64 * p).round() as usize;
        samples[idx.min(samples.len() - 1)]
    };
    LatencyStats {
        samples: samples.len(),
        min_ms: samples[0],
        p50_ms: pct(0.50),
        p95_ms: pct(0.95),
        p99_ms: pct(0.99),
        max_ms: *samples.last().unwrap_or(&0.0),
    }
}

fn is_iso_day(name: &str) -> bool {
    let b = name.as_bytes();
    b.len() == 10
        && b[4] == b'-'
        && b[7] == b'-'
        && b[0..4].iter().all(u8::is_ascii_digit)
        && b[5..7].iter().all(u8::is_ascii_digit)
        && b[8..10].iter().all(u8::is_ascii_digit)
}

pub(super) async fn install_generation(
    catalog: &CatalogStore,
    next: GenerationRootRef,
    expected: Option<weft_mount_catalog::EntryStamp>,
) -> Result<Entry, BoxError> {
    let mount = &next.mount_id;
    let operation = uuid::Uuid::now_v7().to_string();
    let publication = catalog
        .prepare_generation_switch(&GenerationSwitch {
            operation_id: operation.clone(),
            next: next.clone(),
            expected,
        })
        .await?;
    let stage = catalog
        .staging(mount, &operation)
        .await?
        .ok_or("missing generation staging entry")?;
    let temp = &stage.temporary;
    let (source, destination_parent, destination_name) =
        if let Some(previous) = &publication.previous {
            (previous, temp.parent, temp.name.clone())
        } else {
            catalog
                .publication_callback(
                    mount,
                    &operation,
                    &PublicationCallback::Create {
                        parent: temp.parent,
                        name: temp.name.clone(),
                        kind: EntryKind::Directory,
                        link_target: None,
                    },
                )
                .await?;
            (temp, next.parent, next.name.clone())
        };
    let rename = PublicationCallback::Rename {
        file_id: source.file_id,
        native_incarnation: source.native_incarnation,
        source_parent: source.parent,
        source_name: source.name.clone(),
        destination_parent,
        destination_name,
        over_file_id: None,
        over_native_incarnation: None,
    };
    let session = uuid::Uuid::now_v7().to_string();
    catalog
        .generation_issued(
            mount,
            &operation,
            &GenerationStep {
                session_id: session.clone(),
                step: 2,
                callback: rename.clone(),
            },
        )
        .await?;
    catalog
        .publication_callback(mount, &operation, &rename)
        .await?;
    catalog
        .generation_executed(
            mount,
            &operation,
            &GenerationExecution {
                session_id: session.clone(),
                step: 2,
                syscall_started_ns: 1,
                syscall_returned_ns: 3,
                callbacks_drained_ns: 4,
            },
        )
        .await?;
    let step = if let Some(previous) = publication.previous {
        catalog
            .publication_callback(
                mount,
                &operation,
                &PublicationCallback::Remove {
                    file_id: previous.file_id,
                    native_incarnation: previous.native_incarnation,
                    parent: temp.parent,
                    name: temp.name.clone(),
                },
            )
            .await?;
        3
    } else {
        2
    };
    catalog
        .settle_generation(mount, &operation, &session, step)
        .await?;
    Ok(catalog.lookup(mount, next.parent, &next.name).await?)
}

pub(super) async fn compile_into_catalog(
    catalog: &CatalogStore,
    namespace: &Namespace,
    mount_id: &str,
    space: &ItemSpaceKey,
    request: &DerivedMount,
    expected: Option<weft_mount_catalog::EntryStamp>,
) -> Result<(Entry, f64), BoxError> {
    let start = Instant::now();
    let snapshot = namespace.pin(&request.plan, space).await?;
    eprintln!(
        "[bench] {} pin (pinned={}): {:.1}ms",
        request.name,
        snapshot.is_some(),
        elapsed_ms(start)
    );
    let candidate = catalog
        .begin_derived_using(mount_id, request, snapshot.as_ref())
        .await?;
    let t_prep = Instant::now();
    let plan = match snapshot.as_ref() {
        Some(snap) => snap.reader.prepare(&request.plan, &snap.input).await?,
        None => {
            namespace
                .prepare(&request.plan, &candidate.binding.input)
                .await?
        }
    };
    eprintln!(
        "[bench] {} prepare: {:.1}ms",
        request.name,
        elapsed_ms(t_prep)
    );
    let t_comp = Instant::now();
    let next = Box::pin(catalog.complete_derived_using(
        mount_id,
        &candidate.binding,
        &plan,
        None,
        snapshot.as_ref(),
    ))
    .await?;
    eprintln!(
        "[bench] {} complete_derived_using: {:.1}ms",
        request.name,
        elapsed_ms(t_comp)
    );
    let root = Box::pin(install_generation(catalog, next, expected)).await?;
    drop(snapshot);
    eprintln!(
        "[bench] {} total materialize+install: {:.1}ms",
        request.name,
        elapsed_ms(start)
    );
    Ok((root, elapsed_ms(start)))
}

pub(super) struct WalkedTree {
    pub directory_count: usize,
    pub file_count: usize,
    pub top_level_count: usize,
    pub date_mtimes: Vec<DateDirMtime>,
    pub newest_date_has_highest_mtime_ns: bool,
    pub samples: Vec<(OccurrenceId, String)>,
    pub file_hashes: Vec<String>,
    pub widest_flat_dir: Option<(Vec<String>, usize)>,
    pub widest_nested_dir: Option<(Vec<String>, usize)>,
    pub second_widest_nested_dir: Option<(Vec<String>, usize)>,
    pub nov07_video_entries: Option<usize>,
    pub sep01_other_entries: Option<usize>,
}

pub(super) async fn list_all_children(
    catalog: &CatalogStore,
    mount_id: &str,
    parent: OccurrenceId,
) -> Result<Vec<Entry>, BoxError> {
    let mut out = Vec::new();
    let mut after = String::new();
    loop {
        let page = catalog.page(mount_id, parent, &after, 128).await?;
        out.extend(page.entries);
        if !page.has_more {
            break;
        }
        after = page.through;
    }
    Ok(out)
}

pub(super) async fn walk_materialized_tree(
    catalog: &CatalogStore,
    mount_id: &str,
    root: &Entry,
    check_date_mtimes: bool,
    max_samples: usize,
) -> Result<WalkedTree, BoxError> {
    let mut directory_count = 0usize;
    let mut file_count = 0usize;
    let mut samples = Vec::new();
    let mut file_hashes = Vec::new();
    let mut widest_flat_dir: Option<(Vec<String>, usize)> = None;
    let mut widest_flat_files = 0usize;
    let mut widest_nested_dir: Option<(Vec<String>, usize)> = None;
    let mut second_widest_nested_dir: Option<(Vec<String>, usize)> = None;
    let mut nov07_video_entries: Option<usize> = None;
    let mut sep01_other_entries: Option<usize> = None;
    let mut date_mtimes = Vec::new();

    let top = list_all_children(catalog, mount_id, root.occurrence_id).await?;
    let top_level_count = top.len();

    if check_date_mtimes {
        for entry in &top {
            if entry.kind == EntryKind::Directory && is_iso_day(&entry.name) {
                let attrs = catalog
                    .attributes_native(mount_id, entry.occurrence_id, entry.native_incarnation)
                    .await?;
                date_mtimes.push(DateDirMtime {
                    name: entry.name.clone(),
                    mtime_ns: attrs.attributes.modify_time_ns,
                });
            }
        }
        date_mtimes.sort_by(|a, b| b.name.cmp(&a.name));
    }
    let newest_date_has_highest_mtime_ns = if date_mtimes.len() <= 1 {
        !date_mtimes.is_empty() || !check_date_mtimes
    } else {
        date_mtimes
            .windows(2)
            .all(|pair| pair[0].mtime_ns > pair[1].mtime_ns)
    };

    let mut stack: Vec<(Vec<String>, OccurrenceId)> = vec![(Vec::new(), root.occurrence_id)];
    while let Some((path, parent_id)) = stack.pop() {
        let children = list_all_children(catalog, mount_id, parent_id).await?;
        let total_entries = children.len();
        if path.len() == 2 && path[0] == "2026-11-07" && path[1] == "video" {
            nov07_video_entries = Some(total_entries);
        } else if path.len() == 2 && path[0] == "2026-09-01" && path[1] == "other" {
            sep01_other_entries = Some(total_entries);
        }
        let mut direct_files = 0usize;
        let mut direct_dirs = 0usize;
        for child in &children {
            if samples.len() < max_samples {
                samples.push((parent_id, child.name.clone()));
            }
            match child.kind {
                EntryKind::Directory => {
                    directory_count += 1;
                    direct_dirs += 1;
                }
                _ => {
                    file_count += 1;
                    direct_files += 1;
                    if file_hashes.len() < 64
                        && let Some(ref f) = child.file
                        && super::snapshot::is_valid_cas_hash(&f.hash)
                        && !file_hashes.contains(&f.hash)
                    {
                        file_hashes.push(f.hash.clone());
                    }
                }
            }
        }
        if direct_files > widest_flat_files {
            widest_flat_files = direct_files;
            widest_flat_dir = Some((path.clone(), total_entries));
        }
        if direct_dirs > 0 && !path.is_empty() {
            if widest_nested_dir
                .as_ref()
                .is_none_or(|(_, best)| direct_dirs > *best)
            {
                if let Some(prev) = widest_nested_dir.take() {
                    second_widest_nested_dir = Some(prev);
                }
                widest_nested_dir = Some((path.clone(), direct_dirs));
            } else if second_widest_nested_dir
                .as_ref()
                .is_none_or(|(_, best)| direct_dirs > *best)
            {
                second_widest_nested_dir = Some((path.clone(), direct_dirs));
            }
        }
        for child in children.into_iter().rev() {
            if child.kind == EntryKind::Directory {
                let mut child_path = path.clone();
                child_path.push(child.name);
                stack.push((child_path, child.occurrence_id));
            }
        }
    }

    Ok(WalkedTree {
        directory_count,
        file_count,
        top_level_count,
        date_mtimes,
        newest_date_has_highest_mtime_ns,
        samples,
        file_hashes,
        widest_flat_dir,
        widest_nested_dir,
        second_widest_nested_dir,
        nov07_video_entries,
        sep01_other_entries,
    })
}

pub(super) struct FiveViewPlans {
    pub date_type: ViewPlan,
    pub native: ViewPlan,
    pub rated: ViewPlan,
    pub imported_file: ViewPlan,
    pub objects: ViewPlan,
    pub providers: Vec<ProviderViewSpec>,
}

impl FiveViewPlans {
    pub(super) fn plan_for_view(&self, view_name: &str) -> Result<&ViewPlan, BoxError> {
        match view_name {
            "date-type" => Ok(&self.date_type),
            "native" => Ok(&self.native),
            "rated" => Ok(&self.rated),
            "imported-file" => Ok(&self.imported_file),
            "_objects" => Ok(&self.objects),
            other => Err(format!("unsupported view name {other:?}; expected one of date-type, native, rated, imported-file, _objects").into()),
        }
    }
}

pub(super) async fn load_all_five_views(library: &Library) -> Result<FiveViewPlans, BoxError> {
    let saved = library.saved_views();
    let mut by_id: BTreeMap<String, SavedView> = BTreeMap::new();
    if let Ok(first) = saved.list(String::new(), 128).await {
        for v in first.entries {
            by_id.insert(v.definition.identity.id.clone(), v);
        }
        if first.has_more {
            let mut after = first.through;
            loop {
                let page = saved.list(after.clone(), 128).await?;
                for v in page.entries {
                    by_id.insert(v.definition.identity.id.clone(), v);
                }
                if !page.has_more {
                    break;
                }
                after = page.through;
            }
        }
    }

    let providers = by_id
        .get(presets::DATE_TYPE_VIEW)
        .or_else(|| by_id.get(presets::NATIVE_VIEW))
        .map(|v| v.definition.providers.clone())
        .unwrap_or_default();

    let state = library.state().await?;
    let read_state = ViewReadState {
        space: library.space(),
        version: (&state).into(),
    };

    let date_type = if let Some(view) = by_id.get(presets::DATE_TYPE_VIEW) {
        ViewPlan::from_compiled(view.definition.clone(), view.matching.clone(), &read_state)?
    } else {
        let (def, matching) = date_type_program(&providers)?;
        ViewPlan::from_compiled(def, matching, &read_state)?
    };

    let native = if let Some(view) = by_id.get(presets::NATIVE_VIEW) {
        ViewPlan::from_compiled(view.definition.clone(), view.matching.clone(), &read_state)?
    } else {
        let (def, matching) = native_program(&providers)?;
        ViewPlan::from_compiled(def, matching, &read_state)?
    };

    let rated = if let Some(view) = by_id.get(RATED_VIEW_ID) {
        ViewPlan::from_compiled(view.definition.clone(), view.matching.clone(), &read_state)?
    } else {
        let (def, matching) = rated_program()?;
        ViewPlan::from_compiled(def, matching, &read_state)?
    };

    let imported_file = if let Some(view) = by_id.get(IMPORTED_FILE_VIEW_ID) {
        ViewPlan::from_compiled(view.definition.clone(), view.matching.clone(), &read_state)?
    } else {
        let (def, matching) = imported_file_program()?;
        ViewPlan::from_compiled(def, matching, &read_state)?
    };

    let objects = if let Some(view) = by_id.get(OBJECTS_VIEW_ID) {
        ViewPlan::from_compiled(view.definition.clone(), view.matching.clone(), &read_state)?
    } else {
        let (def, matching) = objects_program()?;
        ViewPlan::from_compiled(def, matching, &read_state)?
    };

    Ok(FiveViewPlans {
        date_type,
        native,
        rated,
        imported_file,
        objects,
        providers,
    })
}

pub(super) fn parse_view_path(raw: &str, default_view: &str) -> (String, Vec<String>) {
    let trimmed = raw.trim().trim_matches('/');
    let mut parts: Vec<String> = trimmed
        .split('/')
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .collect();
    if let Some(first) = parts.first()
        && matches!(
            first.as_str(),
            "date-type" | "native" | "rated" | "imported-file" | "_objects"
        )
    {
        let view = parts.remove(0);
        return (view, parts);
    }
    (default_view.to_owned(), parts)
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn cold_first_page_directory(
    sqlite_url: &str,
    space_id: &str,
    label: &str,
    view_name: &str,
    selected_plan: &ViewPlan,
    components: &[String],
    auto_detected_target: bool,
    known_entry_count: Option<usize>,
) -> Result<ColdListReport, BoxError> {
    // Open a brand-new Owner so SQLite connection caches start cold, binding the EXACT
    // selected view's compiled definition & matching query via ViewCompiler.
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
            return Err(format!(
                "cold_first_page_directory path component {name:?} not found in view {view_name}"
            )
            .into());
        };
        let ViewTarget::Directory { key } = entry.target else {
            owner.close().await?;
            return Err(format!(
                "cold_first_page_directory path component {name:?} is not a directory"
            )
            .into());
        };
        dir = key;
    }
    let start = Instant::now();
    let page = views
        .page(ViewPageRequest {
            view: plan.definition.identity.clone(),
            directory: dir.clone(),
            generation: Some(plan.generation.clone()),
            after: String::new(),
            limit: 128,
        })
        .await?;
    let cold_first_page_ms = elapsed_ms(start);
    let first_page_entries = page.entries.len();
    let has_more = page.has_more;

    // Count total entries strictly AFTER stopping the cold first-page timer when not already
    // known from Phase 1 tree walk.
    let directory_entry_count = if let Some(known) = known_entry_count {
        Some(known)
    } else if !has_more {
        Some(first_page_entries)
    } else {
        let mut total = first_page_entries;
        let mut after = page.through;
        while total < 200_000 {
            let next = views
                .page(ViewPageRequest {
                    view: plan.definition.identity.clone(),
                    directory: dir.clone(),
                    generation: Some(plan.generation.clone()),
                    after: after.clone(),
                    limit: 128,
                })
                .await?;
            total = total.saturating_add(next.entries.len());
            if !next.has_more {
                break;
            }
            after = next.through;
        }
        Some(total)
    };

    owner.close().await?;
    let full_path = if components.is_empty() {
        view_name.to_owned()
    } else {
        format!("{view_name}/{}", components.join("/"))
    };
    Ok(ColdListReport {
        label: label.to_owned(),
        view: view_name.to_owned(),
        path: components.to_vec(),
        full_path,
        auto_detected_target,
        directory_entry_count,
        first_page_entries,
        entries: first_page_entries,
        has_more,
        cold_first_page_ms,
        cold_list_ms: cold_first_page_ms,
    })
}

async fn pick_default_search_query(library: &Library) -> Result<String, BoxError> {
    let page = library
        .query(
            ItemQuery {
                scope: ItemQueryScope::All,
                predicate: ItemFilter {
                    types: vec![trove_core::library::catalog::WORK_TYPE.into()],
                    properties: Vec::new(),
                }
                .into(),
                order: Vec::new(),
            },
            String::new(),
            16,
        )
        .await?;
    for entry in page.entries {
        if let Some(token) = entry
            .item
            .title
            .split(|c: char| !c.is_alphanumeric())
            .find(|tok| tok.chars().count() >= 3)
        {
            return Ok(token.to_owned());
        }
    }
    Ok("work".into())
}

pub(super) async fn current_binding(
    catalog: &CatalogStore,
    mount_id: &str,
    boundary_id: &str,
) -> Result<DerivedBinding, BoxError> {
    let rows = catalog.derived_generations(mount_id).await?;
    rows.into_iter()
        .find(|row| row.boundary_id == boundary_id && row.phase == DerivedPhase::Current)
        .map(|row| row.binding)
        .ok_or_else(|| {
            format!("missing current derived generation for boundary {boundary_id}").into()
        })
}

pub(super) fn current_uid_gid(dir: &Path) -> Result<(u32, u32), BoxError> {
    let meta = std::fs::metadata(dir)?;
    Ok((meta.uid(), meta.gid()))
}

async fn run_live_mutations(
    baseline: &BaselineSnapshot,
    cas_root: Option<&Path>,
    space_id: &str,
    base_providers: &[ProviderViewSpec],
    live_batch_size: usize,
    ext_batch_size: usize,
    progress: &ProgressEmitter,
) -> Result<LiveMutationReport, BoxError> {
    let tmp = create_private_tempdir("trove-bench-live-")?;
    let host_root = tmp.path().join("bench-host");
    let private_cas = if let Some(src_cas) = cas_root {
        let cas_dst = tmp.path().join("private-cas");
        let sampled = baseline.sample_file_hashes(256)?;
        prepare_private_cas_copy(src_cas, &cas_dst, &sampled)?;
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
    // Initialize a valid private FileHost layout via public API, then replace its
    // `library.sqlite` strictly from the quiescent consistent baseline snapshot.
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
    let db_path = host_root.join("library.sqlite");
    baseline.derive_copy_to(&db_path)?;
    progress.set_wal_watch_db(Some(db_path.clone()));
    {
        use weft_storage::sea_orm::TransactionTrait;
        let snap_url = sqlite_rwc_url(&db_path)?;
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
    let owner = file_host.owner();
    let client = Client::direct(owner.clone());
    let library = Library::local(owner.clone(), space_id);
    let space = library.space();

    // Create a mount root directory Item on this live benchmark snapshot.
    let root_receipt = library
        .apply(
            format!("bench-mount-root:{}", uuid::Uuid::now_v7()),
            None,
            vec![ItemMutation::Create {
                temp_id: "root".into(),
                kind: ItemContentKind::Metadata,
                types: vec![DIRECTORY_TYPE.into()],
                title: "Bench Mount Root".into(),
                properties: ItemProperties::new(),
                file: None,
            }],
        )
        .await?;
    let root_item_id = root_receipt.created_items["root"].clone();
    let mount_id = uuid::Uuid::now_v7().to_string();
    let (uid, gid) = current_uid_gid(&host_root)?;
    let namespace = Arc::new(Namespace::new(owner.clone()));

    let mount_options = MountOptions {
        filesystem_type: FileSystemType::parse("weftfs".into())?,
        catalog: MountConfig {
            mount_id: mount_id.clone(),
            space: space.clone(),
            root_item_id,
            max_realized_entries: 8_000_000,
        },
        cache: CacheLimits::default(),
        writeback: WritebackLimits {
            max_dirty_bytes: 32 * 1024 * 1024,
            max_sessions: 128,
            max_operations_per_session: 1024,
        },
        uid,
        gid,
        volume_name: "Trove Bench".into(),
        remote: None,
        derived_namespace: Some(namespace.clone()),
    };
    let mount = Box::pin(file_host.initialize_mount(mount_options)).await?;
    let catalog = Box::pin(CatalogStore::open(&file_host.platform()))
        .await?
        .with_derived_namespace(Some(namespace.clone()));

    // Ensure at least one provider exists so hot-switch can mutate its rules cleanly,
    // preferring a creator-layout provider so live batch writes target an isolated creator dir.
    let mut providers = base_providers.to_vec();
    let live_provider_id = if let Some(first) = providers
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
            providers
                .iter()
                .find(|p| p.layout != NativeViewLayout::SourceTree)
        })
        .or_else(|| providers.first())
    {
        first.id.clone()
    } else {
        let synthetic: ProviderViewSpec = serde_json::from_value(serde_json::json!({
            "id": "bench-live",
            "label": "Bench Live",
            "short_code": "bl01",
            "layout": "creator_works"
        }))?;
        providers.push(synthetic);
        "bench-live".to_owned()
    };

    let state = library.state().await?;
    let read_state = ViewReadState {
        space: space.clone(),
        version: (&state).into(),
    };
    let (date_def, date_match) = date_type_program(&providers)?;
    let date_plan = ViewPlan::from_compiled(date_def, date_match, &read_state)?;
    let (native_def, native_match) = native_program(&providers)?;
    let native_plan = ViewPlan::from_compiled(native_def, native_match, &read_state)?;
    let (rated_def, rated_match) = rated_program()?;
    let rated_plan = ViewPlan::from_compiled(rated_def, rated_match, &read_state)?;
    let (imported_def, imported_match) = imported_file_program()?;
    let imported_plan = ViewPlan::from_compiled(imported_def, imported_match, &read_state)?;
    let (objects_def, objects_match) = objects_program()?;
    let objects_plan = ViewPlan::from_compiled(objects_def, objects_match, &read_state)?;

    let date_boundary = uuid::Uuid::now_v7().to_string();
    let native_boundary = uuid::Uuid::now_v7().to_string();
    let rated_boundary = uuid::Uuid::now_v7().to_string();
    let imported_boundary = uuid::Uuid::now_v7().to_string();
    let objects_boundary = uuid::Uuid::now_v7().to_string();
    let date_req = DerivedMount {
        boundary_id: date_boundary.clone(),
        parent: OccurrenceId::ROOT,
        name: "date-type".into(),
        plan: saved_plan(&date_plan, &date_plan.root)?,
    };
    let native_req = DerivedMount {
        boundary_id: native_boundary.clone(),
        parent: OccurrenceId::ROOT,
        name: "native".into(),
        plan: saved_plan(&native_plan, &native_plan.root)?,
    };
    let rated_req = DerivedMount {
        boundary_id: rated_boundary.clone(),
        parent: OccurrenceId::ROOT,
        name: "rated".into(),
        plan: saved_plan(&rated_plan, &rated_plan.root)?,
    };
    let imported_req = DerivedMount {
        boundary_id: imported_boundary.clone(),
        parent: OccurrenceId::ROOT,
        name: "imported-file".into(),
        plan: saved_plan(&imported_plan, &imported_plan.root)?,
    };
    let objects_req = DerivedMount {
        boundary_id: objects_boundary.clone(),
        parent: OccurrenceId::ROOT,
        name: "_objects".into(),
        plan: saved_plan(&objects_plan, &objects_plan.root)?,
    };

    progress.emit_transition("live_refresh", None, 0, 0, Some("preparing_5_views"));
    let date_root = Box::pin(install_generation(
        &catalog,
        Box::pin(mount.prepare_derived(date_req.clone())).await?,
        None,
    ))
    .await?;
    let native_root = Box::pin(install_generation(
        &catalog,
        Box::pin(mount.prepare_derived(native_req.clone())).await?,
        None,
    ))
    .await?;
    let rated_root = Box::pin(install_generation(
        &catalog,
        Box::pin(mount.prepare_derived(rated_req.clone())).await?,
        None,
    ))
    .await?;
    let imported_root = Box::pin(install_generation(
        &catalog,
        Box::pin(mount.prepare_derived(imported_req.clone())).await?,
        None,
    ))
    .await?;
    let objects_root = Box::pin(install_generation(
        &catalog,
        Box::pin(mount.prepare_derived(objects_req.clone())).await?,
        None,
    ))
    .await?;
    progress.sample_resources();

    let live_day = "2026-12-05";
    progress.emit_transition(
        "live_refresh",
        Some("date-type"),
        0,
        0,
        Some("applying_batch"),
    );
    let (
        live_refresh,
        live_work_id,
        live_file_id,
        first_live_date_entry,
        date_root,
        native_root,
        rated_root,
        imported_root,
        objects_root,
    ) = Box::pin(phase_live_refresh(
        &library,
        &catalog,
        &namespace,
        &mount_id,
        &space,
        &providers,
        &live_provider_id,
        live_batch_size,
        live_day,
        &date_boundary,
        &native_boundary,
        &rated_boundary,
        &imported_boundary,
        &objects_boundary,
        &date_req,
        &native_req,
        &rated_req,
        &imported_req,
        &objects_req,
        date_root,
        native_root,
        rated_root,
        imported_root,
        objects_root,
    ))
    .await?;
    progress.record_retiring_generations(count_retiring_generations(&catalog, &mount_id).await?);
    progress.sample_resources();

    let pre_swap_entry =
        first_live_date_entry.ok_or("live bench entry not found in date-type before hot-switch")?;
    progress.emit_transition(
        "rule_hot_switch",
        Some("native"),
        live_batch_size as u64,
        0,
        Some("switching"),
    );
    let (rule_hot_swap, swapped_date_req, swapped_native_req, date_root, native_root) =
        Box::pin(run_rule_hot_switch_suite(
            &owner,
            &library,
            &catalog,
            &namespace,
            &mount_id,
            &space,
            &providers,
            &live_provider_id,
            live_day,
            &live_file_id,
            &date_boundary,
            &native_boundary,
            &date_req,
            &native_req,
            &date_root,
            &native_root,
            &pre_swap_entry,
            private_cas.as_deref(),
            progress,
        ))
        .await?;
    progress.record_retiring_generations(count_retiring_generations(&catalog, &mount_id).await?);
    progress.sample_resources();

    progress.emit_transition(
        "ext_enrichment",
        None,
        ext_batch_size as u64,
        0,
        Some("applying_slow_batch"),
    );
    let ext_enrichment = Box::pin(run_pure_metadata_slow_batch(
        &library,
        &client,
        &catalog,
        &namespace,
        &mount_id,
        &space,
        &live_provider_id,
        live_work_id,
        ext_batch_size,
        [
            ("date-type", &date_boundary, &swapped_date_req, date_root),
            ("native", &native_boundary, &swapped_native_req, native_root),
            ("rated", &rated_boundary, &rated_req, rated_root),
            (
                "imported-file",
                &imported_boundary,
                &imported_req,
                imported_root,
            ),
            ("_objects", &objects_boundary, &objects_req, objects_root),
        ],
        progress,
    ))
    .await?;
    progress.record_retiring_generations(count_retiring_generations(&catalog, &mount_id).await?);
    progress.sample_resources();

    mount.close().await?;
    file_host.close().await?;

    Ok(LiveMutationReport {
        live_refresh,
        rule_hot_swap,
        ext_enrichment,
    })
}

pub(super) const LIVE_BENCH_CREATOR_NAME: &str = "live-bench-creator";
pub(super) const LIVE_BENCH_SOURCE_DIR: &str = "live-bench";

pub(super) fn build_live_batch_mutations(
    live_provider_id: &str,
    live_batch_size: usize,
    live_import_ms: i64,
) -> Result<(Vec<ItemMutation>, String, String), BoxError> {
    let mut mutations = Vec::with_capacity(live_batch_size * 5 + 2);
    let mut first_work_temp = String::new();
    let mut first_file_temp = String::new();
    for i in 0..live_batch_size {
        let w_temp = format!("live-w-{i}");
        let a_temp = format!("live-a-{i}");
        let f_temp = format!("live-f-{i}");
        if i == 0 {
            first_work_temp = w_temp.clone();
            first_file_temp = f_temp.clone();
        }
        let work_ext = ExternalId {
            namespace: live_provider_id.to_owned(),
            value: format!("live-batch-work-{i:04}"),
        };
        let work_key = work_ext.key()?;
        let art_ext = ExternalId {
            namespace: live_provider_id.to_owned(),
            value: format!("live-batch-art-{i:04}"),
        };
        let art_key = art_ext.key()?;
        let file_ext = ExternalId {
            namespace: format!("file:{live_provider_id}"),
            value: format!("live-batch-art-{i:04}:original"),
        };
        let file_key = file_ext.key()?;
        let work_title = format!("Live Bench Clip {i:04}");
        let file_name = format!("live-clip-{i:04}.mp4");
        let hash = blake3::hash(format!("live-bench-blob-{i:04}").as_bytes())
            .to_hex()
            .to_string();

        let w_props = fact_properties(&Facts {
            source: Some(SourceFacts {
                provider: Some(live_provider_id.to_owned()),
                key: work_key.clone(),
            }),
            times: vec![TimeFact {
                field: TimeField::Published,
                raw: Some(TimeInput::EpochMilliseconds(live_import_ms)),
                source_record: FactOrigin {
                    source_key: work_key,
                    field: "/published".into(),
                },
                import_event_id: None,
                precision: TimePrecision::Minute,
                zone_origin: ZoneOrigin::Epoch,
                value: TimeValue::Instant {
                    utc_ms: live_import_ms,
                },
            }],
            ..Facts::default()
        })?;

        let a_props = fact_properties(&Facts {
            source: Some(SourceFacts {
                provider: Some(live_provider_id.to_owned()),
                key: art_key.clone(),
            }),
            times: vec![
                TimeFact {
                    field: TimeField::FirstImport,
                    raw: Some(TimeInput::EpochMilliseconds(live_import_ms)),
                    source_record: FactOrigin {
                        source_key: art_key.clone(),
                        field: "/first_import".into(),
                    },
                    import_event_id: None,
                    precision: TimePrecision::Fraction { digits: 3 },
                    zone_origin: ZoneOrigin::Epoch,
                    value: TimeValue::Instant {
                        utc_ms: live_import_ms,
                    },
                },
                TimeFact {
                    field: TimeField::LatestImport,
                    raw: Some(TimeInput::EpochMilliseconds(live_import_ms)),
                    source_record: FactOrigin {
                        source_key: art_key,
                        field: "/latest_import".into(),
                    },
                    import_event_id: None,
                    precision: TimePrecision::Fraction { digits: 3 },
                    zone_origin: ZoneOrigin::Epoch,
                    value: TimeValue::Instant {
                        utc_ms: live_import_ms,
                    },
                },
            ],
            media: Some(MediaFacts {
                kind: MediaKind::Video,
                mime: Some("video/mp4".into()),
                role: MediaRole::Primary,
                display_unit_ref: None,
                page_ordinal: None,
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

        let mut f_props = ItemProperties::new();
        f_props.insert(EXTERNAL_ID_PROPERTY.into(), file_key.clone().into());
        f_props.insert(SOURCE_PROVIDER.into(), live_provider_id.into());
        f_props.insert(VARIANT_KEY.into(), "original".into());

        let mut rep_props = fact_properties(&Facts {
            source: Some(SourceFacts {
                provider: Some(live_provider_id.to_owned()),
                key: file_key,
            }),
            media: Some(MediaFacts {
                kind: MediaKind::Video,
                mime: Some("video/mp4".into()),
                role: MediaRole::Primary,
                display_unit_ref: None,
                page_ordinal: None,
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
        rep_props.insert(SOURCE_PROPERTY.into(), live_provider_id.into());
        rep_props.insert(CONFIRMED_PROPERTY.into(), true.into());

        mutations.push(record_mutation(
            w_temp.clone(),
            Record {
                type_id: WORK_TYPE.into(),
                title: work_title,
                external_id: Some(work_ext),
                properties: w_props,
            },
        )?);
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
                size: 1024,
                media_type: "video/mp4".into(),
            }),
        });
        mutations.push(ItemMutation::Link {
            temp_id: format!("live-ha-{i}"),
            parent: ItemRef::Temp(w_temp),
            child: ItemRef::Temp(a_temp.clone()),
            relation: WORK_ARTIFACT_RELATION.into(),
            types: Vec::new(),
            name: String::new(),
            properties: ItemProperties::new(),
            order: ItemOrderTarget::End,
        });
        mutations.push(ItemMutation::Link {
            temp_id: format!("live-rep-{i}"),
            parent: ItemRef::Temp(a_temp),
            child: ItemRef::Temp(f_temp),
            relation: ARTIFACT_FILE_RELATION.into(),
            types: Vec::new(),
            name: file_name,
            properties: rep_props,
            order: ItemOrderTarget::End,
        });
    }
    Ok((mutations, first_work_temp, first_file_temp))
}

/// Build live batch mutations tailored to `spec`'s native view layout so the first newly inserted
/// file leaf (`first_file_temp`) lands at a deterministic, isolated O(1)-lookup path in `native`
/// while staying strictly within `MAX_ITEM_MUTATIONS` (<= 902 mutations for batch size 180).
pub(super) fn build_live_batch_for_provider(
    spec: &ProviderViewSpec,
    live_batch_size: usize,
    live_import_ms: i64,
) -> Result<(Vec<ItemMutation>, String, String), BoxError> {
    let (mut mutations, first_work_temp, first_file_temp) =
        build_live_batch_mutations(&spec.id, live_batch_size, live_import_ms)?;

    match spec.layout {
        NativeViewLayout::CreatorWorks
        | NativeViewLayout::CreatorMediaHybrid
        | NativeViewLayout::CreatorFlat
        | NativeViewLayout::ChannelDateFlat => {
            let author_temp = "live-bench-author-0".to_owned();
            let author_ext = ExternalId {
                namespace: format!("{}:author", spec.id),
                value: format!("live-bench-creator-{}", uuid::Uuid::now_v7()),
            };
            let author_key = author_ext.key()?;
            let mut author_props = ItemProperties::new();
            author_props.insert(SOURCE_PROVIDER.into(), spec.id.clone().into());
            author_props.insert(SOURCE_KEY.into(), author_key.into());
            mutations.push(record_mutation(
                author_temp.clone(),
                Record {
                    type_id: PUBLIC_IDENTITY_TYPE.into(),
                    title: LIVE_BENCH_CREATOR_NAME.to_owned(),
                    external_id: Some(author_ext),
                    properties: author_props,
                },
            )?);
            let mut edge_props = ItemProperties::new();
            edge_props.insert(SOURCE_PROPERTY.into(), spec.id.clone().into());
            edge_props.insert(CONFIRMED_PROPERTY.into(), true.into());
            edge_props.insert(ROLE_PROPERTY.into(), spec.effective_creator_role().into());
            mutations.push(ItemMutation::Link {
                temp_id: "live-authored-0".into(),
                parent: ItemRef::Temp(author_temp),
                child: ItemRef::Temp(first_work_temp.clone()),
                relation: AUTHORED_RELATION.into(),
                types: Vec::new(),
                name: String::new(),
                properties: edge_props,
                order: ItemOrderTarget::End,
            });
        }
        NativeViewLayout::SourceTree => {
            let rel = format!("{LIVE_BENCH_SOURCE_DIR}/live-clip-0000.mp4");
            let loc_temp = "live-loc-0".to_owned();
            let loc_ext = ExternalId {
                namespace: format!("{}:loc", spec.id),
                value: format!("live-loc-{}", uuid::Uuid::now_v7()),
            };
            let loc_key = loc_ext.key()?;
            let mut loc_props = ItemProperties::new();
            loc_props.insert(SOURCE_PROVIDER.into(), spec.id.clone().into());
            loc_props.insert(SOURCE_KEY.into(), loc_key.into());
            loc_props.insert(SOURCE_ROOT_ID.into(), format!("root-{}", spec.id).into());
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
                temp_id: "live-loc-edge-0".into(),
                parent: ItemRef::Temp("live-a-0".into()),
                child: ItemRef::Temp(loc_temp),
                relation: LOCATED_AT_RELATION.into(),
                types: Vec::new(),
                name: String::new(),
                properties: ItemProperties::new(),
                order: ItemOrderTarget::End,
            });
        }
        NativeViewLayout::YearFlat | NativeViewLayout::FlatWorks => {}
    }

    Ok((mutations, first_work_temp, first_file_temp))
}

/// Search a narrow catalog subtree (bounded by `max_depth`) strictly for a File entry matching
/// the exact `canonical_item_id` returned in a write receipt.
pub(super) async fn find_file_in_subtree(
    catalog: &CatalogStore,
    mount_id: &str,
    start_dir: OccurrenceId,
    target_file_item_id: &str,
    max_depth: usize,
) -> Result<Option<Entry>, BoxError> {
    let mut stack = vec![(start_dir, 0usize)];
    while let Some((dir_id, depth)) = stack.pop() {
        let children = list_all_children(catalog, mount_id, dir_id).await?;
        for child in children {
            if child.kind == EntryKind::File && child.canonical_item_id == target_file_item_id {
                return Ok(Some(child));
            }
            if child.kind == EntryKind::Directory && depth < max_depth {
                stack.push((child.occurrence_id, depth + 1));
            }
        }
    }
    Ok(None)
}

/// Verify the exact newly created file item (`target_file_item_id`) appears under `native_root`
/// for `spec`, using O(1) directory lookups into the synthetic creator/location bucket first.
pub(super) async fn find_live_entry_in_native(
    catalog: &CatalogStore,
    mount_id: &str,
    native_root: OccurrenceId,
    spec: &ProviderViewSpec,
    target_file_item_id: &str,
) -> Result<Option<Entry>, BoxError> {
    let provider_label = spec.effective_label();
    let Ok(provider_dir) = catalog.lookup(mount_id, native_root, provider_label).await else {
        return Ok(None);
    };
    let narrowed_dir = match spec.layout {
        NativeViewLayout::CreatorWorks
        | NativeViewLayout::CreatorMediaHybrid
        | NativeViewLayout::CreatorFlat
        | NativeViewLayout::ChannelDateFlat => catalog
            .lookup(
                mount_id,
                provider_dir.occurrence_id,
                LIVE_BENCH_CREATOR_NAME,
            )
            .await
            .ok()
            .map(|e| e.occurrence_id),
        NativeViewLayout::SourceTree => catalog
            .lookup(mount_id, provider_dir.occurrence_id, LIVE_BENCH_SOURCE_DIR)
            .await
            .ok()
            .map(|e| e.occurrence_id),
        NativeViewLayout::YearFlat => catalog
            .lookup(mount_id, provider_dir.occurrence_id, "2026")
            .await
            .ok()
            .map(|e| e.occurrence_id),
        NativeViewLayout::FlatWorks => Some(provider_dir.occurrence_id),
    };
    let Some(search_root) = narrowed_dir else {
        return Ok(None);
    };
    find_file_in_subtree(catalog, mount_id, search_root, target_file_item_id, 3).await
}

pub(super) async fn plan_refresh_only(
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
pub(super) async fn apply_any_refresh_timed(
    library: &Library,
    catalog: &CatalogStore,
    namespace: &Namespace,
    mount_id: &str,
    space: &ItemSpaceKey,
    boundary_id: &str,
    req: &DerivedMount,
    prev_root: Entry,
) -> Result<(String, f64, f64, Option<usize>, Entry), BoxError> {
    let prev = current_binding(catalog, mount_id, boundary_id).await?;
    let plan_start = Instant::now();
    let snap = namespace.pin(&req.plan, space).await?;
    let (target, decision) = match snap.as_ref() {
        Some(pinned) => (
            pinned.input.clone(),
            Box::pin(pinned.reader.plan_refresh(&prev, &pinned.input)).await?,
        ),
        None => {
            let state = library.state().await?;
            let target = DerivedInputVersion {
                space: space.clone(),
                version: (&state).into(),
            };
            let decision = Box::pin(namespace.plan_refresh(&prev, &target)).await?;
            (target, decision)
        }
    };
    let plan_ms = elapsed_ms(plan_start);
    let label = scope_label(&decision).to_owned();
    let refresh_start = Instant::now();
    let (dirty_subtrees_len, next_root) = match decision {
        DerivedRefresh::Unchanged(plan) => {
            catalog
                .advance_derived_unchanged(mount_id, &prev, &target, &plan)
                .await?;
            (Some(0), prev_root)
        }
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
    let refresh_ms = elapsed_ms(refresh_start);
    drop(snap);
    Ok((label, plan_ms, refresh_ms, dirty_subtrees_len, next_root))
}

struct HeldCasReadHandle {
    entry: Entry,
    hash: String,
    size: u64,
    first_len: u64,
    first_half: Vec<u8>,
    reader: weft_core::files::FileReader,
}

async fn open_held_cas_reader_for_generation(
    catalog: &CatalogStore,
    mount_id: &str,
    dt_root: OccurrenceId,
    cas_dir: &Path,
    max_entries_to_probe: usize,
) -> Result<Option<HeldCasReadHandle>, BoxError> {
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
    let opened = tokio::task::spawn_blocking(move || -> Option<HeldCasReadHandle> {
        let fs = FileStore::open(&cas_dir_owned).ok()?;
        for (entry, hash) in candidates {
            if let Ok(mut reader) = fs.open_reader(&hash) {
                let size = reader.manifest().size;
                let first_len = if size == 0 {
                    0
                } else {
                    (size / 2).clamp(1, 2048).min(size)
                };
                let first_half = if first_len == 0 {
                    Vec::new()
                } else {
                    match reader.read_at(0, first_len) {
                        Ok(bytes) if bytes.len() as u64 == first_len => bytes.to_vec(),
                        _ => continue,
                    }
                };
                return Some(HeldCasReadHandle {
                    entry,
                    hash,
                    size,
                    first_len,
                    first_half,
                    reader,
                });
            }
        }
        None
    })
    .await
    .map_err(|err| format!("CAS reader probe join error: {err}"))?;
    Ok(opened)
}

#[allow(clippy::too_many_arguments, clippy::type_complexity)]
async fn phase_live_refresh(
    library: &Library,
    catalog: &CatalogStore,
    namespace: &Namespace,
    mount_id: &str,
    space: &ItemSpaceKey,
    providers: &[ProviderViewSpec],
    live_provider_id: &str,
    live_batch_size: usize,
    live_day: &str,
    date_boundary: &str,
    native_boundary: &str,
    rated_boundary: &str,
    imported_boundary: &str,
    objects_boundary: &str,
    date_req: &DerivedMount,
    native_req: &DerivedMount,
    rated_req: &DerivedMount,
    imported_req: &DerivedMount,
    objects_req: &DerivedMount,
    date_root: Entry,
    native_root: Entry,
    rated_root: Entry,
    imported_root: Entry,
    objects_root: Entry,
) -> Result<
    (
        LiveRefreshBench,
        String,
        String,
        Option<Entry>,
        Entry,
        Entry,
        Entry,
        Entry,
        Entry,
    ),
    BoxError,
> {
    let live_provider_spec = providers
        .iter()
        .find(|p| p.id == live_provider_id)
        .ok_or_else(|| format!("live provider spec {live_provider_id:?} missing"))?;
    let ingest_start = Instant::now();
    // 2026-12-05 10:30:00 UTC+8 = 2026-12-05T02:30:00Z = 1_796_437_800_000 ms
    let live_import_ms: i64 = 1_796_437_800_000;
    let (mutations, first_work_temp, first_file_temp) =
        build_live_batch_for_provider(live_provider_spec, live_batch_size, live_import_ms)?;
    let live_receipt = Box::pin(library.apply(
        format!("bench-live-batch:{}", uuid::Uuid::now_v7()),
        None,
        mutations,
    ))
    .await?;
    let live_work_id = live_receipt.created_items[&first_work_temp].clone();
    let live_file_id = live_receipt.created_items[&first_file_temp].clone();
    let ingest_apply_ms = elapsed_ms(ingest_start);

    let e2e_start = Instant::now();
    let (
        date_type_scope,
        date_type_plan_ms,
        date_type_partial_refresh_ms,
        date_type_dirty,
        date_root,
    ) = Box::pin(apply_any_refresh_timed(
        library,
        catalog,
        namespace,
        mount_id,
        space,
        date_boundary,
        date_req,
        date_root,
    ))
    .await?;

    let (native_scope, native_plan_ms, native_partial_refresh_ms, native_dirty, native_root) =
        Box::pin(apply_any_refresh_timed(
            library,
            catalog,
            namespace,
            mount_id,
            space,
            native_boundary,
            native_req,
            native_root,
        ))
        .await?;

    let first_live_date_entry = match catalog
        .lookup(mount_id, date_root.occurrence_id, live_day)
        .await
    {
        Ok(live_day_entry) => match catalog
            .lookup(mount_id, live_day_entry.occurrence_id, "video")
            .await
        {
            Ok(live_video_dir) => {
                list_all_children(catalog, mount_id, live_video_dir.occurrence_id)
                    .await?
                    .into_iter()
                    .find(|e| e.kind == EntryKind::File && e.canonical_item_id == live_file_id)
            }
            Err(_) => None,
        },
        Err(_) => None,
    };
    let new_entry_visible_in_date_type = first_live_date_entry.is_some();

    let new_entry_visible_in_native = find_live_entry_in_native(
        catalog,
        mount_id,
        native_root.occurrence_id,
        live_provider_spec,
        &live_file_id,
    )
    .await?
    .is_some();
    let end_to_end_ms = elapsed_ms(e2e_start);

    let (rated_scope, _, _, _, rated_root) = Box::pin(apply_any_refresh_timed(
        library,
        catalog,
        namespace,
        mount_id,
        space,
        rated_boundary,
        rated_req,
        rated_root,
    ))
    .await?;
    let (imported_scope, _, _, _, imported_root) = Box::pin(apply_any_refresh_timed(
        library,
        catalog,
        namespace,
        mount_id,
        space,
        imported_boundary,
        imported_req,
        imported_root,
    ))
    .await?;
    let (objects_scope, _, _, _, objects_root) = Box::pin(apply_any_refresh_timed(
        library,
        catalog,
        namespace,
        mount_id,
        space,
        objects_boundary,
        objects_req,
        objects_root,
    ))
    .await?;

    let mut observed_scopes = BTreeMap::new();
    observed_scopes.insert("date-type".into(), date_type_scope.clone());
    observed_scopes.insert("native".into(), native_scope.clone());
    observed_scopes.insert("rated".into(), rated_scope);
    observed_scopes.insert("imported-file".into(), imported_scope);
    observed_scopes.insert("_objects".into(), objects_scope);

    Ok((
        LiveRefreshBench {
            batch_items: live_batch_size,
            ingest_apply_ms,
            end_to_end_ms,
            date_type_is_partial: date_type_scope == "Partial",
            date_type_scope,
            date_type_plan_ms,
            date_type_partial_refresh_ms,
            date_type_dirty_subtrees: date_type_dirty.unwrap_or(0),
            native_is_partial: native_scope == "Partial",
            native_scope,
            native_plan_ms,
            native_partial_refresh_ms,
            native_dirty_subtrees: native_dirty.unwrap_or(0),
            observed_scopes,
            new_entry_visible_in_date_type,
            new_entry_visible_in_native,
        },
        live_work_id,
        live_file_id,
        first_live_date_entry,
        date_root,
        native_root,
        rated_root,
        imported_root,
        objects_root,
    ))
}

/// Measure BOTH single-plugin rule hot-switch (`native` with cross-digest CoW `DerivedReuse`)
/// AND global rename (`date-type` across all providers) via `CatalogStore::complete_derived_rule_switch`
/// with zero CRDT writes, verifying:
/// 1. Open old CAS `FileReader` continuous byte-exact read across generation switch,
/// 2. Retiring catalog entry attributes remain readable,
/// 3. Both mid-compile checkpoint cancellation and publish stale-stamp rejection preserve
///    the active generation untouched with zero orphan `preparing` rows.
#[allow(clippy::too_many_arguments)]
pub(super) async fn run_rule_hot_switch_suite(
    owner: &Arc<Owner>,
    library: &Library,
    catalog: &CatalogStore,
    namespace: &Namespace,
    mount_id: &str,
    space: &ItemSpaceKey,
    providers: &[ProviderViewSpec],
    live_provider_id: &str,
    live_day: &str,
    live_file_id: &str,
    date_boundary: &str,
    native_boundary: &str,
    date_req: &DerivedMount,
    native_req: &DerivedMount,
    date_root: &Entry,
    _native_root: &Entry,
    pre_swap_date_entry: &Entry,
    private_cas: Option<&Path>,
    progress: &ProgressEmitter,
) -> Result<(RuleHotSwapBench, DerivedMount, DerivedMount, Entry, Entry), BoxError> {
    let live_provider_spec = providers
        .iter()
        .find(|p| p.id == live_provider_id)
        .ok_or_else(|| format!("live provider spec {live_provider_id:?} missing"))?;
    let old_provider_label = live_provider_spec.effective_label().to_owned();
    let new_provider_label = format!("{old_provider_label}-hotswitch");
    let old_name = pre_swap_date_entry.name.clone();

    let change_head_before = library.state().await?.change_head;

    // Locate the exact `DirectoryKey` of `old_provider_label` in the active `native` plan
    // so single-plugin rule hot-switch exercises true cross-digest CoW `DerivedReuse`.
    let state_now = library.state().await?;
    let read_state = ViewReadState {
        space: space.clone(),
        version: (&state_now).into(),
    };
    let (old_nv_def, old_nv_match) = native_program(providers)?;
    let old_nv_plan = ViewPlan::from_compiled(old_nv_def, old_nv_match, &read_state)?;
    let nv_compiler = ViewCompiler::new(owner.clone(), space.clone(), (&state_now).into());
    let old_nv_views = nv_compiler.views(&old_nv_plan)?;
    let branch_key_bytes = match old_nv_views
        .lookup(ViewLookupRequest {
            view: old_nv_plan.definition.identity.clone(),
            directory: old_nv_plan.root.clone(),
            generation: old_nv_plan.generation.clone(),
            name: old_provider_label.clone(),
        })
        .await?
        .entry
    {
        Some(entry) => match entry.target {
            ViewTarget::Directory { key } => Some(serde_json::to_vec(&key)?),
            ViewTarget::File { .. } => None,
        },
        None => None,
    };

    // Part A: Single-plugin rule hot-switch on `native` via `complete_derived_rule_switch` (CoW reuse).
    let prev_nv_binding = current_binding(catalog, mount_id, native_boundary).await?;
    let applied_nv_before = catalog
        .applied_lookup(mount_id, OccurrenceId::ROOT, "native")
        .await?
        .ok_or("missing applied native entry before single-plugin rule hot-switch")?;

    let single_start = Instant::now();
    let mut single_providers = providers.to_vec();
    for spec in &mut single_providers {
        if spec.id == live_provider_id {
            spec.label = new_provider_label.clone();
            spec.short_code = Some("sp02".into());
        }
    }
    let (single_nv_def, single_nv_match) = native_program(&single_providers)?;
    let single_nv_plan = ViewPlan::from_compiled(single_nv_def, single_nv_match, &read_state)?;
    let encoded_nv_v2 = saved_plan(&single_nv_plan, &single_nv_plan.root)?;
    let single_plugin_digest_changed = encoded_nv_v2.digest != native_req.plan.digest;
    let single_nv_req = DerivedMount {
        boundary_id: native_boundary.to_owned(),
        parent: OccurrenceId::ROOT,
        name: "native".into(),
        plan: encoded_nv_v2,
    };
    let nv_snap = namespace.pin(&single_nv_req.plan, space).await?;
    let nv_cand = catalog
        .begin_derived_using(mount_id, &single_nv_req, nv_snap.as_ref())
        .await?;
    let nv_prepared = match nv_snap.as_ref() {
        Some(snap) => {
            snap.reader
                .prepare(&single_nv_req.plan, &snap.input)
                .await?
        }
        None => {
            namespace
                .prepare(&single_nv_req.plan, &nv_cand.binding.input)
                .await?
        }
    };
    let (dirty_dirs, dirty_subtrees, single_plugin_cow_reused) =
        if let Some(branch_bytes) = branch_key_bytes {
            let root_bytes = nv_prepared.root.key.clone();
            let dirs = BTreeSet::from([root_bytes, branch_bytes.clone()]);
            let subtrees = BTreeSet::from([branch_bytes]);
            (Some(dirs), Some(subtrees), true)
        } else {
            (None, None, false)
        };
    let reuse = match (&dirty_dirs, &dirty_subtrees) {
        (Some(dirs), Some(subtrees)) => Some(DerivedReuse {
            previous: &prev_nv_binding,
            dirty_directories: dirs,
            dirty_subtrees: subtrees,
            root_append: None,
        }),
        _ => None,
    };
    let next_nv_root = Box::pin(catalog.complete_derived_rule_switch(
        mount_id,
        &nv_cand.binding,
        &nv_prepared,
        reuse,
        nv_snap.as_ref(),
        &|| Ok(()),
    ))
    .await?;
    let new_nv_root = Box::pin(install_generation(
        catalog,
        next_nv_root,
        Some(applied_nv_before.stamp()),
    ))
    .await?;
    let single_plugin_ms = elapsed_ms(single_start);
    drop(nv_snap);

    progress.record_retiring_generations(count_retiring_generations(catalog, mount_id).await?);

    let single_spec_renamed = single_providers
        .iter()
        .find(|p| p.id == live_provider_id)
        .ok_or("renamed single provider spec missing")?;
    let single_plugin_new_label_visible = catalog
        .lookup(mount_id, new_nv_root.occurrence_id, &new_provider_label)
        .await
        .is_ok()
        && find_live_entry_in_native(
            catalog,
            mount_id,
            new_nv_root.occurrence_id,
            single_spec_renamed,
            live_file_id,
        )
        .await?
        .is_some();
    let single_plugin_old_label_absent = matches!(
        catalog
            .lookup(mount_id, new_nv_root.occurrence_id, &old_provider_label)
            .await,
        Err(CatalogError::NotFound)
    );

    // Part B: Candidate failure must keep active generation untouched (both mid-compile
    // checkpoint cancellation AND publish-stage stale stamp rejection).
    let active_nv_before_fail = catalog
        .current_derived_generation(mount_id, native_boundary)
        .await?
        .ok_or("missing active native generation before failure probe")?;
    let aborted_label = format!("{old_provider_label}-aborted");
    let mut fail_providers = single_providers.clone();
    for spec in &mut fail_providers {
        if spec.id == live_provider_id {
            spec.label = aborted_label.clone();
            spec.short_code = Some("spfail".into());
        }
    }
    let (fail_nv_def, fail_nv_match) = native_program(&fail_providers)?;
    let fail_nv_plan = ViewPlan::from_compiled(fail_nv_def, fail_nv_match, &read_state)?;
    let fail_nv_req = DerivedMount {
        boundary_id: native_boundary.to_owned(),
        parent: OccurrenceId::ROOT,
        name: "native".into(),
        plan: saved_plan(&fail_nv_plan, &fail_nv_plan.root)?,
    };
    let fail_snap = namespace.pin(&fail_nv_req.plan, space).await?;

    // B1: Mid-compile checkpoint cancellation.
    let cand_abort = catalog
        .begin_derived_using(mount_id, &fail_nv_req, fail_snap.as_ref())
        .await?;
    let prep_abort = match fail_snap.as_ref() {
        Some(snap) => snap.reader.prepare(&fail_nv_req.plan, &snap.input).await?,
        None => {
            namespace
                .prepare(&fail_nv_req.plan, &cand_abort.binding.input)
                .await?
        }
    };
    let b1_err_ok = matches!(
        Box::pin(catalog.complete_derived_rule_switch(
            mount_id,
            &cand_abort.binding,
            &prep_abort,
            None,
            fail_snap.as_ref(),
            &|| Err(CatalogError::Conflict),
        ))
        .await,
        Err(CatalogError::Conflict)
    );
    let b1_released = catalog
        .release_unowned_preparation(mount_id, &cand_abort)
        .await?;
    while catalog.prune_derived(mount_id).await? {}
    let b1_active_same = catalog
        .current_derived_generation(mount_id, native_boundary)
        .await?
        .is_some_and(|cur| cur.binding == active_nv_before_fail.binding);

    // B2: Candidate compiles to Ready, then publish fails on stale expected stamp.
    let cand_pub_fail = catalog
        .begin_derived_using(mount_id, &fail_nv_req, fail_snap.as_ref())
        .await?;
    let prep_pub_fail = match fail_snap.as_ref() {
        Some(snap) => snap.reader.prepare(&fail_nv_req.plan, &snap.input).await?,
        None => {
            namespace
                .prepare(&fail_nv_req.plan, &cand_pub_fail.binding.input)
                .await?
        }
    };
    let ready_pub_fail = Box::pin(catalog.complete_derived_rule_switch(
        mount_id,
        &cand_pub_fail.binding,
        &prep_pub_fail,
        None,
        fail_snap.as_ref(),
        &|| Ok(()),
    ))
    .await?;
    let stale_stamp = EntryStamp {
        occurrence_id: new_nv_root.occurrence_id,
        revision: new_nv_root.revision.saturating_add(99),
    };
    let b2_err_ok = matches!(
        catalog
            .prepare_generation_switch(&GenerationSwitch {
                operation_id: uuid::Uuid::now_v7().to_string(),
                next: ready_pub_fail.clone(),
                expected: Some(stale_stamp),
            })
            .await,
        Err(CatalogError::Conflict)
    );
    let b2_discarded = catalog.discard_derived_candidate(&ready_pub_fail).await?;
    while catalog.prune_derived(mount_id).await? {}
    drop(fail_snap);

    let active_nv_after_fail = catalog
        .current_derived_generation(mount_id, native_boundary)
        .await?;
    let no_orphan_preparing = catalog
        .derived_generations(mount_id)
        .await?
        .into_iter()
        .all(|g| !(g.boundary_id == native_boundary && g.phase == DerivedPhase::Preparing));
    let still_serving_active = catalog
        .lookup(mount_id, new_nv_root.occurrence_id, &new_provider_label)
        .await
        .is_ok()
        && matches!(
            catalog
                .lookup(mount_id, new_nv_root.occurrence_id, &aborted_label)
                .await,
            Err(CatalogError::NotFound)
        );
    let candidate_failure_preserves_active_ok = b1_err_ok
        && b1_released
        && b1_active_same
        && b2_err_ok
        && b2_discarded
        && active_nv_after_fail.is_some_and(|cur| cur.binding == active_nv_before_fail.binding)
        && no_orphan_preparing
        && still_serving_active;

    // Part C: Global rename across all providers on `date-type` via `complete_derived_rule_switch`
    // while holding an open pre-swap CAS `FileReader` (old fd) that reads continuously across the switch.
    let held_swapped_fd = if let Some(cas_dir) = private_cas {
        open_held_cas_reader_for_generation(
            catalog,
            mount_id,
            date_root.occurrence_id,
            cas_dir,
            512,
        )
        .await?
    } else {
        None
    };

    let applied_dt_before = catalog
        .applied_lookup(mount_id, OccurrenceId::ROOT, "date-type")
        .await?
        .ok_or("missing applied date-type entry before global rename hot-switch")?;

    let global_start = Instant::now();
    let mut global_providers = providers.to_vec();
    for (idx, spec) in global_providers.iter_mut().enumerate() {
        let code = if spec.id == live_provider_id {
            "hotswap".to_owned()
        } else {
            format!("gswap{idx}")
        };
        spec.short_code = Some(code.clone());
        spec.date_source_label = Some(DateSourceLabel {
            code: Some(code),
            separator: Some(".".into()),
            max_chars: 18,
        });
    }
    let (global_dt_def, global_dt_match) = date_type_program(&global_providers)?;
    let global_dt_plan = ViewPlan::from_compiled(global_dt_def, global_dt_match, &read_state)?;
    let encoded_dt_v2 = saved_plan(&global_dt_plan, &global_dt_plan.root)?;
    let digest_changed = encoded_dt_v2.digest != date_req.plan.digest;
    let global_dt_req = DerivedMount {
        boundary_id: date_boundary.to_owned(),
        parent: OccurrenceId::ROOT,
        name: "date-type".into(),
        plan: encoded_dt_v2,
    };
    let dt_snap = namespace.pin(&global_dt_req.plan, space).await?;
    let dt_cand = catalog
        .begin_derived_using(mount_id, &global_dt_req, dt_snap.as_ref())
        .await?;
    let dt_prepared = match dt_snap.as_ref() {
        Some(snap) => {
            snap.reader
                .prepare(&global_dt_req.plan, &snap.input)
                .await?
        }
        None => {
            namespace
                .prepare(&global_dt_req.plan, &dt_cand.binding.input)
                .await?
        }
    };
    let next_dt_root = Box::pin(catalog.complete_derived_rule_switch(
        mount_id,
        &dt_cand.binding,
        &dt_prepared,
        None,
        dt_snap.as_ref(),
        &|| Ok(()),
    ))
    .await?;
    let new_dt_root = Box::pin(install_generation(
        catalog,
        next_dt_root,
        Some(applied_dt_before.stamp()),
    ))
    .await?;
    let global_rename_ms = elapsed_ms(global_start);
    drop(dt_snap);

    progress.record_retiring_generations(count_retiring_generations(catalog, mount_id).await?);

    let change_head_after = library.state().await?.change_head;
    let zero_crdt_writes = change_head_after == change_head_before;

    let swapped_day = catalog
        .lookup(mount_id, new_dt_root.occurrence_id, live_day)
        .await?;
    let swapped_video = catalog
        .lookup(mount_id, swapped_day.occurrence_id, "video")
        .await?;
    let swapped_children =
        list_all_children(catalog, mount_id, swapped_video.occurrence_id).await?;
    let new_name = swapped_children
        .iter()
        .find(|e| e.kind == EntryKind::File && e.canonical_item_id == live_file_id)
        .map(|e| e.name.clone())
        .unwrap_or_default();
    let new_name_visible =
        !new_name.is_empty() && new_name != old_name && new_name.starts_with("hotswap.");
    let old_name_absent = matches!(
        catalog
            .lookup(mount_id, swapped_video.occurrence_id, &old_name)
            .await,
        Err(CatalogError::NotFound)
    );

    // Verify retiring catalog entry attributes AND continuous byte-exact reading from the
    // held pre-swap CAS `FileReader` after generation switch.
    let old_entry_attr_ok = catalog
        .attributes_native(
            mount_id,
            pre_swap_date_entry.occurrence_id,
            pre_swap_date_entry.native_incarnation,
        )
        .await
        .is_ok();
    let (old_fd_measured, old_fd_continuous_read_ok) = match (held_swapped_fd, private_cas) {
        (Some(mut handle), Some(cas_dir)) => {
            let held_attr_ok = catalog
                .attributes_native(
                    mount_id,
                    handle.entry.occurrence_id,
                    handle.entry.native_incarnation,
                )
                .await
                .is_ok();
            let cas_dir_owned = cas_dir.to_path_buf();
            let read_ok = tokio::task::spawn_blocking(move || {
                if handle.size == 0 {
                    return true;
                }
                let second_offset = if handle.first_len < handle.size {
                    handle.first_len
                } else {
                    0
                };
                let second_len = (handle.size - second_offset)
                    .clamp(1, 2048)
                    .min(handle.size);
                let second_end = (second_offset + second_len).min(handle.size);
                let Ok(second_half) = handle.reader.read_at(second_offset, second_end) else {
                    return false;
                };
                if second_half.len() as u64 != second_end - second_offset {
                    return false;
                }
                let Ok(fs) = FileStore::open(&cas_dir_owned) else {
                    return false;
                };
                let Ok(mut fresh) = fs.open_reader(&handle.hash) else {
                    return false;
                };
                let Ok(expected) = fresh.read_at(0, second_end) else {
                    return false;
                };
                if handle.first_len < handle.size {
                    let mut combined = Vec::with_capacity(second_end as usize);
                    combined.extend_from_slice(&handle.first_half);
                    combined.extend_from_slice(second_half.as_ref());
                    combined.as_slice() == expected.as_ref()
                } else {
                    handle.first_half.as_slice() == expected.as_ref()
                        && second_half.as_ref() == expected.as_ref()
                }
            })
            .await
            .unwrap_or(false);
            (true, held_attr_ok && read_ok)
        }
        _ => (false, false),
    };

    let hot_swap_ms = single_plugin_ms.max(global_rename_ms);
    Ok((
        RuleHotSwapBench {
            single_plugin_ms,
            global_rename_ms,
            hot_swap_ms,
            change_head_before,
            change_head_after,
            zero_crdt_writes,
            single_plugin_digest_changed,
            single_plugin_cow_reused,
            single_plugin_old_label: old_provider_label,
            single_plugin_new_label: new_provider_label,
            single_plugin_new_label_visible,
            single_plugin_old_label_absent,
            digest_changed,
            old_name,
            new_name,
            new_name_visible,
            old_name_absent,
            old_entry_attr_ok,
            old_fd_measured,
            old_fd_continuous_read_ok,
            candidate_failure_preserves_active_ok,
        },
        global_dt_req,
        single_nv_req,
        new_dt_root,
        new_nv_root,
    ))
}

/// Measure a genuine `ext_batch_size` (default 100) pure-metadata slow batch (`trove:ext`,
/// `trove:summary`, `trove:work_body` + `EditItemBody`) and verify planner `Scope::Unchanged`
/// across all 5 views (`date-type`, `native`, `rated`, `imported-file`, `_objects`).
#[allow(clippy::too_many_arguments)]
pub(super) async fn run_pure_metadata_slow_batch(
    library: &Library,
    client: &Client,
    catalog: &CatalogStore,
    namespace: &Namespace,
    mount_id: &str,
    space: &ItemSpaceKey,
    live_provider_id: &str,
    live_work_id: String,
    ext_batch_size: usize,
    views: [(&str, &str, &DerivedMount, Entry); 5],
    progress: &ProgressEmitter,
) -> Result<ExtEnrichmentBench, BoxError> {
    let mut target_work_ids = vec![live_work_id.clone()];
    let mut seen_works: BTreeSet<String> = target_work_ids.iter().cloned().collect();
    if target_work_ids.len() < ext_batch_size {
        let works_page = library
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
                ext_batch_size.min(128) as u32,
            )
            .await?;
        for entry in works_page.entries {
            if target_work_ids.len() >= ext_batch_size {
                break;
            }
            if seen_works.insert(entry.item.id.clone()) {
                target_work_ids.push(entry.item.id);
            }
        }
    }

    // If a small synthetic fixture has fewer than `ext_batch_size` works, seed the remainder
    // and sync all 5 views BEFORE starting the timed pure-metadata batch so we always measure
    // a genuine `ext_batch_size` (e.g., 100-item) batch rather than silently shrinking to 1 item.
    if target_work_ids.len() < ext_batch_size {
        let needed = ext_batch_size - target_work_ids.len();
        let mut seed_muts = Vec::with_capacity(needed);
        let batch_nonce = uuid::Uuid::now_v7();
        for i in 0..needed {
            let ext = ExternalId {
                namespace: format!("{live_provider_id}:work"),
                value: format!("slow-batch-seed-{batch_nonce}-{i:04}"),
            };
            let key = ext.key()?;
            let props = fact_properties(&Facts {
                source: Some(SourceFacts {
                    provider: Some(live_provider_id.to_owned()),
                    key,
                }),
                ..Facts::default()
            })?;
            seed_muts.push(record_mutation(
                format!("slow-seed-w-{i}"),
                Record {
                    type_id: WORK_TYPE.into(),
                    title: format!("Slow Batch Seed Work {i:04}"),
                    external_id: Some(ext),
                    properties: props,
                },
            )?);
        }
        for (chunk_idx, chunk) in seed_muts.chunks(100).enumerate() {
            let receipt = library
                .apply(
                    format!("slow-batch-seed-{chunk_idx}:{}", uuid::Uuid::now_v7()),
                    None,
                    chunk.to_vec(),
                )
                .await?;
            for id in receipt.created_items.into_values() {
                if seen_works.insert(id.clone()) {
                    target_work_ids.push(id);
                }
            }
        }
        // Advance all 5 views to this pre-enrichment baseline so only pure-metadata edits
        // fall inside the measured window.
        for (_vname, boundary_id, req, root_entry) in &views {
            let _ = Box::pin(apply_any_refresh_timed(
                library,
                catalog,
                namespace,
                mount_id,
                space,
                boundary_id,
                req,
                root_entry.clone(),
            ))
            .await?;
        }
    }

    let batch_items = target_work_ids.len();
    let mut ext_muts = Vec::with_capacity(batch_items * 2);
    for (i, wid) in target_work_ids.iter().enumerate() {
        ext_muts.push(ItemMutation::SetProperty {
            item: ItemRef::Id(wid.clone()),
            key: EXT_PROPERTY.into(),
            value: Some(serde_json::json!({ "bench_enriched": true, "seq": i })),
        });
        ext_muts.push(ItemMutation::SetProperty {
            item: ItemRef::Id(wid.clone()),
            key: SUMMARY_PROPERTY.into(),
            value: Some(format!("Slow-batch pure metadata summary #{i}").into()),
        });
    }

    let ext_start = Instant::now();
    for (chunk_idx, chunk) in ext_muts.chunks(180).enumerate() {
        library
            .apply(
                format!("bench-ext-chunk-{chunk_idx}:{}", uuid::Uuid::now_v7()),
                None,
                chunk.to_vec(),
            )
            .await?;
    }
    let ext_body_receipt = library
        .apply(
            format!("bench-ext-body:{}", uuid::Uuid::now_v7()),
            None,
            vec![
                work_body_mutation(
                    "ext-body".into(),
                    "Live Bench Clip body".into(),
                    Some("plain"),
                )?,
                ItemMutation::Link {
                    temp_id: "ext-has-body".into(),
                    parent: ItemRef::Id(live_work_id),
                    child: ItemRef::Temp("ext-body".into()),
                    relation: HAS_BODY_RELATION.into(),
                    types: Vec::new(),
                    name: String::new(),
                    properties: ItemProperties::new(),
                    order: ItemOrderTarget::End,
                },
            ],
        )
        .await?;
    let ext_body_id = ext_body_receipt.created_items["ext-body"].clone();
    let body_key = ItemBodyKey {
        space: space.clone(),
        item_id: ext_body_id,
    };
    let current_body = client.item_body_get(body_key.clone()).await?;
    client
        .item_body_edit(EditItemBody {
            key: body_key,
            command_id: format!("bench-ext-body:{}", uuid::Uuid::now_v7()),
            expected_version: Some(current_body.state.applied_version),
            text: "Extended body narrative written after initial fast import.".repeat(80),
        })
        .await?;
    let apply_ms = elapsed_ms(ext_start);
    let per_item_ms = apply_ms / batch_items.max(1) as f64;
    progress.sample_resources();

    let mut observed_scopes = BTreeMap::new();
    let mut per_view_plan_ms = BTreeMap::new();
    let mut unchanged_views = 0usize;
    let mut plan_total_ms = 0.0_f64;

    for (vname, boundary_id, req, _) in &views {
        let t = Instant::now();
        let (dec, _) = plan_refresh_only(
            library,
            catalog,
            namespace,
            mount_id,
            space,
            boundary_id,
            req,
        )
        .await?;
        let p_ms = elapsed_ms(t);
        plan_total_ms += p_ms;
        let label = scope_label(&dec).to_owned();
        if label == "Unchanged" {
            unchanged_views += 1;
        }
        observed_scopes.insert((*vname).to_owned(), label);
        per_view_plan_ms.insert((*vname).to_owned(), p_ms);
    }

    let date_type_plan_ms = *per_view_plan_ms.get("date-type").unwrap_or(&0.0);
    let date_type_unchanged = observed_scopes
        .get("date-type")
        .is_some_and(|s| s == "Unchanged");
    let native_plan_ms = *per_view_plan_ms.get("native").unwrap_or(&0.0);
    let native_unchanged = observed_scopes
        .get("native")
        .is_some_and(|s| s == "Unchanged");

    Ok(ExtEnrichmentBench {
        batch_items,
        apply_ms,
        per_item_ms,
        plan_total_ms,
        date_type_plan_ms,
        date_type_unchanged,
        native_plan_ms,
        native_unchanged,
        observed_scopes,
        per_view_plan_ms,
        unchanged_views,
        total_views: 5,
        unchanged_ratio: unchanged_views as f64 / 5.0,
    })
}

pub async fn run(args: BenchArgs) -> Result<BenchReport, BoxError> {
    Box::pin(run_inner(args)).await
}

async fn run_inner(args: BenchArgs) -> Result<BenchReport, BoxError> {
    let total_start = Instant::now();

    // Reject output path collisions with `--target-sqlite` (+ sidecars), `--cas-root`,
    // `--mount-path`, or each other BEFORE writing.
    let outputs = collect_optional_outputs(&[
        ("--json-report", args.json_report.as_deref()),
        ("--progress-file", args.progress_file.as_deref()),
    ]);
    let protected_dirs = collect_optional_paths(&[
        ("--cas-root", args.cas_root.as_deref()),
        ("--mount-path", args.mount_path.as_deref()),
    ]);
    validate_output_paths_disjoint(
        &outputs,
        &[("--target-sqlite", args.target_sqlite.as_path())],
        &protected_dirs,
    )?;
    if let Some(mp) = args.mount_path.as_deref() {
        let _ = validate_fskit_mount_path(mp)?;
    }

    let progress = ProgressEmitter::new(args.progress_file.clone(), None);
    // Continuous background sampler for RSS, SQLite WAL, and retiring generation peaks.
    let _liveness =
        progress.start_liveness_heartbeat(Duration::from_millis(100), Duration::from_secs(2));

    // Acquire one consistent read-only online backup snapshot (never opening source DB
    // with mode=rwc or immutable=1), then resolve workspace/epoch/head strictly from the baseline.
    let baseline = BaselineSnapshot::capture(
        &args.target_sqlite,
        args.space_id.clone(),
        Some(progress.clone()),
    )
    .await?;
    let space_id = baseline.workspace.workspace_id.clone();

    // Derive phase-private copy for catalog materialization, lookup/getattr, and search.
    let scratch_db_path = baseline.derive_copy("catalog")?;
    let scratch_parent = scratch_db_path
        .parent()
        .ok_or("baseline derived path has no parent directory")?;
    progress.set_wal_watch_db(Some(scratch_db_path.clone()));
    let scratch_url = sqlite_rwc_url(&scratch_db_path)?;
    let owner = Owner::open_existing(&scratch_url).await?;
    let library = Library::local(owner.clone(), &space_id);
    let space = library.space();
    let scratch_store = Store::open_existing(&scratch_url).await?;
    let namespace = Arc::new(Namespace::new(owner.clone()));
    let catalog = CatalogStore::initialize(&scratch_store)
        .await
        .map_err(|e| format!("catalog initialize: {e}"))?
        .with_derived_namespace(Some(namespace.clone()));
    let scratch_root = library
        .apply(
            format!("bench-ro-root:{}", uuid::Uuid::now_v7()),
            None,
            vec![ItemMutation::Create {
                temp_id: "root".into(),
                kind: ItemContentKind::Metadata,
                types: vec![DIRECTORY_TYPE.into()],
                title: "Scratch Bench Root".into(),
                properties: ItemProperties::new(),
                file: None,
            }],
        )
        .await
        .map_err(|e| format!("create scratch root: {e}"))?;
    let views = load_all_five_views(&library)
        .await
        .map_err(|e| format!("load views: {e}"))?;
    let providers = views.providers.clone();
    let (uid, gid) = current_uid_gid(scratch_parent)?;
    let mount_id = uuid::Uuid::now_v7().to_string();
    catalog
        .create_mount(&MountConfig {
            mount_id: mount_id.clone(),
            space: space.clone(),
            root_item_id: scratch_root.created_items["root"].clone(),
            max_realized_entries: 8_000_000,
        })
        .await
        .map_err(|e| format!("create_mount: {e}"))?;
    catalog
        .configure_attributes(&mount_id, uid, gid)
        .await
        .map_err(|e| format!("configure_attributes: {e}"))?;

    let date_req = DerivedMount {
        boundary_id: uuid::Uuid::now_v7().to_string(),
        parent: OccurrenceId::ROOT,
        name: "date-type".into(),
        plan: saved_plan(&views.date_type, &views.date_type.root)?,
    };
    let native_req = DerivedMount {
        boundary_id: uuid::Uuid::now_v7().to_string(),
        parent: OccurrenceId::ROOT,
        name: "native".into(),
        plan: saved_plan(&views.native, &views.native.root)?,
    };

    progress.emit_transition("materialize", Some("date-type"), 0, 0, Some("compiling"));
    let (date_root, date_materialize_ms) = Box::pin(compile_into_catalog(
        &catalog, &namespace, &mount_id, &space, &date_req, None,
    ))
    .await
    .map_err(|e| format!("compile date-type: {e}"))?;
    progress.sample_resources();

    progress.emit_transition("materialize", Some("native"), 0, 0, Some("compiling"));
    let (native_root, native_materialize_ms) = Box::pin(compile_into_catalog(
        &catalog,
        &namespace,
        &mount_id,
        &space,
        &native_req,
        None,
    ))
    .await
    .map_err(|e| format!("compile native: {e}"))?;
    progress.sample_resources();

    progress.emit_transition("walk", Some("date-type"), 0, 0, Some("walking"));
    let date_walk = Box::pin(walk_materialized_tree(
        &catalog,
        &mount_id,
        &date_root,
        true,
        args.lookup_samples,
    ))
    .await
    .map_err(|e| format!("walk date-type: {e}"))?;
    progress.emit_transition(
        "walk",
        Some("native"),
        date_walk.file_count as u64,
        0,
        Some("walking"),
    );
    let native_walk = Box::pin(walk_materialized_tree(
        &catalog,
        &mount_id,
        &native_root,
        false,
        args.lookup_samples,
    ))
    .await
    .map_err(|e| format!("walk native: {e}"))?;
    progress.sample_resources();

    // Combine samples for offline CatalogStore hot lookup & getattr timing.
    let mut sample_pairs = Vec::new();
    let half = (args.lookup_samples / 2).max(1);
    sample_pairs.extend(date_walk.samples.iter().take(half).cloned());
    sample_pairs.extend(
        native_walk
            .samples
            .iter()
            .take(args.lookup_samples - sample_pairs.len())
            .cloned(),
    );
    if sample_pairs.len() < args.lookup_samples {
        for pair in date_walk.samples.iter().skip(half) {
            if sample_pairs.len() >= args.lookup_samples {
                break;
            }
            sample_pairs.push(pair.clone());
        }
    }

    progress.emit_transition("hot_lookup", None, 0, 0, Some("warming"));
    let mut warmed_entries = Vec::with_capacity(sample_pairs.len());
    for (parent, name) in &sample_pairs {
        let entry = catalog
            .lookup(&mount_id, *parent, name)
            .await
            .map_err(|e| format!("warmup lookup {name:?}: {e}"))?;
        let _ = catalog
            .attributes_native(&mount_id, entry.occurrence_id, entry.native_incarnation)
            .await
            .map_err(|e| format!("warmup getattr {name:?} (kind={:?}): {e}", entry.kind))?;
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
    let hot_lookup = summarize_latencies(lookup_ms);
    let hot_getattr = summarize_latencies(getattr_ms);
    let catalog_store_p99_ms =
        (!sample_pairs.is_empty()).then_some(hot_lookup.p99_ms.max(hot_getattr.p99_ms));

    // Measure live FSKit filesystem stat/readdir P99 ONLY when `--mount-path` is supplied.
    let fskit_hot = if let Some(mp) = args.mount_path.clone() {
        let limit = args.lookup_samples;
        let stats = tokio::task::spawn_blocking(move || measure_fskit_hot_stats(&mp, limit))
            .await
            .map_err(|err| format!("fskit hot worker join error: {err}"))??;
        Some(stats)
    } else {
        None
    };
    let fskit_p99_ms = fskit_hot
        .as_ref()
        .filter(|s| s.stat.samples > 0)
        .map(|s| s.fskit_p99_ms);

    // Search benchmark.
    progress.emit_transition(
        "search",
        None,
        sample_pairs.len() as u64,
        0,
        Some("querying"),
    );
    let search_query = match args.search_query.clone() {
        Some(q) if !q.trim().is_empty() => q,
        _ => pick_default_search_query(&library).await?,
    };
    let search_start = Instant::now();
    let search_page = library
        .catalog()
        .search(SearchRequest {
            text: search_query.clone(),
            scope: ItemQueryScope::All,
            predicate: Default::default(),
            after: String::new(),
            limit: 50,
        })
        .await?;
    let search_latency_ms = elapsed_ms(search_start);
    let search = SearchBenchReport {
        query: search_query,
        latency_ms: search_latency_ms,
        total_hits: search_page.total,
        returned_hits: search_page.hits.len(),
        sample_titles: search_page
            .hits
            .iter()
            .take(5)
            .map(|h| h.title.clone())
            .collect(),
    };

    progress.record_retiring_generations(count_retiring_generations(&catalog, &mount_id).await?);

    // Release phase-private Owner & scratch catalog before cold listings and optional live mutations.
    drop(catalog);
    drop(namespace);
    scratch_store.close().await?;
    owner.close().await?;

    // Metric 2: Specified wide flat directory cold first-page (`limit=128`) on fresh baseline copy.
    // Auto-detects `date-type/2026-11-07/video` when present, falling back to widest flat dir.
    let flat_target: Option<(String, Vec<String>, bool, Option<usize>)> =
        if let Some(explicit) = args.wide_flat_dir.as_deref() {
            let (view, path) = parse_view_path(explicit, "date-type");
            let known = if view == "date-type"
                && path.len() == 2
                && path[0] == "2026-11-07"
                && path[1] == "video"
            {
                date_walk.nov07_video_entries
            } else {
                None
            };
            Some((view, path, false, known))
        } else if let Some(count) = date_walk.nov07_video_entries {
            Some((
                "date-type".to_owned(),
                vec!["2026-11-07".into(), "video".into()],
                true,
                Some(count),
            ))
        } else if let Some((path, count)) = date_walk.widest_flat_dir.as_ref() {
            Some(("date-type".to_owned(), path.clone(), true, Some(*count)))
        } else {
            native_walk
                .widest_flat_dir
                .as_ref()
                .map(|(path, count)| ("native".to_owned(), path.clone(), true, Some(*count)))
        };

    let cold_flat_dir = if let Some((view, path, auto_detected, known_count)) = flat_target {
        let selected_plan = views.plan_for_view(&view)?;
        progress.emit_transition("cold_flat_dir", Some(&view), 0, 0, Some("first_page"));
        let cold_db = baseline.derive_copy("cold-flat")?;
        progress.set_wal_watch_db(Some(cold_db.clone()));
        let cold_url = sqlite_rwc_url(&cold_db)?;
        let report = Box::pin(cold_first_page_directory(
            &cold_url,
            &space_id,
            "flat",
            &view,
            selected_plan,
            &path,
            auto_detected,
            known_count,
        ))
        .await?;
        progress.sample_resources();
        Some(report)
    } else {
        None
    };

    // Metric 3: Two specified/auto-detected nested directories cold first-page (`limit=128`).
    let mut nested_targets: Vec<(String, Vec<String>, bool, Option<usize>)> = Vec::new();
    if !args.nested_dirs.is_empty() {
        for raw in &args.nested_dirs {
            let (view, path) = parse_view_path(raw, "native");
            if path.is_empty() {
                return Err(format!(
                    "--nested-dir {raw:?} must reference a non-root nested directory, not view root"
                )
                .into());
            }
            if !nested_targets
                .iter()
                .any(|(v, p, _, _)| v == &view && p == &path)
            {
                nested_targets.push((view, path, false, None));
            }
        }
    } else {
        if let Some(count) = date_walk.sep01_other_entries {
            nested_targets.push((
                "date-type".to_owned(),
                vec!["2026-09-01".into(), "other".into()],
                true,
                Some(count),
            ));
        } else if let Some((path, count)) = date_walk.widest_nested_dir.as_ref() {
            nested_targets.push(("date-type".to_owned(), path.clone(), true, Some(*count)));
        }
        if let Some((path, count)) = native_walk.widest_nested_dir.as_ref()
            && !nested_targets
                .iter()
                .any(|(v, p, _, _)| v == "native" && p == path)
        {
            nested_targets.push(("native".to_owned(), path.clone(), true, Some(*count)));
        }
        if nested_targets.len() < 2
            && let Some((path, count)) = date_walk.second_widest_nested_dir.as_ref()
            && !nested_targets
                .iter()
                .any(|(v, p, _, _)| v == "date-type" && p == path)
        {
            nested_targets.push(("date-type".to_owned(), path.clone(), true, Some(*count)));
        }
        if nested_targets.len() < 2
            && let Some((path, count)) = native_walk.second_widest_nested_dir.as_ref()
            && !nested_targets
                .iter()
                .any(|(v, p, _, _)| v == "native" && p == path)
        {
            nested_targets.push(("native".to_owned(), path.clone(), true, Some(*count)));
        }
    }

    let mut cold_nested_dirs = Vec::with_capacity(nested_targets.len());
    for (idx, (view, path, auto_detected, known_count)) in nested_targets.into_iter().enumerate() {
        let selected_plan = views.plan_for_view(&view)?;
        progress.emit_transition(
            "cold_nested_dir",
            Some(&view),
            idx as u64,
            0,
            Some("first_page"),
        );
        let cold_db = baseline.derive_copy(&format!("cold-nested-{idx}"))?;
        progress.set_wal_watch_db(Some(cold_db.clone()));
        let cold_url = sqlite_rwc_url(&cold_db)?;
        let report = Box::pin(cold_first_page_directory(
            &cold_url,
            &space_id,
            "nested",
            &view,
            selected_plan,
            &path,
            auto_detected,
            known_count,
        ))
        .await?;
        progress.sample_resources();
        cold_nested_dirs.push(report);
    }
    let cold_nested_dir = cold_nested_dirs.first().cloned();

    let live_mutations = if args.mutate_live {
        Some(
            Box::pin(run_live_mutations(
                &baseline,
                args.cas_root.as_deref(),
                &space_id,
                &providers,
                args.live_batch_size,
                args.ext_batch_size,
                &progress,
            ))
            .await?,
        )
    } else {
        None
    };

    drop(_liveness);
    progress.emit_transition(
        "done",
        None,
        (date_walk.file_count + native_walk.file_count) as u64,
        0,
        Some("complete"),
    );

    let peak_rss_kib = progress.peak_rss_kib().or_else(sample_rss_kib);
    let peak_rss_bytes = progress
        .peak_rss_bytes()
        .or_else(|| peak_rss_kib.map(|kib| kib.saturating_mul(1024)));
    let peak_wal_bytes = progress.peak_wal_bytes().unwrap_or(0);
    let peak_retiring_generations = progress.peak_retiring_generations();
    let rss_under_1536_mib = peak_rss_bytes.is_some_and(|bytes| bytes < RSS_BUDGET_BYTES);
    let wal_under_512_mib = peak_wal_bytes < WAL_BUDGET_BYTES;

    let report = BenchReport {
        space_id,
        baseline_epoch: baseline.workspace.epoch.clone(),
        baseline_head: baseline.workspace.head,
        baseline_change_head: baseline.workspace.change_head,
        snapshot_ms: baseline.meta.snapshot_ms,
        date_type: ViewMaterializeReport {
            view_name: "date-type".into(),
            materialize_ms: date_materialize_ms,
            directory_count: date_walk.directory_count,
            file_count: date_walk.file_count,
            top_level_count: date_walk.top_level_count,
            date_mtimes: date_walk.date_mtimes,
            newest_date_has_highest_mtime_ns: date_walk.newest_date_has_highest_mtime_ns,
        },
        native: ViewMaterializeReport {
            view_name: "native".into(),
            materialize_ms: native_materialize_ms,
            directory_count: native_walk.directory_count,
            file_count: native_walk.file_count,
            top_level_count: native_walk.top_level_count,
            date_mtimes: Vec::new(),
            newest_date_has_highest_mtime_ns: true,
        },
        hot_lookup,
        hot_getattr,
        catalog_store_p99_ms,
        fskit_p99_ms,
        fskit_hot,
        cold_flat_dir,
        cold_nested_dirs,
        cold_nested_dir,
        search,
        live_mutations,
        peak_rss_kib,
        peak_rss_bytes,
        peak_wal_bytes,
        peak_retiring_generations,
        rss_under_1536_mib,
        wal_under_512_mib,
        total_ms: elapsed_ms(total_start),
    };

    if let Some(path) = args.json_report.as_deref() {
        write_json_atomic(path, &report)?;
    }
    Ok(report)
}
