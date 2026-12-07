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
use clap::Args;
use serde::Serialize;
use std::{
    collections::BTreeMap,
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
        ViewPlan, ViewTarget, presets, read::ViewReadState, saved::SavedView,
    },
};
use trove_host::mount::{
    CacheLimits, WritebackLimits,
    derived::{Namespace, saved_plan},
};
use web_time::Instant;
use weft_core::{
    client::Client,
    items::{DIRECTORY_TYPE, EditItemBody, ItemBodyKey, ItemSpaceKey},
    service::Owner,
};
use weft_file_host::mount::MountOptions;
use weft_mount_bridge::FileSystemType;
use weft_mount_catalog::{
    CatalogError, CatalogStore, DerivedBinding, DerivedMount, DerivedNamespace, DerivedPhase,
    DerivedRefresh, DerivedReuse, Entry, EntryKind, GenerationExecution, GenerationRootRef,
    GenerationStep, GenerationSwitch, MountConfig, OccurrenceId, PublicationCallback,
};
use weft_storage::Store;

#[derive(Args, Clone, Debug)]
pub struct BenchArgs {
    /// Imported Trove SQLite database file path.
    #[arg(long, value_name = "PATH")]
    pub target_sqlite: PathBuf,
    /// Optional CAS root (used when opening FileHost under `--mutate-live`).
    #[arg(long, value_name = "DIR")]
    pub cas_root: Option<PathBuf>,
    /// Target workspace ID (auto-discovered from `--target-sqlite` when omitted).
    #[arg(long, value_name = "ID")]
    pub space_id: Option<String>,
    /// Explicit flat directory path to cold-list (e.g. `date-type/2026-12-03/video`).
    #[arg(long, value_name = "PATH")]
    pub flat_dir: Option<String>,
    /// Explicit nested directory path to cold-list (e.g. `native/local/organized`).
    #[arg(long, value_name = "PATH")]
    pub nested_dir: Option<String>,
    /// Search query string for `trove_search` verification (auto-selected if omitted).
    #[arg(long, value_name = "QUERY")]
    pub search_query: Option<String>,
    /// Exercise live-mutation benchmarks (incremental refresh, rule hot-swap, ext Unchanged)
    /// against an isolated snapshot of `--target-sqlite`.
    #[arg(long)]
    pub mutate_live: bool,
    /// Number of synthetic items inserted for live incremental batch refresh (1..=180).
    #[arg(long, default_value_t = 12, value_parser = parse_live_batch_size)]
    pub live_batch_size: usize,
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

fn parse_lookup_samples(raw: &str) -> Result<usize, String> {
    let n: usize = raw.parse().map_err(|_| "expected integer 1..=2048")?;
    if (1..=2048).contains(&n) {
        Ok(n)
    } else {
        Err("lookup_samples must be in 1..=2048".into())
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct LatencyStats {
    pub samples: usize,
    pub min_ms: f64,
    pub p50_ms: f64,
    pub p95_ms: f64,
    pub p99_ms: f64,
    pub max_ms: f64,
}

#[derive(Clone, Debug, Serialize)]
pub struct DateDirMtime {
    pub name: String,
    pub mtime_ns: i64,
}

#[derive(Clone, Debug, Serialize)]
pub struct ViewMaterializeReport {
    pub view_name: String,
    pub materialize_ms: f64,
    pub directory_count: usize,
    pub file_count: usize,
    pub top_level_count: usize,
    pub date_mtimes: Vec<DateDirMtime>,
    pub newest_date_has_highest_mtime_ns: bool,
}

#[derive(Clone, Debug, Serialize)]
pub struct ColdListReport {
    pub label: &'static str,
    pub view: String,
    pub path: Vec<String>,
    pub entries: usize,
    pub cold_list_ms: f64,
}

#[derive(Clone, Debug, Serialize)]
pub struct SearchBenchReport {
    pub query: String,
    pub latency_ms: f64,
    pub total_hits: u64,
    pub returned_hits: usize,
    pub sample_titles: Vec<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct LiveRefreshBench {
    pub batch_items: usize,
    pub ingest_apply_ms: f64,
    pub date_type_plan_ms: f64,
    pub date_type_partial_refresh_ms: f64,
    pub date_type_is_partial: bool,
    pub date_type_dirty_subtrees: usize,
    pub native_plan_ms: f64,
    pub native_partial_refresh_ms: f64,
    pub native_is_partial: bool,
    pub native_dirty_subtrees: usize,
    pub new_entry_visible_in_date_type: bool,
    pub new_entry_visible_in_native: bool,
}

#[derive(Clone, Debug, Serialize)]
pub struct RuleHotSwapBench {
    pub hot_swap_ms: f64,
    pub change_head_before: u64,
    pub change_head_after: u64,
    pub zero_crdt_writes: bool,
    pub digest_changed: bool,
    pub old_name: String,
    pub new_name: String,
    pub new_name_visible: bool,
    pub old_name_absent: bool,
}

#[derive(Clone, Debug, Serialize)]
pub struct ExtEnrichmentBench {
    pub apply_ms: f64,
    pub date_type_plan_ms: f64,
    pub date_type_unchanged: bool,
    pub native_plan_ms: f64,
    pub native_unchanged: bool,
}

#[derive(Clone, Debug, Serialize)]
pub struct LiveMutationReport {
    pub live_refresh: LiveRefreshBench,
    pub rule_hot_swap: RuleHotSwapBench,
    pub ext_enrichment: ExtEnrichmentBench,
}

#[derive(Clone, Debug, Serialize)]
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
    pub cold_flat_dir: Option<ColdListReport>,
    pub cold_nested_dir: Option<ColdListReport>,
    pub search: SearchBenchReport,
    pub live_mutations: Option<LiveMutationReport>,
    pub peak_rss_kib: Option<u64>,
    pub total_ms: f64,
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
    let mut widest_nested_dir: Option<(Vec<String>, usize)> = None;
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
        if direct_files > 0
            && widest_flat_dir
                .as_ref()
                .is_none_or(|(_, best)| direct_files > *best)
        {
            widest_flat_dir = Some((path.clone(), direct_files));
        }
        if direct_dirs > 0
            && !path.is_empty()
            && widest_nested_dir
                .as_ref()
                .is_none_or(|(_, best)| direct_dirs > *best)
        {
            widest_nested_dir = Some((path.clone(), direct_dirs));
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

async fn cold_list_directory(
    sqlite_url: &str,
    space_id: &str,
    label: &'static str,
    view_name: &str,
    selected_plan: &ViewPlan,
    components: &[String],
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
                "cold_list_directory path component {name:?} not found in view {view_name}"
            )
            .into());
        };
        let ViewTarget::Directory { key } = entry.target else {
            owner.close().await?;
            return Err(
                format!("cold_list_directory path component {name:?} is not a directory").into(),
            );
        };
        dir = key;
    }
    let start = Instant::now();
    let entries = views
        .materialize_directory(&plan.definition.identity, &dir, &plan.generation, 1_000_000)
        .await?;
    let cold_list_ms = elapsed_ms(start);
    owner.close().await?;
    Ok(ColdListReport {
        label,
        view: view_name.to_owned(),
        path: components.to_vec(),
        entries: entries.len(),
        cold_list_ms,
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

    let file_host = match private_cas {
        Some(cas) => Box::pin(weft_file_host::FileHost::open_with_cas(fh_config, cas)).await?,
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

    // Ensure at least one provider exists so hot-swap can mutate its short_code cleanly,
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

    let date_boundary = uuid::Uuid::now_v7().to_string();
    let native_boundary = uuid::Uuid::now_v7().to_string();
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

    progress.emit_transition("live_refresh", None, 0, 0, Some("preparing_views"));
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

    let live_day = "2026-12-05";
    progress.emit_transition(
        "live_refresh",
        Some("date-type"),
        0,
        0,
        Some("applying_batch"),
    );
    let (live_refresh, live_work_id, first_live_date_name, _date_root, _native_root) =
        Box::pin(phase_live_refresh(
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
            &date_req,
            &native_req,
            date_root,
            native_root,
        ))
        .await?;

    progress.emit_transition(
        "rule_hot_swap",
        Some("date-type"),
        live_batch_size as u64,
        0,
        Some("swapping"),
    );
    let (rule_hot_swap, swapped_req) = Box::pin(phase_rule_hot_swap(
        &library,
        &mount,
        &catalog,
        &mount_id,
        &space,
        &providers,
        &live_provider_id,
        live_day,
        &date_boundary,
        &date_req.plan.digest,
        first_live_date_name,
    ))
    .await?;

    progress.emit_transition(
        "ext_enrichment",
        None,
        live_batch_size as u64,
        0,
        Some("applying_ext"),
    );
    let ext_enrichment = Box::pin(phase_ext_enrichment(
        &library,
        &client,
        &catalog,
        &namespace,
        &mount_id,
        &space,
        &date_boundary,
        &native_boundary,
        &swapped_req,
        &native_req,
        live_work_id,
    ))
    .await?;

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

#[allow(clippy::too_many_arguments)]
pub(super) async fn apply_partial_refresh(
    label: &str,
    catalog: &CatalogStore,
    namespace: &Namespace,
    mount_id: &str,
    space: &ItemSpaceKey,
    boundary: &str,
    req: &DerivedMount,
    prev_root: Entry,
) -> Result<(f64, f64, bool, usize, Entry), BoxError> {
    let prev = current_binding(catalog, mount_id, boundary).await?;
    let plan_start = Instant::now();
    let snap = namespace
        .pin(&req.plan, space)
        .await?
        .ok_or_else(|| format!("{label} pin failed"))?;
    let decision = Box::pin(snap.reader.plan_refresh(&prev, &snap.input)).await?;
    let plan_ms = elapsed_ms(plan_start);
    let refresh_start = Instant::now();
    let (is_partial, dirty_subtrees_len, updated_root) = match decision {
        DerivedRefresh::Partial {
            plan,
            dirty_directories,
            dirty_subtrees,
            root_append,
        } => {
            let dirty_n = dirty_subtrees.len();
            let candidate = catalog
                .begin_derived_using(mount_id, req, Some(&snap))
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
                Some(&snap),
            ))
            .await?;
            let root = Box::pin(install_generation(catalog, next, Some(prev_root.stamp()))).await?;
            (true, dirty_n, root)
        }
        other => {
            return Err(
                format!("expected DerivedRefresh::Partial for {label}, got {other:?}").into(),
            );
        }
    };
    let refresh_ms = elapsed_ms(refresh_start);
    drop(snap);
    Ok((
        plan_ms,
        refresh_ms,
        is_partial,
        dirty_subtrees_len,
        updated_root,
    ))
}

#[allow(clippy::too_many_arguments)]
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
    date_req: &DerivedMount,
    native_req: &DerivedMount,
    date_root: Entry,
    native_root: Entry,
) -> Result<(LiveRefreshBench, String, Option<String>, Entry, Entry), BoxError> {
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

    let (
        date_type_plan_ms,
        date_type_partial_refresh_ms,
        date_type_is_partial,
        date_type_dirty_subtrees,
        date_root,
    ) = Box::pin(apply_partial_refresh(
        "date-type",
        catalog,
        namespace,
        mount_id,
        space,
        date_boundary,
        date_req,
        date_root,
    ))
    .await?;

    let (
        native_plan_ms,
        native_partial_refresh_ms,
        native_is_partial,
        native_dirty_subtrees,
        native_root,
    ) = Box::pin(apply_partial_refresh(
        "native",
        catalog,
        namespace,
        mount_id,
        space,
        native_boundary,
        native_req,
        native_root,
    ))
    .await?;

    let live_day_entry = catalog
        .lookup(mount_id, date_root.occurrence_id, live_day)
        .await?;
    let live_video_dir = catalog
        .lookup(mount_id, live_day_entry.occurrence_id, "video")
        .await?;
    let live_video_children =
        list_all_children(catalog, mount_id, live_video_dir.occurrence_id).await?;
    let first_live_date_name = live_video_children
        .iter()
        .find(|e| e.kind == EntryKind::File && e.canonical_item_id == live_file_id)
        .map(|e| e.name.clone());
    let new_entry_visible_in_date_type = first_live_date_name.is_some();

    let new_entry_visible_in_native = find_live_entry_in_native(
        catalog,
        mount_id,
        native_root.occurrence_id,
        live_provider_spec,
        &live_file_id,
    )
    .await?
    .is_some();

    Ok((
        LiveRefreshBench {
            batch_items: live_batch_size,
            ingest_apply_ms,
            date_type_plan_ms,
            date_type_partial_refresh_ms,
            date_type_is_partial,
            date_type_dirty_subtrees,
            native_plan_ms,
            native_partial_refresh_ms,
            native_is_partial,
            native_dirty_subtrees,
            new_entry_visible_in_date_type,
            new_entry_visible_in_native,
        },
        live_work_id,
        first_live_date_name,
        date_root,
        native_root,
    ))
}

#[allow(clippy::too_many_arguments)]
async fn phase_rule_hot_swap(
    library: &Library,
    mount: &weft_file_host::mount::MountHost,
    catalog: &CatalogStore,
    mount_id: &str,
    space: &ItemSpaceKey,
    providers: &[ProviderViewSpec],
    live_provider_id: &str,
    live_day: &str,
    date_boundary: &str,
    prev_digest: &str,
    first_live_date_name: Option<String>,
) -> Result<(RuleHotSwapBench, DerivedMount), BoxError> {
    let old_name =
        first_live_date_name.ok_or("live bench entry not found in date-type before hot-swap")?;
    let change_head_before = library.state().await?.change_head;
    let swap_start = Instant::now();
    let mut swapped_providers = providers.to_vec();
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
    let state_now = library.state().await?;
    let (swapped_def, swapped_match) = date_type_program(&swapped_providers)?;
    let swapped_plan = ViewPlan::from_compiled(
        swapped_def,
        swapped_match,
        &ViewReadState {
            space: space.clone(),
            version: (&state_now).into(),
        },
    )?;
    let encoded_v2 = saved_plan(&swapped_plan, &swapped_plan.root)?;
    let digest_changed = encoded_v2.digest != prev_digest;
    let swapped_req = DerivedMount {
        boundary_id: date_boundary.to_owned(),
        parent: OccurrenceId::ROOT,
        name: "date-type".into(),
        plan: encoded_v2,
    };
    let applied_before = catalog
        .applied_lookup(mount_id, OccurrenceId::ROOT, "date-type")
        .await?
        .ok_or("missing applied date-type entry before rule hot-swap")?;
    let date_root = Box::pin(install_generation(
        catalog,
        Box::pin(mount.prepare_derived(swapped_req.clone())).await?,
        Some(applied_before.stamp()),
    ))
    .await?;
    let hot_swap_ms = elapsed_ms(swap_start);
    let change_head_after = library.state().await?.change_head;
    let zero_crdt_writes = change_head_after == change_head_before;

    let swapped_day = catalog
        .lookup(mount_id, date_root.occurrence_id, live_day)
        .await?;
    let swapped_video = catalog
        .lookup(mount_id, swapped_day.occurrence_id, "video")
        .await?;
    let swapped_children =
        list_all_children(catalog, mount_id, swapped_video.occurrence_id).await?;
    let new_name = swapped_children
        .iter()
        .find(|e| e.name.contains("Live Bench Clip 0000"))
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
    Ok((
        RuleHotSwapBench {
            hot_swap_ms,
            change_head_before,
            change_head_after,
            zero_crdt_writes,
            digest_changed,
            old_name,
            new_name,
            new_name_visible,
            old_name_absent,
        },
        swapped_req,
    ))
}

#[allow(clippy::too_many_arguments)]
async fn phase_ext_enrichment(
    library: &Library,
    client: &Client,
    catalog: &CatalogStore,
    namespace: &Namespace,
    mount_id: &str,
    space: &ItemSpaceKey,
    date_boundary: &str,
    native_boundary: &str,
    swapped_req: &DerivedMount,
    native_req: &DerivedMount,
    live_work_id: String,
) -> Result<ExtEnrichmentBench, BoxError> {
    let date_prev_ext = current_binding(catalog, mount_id, date_boundary).await?;
    let native_prev_ext = current_binding(catalog, mount_id, native_boundary).await?;
    let ext_start = Instant::now();
    let ext_receipt = library
        .apply(
            format!("bench-ext-enrichment:{}", uuid::Uuid::now_v7()),
            None,
            vec![
                ItemMutation::SetProperty {
                    item: ItemRef::Id(live_work_id.clone()),
                    key: EXT_PROPERTY.into(),
                    value: Some(serde_json::json!({ "bench_views": 999, "enriched": true })),
                },
                ItemMutation::SetProperty {
                    item: ItemRef::Id(live_work_id.clone()),
                    key: SUMMARY_PROPERTY.into(),
                    value: Some("Slow-batch enriched summary outside view hydration".into()),
                },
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
    let ext_body_id = ext_receipt.created_items["ext-body"].clone();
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

    let dt_ext_start = Instant::now();
    let dt_snap = namespace
        .pin(&swapped_req.plan, space)
        .await?
        .ok_or("date-type ext pin failed")?;
    let dt_decision = Box::pin(dt_snap.reader.plan_refresh(&date_prev_ext, &dt_snap.input)).await?;
    let date_type_plan_ms = elapsed_ms(dt_ext_start);
    let date_type_unchanged = matches!(dt_decision, DerivedRefresh::Unchanged(_));
    drop(dt_snap);

    let nv_ext_start = Instant::now();
    let nv_snap = namespace
        .pin(&native_req.plan, space)
        .await?
        .ok_or("native ext pin failed")?;
    let nv_decision = Box::pin(
        nv_snap
            .reader
            .plan_refresh(&native_prev_ext, &nv_snap.input),
    )
    .await?;
    let native_plan_ms = elapsed_ms(nv_ext_start);
    let native_unchanged = matches!(nv_decision, DerivedRefresh::Unchanged(_));
    drop(nv_snap);

    Ok(ExtEnrichmentBench {
        apply_ms,
        date_type_plan_ms,
        date_type_unchanged,
        native_plan_ms,
        native_unchanged,
    })
}

pub async fn run(args: BenchArgs) -> Result<BenchReport, BoxError> {
    Box::pin(run_inner(args)).await
}

async fn run_inner(args: BenchArgs) -> Result<BenchReport, BoxError> {
    let total_start = Instant::now();

    // Reject output path collisions with `--target-sqlite` (+ sidecars), `--cas-root`, or each other BEFORE writing.
    let outputs = collect_optional_outputs(&[
        ("--json-report", args.json_report.as_deref()),
        ("--progress-file", args.progress_file.as_deref()),
    ]);
    let protected_dirs = collect_optional_paths(&[("--cas-root", args.cas_root.as_deref())]);
    validate_output_paths_disjoint(
        &outputs,
        &[("--target-sqlite", args.target_sqlite.as_path())],
        &protected_dirs,
    )?;

    let progress = ProgressEmitter::new(args.progress_file.clone(), None);
    let _liveness =
        progress.start_liveness_heartbeat(Duration::from_millis(250), Duration::from_secs(2));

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

    // Combine samples for hot lookup & getattr timing.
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
    // 1 warmup pass, then timed hot lookup & getattr (attributes_native).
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

    // Release phase-private Owner & scratch catalog before cold listings and optional live mutations.
    drop(catalog);
    drop(namespace);
    scratch_store.close().await?;
    owner.close().await?;

    // Cold flat & nested directory listing benchmarks on fresh isolated baseline copies
    // (never touching `--target-sqlite`, always binding the exact selected view's compiled plan).
    let cold_flat_dir = if let Some(explicit) = args.flat_dir.as_deref() {
        let (view, path) = parse_view_path(explicit, "date-type");
        let selected_plan = views.plan_for_view(&view)?;
        progress.emit_transition("cold_flat_dir", Some(&view), 0, 0, Some("listing"));
        let cold_db = baseline.derive_copy("cold-flat")?;
        let cold_url = sqlite_rwc_url(&cold_db)?;
        Some(
            Box::pin(cold_list_directory(
                &cold_url,
                &space_id,
                "flat",
                &view,
                selected_plan,
                &path,
            ))
            .await?,
        )
    } else if let Some((path, _)) = date_walk.widest_flat_dir.as_ref() {
        progress.emit_transition("cold_flat_dir", Some("date-type"), 0, 0, Some("listing"));
        let cold_db = baseline.derive_copy("cold-flat")?;
        let cold_url = sqlite_rwc_url(&cold_db)?;
        Some(
            Box::pin(cold_list_directory(
                &cold_url,
                &space_id,
                "flat",
                "date-type",
                &views.date_type,
                path,
            ))
            .await?,
        )
    } else if let Some((path, _)) = native_walk.widest_flat_dir.as_ref() {
        progress.emit_transition("cold_flat_dir", Some("native"), 0, 0, Some("listing"));
        let cold_db = baseline.derive_copy("cold-flat")?;
        let cold_url = sqlite_rwc_url(&cold_db)?;
        Some(
            Box::pin(cold_list_directory(
                &cold_url,
                &space_id,
                "flat",
                "native",
                &views.native,
                path,
            ))
            .await?,
        )
    } else {
        None
    };

    let cold_nested_dir = if let Some(explicit) = args.nested_dir.as_deref() {
        let (view, path) = parse_view_path(explicit, "native");
        let selected_plan = views.plan_for_view(&view)?;
        progress.emit_transition("cold_nested_dir", Some(&view), 0, 0, Some("listing"));
        let cold_db = baseline.derive_copy("cold-nested")?;
        let cold_url = sqlite_rwc_url(&cold_db)?;
        Some(
            Box::pin(cold_list_directory(
                &cold_url,
                &space_id,
                "nested",
                &view,
                selected_plan,
                &path,
            ))
            .await?,
        )
    } else if let Some((path, _)) = native_walk.widest_nested_dir.as_ref() {
        progress.emit_transition("cold_nested_dir", Some("native"), 0, 0, Some("listing"));
        let cold_db = baseline.derive_copy("cold-nested")?;
        let cold_url = sqlite_rwc_url(&cold_db)?;
        Some(
            Box::pin(cold_list_directory(
                &cold_url,
                &space_id,
                "nested",
                "native",
                &views.native,
                path,
            ))
            .await?,
        )
    } else if let Some((path, _)) = date_walk.widest_nested_dir.as_ref() {
        progress.emit_transition("cold_nested_dir", Some("date-type"), 0, 0, Some("listing"));
        let cold_db = baseline.derive_copy("cold-nested")?;
        let cold_url = sqlite_rwc_url(&cold_db)?;
        Some(
            Box::pin(cold_list_directory(
                &cold_url,
                &space_id,
                "nested",
                "date-type",
                &views.date_type,
                path,
            ))
            .await?,
        )
    } else {
        None
    };

    let live_mutations = if args.mutate_live {
        Some(
            Box::pin(run_live_mutations(
                &baseline,
                args.cas_root.as_deref(),
                &space_id,
                &providers,
                args.live_batch_size,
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
        hot_lookup: summarize_latencies(lookup_ms),
        hot_getattr: summarize_latencies(getattr_ms),
        cold_flat_dir,
        cold_nested_dir,
        search,
        live_mutations,
        peak_rss_kib: progress.peak_rss_kib().or_else(sample_rss_kib),
        total_ms: elapsed_ms(total_start),
    };

    if let Some(path) = args.json_report.as_deref() {
        write_json_atomic(path, &report)?;
    }
    Ok(report)
}
