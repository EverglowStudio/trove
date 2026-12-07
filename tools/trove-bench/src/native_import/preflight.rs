//! Strictly read-only import preflight accounting: required bundle schema validation,
//! source objects, full WEFTFL02 manifest header verification, bytes to generate,
//! Ready denominator matching `importer.rs`, and search index budget.
use super::{
    bundle::BoxError,
    progress::{collect_optional_outputs, validate_output_paths_disjoint, write_json_atomic},
    snapshot::{
        ReadOnlySqliteHandle, is_valid_cas_hash, sanitized_path_label, sea_select_to_rusqlite,
        sqlite_table_exists,
    },
};
use clap::{ArgAction, Args};
use rusqlite::Connection;
use sea_orm::sea_query::{Alias, Expr, ExprTrait, Func, Order, Query, SimpleExpr};
use serde::Serialize;
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    io::Read,
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, AtomicUsize, Ordering},
    time::Instant,
};

#[cfg(unix)]
use std::os::unix::fs::MetadataExt;

const MANIFEST_MAGIC: &[u8; 8] = b"WEFTFL02";
const MANIFEST_HEADER_BYTES: u64 = 88;
const MANIFEST_CHUNK_HASH_BYTES: u64 = 32;
const CAS_CHUNK_SIZE: u64 = weft_core::files::CHUNK_SIZE as u64;
const MAX_CAS_FILE_SIZE: u64 = weft_core::files::MAX_FILE_SIZE;

const REQUIRED_BUNDLE_TABLES: [&str; 9] = [
    "authors",
    "collections",
    "tags",
    "works",
    "work_bodies",
    "artifacts",
    "files",
    "source_locations",
    "edges",
];

#[derive(Args, Clone, Debug)]
pub struct PreflightArgs {
    /// Normalized SQLite bundle path (opened strictly read-only).
    #[arg(long, value_name = "PATH")]
    pub bundle: PathBuf,
    /// Repeatable source CAS directories containing `<xx>/<blake3>` or `objects/<xx>/<yy>/<blake3>`.
    #[arg(long = "cas-source-root", value_name = "DIR", action = ArgAction::Append, required = true)]
    pub cas_source_roots: Vec<PathBuf>,
    /// Target CAS root directory to inspect strictly read-only (never created or mutated).
    #[arg(long, value_name = "DIR")]
    pub cas_target_root: PathBuf,
    /// Optional output path for the structured JSON preflight report.
    #[arg(long, value_name = "PATH")]
    pub json_report: Option<PathBuf>,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct BundleEntityCounts {
    pub provider_specs: u64,
    pub authors: u64,
    pub collections: u64,
    pub tags: u64,
    pub works: u64,
    pub standalone_artifacts: u64,
    pub work_bodies: u64,
    pub artifacts: u64,
    pub files: u64,
    pub source_locations: u64,
    pub edges: u64,
    pub ingest_ledger: u64,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct CasPreflightAccounting {
    pub target_root_exists: bool,
    pub unique_blobs_total: usize,
    pub total_unique_blob_bytes: u64,
    pub source_objects_found: usize,
    pub source_objects_missing: usize,
    pub source_size_mismatches: usize,
    pub target_objects_present: usize,
    pub target_orphan_objects_without_manifest: usize,
    pub existing_manifests: usize,
    pub invalid_target_manifests: usize,
    pub already_ready_in_target_cas: usize,
    pub manifests_to_generate: usize,
    pub manifest_bytes_to_generate: u64,
    pub object_bytes_to_hash: u64,
    pub object_bytes_to_hardlink: u64,
    pub object_bytes_to_copy: u64,
    pub bytes_to_generate_total: u64,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct ReadyDenominator {
    pub total_file_items: usize,
    pub resolvable_file_items: usize,
    pub missing_file_items: usize,
    pub already_ready_file_items: usize,
    pub unique_blobs_total: usize,
    pub unique_blobs_resolvable: usize,
    pub unique_blobs_missing: usize,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct SearchBudget {
    pub estimated_documents: u64,
    pub works_title_summary_bytes: u64,
    pub work_bodies_bytes: u64,
    pub authors_bytes: u64,
    pub tags_bytes: u64,
    pub source_locations_bytes: u64,
    pub total_indexed_text_bytes: u64,
    pub estimated_search_index_bytes: u64,
}

#[derive(Clone, Debug, Serialize)]
pub struct PreflightReport {
    pub schema_version: u32,
    pub read_only: bool,
    pub bundle_counts: BundleEntityCounts,
    pub cas: CasPreflightAccounting,
    pub ready_denominator: ReadyDenominator,
    pub search_budget: SearchBudget,
    pub elapsed_ms: f64,
}

pub fn expected_manifest_bytes(file_size: u64) -> u64 {
    let chunks = file_size.div_ceil(CAS_CHUNK_SIZE);
    MANIFEST_HEADER_BYTES.saturating_add(chunks.saturating_mul(MANIFEST_CHUNK_HASH_BYTES))
}

fn count_table(conn: &Connection, table: &str) -> Result<u64, BoxError> {
    if !sqlite_table_exists(conn, table)? {
        return Ok(0);
    }
    let query = Query::select()
        .expr(Expr::cust("COUNT(*)"))
        .from(Alias::new(table))
        .to_owned();
    let (sql, params) = sea_select_to_rusqlite(&query)?;
    let refs: Vec<&dyn rusqlite::ToSql> =
        params.iter().map(|v| v as &dyn rusqlite::ToSql).collect();
    let count: i64 = conn.query_row(&sql, refs.as_slice(), |row| row.get(0))?;
    Ok(u64::try_from(count).unwrap_or(0))
}

fn count_standalone_artifacts(conn: &Connection) -> Result<u64, BoxError> {
    let query = Query::select()
        .expr(Expr::cust("COUNT(*)"))
        .from(Alias::new("artifacts"))
        .and_where(Expr::col(Alias::new("work_id")).is_null())
        .to_owned();
    let (sql, params) = sea_select_to_rusqlite(&query)?;
    let refs: Vec<&dyn rusqlite::ToSql> =
        params.iter().map(|v| v as &dyn rusqlite::ToSql).collect();
    let count: i64 = conn.query_row(&sql, refs.as_slice(), |row| row.get(0))?;
    Ok(u64::try_from(count).unwrap_or(0))
}

fn blob_len_expr(column: &str) -> SimpleExpr {
    Func::coalesce([
        Expr::from(
            Func::cust(Alias::new("LENGTH"))
                .arg(Expr::col(Alias::new(column)).cast_as(Alias::new("BLOB"))),
        ),
        Expr::val(0_i64),
    ])
    .into()
}

fn query_sum_columns_bytes(
    conn: &Connection,
    table: &str,
    columns: &[&str],
) -> Result<u64, BoxError> {
    let mut iter = columns.iter();
    let Some(&first) = iter.next() else {
        return Ok(0);
    };
    let mut sum_expr = blob_len_expr(first);
    for &col in iter {
        sum_expr = sum_expr.add(blob_len_expr(col));
    }
    let total_expr = Func::coalesce([
        Expr::from(Func::cust(Alias::new("SUM")).arg(sum_expr)),
        Expr::val(0_i64),
    ]);
    let query = Query::select()
        .expr(total_expr)
        .from(Alias::new(table))
        .to_owned();
    let (sql, params) = sea_select_to_rusqlite(&query)?;
    let refs: Vec<&dyn rusqlite::ToSql> =
        params.iter().map(|v| v as &dyn rusqlite::ToSql).collect();
    let val: i64 = conn.query_row(&sql, refs.as_slice(), |row| row.get(0))?;
    Ok(u64::try_from(val).unwrap_or(0))
}

fn find_source_object_readonly(
    roots: &[PathBuf],
    blake3_hex: &str,
) -> Option<(PathBuf, fs::Metadata)> {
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
            if let Ok(meta) = fs::symlink_metadata(&candidate)
                && meta.is_file()
            {
                return Some((candidate, meta));
            }
        }
    }
    None
}

fn sharded_target_path(root: &Path, subdir: &str, hash: &str) -> Option<PathBuf> {
    if !is_valid_cas_hash(hash) {
        return None;
    }
    Some(
        root.join(subdir)
            .join(&hash[0..2])
            .join(&hash[2..4])
            .join(hash),
    )
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ManifestProbe {
    Valid,
    Missing,
    Invalid,
}

/// Strictly validate the full 88-byte WEFTFL02 manifest header (`magic`, embedded 64-hex hash,
/// declared file size, chunk count, and total table byte length) without mutating CAS.
fn probe_manifest_readonly(
    path: &Path,
    expected_hash: &str,
    expected_file_size: u64,
) -> ManifestProbe {
    if !is_valid_cas_hash(expected_hash) || expected_file_size > MAX_CAS_FILE_SIZE {
        return ManifestProbe::Invalid;
    }
    if expected_file_size == 0 && expected_hash != blake3::hash(&[]).to_hex().as_str() {
        return ManifestProbe::Invalid;
    }
    let meta = match fs::symlink_metadata(path) {
        Ok(m) => m,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return ManifestProbe::Missing,
        Err(_) => return ManifestProbe::Invalid,
    };
    let expected_chunks = expected_file_size.div_ceil(CAS_CHUNK_SIZE);
    let expected_len = expected_manifest_bytes(expected_file_size);
    if !meta.is_file() || meta.len() != expected_len {
        return ManifestProbe::Invalid;
    }
    let Ok(mut file) = fs::File::open(path) else {
        return ManifestProbe::Invalid;
    };
    let mut header = [0u8; MANIFEST_HEADER_BYTES as usize];
    if file.read_exact(&mut header).is_err() {
        return ManifestProbe::Invalid;
    }
    if &header[0..8] != MANIFEST_MAGIC {
        return ManifestProbe::Invalid;
    }
    if &header[8..72] != expected_hash.as_bytes() {
        return ManifestProbe::Invalid;
    }
    let declared_size = u64::from_le_bytes(header[72..80].try_into().unwrap());
    let declared_chunks = u64::from_le_bytes(header[80..88].try_into().unwrap());
    if declared_size != expected_file_size || declared_chunks != expected_chunks {
        return ManifestProbe::Invalid;
    }
    ManifestProbe::Valid
}

#[cfg(unix)]
fn nearest_existing_device_id(path: &Path) -> Option<u64> {
    let mut current = Some(path);
    while let Some(p) = current {
        if let Ok(meta) = fs::metadata(p) {
            return Some(meta.dev());
        }
        current = p.parent();
    }
    None
}

#[cfg(not(unix))]
fn nearest_existing_device_id(_path: &Path) -> Option<u64> {
    None
}

pub async fn run(args: PreflightArgs) -> Result<PreflightReport, BoxError> {
    tokio::task::spawn_blocking(move || run_blocking(&args))
        .await
        .map_err(|err| -> BoxError { format!("preflight worker join error: {err}").into() })?
}

fn run_blocking(args: &PreflightArgs) -> Result<PreflightReport, BoxError> {
    let start = Instant::now();

    // Reject output path collisions with bundle, its sidecars, or CAS directories BEFORE reading/writing.
    let outputs = collect_optional_outputs(&[("--json-report", args.json_report.as_deref())]);
    let mut protected_dirs: Vec<(&str, &Path)> = vec![("--cas-target-root", &args.cas_target_root)];
    for root in &args.cas_source_roots {
        protected_dirs.push(("--cas-source-root", root.as_path()));
    }
    validate_output_paths_disjoint(
        &outputs,
        &[("--bundle", args.bundle.as_path())],
        &protected_dirs,
    )?;

    for root in &args.cas_source_roots {
        let meta = fs::metadata(root).map_err(|err| {
            format!(
                "CAS source root is missing or inaccessible ({}): {err}",
                sanitized_path_label(root)
            )
        })?;
        if !meta.is_dir() {
            return Err(format!(
                "CAS source root is not a directory ({})",
                sanitized_path_label(root)
            )
            .into());
        }
    }

    let handle = ReadOnlySqliteHandle::open(&args.bundle)?;
    let conn = &handle.conn;
    conn.execute_batch("BEGIN DEFERRED;")?;

    // Fail closed if core normalized bundle tables are missing.
    let mut missing_tables = Vec::new();
    for table in REQUIRED_BUNDLE_TABLES {
        if !sqlite_table_exists(conn, table)? {
            missing_tables.push(table);
        }
    }
    if !missing_tables.is_empty() {
        let _ = conn.execute_batch("ROLLBACK;");
        return Err(format!(
            "input SQLite is not a valid normalized bundle (missing required table(s): {})",
            missing_tables.join(", ")
        )
        .into());
    }

    let bundle_counts = BundleEntityCounts {
        provider_specs: count_table(conn, "provider_specs")?,
        authors: count_table(conn, "authors")?,
        collections: count_table(conn, "collections")?,
        tags: count_table(conn, "tags")?,
        works: count_table(conn, "works")?,
        standalone_artifacts: count_standalone_artifacts(conn)?,
        work_bodies: count_table(conn, "work_bodies")?,
        artifacts: count_table(conn, "artifacts")?,
        files: count_table(conn, "files")?,
        source_locations: count_table(conn, "source_locations")?,
        edges: count_table(conn, "edges")?,
        ingest_ledger: count_table(conn, "ingest_ledger")?,
    };

    let works_title_summary_bytes = query_sum_columns_bytes(conn, "works", &["title", "summary"])?;
    let work_bodies_bytes = query_sum_columns_bytes(conn, "work_bodies", &["body_text"])?;
    let authors_bytes = query_sum_columns_bytes(conn, "authors", &["title", "aliases_json"])?;
    let tags_bytes = query_sum_columns_bytes(conn, "tags", &["title", "translated_name"])?;
    let source_locations_bytes = query_sum_columns_bytes(conn, "source_locations", &["rel_path"])?;

    let estimated_documents = bundle_counts
        .works
        .saturating_add(bundle_counts.standalone_artifacts);
    let total_indexed_text_bytes = works_title_summary_bytes
        .saturating_add(work_bodies_bytes)
        .saturating_add(authors_bytes)
        .saturating_add(tags_bytes)
        .saturating_add(source_locations_bytes);
    let estimated_search_index_bytes = total_indexed_text_bytes
        .saturating_mul(3)
        .saturating_add(estimated_documents.saturating_mul(512));

    let search_budget = SearchBudget {
        estimated_documents,
        works_title_summary_bytes,
        work_bodies_bytes,
        authors_bytes,
        tags_bytes,
        source_locations_bytes,
        total_indexed_text_bytes,
        estimated_search_index_bytes,
    };

    let files_query = Query::select()
        .columns([
            Alias::new("id"),
            Alias::new("size_bytes"),
            Alias::new("blake3_hex"),
        ])
        .from(Alias::new("files"))
        .order_by(Alias::new("id"), Order::Asc)
        .to_owned();
    let (files_sql, files_params) = sea_select_to_rusqlite(&files_query)?;
    let files_refs: Vec<&dyn rusqlite::ToSql> = files_params
        .iter()
        .map(|v| v as &dyn rusqlite::ToSql)
        .collect();

    let mut file_hashes: Vec<String> = Vec::new();
    let mut unique_blobs: BTreeMap<String, u64> = BTreeMap::new();
    {
        let mut stmt = conn.prepare(&files_sql)?;
        let mut rows = stmt.query(files_refs.as_slice())?;
        while let Some(row) = rows.next()? {
            let id: i64 = row.get(0)?;
            let raw_size: i64 = row.get(1)?;
            let raw_hash: String = row.get(2)?;
            let size = u64::try_from(raw_size)
                .map_err(|_| format!("negative size_bytes on bundle file id={id}"))?;
            let hash = raw_hash.trim().to_ascii_lowercase();
            if !is_valid_cas_hash(&hash) {
                return Err(format!(
                    "invalid blake3_hex on bundle file id={id}: expected 64 lowercase hex characters"
                )
                .into());
            }
            if let Some(&prev) = unique_blobs.get(&hash)
                && prev != size
            {
                return Err(format!(
                    "conflicting size_bytes in bundle for blake3={hash}: {prev} vs {size}"
                )
                .into());
            }
            unique_blobs.insert(hash.clone(), size);
            file_hashes.push(hash);
        }
    }

    let _ = conn.execute_batch("ROLLBACK;");
    drop(handle);

    let total_unique_blob_bytes: u64 = unique_blobs.values().copied().sum();
    let target_root_exists =
        fs::symlink_metadata(&args.cas_target_root).is_ok_and(|meta| meta.is_dir());
    let target_dev = nearest_existing_device_id(&args.cas_target_root);

    let blobs_vec: Vec<(String, u64)> = unique_blobs.into_iter().collect();
    let next_idx = AtomicUsize::new(0);
    let source_objects_found = AtomicUsize::new(0);
    let source_objects_missing = AtomicUsize::new(0);
    let source_size_mismatches = AtomicUsize::new(0);
    let target_objects_present = AtomicUsize::new(0);
    let target_orphan_objects_without_manifest = AtomicUsize::new(0);
    let existing_manifests = AtomicUsize::new(0);
    let invalid_target_manifests = AtomicUsize::new(0);
    let already_ready_in_target_cas = AtomicUsize::new(0);
    let manifests_to_generate = AtomicUsize::new(0);
    let manifest_bytes_to_generate = AtomicU64::new(0);
    let object_bytes_to_hash = AtomicU64::new(0);
    let object_bytes_to_hardlink = AtomicU64::new(0);
    let object_bytes_to_copy = AtomicU64::new(0);

    let resolvable_set = std::sync::Mutex::new(BTreeSet::<String>::new());
    let already_ready_set = std::sync::Mutex::new(BTreeSet::<String>::new());

    let workers = std::thread::available_parallelism()
        .map(|n| n.get().clamp(1, 8))
        .unwrap_or(4);

    std::thread::scope(|scope| {
        for _ in 0..workers {
            scope.spawn(|| {
                let mut local_resolvable = Vec::new();
                let mut local_ready = Vec::new();
                loop {
                    let idx = next_idx.fetch_add(1, Ordering::Relaxed);
                    let Some((hash, size)) = blobs_vec.get(idx) else {
                        break;
                    };
                    let size = *size;

                    let target_obj_ok = target_root_exists
                        && sharded_target_path(&args.cas_target_root, "objects", hash)
                            .and_then(|p| fs::symlink_metadata(p).ok())
                            .is_some_and(|m| m.is_file() && m.len() == size);
                    let manifest_probe = if target_root_exists {
                        sharded_target_path(&args.cas_target_root, "manifests", hash)
                            .map_or(ManifestProbe::Invalid, |p| {
                                probe_manifest_readonly(&p, hash, size)
                            })
                    } else {
                        ManifestProbe::Missing
                    };
                    let target_manifest_ok = manifest_probe == ManifestProbe::Valid;

                    if target_obj_ok {
                        target_objects_present.fetch_add(1, Ordering::Relaxed);
                    }
                    match manifest_probe {
                        ManifestProbe::Valid => {
                            existing_manifests.fetch_add(1, Ordering::Relaxed);
                        }
                        ManifestProbe::Invalid => {
                            invalid_target_manifests.fetch_add(1, Ordering::Relaxed);
                        }
                        ManifestProbe::Missing => {}
                    }

                    let source_probe = find_source_object_readonly(&args.cas_source_roots, hash);
                    let mut source_ok = false;
                    let mut source_same_dev = false;
                    if let Some((_src_path, src_meta)) = source_probe {
                        if src_meta.len() == size {
                            source_ok = true;
                            source_objects_found.fetch_add(1, Ordering::Relaxed);
                            #[cfg(unix)]
                            {
                                source_same_dev =
                                    target_dev.is_some_and(|dev| dev == src_meta.dev());
                            }
                        } else {
                            source_size_mismatches.fetch_add(1, Ordering::Relaxed);
                        }
                    }

                    // Match `importer.rs::adopt_and_register_cas`:
                    // - Already ready iff target has BOTH matching object AND valid WEFTFL02 manifest.
                    // - Otherwise resolvable ONLY when a valid source object exists in `--cas-source-root`.
                    //   A target-side orphan object lacking a valid manifest cannot be adopted without source.
                    if target_obj_ok && target_manifest_ok {
                        already_ready_in_target_cas.fetch_add(1, Ordering::Relaxed);
                        local_resolvable.push(hash.clone());
                        local_ready.push(hash.clone());
                    } else if source_ok {
                        local_resolvable.push(hash.clone());
                        if !target_manifest_ok {
                            manifests_to_generate.fetch_add(1, Ordering::Relaxed);
                            manifest_bytes_to_generate
                                .fetch_add(expected_manifest_bytes(size), Ordering::Relaxed);
                            object_bytes_to_hash.fetch_add(size, Ordering::Relaxed);
                        }
                        if !target_obj_ok {
                            if source_same_dev {
                                object_bytes_to_hardlink.fetch_add(size, Ordering::Relaxed);
                            } else {
                                object_bytes_to_copy.fetch_add(size, Ordering::Relaxed);
                            }
                        }
                    } else {
                        if target_obj_ok && !target_manifest_ok {
                            target_orphan_objects_without_manifest.fetch_add(1, Ordering::Relaxed);
                        }
                        source_objects_missing.fetch_add(1, Ordering::Relaxed);
                    }
                }
                if !local_resolvable.is_empty() {
                    resolvable_set.lock().unwrap().extend(local_resolvable);
                }
                if !local_ready.is_empty() {
                    already_ready_set.lock().unwrap().extend(local_ready);
                }
            });
        }
    });

    let resolvable = resolvable_set.into_inner().unwrap();
    let already_ready = already_ready_set.into_inner().unwrap();

    let total_file_items = file_hashes.len();
    let resolvable_file_items = file_hashes
        .iter()
        .filter(|h| resolvable.contains(*h))
        .count();
    let already_ready_file_items = file_hashes
        .iter()
        .filter(|h| already_ready.contains(*h))
        .count();
    let unique_blobs_total = blobs_vec.len();
    let unique_blobs_resolvable = resolvable.len();
    let unique_blobs_missing = unique_blobs_total.saturating_sub(unique_blobs_resolvable);

    let manifest_bytes = manifest_bytes_to_generate.into_inner();
    let copy_bytes = object_bytes_to_copy.into_inner();
    let cas = CasPreflightAccounting {
        target_root_exists,
        unique_blobs_total,
        total_unique_blob_bytes,
        source_objects_found: source_objects_found.into_inner(),
        source_objects_missing: source_objects_missing.into_inner(),
        source_size_mismatches: source_size_mismatches.into_inner(),
        target_objects_present: target_objects_present.into_inner(),
        target_orphan_objects_without_manifest: target_orphan_objects_without_manifest.into_inner(),
        existing_manifests: existing_manifests.into_inner(),
        invalid_target_manifests: invalid_target_manifests.into_inner(),
        already_ready_in_target_cas: already_ready_in_target_cas.into_inner(),
        manifests_to_generate: manifests_to_generate.into_inner(),
        manifest_bytes_to_generate: manifest_bytes,
        object_bytes_to_hash: object_bytes_to_hash.into_inner(),
        object_bytes_to_hardlink: object_bytes_to_hardlink.into_inner(),
        object_bytes_to_copy: copy_bytes,
        bytes_to_generate_total: manifest_bytes.saturating_add(copy_bytes),
    };

    let ready_denominator = ReadyDenominator {
        total_file_items,
        resolvable_file_items,
        missing_file_items: total_file_items.saturating_sub(resolvable_file_items),
        already_ready_file_items,
        unique_blobs_total,
        unique_blobs_resolvable,
        unique_blobs_missing,
    };

    let report = PreflightReport {
        schema_version: 1,
        read_only: true,
        bundle_counts,
        cas,
        ready_denominator,
        search_budget,
        elapsed_ms: start.elapsed().as_secs_f64() * 1000.0,
    };

    if let Some(path) = args.json_report.as_deref() {
        write_json_atomic(path, &report)?;
    }

    Ok(report)
}
