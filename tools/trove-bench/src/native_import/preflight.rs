//! Strictly read-only import preflight accounting: source objects, existing manifests,
//! bytes to generate, Ready denominator, and search index budget.
use super::{
    bundle::BoxError,
    progress::write_json_atomic,
    snapshot::open_sqlite_readonly,
};
use clap::{ArgAction, Args};
use rusqlite::Connection;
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
    pub existing_manifests: usize,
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

fn has_table(conn: &Connection, table: &str) -> Result<bool, BoxError> {
    let exists: i64 = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?1)",
        [table],
        |row| row.get(0),
    )?;
    Ok(exists != 0)
}

fn count_table(conn: &Connection, table: &str) -> Result<u64, BoxError> {
    if !has_table(conn, table)? {
        return Ok(0);
    }
    let sql = format!("SELECT COUNT(*) FROM \"{table}\"");
    let count: i64 = conn.query_row(&sql, [], |row| row.get(0))?;
    Ok(u64::try_from(count.max(0)).unwrap_or(0))
}

fn query_sum_u64(conn: &Connection, table: &str, sql: &str) -> Result<u64, BoxError> {
    if !has_table(conn, table)? {
        return Ok(0);
    }
    let val: i64 = conn.query_row(sql, [], |row| row.get(0))?;
    Ok(u64::try_from(val.max(0)).unwrap_or(0))
}

fn find_source_object_readonly(roots: &[PathBuf], blake3_hex: &str) -> Option<(PathBuf, fs::Metadata)> {
    if blake3_hex.len() < 4 {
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
    if hash.len() < 4 {
        return None;
    }
    Some(
        root.join(subdir)
            .join(&hash[0..2])
            .join(&hash[2..4])
            .join(hash),
    )
}

fn check_valid_manifest_readonly(path: &Path, expected_file_size: u64) -> bool {
    let Ok(meta) = fs::symlink_metadata(path) else {
        return false;
    };
    if !meta.is_file() || meta.len() != expected_manifest_bytes(expected_file_size) {
        return false;
    }
    let Ok(mut file) = fs::File::open(path) else {
        return false;
    };
    let mut magic = [0u8; 8];
    file.read_exact(&mut magic).is_ok() && &magic == MANIFEST_MAGIC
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
    for root in &args.cas_source_roots {
        let meta = fs::metadata(root).map_err(|err| {
            format!(
                "CAS source root is missing or inaccessible ({}): {err}",
                root.display()
            )
        })?;
        if !meta.is_dir() {
            return Err(format!("CAS source root is not a directory: {}", root.display()).into());
        }
    }

    let conn = open_sqlite_readonly(&args.bundle)?;
    conn.execute_batch("BEGIN DEFERRED;")?;

    let bundle_counts = BundleEntityCounts {
        provider_specs: count_table(&conn, "provider_specs")?,
        authors: count_table(&conn, "authors")?,
        collections: count_table(&conn, "collections")?,
        tags: count_table(&conn, "tags")?,
        works: count_table(&conn, "works")?,
        standalone_artifacts: if has_table(&conn, "artifacts")? {
            let n: i64 = conn.query_row(
                "SELECT COUNT(*) FROM artifacts WHERE work_id IS NULL",
                [],
                |row| row.get(0),
            )?;
            u64::try_from(n.max(0)).unwrap_or(0)
        } else {
            0
        },
        work_bodies: count_table(&conn, "work_bodies")?,
        artifacts: count_table(&conn, "artifacts")?,
        files: count_table(&conn, "files")?,
        source_locations: count_table(&conn, "source_locations")?,
        edges: count_table(&conn, "edges")?,
        ingest_ledger: count_table(&conn, "ingest_ledger")?,
    };

    let works_title_summary_bytes = query_sum_u64(
        &conn,
        "works",
        "SELECT COALESCE(SUM(LENGTH(CAST(title AS BLOB)) + COALESCE(LENGTH(CAST(summary AS BLOB)), 0)), 0) FROM works",
    )?;
    let work_bodies_bytes = query_sum_u64(
        &conn,
        "work_bodies",
        "SELECT COALESCE(SUM(LENGTH(CAST(body_text AS BLOB))), 0) FROM work_bodies",
    )?;
    let authors_bytes = query_sum_u64(
        &conn,
        "authors",
        "SELECT COALESCE(SUM(LENGTH(CAST(title AS BLOB)) + COALESCE(LENGTH(CAST(aliases_json AS BLOB)), 0)), 0) FROM authors",
    )?;
    let tags_bytes = query_sum_u64(
        &conn,
        "tags",
        "SELECT COALESCE(SUM(LENGTH(CAST(title AS BLOB)) + COALESCE(LENGTH(CAST(translated_name AS BLOB)), 0)), 0) FROM tags",
    )?;
    let source_locations_bytes = query_sum_u64(
        &conn,
        "source_locations",
        "SELECT COALESCE(SUM(LENGTH(CAST(rel_path AS BLOB))), 0) FROM source_locations",
    )?;

    let estimated_documents = bundle_counts
        .works
        .saturating_add(bundle_counts.standalone_artifacts);
    let total_indexed_text_bytes = works_title_summary_bytes
        .saturating_add(work_bodies_bytes)
        .saturating_add(authors_bytes)
        .saturating_add(tags_bytes)
        .saturating_add(source_locations_bytes);
    // Conservative search index estimate: inverted postings + literal index + document rows.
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

    let mut file_hashes: Vec<String> = Vec::new();
    let mut unique_blobs: BTreeMap<String, u64> = BTreeMap::new();
    if has_table(&conn, "files")? {
        let mut stmt = conn.prepare("SELECT id, size_bytes, blake3_hex FROM files ORDER BY id ASC")?;
        let mut rows = stmt.query([])?;
        while let Some(row) = rows.next()? {
            let id: i64 = row.get(0)?;
            let raw_size: i64 = row.get(1)?;
            let raw_hash: String = row.get(2)?;
            let size = u64::try_from(raw_size)
                .map_err(|_| format!("negative size_bytes on bundle file id={id}"))?;
            let hash = raw_hash.trim().to_ascii_lowercase();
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
    drop(conn);

    let total_unique_blob_bytes: u64 = unique_blobs.values().copied().sum();
    let target_root_exists = fs::symlink_metadata(&args.cas_target_root)
        .is_ok_and(|meta| meta.is_dir());
    let target_dev = nearest_existing_device_id(&args.cas_target_root);

    let blobs_vec: Vec<(String, u64)> = unique_blobs.into_iter().collect();
    let next_idx = AtomicUsize::new(0);
    let source_objects_found = AtomicUsize::new(0);
    let source_objects_missing = AtomicUsize::new(0);
    let source_size_mismatches = AtomicUsize::new(0);
    let target_objects_present = AtomicUsize::new(0);
    let existing_manifests = AtomicUsize::new(0);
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
                    let target_manifest_ok = target_root_exists
                        && sharded_target_path(&args.cas_target_root, "manifests", hash)
                            .is_some_and(|p| check_valid_manifest_readonly(&p, size));

                    if target_obj_ok {
                        target_objects_present.fetch_add(1, Ordering::Relaxed);
                    }
                    if target_manifest_ok {
                        existing_manifests.fetch_add(1, Ordering::Relaxed);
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

                    if target_obj_ok && target_manifest_ok {
                        already_ready_in_target_cas.fetch_add(1, Ordering::Relaxed);
                        local_resolvable.push(hash.clone());
                        local_ready.push(hash.clone());
                    } else if target_obj_ok || source_ok {
                        local_resolvable.push(hash.clone());
                        if !target_manifest_ok {
                            manifests_to_generate.fetch_add(1, Ordering::Relaxed);
                            manifest_bytes_to_generate
                                .fetch_add(expected_manifest_bytes(size), Ordering::Relaxed);
                            object_bytes_to_hash.fetch_add(size, Ordering::Relaxed);
                        }
                        if !target_obj_ok && source_ok {
                            if source_same_dev {
                                object_bytes_to_hardlink.fetch_add(size, Ordering::Relaxed);
                            } else {
                                object_bytes_to_copy.fetch_add(size, Ordering::Relaxed);
                            }
                        }
                    } else {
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
    let resolvable_file_items = file_hashes.iter().filter(|h| resolvable.contains(*h)).count();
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
        existing_manifests: existing_manifests.into_inner(),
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
