//! Strictly read-only SQLite database statistics: main/WAL/SHM bytes,
//! table/index byte breakdown (dbstat with page/row-count fallback), freelist bytes,
//! `weft_mount_generation`/`weft_mount_derived` states per view, and `weft_item_body_state`/`work_body` counts.
use super::{
    bundle::BoxError,
    progress::{sanitize_cursor, write_json_atomic},
    snapshot::{open_sqlite_readonly, validate_readable_sqlite_source},
};
use clap::Args;
use rusqlite::Connection;
use serde::Serialize;
use std::{
    collections::BTreeMap,
    fmt::Write as _,
    fs,
    path::{Path, PathBuf},
    time::Instant,
};

const PROPERTY_PREFIXES: &[&str] = &[
    "weft_item_eav_",
    "weft_item_presence",
    "weft_item_value_route",
    "sqlite_autoindex_weft_item_eav_",
    "sqlite_autoindex_weft_item_presence",
    "sqlite_autoindex_weft_item_value_route",
];

#[derive(Args, Clone, Debug)]
pub struct DbStatsArgs {
    /// SQLite database file path to inspect strictly read-only.
    #[arg(long, value_name = "PATH")]
    pub db: PathBuf,
    /// Print machine-readable JSON to stdout (default prints a concise human summary).
    #[arg(long)]
    pub json: bool,
    /// Optional output path to write the structured JSON report atomically.
    #[arg(long, value_name = "PATH")]
    pub json_report: Option<PathBuf>,
}

#[derive(Clone, Debug, Serialize)]
pub struct DiskFootprint {
    pub main_db_bytes: u64,
    pub wal_present: bool,
    pub wal_bytes: u64,
    pub shm_present: bool,
    pub shm_bytes: u64,
    pub total_disk_bytes: u64,
}

#[derive(Clone, Debug, Serialize)]
pub struct PageStats {
    pub journal_mode: String,
    pub page_size: u64,
    pub page_count: u64,
    pub freelist_count: u64,
    pub logical_db_bytes: u64,
    pub freelist_bytes: u64,
}

#[derive(Clone, Debug, Serialize)]
pub struct StorageObjectStat {
    pub name: String,
    pub kind: String,
    pub table_name: String,
    pub bytes: Option<u64>,
    pub pages: Option<u64>,
    pub row_count: Option<u64>,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct StorageBreakdown {
    pub dbstat_available: bool,
    pub dbstat_error: Option<String>,
    pub table_bytes_total: Option<u64>,
    pub index_bytes_total: Option<u64>,
    pub property_btree_bytes: Option<u64>,
    pub mount_vfs_bytes: Option<u64>,
    pub search_index_bytes: Option<u64>,
    pub objects: Vec<StorageObjectStat>,
}

#[derive(Clone, Debug, Serialize)]
pub struct SpaceSummary {
    pub app_id: String,
    pub workspace_id: String,
    pub epoch: String,
    pub head: i64,
    pub change_head: i64,
    pub item_count: i64,
    pub edge_count: i64,
    pub pending: i64,
    pub raw_bytes: i64,
    pub projection_bytes: i64,
}

#[derive(Clone, Debug, Serialize)]
pub struct MountGenerationDetail {
    pub generation_id: String,
    pub boundary_id: String,
    pub phase: String,
    pub gen_seq: Option<i64>,
    pub gen_ordinal: Option<i64>,
    pub input_epoch: Option<String>,
    pub input_head: Option<i64>,
    pub dirty_head: Option<i64>,
    pub nodes: Option<i64>,
}

#[derive(Clone, Debug, Serialize)]
pub struct MountViewGenerationStats {
    pub mount_id: String,
    pub view_name: String,
    pub boundary_id: String,
    pub total_generations: usize,
    pub phase_counts: BTreeMap<String, usize>,
    pub current_gen_seq: Option<i64>,
    pub current_gen_ordinal: Option<i64>,
    pub current_input_head: Option<i64>,
    pub current_nodes: Option<i64>,
    pub retiring_count: usize,
    pub preparing_count: usize,
    pub generations: Vec<MountGenerationDetail>,
}

#[derive(Clone, Debug, Default, Serialize)]
pub struct BodyAndFileStats {
    pub body_state_table_present: bool,
    pub body_state_rows: u64,
    pub body_state_selected: u64,
    pub body_state_initialized: u64,
    pub body_state_with_text: u64,
    pub body_state_pending: u64,
    pub body_state_raw_bytes_total: u64,
    pub work_body_items_alive: u64,
    pub text_kind_items_alive: u64,
    pub file_items_alive: u64,
    pub local_files_total: u64,
    pub local_files_ready: u64,
}

#[derive(Clone, Debug, Serialize)]
pub struct DbStatsReport {
    pub schema_version: u32,
    pub read_only: bool,
    pub disk: DiskFootprint,
    pub pages: PageStats,
    pub storage: StorageBreakdown,
    pub spaces: Vec<SpaceSummary>,
    pub mount_generation_table_rows: usize,
    pub mount_derived_table_rows: usize,
    pub mount_views: Vec<MountViewGenerationStats>,
    pub bodies: BodyAndFileStats,
    pub elapsed_ms: f64,
}

fn has_table(conn: &Connection, table: &str) -> Result<bool, BoxError> {
    let present: i64 = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?1)",
        [table],
        |row| row.get(0),
    )?;
    Ok(present != 0)
}

fn sidecar_stat(db_path: &Path, suffix: &str) -> (bool, u64) {
    let mut os = db_path.as_os_str().to_os_string();
    os.push(suffix);
    match fs::metadata(PathBuf::from(os)) {
        Ok(meta) => (true, meta.len()),
        Err(_) => (false, 0),
    }
}

fn query_pragma_u64(conn: &Connection, pragma: &str) -> Result<u64, BoxError> {
    let sql = format!("PRAGMA {pragma}");
    let val: i64 = conn.query_row(&sql, [], |row| row.get(0))?;
    Ok(u64::try_from(val.max(0)).unwrap_or(0))
}

fn query_dbstat_rows(conn: &Connection) -> Result<Vec<(String, u64, u64)>, rusqlite::Error> {
    let agg_sql = "SELECT name, pgsize AS bytes, pageno AS pages FROM dbstat WHERE aggregate = 1 ORDER BY bytes DESC, name ASC";
    let attempt = (|| -> Result<Vec<(String, u64, u64)>, rusqlite::Error> {
        let mut stmt = conn.prepare(agg_sql)?;
        let rows = stmt
            .query_map([], |row| {
                let name: String = row.get(0)?;
                let bytes: i64 = row.get(1)?;
                let pages: i64 = row.get(2)?;
                Ok((
                    name,
                    u64::try_from(bytes.max(0)).unwrap_or(0),
                    u64::try_from(pages.max(0)).unwrap_or(0),
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        Ok(rows)
    })();
    if attempt.is_ok() {
        return attempt;
    }
    let grouped_sql = "SELECT name, SUM(pgsize) AS bytes, COUNT(*) AS pages FROM dbstat GROUP BY name ORDER BY bytes DESC, name ASC";
    let mut stmt = conn.prepare(grouped_sql)?;
    let rows = stmt
        .query_map([], |row| {
            let name: String = row.get(0)?;
            let bytes: i64 = row.get(1)?;
            let pages: i64 = row.get(2)?;
            Ok((
                name,
                u64::try_from(bytes.max(0)).unwrap_or(0),
                u64::try_from(pages.max(0)).unwrap_or(0),
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(rows)
}

fn collect_storage_breakdown(conn: &Connection) -> Result<StorageBreakdown, BoxError> {
    // Catalog table and index metadata from sqlite_master.
    let mut master_stmt = conn.prepare(
        "SELECT name, type, tbl_name \
         FROM sqlite_master \
         WHERE type IN ('table', 'index') \
         ORDER BY type DESC, name ASC",
    )?;
    let master_entries: Vec<(String, String, String)> = master_stmt
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))?
        .collect::<Result<Vec<_>, _>>()?;
    let mut meta_by_name: BTreeMap<String, (String, String)> = BTreeMap::new();
    for (name, kind, tbl) in &master_entries {
        meta_by_name.insert(name.clone(), (kind.clone(), tbl.clone()));
    }

    match query_dbstat_rows(conn) {
        Ok(dbstat_rows) => {
            let mut table_bytes_total = 0u64;
            let mut index_bytes_total = 0u64;
            let mut property_btree_bytes = 0u64;
            let mut mount_vfs_bytes = 0u64;
            let mut search_index_bytes = 0u64;
            let mut objects = Vec::with_capacity(dbstat_rows.len());

            for (name, bytes, pages) in dbstat_rows {
                let (kind, table_name) = meta_by_name.get(&name).cloned().unwrap_or_else(|| {
                    if name.starts_with("sqlite_autoindex_") {
                        ("index".to_owned(), name.clone())
                    } else {
                        ("table".to_owned(), name.clone())
                    }
                });
                if kind == "index" {
                    index_bytes_total = index_bytes_total.saturating_add(bytes);
                } else {
                    table_bytes_total = table_bytes_total.saturating_add(bytes);
                }
                if PROPERTY_PREFIXES.iter().any(|p| name.starts_with(p)) {
                    property_btree_bytes = property_btree_bytes.saturating_add(bytes);
                }
                if name.starts_with("weft_mount_") || table_name.starts_with("weft_mount_") {
                    mount_vfs_bytes = mount_vfs_bytes.saturating_add(bytes);
                }
                if name.starts_with("trove_search_") || table_name.starts_with("trove_search_") {
                    search_index_bytes = search_index_bytes.saturating_add(bytes);
                }
                objects.push(StorageObjectStat {
                    name,
                    kind,
                    table_name,
                    bytes: Some(bytes),
                    pages: Some(pages),
                    row_count: None,
                });
            }

            Ok(StorageBreakdown {
                dbstat_available: true,
                dbstat_error: None,
                table_bytes_total: Some(table_bytes_total),
                index_bytes_total: Some(index_bytes_total),
                property_btree_bytes: Some(property_btree_bytes),
                mount_vfs_bytes: Some(mount_vfs_bytes),
                search_index_bytes: Some(search_index_bytes),
                objects,
            })
        }
        Err(err) => {
            let mut objects = Vec::with_capacity(master_entries.len());
            for (name, kind, table_name) in master_entries {
                let row_count = if kind == "table" && !name.starts_with("sqlite_") {
                    let quoted = name.replace('"', "\"\"");
                    let sql = format!("SELECT COUNT(*) FROM \"{quoted}\"");
                    conn.query_row(&sql, [], |row| row.get::<_, i64>(0))
                        .ok()
                        .map(|n| u64::try_from(n.max(0)).unwrap_or(0))
                } else {
                    None
                };
                objects.push(StorageObjectStat {
                    name,
                    kind,
                    table_name,
                    bytes: None,
                    pages: None,
                    row_count,
                });
            }
            Ok(StorageBreakdown {
                dbstat_available: false,
                dbstat_error: Some(sanitize_cursor(&err.to_string())),
                table_bytes_total: None,
                index_bytes_total: None,
                property_btree_bytes: None,
                mount_vfs_bytes: None,
                search_index_bytes: None,
                objects,
            })
        }
    }
}

fn collect_spaces(conn: &Connection) -> Result<Vec<SpaceSummary>, BoxError> {
    if !has_table(conn, "weft_item_space")? {
        return Ok(Vec::new());
    }
    let mut stmt = conn.prepare(
        "SELECT app_id, workspace_id, epoch, head, change_head, \
                item_count, edge_count, pending, raw_bytes, projection_bytes \
         FROM weft_item_space \
         ORDER BY app_id ASC, workspace_id ASC",
    )?;
    let rows = stmt
        .query_map([], |row| {
            Ok(SpaceSummary {
                app_id: row.get(0)?,
                workspace_id: row.get(1)?,
                epoch: row.get(2)?,
                head: row.get(3)?,
                change_head: row.get(4)?,
                item_count: row.get(5)?,
                edge_count: row.get(6)?,
                pending: row.get(7)?,
                raw_bytes: row.get(8)?,
                projection_bytes: row.get(9)?,
            })
        })?
        .collect::<Result<Vec<_>, _>>()?;
    Ok(rows)
}

#[derive(Clone)]
struct RawGenRow {
    mount_id: String,
    generation_id: String,
    boundary_id: String,
    name: String,
    nodes: i64,
}

fn collect_mount_generations(
    conn: &Connection,
) -> Result<(usize, usize, Vec<MountViewGenerationStats>), BoxError> {
    let mut gen_rows_by_key: BTreeMap<(String, String), RawGenRow> = BTreeMap::new();
    let mut mount_generation_table_rows = 0usize;
    if has_table(conn, "weft_mount_generation")? {
        let mut stmt = conn.prepare(
            "SELECT mount_id, generation_id, boundary_id, name, nodes \
             FROM weft_mount_generation \
             ORDER BY mount_id ASC, name ASC, generation_id ASC",
        )?;
        let rows = stmt
            .query_map([], |row| {
                Ok(RawGenRow {
                    mount_id: row.get(0)?,
                    generation_id: row.get(1)?,
                    boundary_id: row.get(2)?,
                    name: row.get(3)?,
                    nodes: row.get(4)?,
                })
            })?
            .collect::<Result<Vec<_>, _>>()?;
        mount_generation_table_rows = rows.len();
        for row in rows {
            gen_rows_by_key.insert((row.mount_id.clone(), row.generation_id.clone()), row);
        }
    }

    let mut grouped: BTreeMap<(String, String, String), Vec<MountGenerationDetail>> =
        BTreeMap::new();
    let mut seen_gen_keys = std::collections::BTreeSet::new();
    let mut mount_derived_table_rows = 0usize;

    if has_table(conn, "weft_mount_derived")? {
        let mut stmt = conn.prepare(
            "SELECT mount_id, generation_id, boundary_id, name, phase, \
                    gen_seq, gen_ordinal, input_epoch, input_head, dirty_head \
             FROM weft_mount_derived \
             ORDER BY mount_id ASC, name ASC, gen_ordinal ASC, gen_seq ASC",
        )?;
        let rows = stmt
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, String>(4)?,
                    row.get::<_, i64>(5)?,
                    row.get::<_, i64>(6)?,
                    row.get::<_, String>(7)?,
                    row.get::<_, i64>(8)?,
                    row.get::<_, i64>(9)?,
                ))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        mount_derived_table_rows = rows.len();
        for (
            mount_id,
            generation_id,
            boundary_id,
            view_name,
            phase,
            gen_seq,
            gen_ordinal,
            input_epoch,
            input_head,
            dirty_head,
        ) in rows
        {
            let key = (mount_id.clone(), generation_id.clone());
            let nodes = gen_rows_by_key.get(&key).map(|g| g.nodes);
            seen_gen_keys.insert(key);
            grouped
                .entry((mount_id, view_name, boundary_id.clone()))
                .or_default()
                .push(MountGenerationDetail {
                    generation_id,
                    boundary_id,
                    phase,
                    gen_seq: Some(gen_seq),
                    gen_ordinal: Some(gen_ordinal),
                    input_epoch: Some(input_epoch),
                    input_head: Some(input_head),
                    dirty_head: Some(dirty_head),
                    nodes,
                });
        }
    }

    // Include any `weft_mount_generation` rows that do not have a paired `weft_mount_derived` row.
    for (key, gen_row) in gen_rows_by_key {
        if seen_gen_keys.contains(&key) {
            continue;
        }
        grouped
            .entry((
                gen_row.mount_id,
                gen_row.name,
                gen_row.boundary_id.clone(),
            ))
            .or_default()
            .push(MountGenerationDetail {
                generation_id: gen_row.generation_id,
                boundary_id: gen_row.boundary_id,
                phase: "generation_only".to_owned(),
                gen_seq: None,
                gen_ordinal: None,
                input_epoch: None,
                input_head: None,
                dirty_head: None,
                nodes: Some(gen_row.nodes),
            });
    }

    let mut mount_views = Vec::with_capacity(grouped.len());
    for ((mount_id, view_name, boundary_id), generations) in grouped {
        let mut phase_counts: BTreeMap<String, usize> = BTreeMap::new();
        let mut current_gen_seq = None;
        let mut current_gen_ordinal = None;
        let mut current_input_head = None;
        let mut current_nodes = None;
        for g in &generations {
            *phase_counts.entry(g.phase.clone()).or_insert(0) += 1;
            if g.phase == "current" {
                current_gen_seq = g.gen_seq;
                current_gen_ordinal = g.gen_ordinal;
                current_input_head = g.input_head;
                current_nodes = g.nodes;
            }
        }
        let retiring_count = phase_counts.get("retiring").copied().unwrap_or(0);
        let preparing_count = phase_counts.get("preparing").copied().unwrap_or(0);
        mount_views.push(MountViewGenerationStats {
            mount_id,
            view_name,
            boundary_id,
            total_generations: generations.len(),
            phase_counts,
            current_gen_seq,
            current_gen_ordinal,
            current_input_head,
            current_nodes,
            retiring_count,
            preparing_count,
            generations,
        });
    }

    Ok((mount_generation_table_rows, mount_derived_table_rows, mount_views))
}

fn collect_body_and_file_stats(conn: &Connection) -> Result<BodyAndFileStats, BoxError> {
    let mut stats = BodyAndFileStats::default();
    if has_table(conn, "weft_item_body_state")? {
        stats.body_state_table_present = true;
        let (total, selected, initialized, with_text, pending, raw_bytes): (
            i64,
            i64,
            i64,
            i64,
            i64,
            i64,
        ) = conn.query_row(
            "SELECT \
                COUNT(*), \
                COALESCE(SUM(CASE WHEN selected != 0 THEN 1 ELSE 0 END), 0), \
                COALESCE(SUM(CASE WHEN initialized != 0 THEN 1 ELSE 0 END), 0), \
                COALESCE(SUM(CASE WHEN text IS NOT NULL AND LENGTH(text) > 0 THEN 1 ELSE 0 END), 0), \
                COALESCE(SUM(CASE WHEN pending > 0 THEN 1 ELSE 0 END), 0), \
                COALESCE(SUM(raw_bytes), 0) \
             FROM weft_item_body_state",
            [],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                    row.get(5)?,
                ))
            },
        )?;
        stats.body_state_rows = u64::try_from(total.max(0)).unwrap_or(0);
        stats.body_state_selected = u64::try_from(selected.max(0)).unwrap_or(0);
        stats.body_state_initialized = u64::try_from(initialized.max(0)).unwrap_or(0);
        stats.body_state_with_text = u64::try_from(with_text.max(0)).unwrap_or(0);
        stats.body_state_pending = u64::try_from(pending.max(0)).unwrap_or(0);
        stats.body_state_raw_bytes_total = u64::try_from(raw_bytes.max(0)).unwrap_or(0);
    }

    if has_table(conn, "weft_item")? {
        // Use indexed type lookup via `weft_item_type` + `weft_item_name` when available.
        if has_table(conn, "weft_item_type")? && has_table(conn, "weft_item_name")? {
            let wb: i64 = conn.query_row(
                "SELECT COUNT(*) \
                 FROM weft_item_type t \
                 JOIN weft_item_name n ON n.space_id = t.space_id AND n.name_id = t.type_id \
                 JOIN weft_item i ON i.local_id = t.owner_key \
                 WHERE t.owner_kind = 0 AND n.name = ?1 AND i.alive != 0",
                [trove_core::library::catalog::WORK_BODY_TYPE],
                |row| row.get(0),
            )?;
            stats.work_body_items_alive = u64::try_from(wb.max(0)).unwrap_or(0);
        } else {
            let wb: i64 = conn.query_row(
                "SELECT COUNT(*) FROM weft_item WHERE alive != 0 AND types LIKE '%\"trove:work_body\"%'",
                [],
                |row| row.get(0),
            )?;
            stats.work_body_items_alive = u64::try_from(wb.max(0)).unwrap_or(0);
        }

        let (text_alive, file_alive): (i64, i64) = conn.query_row(
            "SELECT \
                COALESCE(SUM(CASE WHEN kind = 'text' THEN 1 ELSE 0 END), 0), \
                COALESCE(SUM(CASE WHEN kind = 'file' THEN 1 ELSE 0 END), 0) \
             FROM weft_item WHERE alive != 0",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        stats.text_kind_items_alive = u64::try_from(text_alive.max(0)).unwrap_or(0);
        stats.file_items_alive = u64::try_from(file_alive.max(0)).unwrap_or(0);
    }

    if has_table(conn, "weft_item_local_file")? {
        let (total, ready): (i64, i64) = conn.query_row(
            "SELECT \
                COUNT(*), \
                COALESCE(SUM(CASE WHEN status = 'ready' THEN 1 ELSE 0 END), 0) \
             FROM weft_item_local_file",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;
        stats.local_files_total = u64::try_from(total.max(0)).unwrap_or(0);
        stats.local_files_ready = u64::try_from(ready.max(0)).unwrap_or(0);
    }

    Ok(stats)
}

pub fn format_human_summary(report: &DbStatsReport) -> String {
    let mut out = String::new();
    let mib = |b: u64| b as f64 / (1024.0 * 1024.0);
    let _ = writeln!(
        out,
        "SQLite Read-Only Stats (journal_mode={}, page_size={}B)",
        report.pages.journal_mode, report.pages.page_size
    );
    let _ = writeln!(
        out,
        "  Disk: main={:.2} MiB ({} B), wal={:.2} MiB ({} B), shm={:.2} MiB ({} B), total={:.2} MiB",
        mib(report.disk.main_db_bytes),
        report.disk.main_db_bytes,
        mib(report.disk.wal_bytes),
        report.disk.wal_bytes,
        mib(report.disk.shm_bytes),
        report.disk.shm_bytes,
        mib(report.disk.total_disk_bytes),
    );
    let _ = writeln!(
        out,
        "  Pages: count={}, freelist={} ({:.2} MiB), logical={:.2} MiB",
        report.pages.page_count,
        report.pages.freelist_count,
        mib(report.pages.freelist_bytes),
        mib(report.pages.logical_db_bytes),
    );
    if report.storage.dbstat_available {
        let _ = writeln!(
            out,
            "  Storage (dbstat): tables={:.2} MiB, indexes={:.2} MiB, property_btree={:.2} MiB, mount_vfs={:.2} MiB, search={:.2} MiB",
            mib(report.storage.table_bytes_total.unwrap_or(0)),
            mib(report.storage.index_bytes_total.unwrap_or(0)),
            mib(report.storage.property_btree_bytes.unwrap_or(0)),
            mib(report.storage.mount_vfs_bytes.unwrap_or(0)),
            mib(report.storage.search_index_bytes.unwrap_or(0)),
        );
        for obj in report.storage.objects.iter().take(10) {
            let _ = writeln!(
                out,
                "    - {} [{}]: {:.2} MiB ({} pages)",
                obj.name,
                obj.kind,
                mib(obj.bytes.unwrap_or(0)),
                obj.pages.unwrap_or(0)
            );
        }
    } else {
        let _ = writeln!(
            out,
            "  Storage (fallback; dbstat unavailable: {}): {} objects",
            report
                .storage
                .dbstat_error
                .as_deref()
                .unwrap_or("not compiled"),
            report.storage.objects.len()
        );
    }
    let _ = writeln!(
        out,
        "  Bodies & Files: body_state={} (selected={}, initialized={}, with_text={}, pending={}), work_body_alive={}, files_alive={}, local_ready={}/{}",
        report.bodies.body_state_rows,
        report.bodies.body_state_selected,
        report.bodies.body_state_initialized,
        report.bodies.body_state_with_text,
        report.bodies.body_state_pending,
        report.bodies.work_body_items_alive,
        report.bodies.file_items_alive,
        report.bodies.local_files_ready,
        report.bodies.local_files_total,
    );
    let _ = writeln!(
        out,
        "  Mount Views ({} views; derived_rows={}, generation_rows={}):",
        report.mount_views.len(),
        report.mount_derived_table_rows,
        report.mount_generation_table_rows,
    );
    for view in &report.mount_views {
        let _ = writeln!(
            out,
            "    - {} (mount={}): phases={:?} current_seq={:?} current_ord={:?} retiring={} preparing={}",
            view.view_name,
            view.mount_id,
            view.phase_counts,
            view.current_gen_seq,
            view.current_gen_ordinal,
            view.retiring_count,
            view.preparing_count,
        );
    }
    out
}

pub async fn run(args: DbStatsArgs) -> Result<DbStatsReport, BoxError> {
    tokio::task::spawn_blocking(move || run_blocking(&args))
        .await
        .map_err(|err| -> BoxError { format!("db-stats worker join error: {err}").into() })?
}

fn run_blocking(args: &DbStatsArgs) -> Result<DbStatsReport, BoxError> {
    let start = Instant::now();
    let canonical = validate_readable_sqlite_source(&args.db)?;
    let conn = open_sqlite_readonly(&canonical)?;

    // Sample all tables inside one consistent read transaction.
    conn.execute_batch("BEGIN DEFERRED;")?;

    let main_db_bytes = fs::metadata(&canonical)?.len();
    let (wal_present, wal_bytes) = sidecar_stat(&canonical, "-wal");
    let (shm_present, shm_bytes) = sidecar_stat(&canonical, "-shm");
    let disk = DiskFootprint {
        main_db_bytes,
        wal_present,
        wal_bytes,
        shm_present,
        shm_bytes,
        total_disk_bytes: main_db_bytes
            .saturating_add(wal_bytes)
            .saturating_add(shm_bytes),
    };

    let journal_mode: String = conn.query_row("PRAGMA journal_mode", [], |row| row.get(0))?;
    let page_size = query_pragma_u64(&conn, "page_size")?;
    let page_count = query_pragma_u64(&conn, "page_count")?;
    let freelist_count = query_pragma_u64(&conn, "freelist_count")?;
    let pages = PageStats {
        journal_mode,
        page_size,
        page_count,
        freelist_count,
        logical_db_bytes: page_count.saturating_mul(page_size),
        freelist_bytes: freelist_count.saturating_mul(page_size),
    };

    let storage = collect_storage_breakdown(&conn)?;
    let spaces = collect_spaces(&conn)?;
    let (mount_generation_table_rows, mount_derived_table_rows, mount_views) =
        collect_mount_generations(&conn)?;
    let bodies = collect_body_and_file_stats(&conn)?;

    let _ = conn.execute_batch("ROLLBACK;");
    drop(conn);

    let report = DbStatsReport {
        schema_version: 1,
        read_only: true,
        disk,
        pages,
        storage,
        spaces,
        mount_generation_table_rows,
        mount_derived_table_rows,
        mount_views,
        bodies,
        elapsed_ms: start.elapsed().as_secs_f64() * 1000.0,
    };

    if let Some(path) = args.json_report.as_deref() {
        write_json_atomic(path, &report)?;
    }

    Ok(report)
}
